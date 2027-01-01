//! TPC-H queries run in-process through the same plans and encodings as on
//! Lambda, against the same query single-node.
//!
//! Reads the data DFD's own TPC-H tests generate, or `TPCH_DATA`.

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_distributed::{
    DistributedExt, DistributedMetricsFormat, NetworkBoundaryExt, Stage, display_plan_ascii,
    rewrite_distributed_plan_with_metrics,
};
use datafusion_distributed_lambda::testing::InProcessExt;
use datafusion_distributed_lambda::{MapLambdaExt, StageCalls};
use object_store::local::LocalFileSystem;
use object_store::throttle::{ThrottleConfig, ThrottledStore};
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use url::Url;

const DFD_TPCH: &str = "../../../datafusion-distributed/testdata/tpch_parquet/scale_factor=0.02/max_file_size=400000/dictionary=pages/sorted=false";

fn data() -> Url {
    let path = std::env::var("TPCH_DATA").unwrap_or(DFD_TPCH.to_string());
    let path = std::fs::canonicalize(&path).unwrap_or_else(|_| {
        panic!("no TPC-H data at {path}: run DFD's tpch tests, or set TPCH_DATA")
    });
    Url::from_directory_path(path).unwrap()
}

async fn session() -> Result<SessionContext> {
    session_with(SessionConfig::new()).await
}

/// Uneven, so a dispatcher's group differs from DFD's.
async fn session_with(config: SessionConfig) -> Result<SessionContext> {
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(config)
        .with_in_process_planner()?
        .with_distributed_max_tasks_per_stage(5)?
        .with_map_lambda_dispatchers(2)?
        .build();
    let ctx = SessionContext::from(state);
    datafusion_distributed_lambda::register_tables(&ctx, &data(), &tables()).await?;
    Ok(ctx)
}

fn tables() -> Vec<String> {
    [
        "customer", "lineitem", "nation", "orders", "part", "partsupp", "region", "supplier",
    ]
    .map(String::from)
    .to_vec()
}

/// With and without the files' statistics, which the plans carry when
/// they're collected.
async fn check(query: &str) -> Result<()> {
    for collect in [true, false] {
        check_in(&session_with(collecting_statistics(collect)).await?, query).await?;
    }
    Ok(())
}

fn collecting_statistics(collect: bool) -> SessionConfig {
    let mut config = SessionConfig::new();
    config.options_mut().execution.collect_statistics = collect;
    config
}

async fn check_in(ctx: &SessionContext, query: &str) -> Result<()> {
    let sql = std::fs::read_to_string(format!("../../queries/{query}.sql"))?;
    check_sql(ctx, &sql).await
}

async fn check_sql(ctx: &SessionContext, sql: &str) -> Result<()> {
    let got = ctx.sql(sql).await?.collect().await?;

    let single = SessionContext::new();
    datafusion_distributed_lambda::register_tables(&single, &data(), &tables()).await?;
    let want = single.sql(sql).await?.collect().await?;

    assert_eq!(
        pretty_format_batches(&got)?.to_string(),
        pretty_format_batches(&want)?.to_string()
    );
    Ok(())
}

#[tokio::test]
async fn q1() -> Result<()> {
    check("q1").await
}

#[tokio::test]
async fn q6() -> Result<()> {
    check("q6").await
}

#[tokio::test]
async fn monthly_sales() -> Result<()> {
    check("monthly-sales").await
}

/// A sort's top rows from each leaf task, merged in the head.
#[tokio::test]
async fn top_lineitems() -> Result<()> {
    check("top-lineitems").await
}

/// An aggregate the reduction tree leaves alone, for its limit, so a
/// shuffle.
#[tokio::test]
async fn status_limit() -> Result<()> {
    check("status-limit").await
}

/// Without the reduction tree, an aggregate of one scan is shuffled, and
/// finished by a stage of its own.
#[tokio::test]
async fn aggregate_with_many_groups() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ctx = session().await?;
    shuffle_to(&ctx, dir.path()).await?;
    let sql = "SELECT l_orderkey, sum(l_quantity) AS quantity FROM lineitem
        GROUP BY l_orderkey ORDER BY quantity DESC, l_orderkey LIMIT 10";
    for (tree, queries_shuffled) in [(true, 0), (false, 1)] {
        ctx.sql(&format!("SET map_lambda.reduction_tree = {tree}"))
            .await?;
        check_sql(&ctx, sql).await?;
        // A query that wrote rows there leaves an empty directory.
        assert_eq!(dir.path().read_dir()?.count(), queries_shuffled);
    }
    Ok(())
}

/// Each query's stages run afresh, though they share stage numbers.
#[tokio::test]
async fn queries_in_one_session() -> Result<()> {
    let ctx = session().await?;
    for query in ["q6", "monthly-sales", "q6"] {
        check_in(&ctx, query).await?;
    }
    Ok(())
}

/// Sets up `ctx` to write every shuffle in `dir`, to a store slow to delete
/// from.
async fn shuffle_to(ctx: &SessionContext, dir: &Path) -> Result<()> {
    let location = Url::from_directory_path(dir).unwrap();
    let slow = ThrottleConfig {
        wait_delete_per_call: Duration::from_millis(100),
        ..ThrottleConfig::default()
    };
    let store = ThrottledStore::new(LocalFileSystem::new(), slow);
    ctx.register_object_store(&location, Arc::new(store));
    ctx.sql(&format!("SET map_lambda.shuffle_location = '{location}'"))
        .await?;
    ctx.sql("SET map_lambda.shuffle_inline_bytes = 0").await?;
    Ok(())
}

/// q4 joins with both sides shuffled. With somewhere to write their rows, it
/// runs, and leaves none of them behind when it returns, however slowly
/// they're deleted.
#[tokio::test]
async fn shuffled_join() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ctx = session().await?;
    shuffle_to(&ctx, dir.path()).await?;
    let sql = std::fs::read_to_string("../../queries/q4.sql")?;
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    let plan = display_plan_ascii(plan.as_ref(), false);
    assert!(plan.contains("NetworkShuffleExec"), "{plan}");
    check_sql(&ctx, &sql).await?;

    // The query's directory shows that rows were written.
    assert!(dir.path().read_dir()?.next().is_some());
    assert_eq!(files(dir.path())?, 0);
    Ok(())
}

/// A query that fails after its shuffles are written returns its own error,
/// and leaves no rows behind when it does.
#[tokio::test]
async fn a_failed_query_deletes_its_shuffles() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ctx = session_with(collecting_statistics(false)).await?;
    shuffle_to(&ctx, dir.path()).await?;
    // Only the join's own stage can add the two sides' columns.
    let failed = ctx
        .sql(
            "SELECT sum(CAST(concat(l_comment, o_comment) AS INT))
             FROM lineitem JOIN orders ON l_orderkey = o_orderkey",
        )
        .await?
        .collect()
        .await
        .unwrap_err()
        .to_string();
    assert!(failed.contains("Cannot cast string"), "{failed}");
    assert!(dir.path().read_dir()?.next().is_some());
    assert_eq!(files(dir.path())?, 0);
    Ok(())
}

fn files(dir: &Path) -> Result<usize> {
    let mut count = 0;
    for entry in dir.read_dir()? {
        let path = entry?.path();
        count += if path.is_dir() { files(&path)? } else { 1 };
    }
    Ok(count)
}

/// Without `map_lambda.shuffle_location`, q4's rows would go through the
/// client.
#[tokio::test]
async fn shuffled_join_with_nowhere_to_write_is_refused() -> Result<()> {
    let sql = std::fs::read_to_string("../../queries/q4.sql")?;
    let refused = session()
        .await?
        .sql(&sql)
        .await?
        .collect()
        .await
        .unwrap_err();
    assert!(refused.to_string().contains("a shuffle of rows"));
    Ok(())
}

/// Every task would write to the same object in the first, no task could
/// write to the second, and the client couldn't delete what's written to the
/// third.
#[tokio::test]
async fn unusable_shuffle_locations_are_refused() -> Result<()> {
    let sql = std::fs::read_to_string("../../queries/q4.sql")?;
    for location in [
        "file:///tmp/run#1/",
        "file:///tmp//run/",
        "s3://unregistered/",
    ] {
        let ctx = session().await?;
        ctx.sql(&format!("SET map_lambda.shuffle_location = '{location}'"))
            .await?;
        let refused = ctx.sql(&sql).await?.create_physical_plan().await;
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains(location), "{refused}");
    }
    Ok(())
}

/// Its partitions would be read as a direct shuffle's.
#[tokio::test]
async fn a_two_step_shuffle_is_refused() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ctx = session().await?;
    shuffle_to(&ctx, dir.path()).await?;
    ctx.sql("SET distributed.two_step_shuffle_fanout_threshold = 1")
        .await?;
    let sql = std::fs::read_to_string("../../queries/q4.sql")?;
    let refused = ctx.sql(&sql).await?.create_physical_plan().await;
    let refused = refused.unwrap_err().to_string();
    assert!(refused.contains("a two-step shuffle"), "{refused}");
    Ok(())
}

/// q17's aggregate of one scan is left to DFD, not made a reduction tree,
/// as it's under a partitioned join, whose inputs must stay co-partitioned.
/// Without the files' statistics, DFD partitions the join rather than
/// broadcasting it.
#[tokio::test]
async fn aggregate_under_a_join() -> Result<()> {
    let sql = std::fs::read_to_string("../../queries/q17.sql")?;
    let refused = session_with(collecting_statistics(false))
        .await?
        .sql(&sql)
        .await?
        .collect()
        .await
        .unwrap_err();
    assert!(
        matches!(refused, DataFusionError::NotImplemented(_)),
        "{refused}"
    );
    Ok(())
}

/// Every task of a join's stage is sent all of its build side, `part`,
/// whether the stage's tasks run one join or share a union of them. It goes by
/// the client, or, with somewhere to write it, by there, and is then deleted.
#[tokio::test]
async fn broadcast_joins() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let by_client = session().await?;
    let by_store = session().await?;
    shuffle_to(&by_store, dir.path()).await?;
    for (sql, queries) in [
        "SELECT sum(l_extendedprice) FROM lineitem JOIN part ON l_partkey = p_partkey
         WHERE p_size = 15",
        "SELECT count(*) FROM (
            SELECT l_orderkey FROM lineitem JOIN part ON l_partkey = p_partkey WHERE p_size = 15
            UNION ALL SELECT l_orderkey FROM lineitem JOIN part ON l_partkey = p_partkey WHERE p_size = 16
            UNION ALL SELECT l_orderkey FROM lineitem JOIN part ON l_partkey = p_partkey WHERE p_size = 17
        ) t",
    ]
    .into_iter()
    .zip(1..)
    {
        let plan = by_store.sql(sql).await?.create_physical_plan().await?;
        let plan = display_plan_ascii(plan.as_ref(), false);
        // A shuffle would write files too.
        let broadcasts =
            plan.contains("NetworkBroadcastExec") && !plan.contains("NetworkShuffleExec");
        assert!(broadcasts, "{plan}");
        check_sql(&by_client, sql).await?;
        check_sql(&by_store, sql).await?;
        // Each query that wrote rows leaves an empty directory.
        assert_eq!(dir.path().read_dir()?.count(), queries);
        assert_eq!(files(dir.path())?, 0);
    }
    Ok(())
}

/// What a broadcast may pass through the client is shared between the five
/// tasks that write it, and counts the copy for each of the five that read it.
/// Those that write `part` here have about 1.8 KB each: under a fifth of the
/// limit, but over a twenty-fifth.
#[tokio::test]
async fn a_broadcast_counts_every_copy() -> Result<()> {
    let dir = tempfile::tempdir()?;
    // Each partition adds to what they write.
    let ctx = session_with(SessionConfig::new().with_target_partitions(16)).await?;
    shuffle_to(&ctx, dir.path()).await?;
    ctx.sql("SET map_lambda.shuffle_inline_bytes = 20000")
        .await?;
    let sql = "SELECT sum(l_extendedprice) FROM lineitem JOIN part ON l_partkey = p_partkey
        WHERE p_size = 15";
    check_sql(&ctx, sql).await?;
    // A query that wrote rows there leaves an empty directory.
    assert_eq!(dir.path().read_dir()?.count(), 1);
    Ok(())
}

/// Each task runs its own share of a union's children, which it finds from
/// its place in the stage.
#[tokio::test]
async fn union_all() -> Result<()> {
    let ctx = session().await?;
    let sql = "SELECT count(*) FROM (
        SELECT l_orderkey FROM lineitem WHERE l_linenumber = 1
        UNION ALL SELECT l_orderkey FROM lineitem WHERE l_linenumber = 2
        UNION ALL SELECT l_orderkey FROM lineitem WHERE l_linenumber = 3
    ) t";
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    assert!(display_plan_ascii(plan.as_ref(), false).contains("DistributedUnionExec"));
    check_sql(&ctx, sql).await
}

/// A union whose children each read a stage of their own: a task reads all
/// of its child's stage, and nothing of the others'.
#[tokio::test]
async fn union_all_of_stages() -> Result<()> {
    let ctx = session().await?;
    let top = |n| {
        format!(
            "(SELECT l_orderkey, l_extendedprice FROM lineitem WHERE l_linenumber = {n}
              ORDER BY l_extendedprice DESC, l_orderkey LIMIT 3)"
        )
    };
    let sql = format!(
        "SELECT * FROM ({} UNION ALL {} UNION ALL {}) t ORDER BY l_extendedprice DESC, l_orderkey",
        top(1),
        top(2),
        top(3)
    );
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    let plan = display_plan_ascii(plan.as_ref(), false);
    assert!(plan.contains("DistributedUnionExec"), "{plan}");
    check_sql(&ctx, &sql).await
}

#[tokio::test]
async fn dispatchers_can_be_set_in_sql() -> Result<()> {
    let sql = std::fs::read_to_string("../../queries/q6.sql")?;
    let ctx = session().await?;
    ctx.sql("SET map_lambda.dispatchers = 3").await?;
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    assert!(display_plan_ascii(plan.as_ref(), false).contains("Stage 2 ── tasks=3"));
    Ok(())
}

#[tokio::test]
async fn explain_shows_the_stages() -> Result<()> {
    let sql = std::fs::read_to_string("../../queries/q6.sql")?;
    let ctx = session().await?;
    let batches = ctx.sql(&format!("EXPLAIN {sql}")).await?.collect().await?;
    let explained = pretty_format_batches(&batches)?.to_string();
    for boundary in ["input_tasks=2", "input_tasks=5"] {
        assert!(explained.contains(boundary), "{explained}");
    }
    Ok(())
}

#[tokio::test]
async fn the_leaf_tasks_must_be_set_to_scan() -> Result<()> {
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_in_process_planner()?
        .build();
    let ctx = SessionContext::from(state);
    datafusion_distributed_lambda::register_tables(&ctx, &data(), &tables()).await?;
    ctx.sql("select 1").await?.collect().await?;
    let refused = ctx
        .sql("select sum(l_quantity) from lineitem where l_quantity < 24")
        .await?
        .collect()
        .await
        .unwrap_err();
    assert!(
        refused
            .to_string()
            .contains("distributed.max_tasks_per_stage")
    );
    Ok(())
}

#[tokio::test]
async fn what_the_client_holds_runs_there() -> Result<()> {
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(SessionConfig::new().with_information_schema(true))
        .with_in_process_planner()?
        .build();
    let ctx = SessionContext::from(state);
    for sql in [
        "SHOW datafusion.execution.batch_size",
        "SHOW TABLES",
        "SELECT * FROM (VALUES (1), (2)) t(x)",
    ] {
        ctx.sql(sql).await?.collect().await?;
    }
    Ok(())
}

/// Each stage's tasks report their time and their operators' metrics, the
/// leaves under a combine through their dispatcher.
#[tokio::test]
async fn explain_analyze_shows_the_lambdas_metrics() -> Result<()> {
    let sql = std::fs::read_to_string("../../queries/q6.sql")?;
    let ctx = session().await?;
    let batches = ctx
        .sql(&format!("EXPLAIN ANALYZE {sql}"))
        .await?
        .collect()
        .await?;
    let explained = pretty_format_batches(&batches)?.to_string();
    for stage in ["Stage 1 ── tasks=5", "Stage 2 ── tasks=2"] {
        let header = explained.lines().find(|line| line.contains(stage)).unwrap();
        assert!(header.contains("lambda_time={0:"), "{header}");
    }
    assert!(explained.contains("bytes_scanned="));
    assert!(explained.contains("mode=PartialReduce"));
    Ok(())
}

/// Each task says how much it wrote to a shuffle, and how much it read: here,
/// as nothing is broadcast, all that was written, once.
#[tokio::test]
async fn shuffled_bytes_are_measured() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let ctx = session_with(collecting_statistics(false)).await?;
    shuffle_to(&ctx, dir.path()).await?;
    let sql = "SELECT count(*) FROM orders JOIN lineitem ON o_orderkey = l_orderkey";
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    let format = DistributedMetricsFormat::Aggregated;
    let plan = rewrite_distributed_plan_with_metrics(plan, format).await?;
    let (mut written, mut read) = (0, 0);
    plan.apply(|node| {
        if let Some(boundary) = node.as_network_boundary()
            && let Stage::Local(stage) = boundary.input_stage()
        {
            let total = |name| {
                stage
                    .metrics_set
                    .sum_by_name(name)
                    .map_or(0, |v| v.as_usize())
            };
            written += total("shuffle_bytes_written");
            read += total("shuffle_bytes_read");
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    assert!(written > 0);
    assert_eq!(read, written);
    Ok(())
}

/// A session collecting its stage calls gets one per call: for q6, one
/// combine of the leaf stage's tasks.
#[tokio::test]
async fn stage_calls_are_recorded() -> Result<()> {
    let calls = Arc::new(StageCalls::default());
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(SessionConfig::new().with_extension(Arc::clone(&calls)))
        .with_in_process_planner()?
        .with_distributed_max_tasks_per_stage(5)?
        .with_map_lambda_dispatchers(2)?
        .build();
    let ctx = SessionContext::from(state);
    datafusion_distributed_lambda::register_tables(&ctx, &data(), &tables()).await?;
    let sql = std::fs::read_to_string("../../queries/q6.sql")?;
    ctx.sql(&sql).await?.collect().await?;
    let calls = calls.take();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!((calls[0].leaf_stage, calls[0].tasks), (Some(1), 5));
    assert!(calls[0].start <= calls[0].end);
    Ok(())
}
