//! TPC-H queries run in-process through the same plans and encodings as on
//! Lambda, against the same query single-node.
//!
//! Reads the data DFD's own TPC-H tests generate, or `TPCH_DATA`.

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_distributed::{DistributedExt, display_plan_ascii};
use datafusion_distributed_lambda::testing::InProcessExt;
use datafusion_distributed_lambda::{MapLambdaExt, StageCalls};
use std::sync::Arc;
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

/// DataFusion runs a distinct count per group as two aggregates, of which
/// only the lower is made a reduction tree. The upper one has a partition per
/// `target_partitions`, and without an `ORDER BY` nothing in the query merges
/// them, yet the client must return the rows of all of them.
#[tokio::test]
async fn distinct_count_per_group() -> Result<()> {
    let sql = "SELECT l_shipmode, count(DISTINCT l_suppkey) FROM lineitem GROUP BY l_shipmode";
    let ctx = session_with(SessionConfig::new().with_target_partitions(8)).await?;
    let single = SessionContext::new();
    datafusion_distributed_lambda::register_tables(&single, &data(), &tables()).await?;
    let mut rows = Vec::new();
    for ctx in [&ctx, &single] {
        let table = pretty_format_batches(&ctx.sql(sql).await?.collect().await?)?.to_string();
        let mut lines: Vec<_> = table.lines().map(String::from).collect();
        lines.sort();
        rows.push(lines);
    }
    assert_eq!(rows[0], rows[1]);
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

/// q4 joins with both sides shuffled, sending their rows through the
/// client.
#[tokio::test]
async fn shuffled_join_is_refused() -> Result<()> {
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
/// whether the stage's tasks run one join or share a union of them.
#[tokio::test]
async fn broadcast_joins() -> Result<()> {
    let ctx = session().await?;
    for sql in [
        "SELECT p_brand, sum(l_extendedprice) FROM lineitem JOIN part ON l_partkey = p_partkey
         WHERE p_size = 15 GROUP BY p_brand ORDER BY p_brand",
        "SELECT count(*) FROM (
            SELECT l_orderkey FROM lineitem JOIN part ON l_partkey = p_partkey WHERE p_size = 15
            UNION ALL SELECT l_orderkey FROM lineitem JOIN part ON l_partkey = p_partkey WHERE p_size = 16
            UNION ALL SELECT l_orderkey FROM lineitem JOIN part ON l_partkey = p_partkey WHERE p_size = 17
        ) t",
    ] {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        let plan = display_plan_ascii(plan.as_ref(), false);
        assert!(plan.contains("NetworkBroadcastExec"), "{plan}");
        check_sql(&ctx, sql).await?;
    }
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
