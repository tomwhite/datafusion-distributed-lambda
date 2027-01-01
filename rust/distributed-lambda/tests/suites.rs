//! DFD's TPC-H and TPC-DS queries, each run in-process and returning what
//! it does single-node.
//!
//! The data is generated on first run, under cargo's target directory.

use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_datasets::parquet_layout::ParquetLayout;
use datafusion_datasets::{register_tables, tpcds, tpch};
use datafusion_distributed::test_utils::property_based::{compare_ordering, compare_result_set};
use datafusion_distributed::{DistributedExec, DistributedExt};
use datafusion_distributed_lambda::MapLambdaExt;
use datafusion_distributed_lambda::testing::InProcessExt;
use futures::{StreamExt, stream};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::OnceCell;
use url::Url;

/// Joined as the planner chooses, so small tables are broadcast.
#[tokio::test(flavor = "multi_thread")]
async fn tpch() -> Result<()> {
    run_tpch(Joins::Planned).await
}

/// With no table small enough to broadcast, as at a large scale factor, so
/// that every join but those that must broadcast shuffles both its sides.
#[tokio::test(flavor = "multi_thread")]
async fn tpch_shuffled() -> Result<()> {
    run_tpch(Joins::Shuffled).await
}

async fn run_tpch(joins: Joins) -> Result<()> {
    static GENERATED: OnceCell<()> = OnceCell::const_new();
    let spec = tpch::TpchSpec {
        location: env!("CARGO_TARGET_TMPDIR").to_string(),
        scale_factor: 0.1,
        layout: ParquetLayout {
            max_file_size: 4_000_000,
            ..ParquetLayout::default()
        },
    };
    GENERATED
        .get_or_init(|| async { tpch::generate_data(&spec).await.unwrap() })
        .await;
    let queries = tpch::get_queries()
        .into_iter()
        .map(|id| Ok((tpch::get_query(&id)?, id)))
        .collect::<Result<Vec<_>>>()?;
    run_suite(&PathBuf::from(spec.dataset()), queries, joins).await
}

/// Ignored, as its data takes minutes to generate. Scale factor 1, as at
/// less some queries return nothing.
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn tpcds() -> Result<()> {
    let spec = tpcds::TpcdsSpec {
        location: env!("CARGO_TARGET_TMPDIR").to_string(),
        scale_factor: 1.0,
        layout: ParquetLayout {
            max_file_size: 32_000_000,
            ..ParquetLayout::default()
        },
    };
    tpcds::generate_data(&spec).await.unwrap();
    let queries = tpcds::get_queries()
        .into_iter()
        .map(|id| Ok((tpcds::get_query(&id)?, id)))
        .collect::<Result<Vec<_>>>()?;
    run_suite(&PathBuf::from(spec.dataset()), queries, Joins::Planned).await
}

const QUERIES_AT_ONCE: usize = 4;

#[derive(Clone, Copy)]
enum Joins {
    Planned,
    Shuffled,
}

enum Outcome {
    Refused(String),
    /// Planned without stages, so it ran in the client alone.
    Local,
    Matched,
    Wrong(String),
}

impl fmt::Display for Outcome {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Outcome::Refused(why) => write!(f, "refused: {why}"),
            Outcome::Local => write!(f, "local"),
            Outcome::Matched => write!(f, "matched"),
            Outcome::Wrong(why) => write!(f, "WRONG: {why}"),
        }
    }
}

/// Fails if any query was refused, or returned an error, or something other
/// than it does single-node.
async fn run_suite(data: &Path, queries: Vec<(String, String)>, joins: Joins) -> Result<()> {
    let shuffles = tempfile::tempdir()?;
    let outcomes: Vec<_> = stream::iter(queries)
        .map(|(sql, id)| {
            let (data, shuffles) = (data.to_path_buf(), shuffles.path().to_path_buf());
            async move {
                // A panic is a wrong outcome for one query, not the end of the suite.
                let outcome =
                    tokio::spawn(async move { outcome(&data, &shuffles, joins, &sql).await })
                        .await
                        .unwrap_or_else(|panic| Outcome::Wrong(format!("panicked: {panic}")));
                println!("{id}: {outcome}");
                (id, outcome)
            }
        })
        .buffered(QUERIES_AT_ONCE)
        .collect()
        .await;
    let ids = |f: fn(&Outcome) -> bool| -> Vec<String> {
        let outcomes = outcomes.iter().filter(|(_, o)| f(o));
        outcomes.map(|(id, _)| id.clone()).collect()
    };
    let refused = ids(|o| matches!(o, Outcome::Refused(_)));
    let wrong = ids(|o| matches!(o, Outcome::Wrong(_)));
    println!(
        "{} matched, {} local, {} refused, {} wrong",
        ids(|o| matches!(o, Outcome::Matched)).len(),
        ids(|o| matches!(o, Outcome::Local)).len(),
        refused.len(),
        wrong.len(),
    );
    assert!(wrong.is_empty(), "wrong: {}", wrong.join(", "));
    assert!(refused.is_empty(), "refused: {}", refused.join(", "));
    Ok(())
}

async fn outcome(data: &Path, shuffles: &Path, joins: Joins, sql: &str) -> Outcome {
    match try_outcome(data, shuffles, joins, sql).await {
        Ok(outcome) => outcome,
        Err(e) => Outcome::Wrong(e.to_string()),
    }
}

async fn try_outcome(data: &Path, shuffles: &Path, joins: Joins, sql: &str) -> Result<Outcome> {
    let ctx = session(data, shuffles, joins).await?;
    let single = SessionContext::new();
    register_tables(&single, data).await?;

    // TPC-H's Q15 creates a view, queries it, and drops it, which a session
    // of its own needn't.
    let statements: Vec<&str> = sql
        .split(';')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    let query = match statements.as_slice() {
        [query] => *query,
        [view, query, _] => {
            ctx.sql(view).await?.collect().await?;
            single.sql(view).await?.collect().await?;
            *query
        }
        _ => panic!("{} statements", statements.len()),
    };

    let plan = match ctx.sql(query).await?.create_physical_plan().await {
        Err(DataFusionError::NotImplemented(why)) => return Ok(Outcome::Refused(why)),
        plan => plan?,
    };
    let single_plan = single.sql(query).await?.create_physical_plan().await?;
    let got = run(&ctx, &plan).await;
    let want = run(&single, &single_plan).await;
    let distributed = plan.is::<DistributedExec>();
    if let Err(e) = got.as_ref() {
        return Ok(Outcome::Wrong(format!("failed: {e}")));
    }
    compare_result_set(&got, &want)?;
    compare_ordering(plan, single_plan, &got)?;
    Ok(if distributed {
        Outcome::Matched
    } else {
        Outcome::Local
    })
}

async fn run(ctx: &SessionContext, plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<RecordBatch>> {
    collect(Arc::clone(plan), ctx.task_ctx()).await
}

/// As `tpch.rs` sets up its sessions: uneven, so a dispatcher's group
/// differs from DFD's. Shuffles are written to `shuffles`, however small.
async fn session(data: &Path, shuffles: &Path, joins: Joins) -> Result<SessionContext> {
    let mut config = SessionConfig::new();
    if let Joins::Shuffled = joins {
        let optimizer = &mut config.options_mut().optimizer;
        optimizer.hash_join_single_partition_threshold = 0;
        optimizer.hash_join_single_partition_threshold_rows = 0;
    }
    let shuffles = Url::from_directory_path(shuffles).unwrap();
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_config(config)
        .with_in_process_planner()?
        .with_distributed_max_tasks_per_stage(5)?
        .with_map_lambda_dispatchers(2)?
        .with_map_lambda_shuffle_location(shuffles.as_str())?
        .with_map_lambda_shuffle_inline_bytes(0)?
        .build();
    let ctx = SessionContext::from(state);
    register_tables(&ctx, data).await?;
    Ok(ctx)
}
