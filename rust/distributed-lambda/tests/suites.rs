//! DFD's TPC-H and TPC-DS queries, each either refused while it's planned
//! or run in-process and returning what it does single-node.
//!
//! The data is generated on first run, under cargo's target directory.

use datafusion::arrow::array::RecordBatch;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::SessionContext;
use datafusion_datasets::parquet_layout::ParquetLayout;
use datafusion_datasets::{register_tables, tpcds, tpch};
use datafusion_distributed::test_utils::property_based::{compare_ordering, compare_result_set};
use datafusion_distributed::{DistributedExec, DistributedExt};
use datafusion_distributed_lambda::MapLambdaExt;
use datafusion_distributed_lambda::testing::InProcessExt;
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::Arc;

#[tokio::test]
async fn tpch() -> Result<()> {
    let spec = tpch::TpchSpec {
        location: env!("CARGO_TARGET_TMPDIR").to_string(),
        scale_factor: 0.1,
        layout: ParquetLayout {
            max_file_size: 4_000_000,
            ..ParquetLayout::default()
        },
    };
    tpch::generate_data(&spec).await.unwrap();
    let queries = tpch::get_queries()
        .into_iter()
        .map(|id| Ok((tpch::get_query(&id)?, id)))
        .collect::<Result<Vec<_>>>()?;
    run_suite(&PathBuf::from(spec.dataset()), queries).await
}

/// Ignored, as its data takes minutes to generate. Scale factor 1, as at
/// less some queries return nothing.
#[tokio::test]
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
    run_suite(&PathBuf::from(spec.dataset()), queries).await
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

/// Fails if any query that wasn't refused returned something other than
/// it does single-node, or an error.
async fn run_suite(data: &Path, queries: Vec<(String, String)>) -> Result<()> {
    let mut outcomes = vec![];
    for (sql, id) in queries {
        let data = data.to_path_buf();
        // A panic is a wrong outcome for one query, not the end of the suite.
        let outcome = tokio::spawn(async move { outcome(&data, &sql).await })
            .await
            .unwrap_or_else(|panic| Outcome::Wrong(format!("panicked: {panic}")));
        println!("{id}: {outcome}");
        outcomes.push((id, outcome));
    }
    let count = |f: fn(&Outcome) -> bool| outcomes.iter().filter(|(_, o)| f(o)).count();
    println!(
        "{} matched, {} local, {} refused, {} wrong",
        count(|o| matches!(o, Outcome::Matched)),
        count(|o| matches!(o, Outcome::Local)),
        count(|o| matches!(o, Outcome::Refused(_))),
        count(|o| matches!(o, Outcome::Wrong(_))),
    );
    let wrong: Vec<_> = outcomes
        .iter()
        .filter(|(_, o)| matches!(o, Outcome::Wrong(_)))
        .map(|(id, _)| id.as_str())
        .collect();
    assert!(wrong.is_empty(), "wrong: {}", wrong.join(", "));
    Ok(())
}

async fn outcome(data: &Path, sql: &str) -> Outcome {
    match try_outcome(data, sql).await {
        Ok(outcome) => outcome,
        Err(e) => Outcome::Wrong(e.to_string()),
    }
}

async fn try_outcome(data: &Path, sql: &str) -> Result<Outcome> {
    let ctx = session(data).await?;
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
/// differs from DFD's.
async fn session(data: &Path) -> Result<SessionContext> {
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_in_process_planner()?
        .with_distributed_max_tasks_per_stage(5)?
        .with_map_lambda_dispatchers(2)?
        .build();
    let ctx = SessionContext::from(state);
    register_tables(&ctx, data).await?;
    Ok(ctx)
}
