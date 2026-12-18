//! zarr-datafusion's tables, planned by DFD and run in-process in
//! [`ZarrWorkerSession`], as this deployment's Lambdas would, against the
//! same query single-node.

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_distributed::{DistributedExt, display_plan_ascii};
use datafusion_distributed_lambda::MapLambdaExt;
use datafusion_distributed_lambda::testing::InProcessExt;
use datafusion_distributed_lambda_zarr::ZarrWorkerSession;
use std::sync::Arc;
use zarr_datafusion::datasource::factory::ZarrTableFactory;
use zarr_datafusion::distributed::configure_distributed_builder;
use zarr_datafusion::optimizer::CardinalityRule;
use zarr_datafusion::udfs::register_metric_udfs;

// Copied from zarr-datafusion's `data/`.
const SYNTHETIC_V3: &str = "tests/data/synthetic_v3.zarr";
const SYNTHETIC_ICECHUNK: &str = "tests/data/synthetic.icechunk";

fn with_zarr(builder: SessionStateBuilder) -> SessionStateBuilder {
    configure_distributed_builder(builder.with_default_features())
        .with_table_factory("ZARR".to_string(), Arc::new(ZarrTableFactory))
}

async fn register(ctx: &SessionContext, store: &str) -> Result<()> {
    register_metric_udfs(ctx);
    let path = std::fs::canonicalize(store)?;
    let sql = format!(
        "CREATE EXTERNAL TABLE data STORED AS ZARR LOCATION '{}'",
        path.display()
    );
    ctx.sql(&sql).await?;
    Ok(())
}

async fn distributed(store: &str, rule: bool) -> Result<SessionContext> {
    let mut builder = with_zarr(SessionStateBuilder::new());
    if rule {
        builder = builder.with_physical_optimizer_rule(Arc::new(CardinalityRule::new()));
    }
    let state = builder
        .with_in_process_planner_for::<ZarrWorkerSession>()?
        .with_distributed_max_tasks_per_stage(3)?
        .with_map_lambda_dispatchers(2)?
        .build();
    let ctx = SessionContext::from(state);
    register(&ctx, store).await?;
    Ok(ctx)
}

async fn check_with(store: &str, sql: &str, rule: bool) -> Result<()> {
    let ctx = distributed(store, rule).await?;
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    println!("{sql}\n{}", display_plan_ascii(plan.as_ref(), false));
    let got = ctx.sql(sql).await?.collect().await?;

    let single = SessionContext::from(with_zarr(SessionStateBuilder::new()).build());
    register(&single, store).await?;
    let want = single.sql(sql).await?.collect().await?;

    let (got, want) = (pretty_format_batches(&got)?, pretty_format_batches(&want)?);
    println!("{got}");
    assert_eq!(got.to_string(), want.to_string());
    Ok(())
}

async fn check(sql: &str) -> Result<()> {
    check_with(SYNTHETIC_V3, sql, false).await
}

#[tokio::test]
async fn global_aggregate() -> Result<()> {
    check("SELECT round(avg(temperature), 6) AS t, count(*) AS n FROM data").await
}

#[tokio::test]
async fn filtered_count() -> Result<()> {
    check("SELECT count(*) AS n FROM data WHERE temperature > 30").await
}

#[tokio::test]
async fn group_by_coordinate() -> Result<()> {
    check("SELECT time, round(avg(temperature), 6) AS t FROM data GROUP BY time ORDER BY time")
        .await
}

#[tokio::test]
async fn group_by_data_variable() -> Result<()> {
    check("SELECT humidity, count(*) AS n FROM data GROUP BY humidity ORDER BY humidity").await
}

#[tokio::test]
async fn top_rows() -> Result<()> {
    check("SELECT lat, lon, time, temperature FROM data ORDER BY temperature DESC, lat, lon, time LIMIT 5")
        .await
}

#[tokio::test]
async fn icechunk_group_by_coordinate() -> Result<()> {
    check_with(
        SYNTHETIC_ICECHUNK,
        "SELECT time, avg(temperature) AS t, count(*) AS n FROM data GROUP BY time ORDER BY time",
        false,
    )
    .await
}

#[tokio::test]
async fn metric_udaf() -> Result<()> {
    check("SELECT round(rmse(temperature, humidity), 6) AS e FROM data").await
}

/// zarr-datafusion's aggregate pushdown replaces the partial aggregate and
/// its scan with a `ZarrAggregateExec`, a whole aggregate. Over the whole
/// table it's one partition, which DFD leaves in the head, so it's refused.
#[tokio::test]
async fn cardinality_rule_global_aggregate_is_refused() -> Result<()> {
    let refused = check_with(
        SYNTHETIC_V3,
        "SELECT round(avg(temperature), 6) AS t, count(*) AS n FROM data",
        true,
    )
    .await
    .unwrap_err();
    assert!(refused.to_string().contains("a plan whose head scans"));
    Ok(())
}

/// Grouped, it lands in the leaf stage, which zarr-datafusion's codec can't
/// encode. Were it encoded, each task's groups would be final, so correct
/// only while no group spans two tasks.
#[tokio::test]
async fn cardinality_rule_group_by_cant_be_encoded() -> Result<()> {
    let failed = check_with(
        SYNTHETIC_V3,
        "SELECT time, round(avg(temperature), 6) AS t FROM data GROUP BY time ORDER BY time",
        true,
    )
    .await
    .unwrap_err();
    assert!(failed.to_string().contains("not a ZarrExec"));
    Ok(())
}
