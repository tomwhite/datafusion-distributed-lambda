//! A SQL query over a Zarr store, planned by DFD with zarr-datafusion and run
//! on this deployment's Lambdas, checked against the same query single-node.

use clap::Parser;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_distributed::{DistributedExt, display_plan_ascii};
use datafusion_distributed_lambda::MapLambdaExt;
use map_lambda_client::LOCAL_ENDPOINT_URL;
use std::sync::Arc;
use std::time::Instant;
use zarr_datafusion::datasource::factory::ZarrTableFactory;
use zarr_datafusion::distributed::configure_distributed_builder;
use zarr_datafusion::udfs::register_metric_udfs;

#[derive(Parser)]
struct Args {
    /// The query, over a table called `data`.
    sql: String,
    /// The Zarr store: a local path, or an `s3://` URL.
    #[arg(long)]
    zarr: String,
    /// The leaf stage's tasks.
    #[arg(long, default_value_t = 4)]
    tasks: usize,
    /// The combine stage's tasks: how many dispatchers, at least two.
    #[arg(long, default_value_t = 2)]
    dispatchers: usize,
    /// Against a `cargo lambda watch` here, rather than the deployment on AWS.
    #[arg(long)]
    local: bool,
}

/// zarr-datafusion's extensions: those planning needs as well as those its
/// plans execute.
fn with_zarr(builder: SessionStateBuilder) -> SessionStateBuilder {
    configure_distributed_builder(builder.with_default_features())
        .with_table_factory("ZARR".to_string(), Arc::new(ZarrTableFactory))
}

async fn register(ctx: &SessionContext, zarr: &str) -> Result<()> {
    register_metric_udfs(ctx);
    let sql = format!("CREATE EXTERNAL TABLE data STORED AS ZARR LOCATION '{zarr}'");
    ctx.sql(&sql).await?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let mut builder = with_zarr(SessionStateBuilder::new())
        .with_map_lambda_planner()
        .with_map_lambda_project("datafusion-distributed-lambda-zarr")?
        .with_distributed_max_tasks_per_stage(args.tasks)?
        .with_map_lambda_dispatchers(args.dispatchers)?;
    if args.local {
        builder = builder.with_map_lambda_endpoint_url(LOCAL_ENDPOINT_URL)?;
    }
    let ctx = SessionContext::from(builder.build());
    register(&ctx, &args.zarr).await?;

    let plan = ctx.sql(&args.sql).await?.create_physical_plan().await?;
    println!("{}", display_plan_ascii(plan.as_ref(), false));
    let start = Instant::now();
    let got = ctx.sql(&args.sql).await?.collect().await?;
    let ran = start.elapsed();
    let got = pretty_format_batches(&got)?.to_string();
    println!("{got}\nran: {:.2}s", ran.as_secs_f64());

    let single = SessionContext::from(with_zarr(SessionStateBuilder::new()).build());
    register(&single, &args.zarr).await?;
    let want = single.sql(&args.sql).await?.collect().await?;
    let want = pretty_format_batches(&want)?.to_string();
    if got != want {
        eprintln!("single-node differs:\n{want}");
        std::process::exit(1);
    }
    println!("matches single-node");
    Ok(())
}
