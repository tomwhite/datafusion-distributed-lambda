use clap::Parser;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::collect;
use datafusion::prelude::SessionContext;
use datafusion_distributed::{DistributedExt, display_plan_ascii, display_plan_graphviz};
use datafusion_distributed_lambda::MapLambdaExt;
use datafusion_distributed_lambda::testing::InProcessExt;
use datafusion_distributed_lambda_worker::{self as worker, DefaultWorkerSession};
use map_lambda_client::LOCAL_ENDPOINT_URL;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use url::Url;

/// Run a SQL query over Parquet with DFD, its stages as map-lambda calls.
#[derive(Parser)]
struct Args {
    /// The query.
    sql: PathBuf,
    /// A local directory, or an `s3://` URL, holding a directory of Parquet
    /// files for each table.
    #[arg(long)]
    data: String,
    /// The tables the query reads, each a directory under `--data`.
    #[arg(long, value_delimiter = ',', required = true)]
    tables: Vec<String>,
    /// Each stage's tasks, at most: how many workers.
    #[arg(long, default_value_t = 8)]
    tasks: usize,
    /// The combine stage's tasks: how many dispatchers, at least two.
    #[arg(long, default_value_t = 2)]
    dispatchers: usize,
    /// Against a `cargo lambda watch` here, rather than the project deployed
    /// on AWS.
    #[arg(long)]
    local: bool,
    /// Run the tasks here, invoking nothing.
    #[arg(long)]
    in_process: bool,
    /// Print the plan, then stop.
    #[arg(long)]
    explain: bool,
    /// Write the plan as Graphviz DOT to this file, then stop.
    #[arg(long)]
    graphviz: Option<PathBuf>,
    /// Also run the query single-node, and check the results agree.
    #[arg(long)]
    check: bool,
}

fn data_url(data: &str) -> Result<Url> {
    if let Ok(url) = Url::parse(data)
        && url.scheme() == "s3"
    {
        return Ok(url);
    }
    Url::from_directory_path(std::fs::canonicalize(data)?)
        .map_err(|()| DataFusionError::Execution(format!("not a directory: {data}")))
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let sql = std::fs::read_to_string(&args.sql)?;
    let data = data_url(&args.data)?;

    let builder = SessionStateBuilder::new()
        .with_default_features()
        .with_runtime_env(datafusion_distributed_lambda::runtime_env()?);
    let builder = match args.in_process {
        true => builder.with_in_process_planner()?,
        false => builder.with_map_lambda_planner(),
    };
    let mut builder = builder
        .with_distributed_max_tasks_per_stage(args.tasks)?
        .with_map_lambda_dispatchers(args.dispatchers)?;
    if args.local {
        builder = builder.with_map_lambda_endpoint_url(LOCAL_ENDPOINT_URL)?;
    }
    let state = builder.build();
    let ctx = SessionContext::from(state);
    let start = Instant::now();
    datafusion_distributed_lambda::register_tables(&ctx, &data, &args.tables).await?;
    let registered = start.elapsed();
    let start = Instant::now();
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    let planned = start.elapsed();
    if args.explain {
        println!("{}", display_plan_ascii(plan.as_ref(), false));
    }
    if let Some(path) = &args.graphviz {
        std::fs::write(path, display_plan_graphviz(Arc::clone(&plan))?)?;
    }
    if args.explain || args.graphviz.is_some() {
        return Ok(());
    }

    let start = Instant::now();
    let result = collect(plan, ctx.task_ctx()).await?;
    let ran = start.elapsed();
    println!("{}", pretty_format_batches(&result)?);
    println!(
        "registered: {:.2}s, planned: {:.2}s, ran: {:.2}s",
        registered.as_secs_f64(),
        planned.as_secs_f64(),
        ran.as_secs_f64()
    );

    if args.check {
        let single = worker::context::<DefaultWorkerSession>()?;
        datafusion_distributed_lambda::register_tables(&single, &data, &args.tables).await?;
        let start = Instant::now();
        let expected = single.sql(&sql).await?.collect().await?;
        println!("single-node: {:.2}s", start.elapsed().as_secs_f64());
        let (got, want) = (
            pretty_format_batches(&result)?,
            pretty_format_batches(&expected)?,
        );
        if got.to_string() != want.to_string() {
            eprintln!("single-node differs:\n{want}");
            std::process::exit(1);
        }
        println!("matches single-node");
    }
    Ok(())
}
