//! dfbench's `run` and `compare`, with each query's stages run on map-lambda.

mod capture;
mod credentials;
mod lambdas;

use async_trait::async_trait;
use credentials::CachedCredentials;
use datafusion::error::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_cli::object_storage::{AwsOptions, get_s3_object_store_builder};
use datafusion_distributed_benchmarks::backend::BenchmarkBackend;
use datafusion_distributed_benchmarks::{compare, run};
use datafusion_distributed_lambda::testing::InProcessExt;
use datafusion_distributed_lambda::{MapLambdaExt, StageCalls};
use map_lambda_client::LOCAL_ENDPOINT_URL;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;
use structopt::StructOpt;
use url::Url;

#[derive(Debug, StructOpt)]
enum Options {
    Run(Box<RunOpt>),
    /// Compare two saved benchmark states.
    Compare {
        /// Two `dataset[@branch]` states; omitted branches default to the current branch.
        #[structopt(name = "STATES")]
        states: Vec<String>,

        #[structopt(long)]
        dataset: Option<String>,
    },
}

#[derive(Debug, StructOpt)]
struct RunOpt {
    #[structopt(flatten)]
    run: run::RunOpt,

    #[structopt(flatten)]
    backend: MapLambdaBackend,
}

#[derive(Debug, Clone, StructOpt)]
struct MapLambdaBackend {
    /// The combine stage's tasks.
    #[structopt(long, default_value = "2")]
    dispatchers: usize,

    /// Against a `cargo lambda watch` here, rather than the project deployed
    /// on AWS.
    #[structopt(long)]
    local: bool,

    /// Run the tasks here, invoking no Lambda.
    #[structopt(long, conflicts_with = "local")]
    in_process: bool,

    /// Read the tables from here, such as an `s3://` URL, rather than from
    /// `--dataset`, which then only names the run.
    #[structopt(long)]
    data: Option<Url>,

    /// Where shuffles are written, such as `s3://<bucket>/dfl-shuffle/`.
    /// Without it, a query that shuffles rows is refused.
    #[structopt(long)]
    shuffle_location: Option<String>,

    /// The tables to register, each a directory of Parquet files.
    #[structopt(
        long,
        use_delimiter = true,
        default_value = "customer,lineitem,nation,orders,part,partsupp,region,supplier"
    )]
    tables: Vec<String>,

    /// The deployment's memory, for the cost estimate.
    #[structopt(long, default_value = "3538")]
    memory_mb: u64,

    #[structopt(skip)]
    plans: lambdas::Plans,

    #[structopt(skip)]
    calls: Arc<StageCalls>,
}

#[async_trait]
impl BenchmarkBackend for MapLambdaBackend {
    async fn register_tables(&mut self, ctx: &SessionContext, path: &Path) -> Result<()> {
        let data = match &self.data {
            Some(data) => data.clone(),
            None => Url::from_directory_path(path).expect("an absolute path"),
        };
        if data.scheme() == "s3" {
            // The AWS SDK's credential chain, with profiles and SSO, as `dfl`
            // has; the runtime's S3 stores read only the environment, as in
            // a Lambda.
            let mut s3 = get_s3_object_store_builder(&data, &AwsOptions::default(), false).await?;
            if let Some(credentials) = CachedCredentials::from_env().await {
                s3 = s3.with_credentials(Arc::new(credentials));
            }
            ctx.register_object_store(&data, Arc::new(s3.build()?));
        }
        datafusion_distributed_lambda::register_tables(ctx, &data, &self.tables).await
    }

    fn configure_session(&self, builder: SessionStateBuilder) -> SessionStateBuilder {
        let runtime_env = datafusion_distributed_lambda::runtime_env().expect("a runtime");
        let builder = builder.with_runtime_env(runtime_env);
        let builder = match self.in_process {
            true => builder
                .with_in_process_planner()
                .expect("the worker's session"),
            false => builder.with_map_lambda_planner(),
        };
        let builder = builder
            .with_map_lambda_dispatchers(self.dispatchers)
            .expect("an option");
        let builder = match &self.shuffle_location {
            Some(location) => builder
                .with_map_lambda_shuffle_location(location)
                .expect("an option"),
            None => builder,
        };
        let builder = match self.local {
            true => builder
                .with_map_lambda_endpoint_url(LOCAL_ENDPOINT_URL)
                .expect("an option"),
            false => builder,
        };
        lambdas::record(builder, &self.plans, &self.calls)
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    match Options::from_args() {
        Options::Run(opt) => {
            let dataset = dataset_arg().expect("--dataset is required");
            if let Some(data) = &opt.backend.data {
                mark(&dataset, data)?;
            }
            let memory_mb = opt.backend.memory_mb;
            let (plans, calls) = (opt.backend.plans.clone(), opt.backend.calls.clone());
            let since = SystemTime::now();
            opt.run.run(opt.backend).await?;
            lambdas::write(&dataset, since, &plans, &calls, memory_mb).await
        }
        Options::Compare { states, dataset } => {
            compare::run(compare::parse_comparison_args(states, dataset)?)
        }
    }
}

/// dfbench's `--dataset`, which its `RunOpt` keeps to itself.
fn dataset_arg() -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    args.iter()
        .enumerate()
        .find_map(|(i, arg)| match arg.as_str() {
            "--dataset" => args.get(i + 1).cloned(),
            _ => arg.strip_prefix("--dataset=").map(String::from),
        })
}

/// Makes `dataset` a directory dfbench takes as a dataset, as it refuses one
/// that's missing or empty, for a run whose tables are at `data`.
fn mark(dataset: &str, data: &Url) -> Result<()> {
    fs::create_dir_all(dataset)?;
    if fs::read_dir(dataset)?.next().is_none() {
        fs::write(
            Path::new(dataset).join("README"),
            format!("dfbench results for the tables at {data}\n"),
        )?;
    }
    Ok(())
}
