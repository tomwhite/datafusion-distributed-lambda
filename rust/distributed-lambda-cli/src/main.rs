//! datafusion-cli, with each query planned by DFD and its stages run on
//! map-lambda. Modelled on DFD's `dfd query`, itself mostly datafusion-cli's
//! `main.rs`.

use clap::Parser;
use datafusion::config::ConfigOptions;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::SessionConfig;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::ExplainFormat;
use datafusion::prelude::SessionContext;
use datafusion_cli::catalog::DynamicObjectStoreCatalog;
use datafusion_cli::object_storage::instrumented::InstrumentedObjectStoreRegistry;
use datafusion_cli::{
    DATAFUSION_CLI_VERSION, exec,
    print_format::PrintFormat,
    print_options::{MaxRows, PrintOptions},
};
use datafusion_distributed_lambda::MapLambdaExt;
use datafusion_distributed_lambda::testing::InProcessExt;
use map_lambda_client::LOCAL_ENDPOINT_URL;
use std::env;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;

/// Run SQL in an interactive shell, or from commands and files, as
/// datafusion-cli does, but with each query's stages run on AWS Lambda.
#[derive(Debug, Parser)]
#[clap(version, about)]
struct Args {
    /// Execute the given command string(s), then exit.
    #[clap(short = 'c', long, num_args = 0.., value_parser(parse_command))]
    command: Vec<String>,

    /// Execute commands from file(s), then exit.
    #[clap(short, long, num_args = 0.., value_parser(parse_valid_file))]
    file: Vec<String>,

    /// Run the provided files on startup instead of ~/.datafusionrc.
    #[clap(short = 'r', long, num_args = 0.., value_parser(parse_valid_file), conflicts_with = "file")]
    rc: Option<Vec<String>>,

    #[clap(long, value_enum, default_value_t = PrintFormat::Automatic)]
    format: PrintFormat,

    /// Reduce printing other than the results and work quietly.
    #[clap(short, long)]
    quiet: bool,

    /// The max number of rows to display for 'Table' format
    /// [possible values: numbers(0/10/...), inf(no limit)].
    #[clap(long, default_value = "40")]
    maxrows: MaxRows,

    /// Enables console syntax highlighting.
    #[clap(long)]
    color: bool,

    /// Against a `cargo lambda watch` here, rather than the project deployed
    /// on AWS.
    #[clap(long)]
    local: bool,

    /// Run the tasks here, one after another, invoking no Lambda.
    #[clap(long, conflicts_with = "local")]
    in_process: bool,
}

#[tokio::main]
async fn main() -> ExitCode {
    env_logger::init();
    if let Err(e) = run(Args::parse()).await {
        println!("Error: {e}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}

async fn run(args: Args) -> Result<()> {
    if !args.quiet {
        println!("DataFusion Distributed Lambda CLI v{DATAFUSION_CLI_VERSION}");
    }

    let instrumented_registry = Arc::new(InstrumentedObjectStoreRegistry::new());
    let runtime_env = RuntimeEnvBuilder::new()
        .with_object_store_registry(instrumented_registry.clone())
        .build_arc()?;

    // The config first: `with_config` replaces what the planner sets.
    let builder = SessionStateBuilder::new()
        .with_default_features()
        .with_config(session_config()?)
        .with_runtime_env(runtime_env);
    let mut builder = match args.in_process {
        true => builder.with_in_process_planner()?,
        false => builder.with_map_lambda_planner(),
    };
    if args.local {
        builder = builder.with_map_lambda_endpoint_url(LOCAL_ENDPOINT_URL)?;
    }

    let ctx = SessionContext::from(builder.build()).enable_url_table();
    ctx.refresh_catalogs().await?;
    ctx.register_catalog_list(Arc::new(DynamicObjectStoreCatalog::new(
        ctx.state().catalog_list().clone(),
        ctx.state_weak_ref(),
    )));

    let mut print_options = PrintOptions {
        format: args.format,
        quiet: args.quiet,
        maxrows: args.maxrows,
        color: args.color,
        instrumented_registry,
    };

    let rc = args.rc.unwrap_or_else(|| {
        dirs::home_dir()
            .map(|home| home.join(".datafusionrc"))
            .filter(|rc| rc.exists())
            .map(|rc| rc.to_string_lossy().into_owned())
            .into_iter()
            .collect()
    });

    if args.command.is_empty() && args.file.is_empty() {
        if !rc.is_empty() {
            exec::exec_from_files(&ctx, rc, &print_options).await?;
        }
        return exec::exec_from_repl(&ctx, &mut print_options)
            .await
            .map_err(|e| DataFusionError::External(Box::new(e)));
    }
    if !args.file.is_empty() {
        exec::exec_from_files(&ctx, args.file, &print_options).await?;
    }
    if !args.command.is_empty() {
        exec::exec_from_commands(&ctx, args.command, &print_options).await?;
    }
    Ok(())
}

/// datafusion-cli's defaults, then any `DATAFUSION_*` environment variables.
fn session_config() -> Result<SessionConfig> {
    let mut options = ConfigOptions::from_env()?;
    if env::var_os("DATAFUSION_EXPLAIN_FORMAT").is_none() {
        options.explain.format = ExplainFormat::Indent;
    }
    if env::var_os("DATAFUSION_FORMAT_NULL").is_none() {
        options.format.null = String::from("NULL");
    }
    Ok(SessionConfig::from(options).with_information_schema(true))
}

fn parse_valid_file(file: &str) -> Result<String, String> {
    match Path::new(file).is_file() {
        true => Ok(file.to_string()),
        false => Err(format!("Invalid file '{file}'")),
    }
}

fn parse_command(command: &str) -> Result<String, String> {
    match command.is_empty() {
        true => Err("-c flag expects only non empty commands".to_string()),
        false => Ok(command.to_string()),
    }
}
