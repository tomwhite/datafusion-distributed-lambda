//! What DFD-lambda's Lambdas run, for a deployment to build them from: a
//! stage's task, its plan decoded, run, and each output partition returned
//! as Arrow IPC ([`run_stage`]), and a combine stage run over the tasks'
//! outputs by a dispatcher ([`partial_reduce::PartialReduce`]). Both decode
//! and run in the session a [`WorkerSession`] builds, which holds what the
//! deployment's plans need to execute.

use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::StreamWriter;
use base64::prelude::*;
use datafusion::arrow::datatypes::SchemaRef;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::execution::{SessionStateBuilder, TaskContext};
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::physical_plan::{ExecutionPlan, collect, collect_partitioned};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_distributed::{
    DistributedCodec, DistributedExt, DistributedTaskContext, NetworkBoundaryExt, Stage,
};
use datafusion_proto::bytes::{
    physical_plan_from_bytes_with_extension_codec, physical_plan_to_bytes_with_extension_codec,
};
use lambda_runtime::{LambdaEvent, service_fn, tracing};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

mod metrics;
pub mod partial_reduce;
pub use metrics::Metrics;
mod s3;
pub use s3::S3Registry;
pub mod shuffle;
use metrics::ShuffleBytes;
use shuffle::{Reads, ShuffleChannel, ShuffleRead, ShuffleWrite, Shuffled};

/// The session a deployment's Lambdas decode and run tasks in: what its
/// plans need to execute, such as an extension's codec and functions. What
/// only planning needs, such as table providers and optimizer rules, needn't
/// be here. A client's plans must use nothing the deployment's session lacks.
pub trait WorkerSession: Send + 'static {
    /// The session from `builder`, which has DataFusion's defaults and a
    /// [`runtime_env`] that reads `s3://` URLs.
    fn context(builder: SessionStateBuilder) -> Result<SessionContext> {
        Ok(SessionContext::from(builder.build()))
    }
}

/// DataFusion's defaults, reading `s3://` URLs: enough for SQL over Parquet.
pub struct DefaultWorkerSession;

impl WorkerSession for DefaultWorkerSession {}

/// `W`'s session.
pub fn context<W: WorkerSession>() -> Result<SessionContext> {
    let builder = SessionStateBuilder::new()
        .with_default_features()
        .with_runtime_env(runtime_env()?);
    W::context(builder)
}

#[derive(Deserialize)]
struct Request {
    task: Task,
}

/// Runs the `stage` Lambda: each invocation one [`Task`], in `W`'s session.
pub async fn run_stage<W: WorkerSession>() -> std::result::Result<(), lambda_runtime::Error> {
    tracing::init_default_subscriber();
    let ctx = context::<W>()?;
    let handler = |event: LambdaEvent<Request>| {
        let ctx = ctx.clone();
        async move {
            let ran = run_task(&ctx, &event.payload.task).await;
            release_memory();
            Ok::<_, lambda_runtime::Error>(ran?)
        }
    };
    lambda_runtime::run(service_fn(handler)).await
}

/// Gives the memory that a task has freed back to the system.
///
/// AWS runs a Lambda's next task in the same process, and glibc's allocator
/// keeps much of what's freed, scattered so that later tasks reuse little of
/// it. Splitting rows between many partitions leaves the most: a task that
/// wrote a 60 MB shuffle left the process 150 to 300 MB larger each time.
fn release_memory() {
    // SAFETY: it takes no pointers, and may be called at any time.
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    unsafe {
        libc::malloc_trim(0);
    }
}

/// One task: its plan, and what it reads from other stages.
#[derive(Deserialize, Serialize)]
pub struct Task {
    /// The task's plan, from [`encode_plan`].
    pub plan: String,
    /// For each network boundary in the plan, in pre-order, what it reads.
    pub inputs: Vec<Input>,
    /// The task's number in its stage, given back in its [`Output`], so a
    /// dispatcher can say whose metrics it carries.
    pub number: usize,
    /// How many tasks its stage has.
    pub count: usize,
    /// For a task whose rows are shuffled or broadcast, how to pass them on.
    #[serde(default)]
    pub shuffle: Option<ShuffleWrite>,
}

/// What a network boundary reads from another stage.
#[derive(Deserialize, Serialize)]
pub enum Input {
    /// For each of its partitions, the base64 Arrow IPC streams that make it
    /// up.
    Partitions(Vec<Vec<String>>),
    /// This task's share of a shuffle, or all of a broadcast.
    Shuffle(ShuffleRead),
}

/// A task's output, or a combining dispatcher's state.
#[derive(Clone, Default, Deserialize, Serialize)]
pub struct Output {
    /// Each output partition as a base64 Arrow IPC stream, but for a task
    /// whose rows are shuffled or broadcast.
    pub partitions: Vec<String>,
    /// The output partitions of a task whose rows are shuffled or broadcast.
    #[serde(default)]
    pub shuffled: Option<Shuffled>,
    /// The [`Task::number`] of the task this is the output of.
    #[serde(default)]
    pub task: usize,
    #[serde(default)]
    pub metrics: Metrics,
    /// A dispatcher's state: the metrics of the leaf tasks it reduced, by
    /// their [`Task::number`].
    #[serde(default)]
    pub leaves: Vec<(usize, Metrics)>,
}

/// A runtime that reads `s3://` URLs, from any bucket.
pub fn runtime_env() -> Result<Arc<RuntimeEnv>> {
    RuntimeEnvBuilder::new()
        .with_object_store_registry(Arc::new(S3Registry::default()))
        .build_arc()
}

/// Compressed, as the client uploads every task's plan, and a leaf's is
/// mostly its files' statistics.
pub fn encode_plan(cfg: &SessionConfig, plan: Arc<dyn ExecutionPlan>) -> Result<String> {
    let codec = DistributedCodec::new_combined_with_user(cfg);
    let bytes = physical_plan_to_bytes_with_extension_codec(plan, &codec)?;
    Ok(BASE64_STANDARD.encode(zstd::encode_all(&bytes[..], 3)?))
}

pub fn decode_plan(ctx: &SessionContext, plan: &str) -> Result<Arc<dyn ExecutionPlan>> {
    let bytes = BASE64_STANDARD
        .decode(plan)
        .map_err(|e| DataFusionError::External(e.into()))?;
    let bytes = zstd::decode_all(&bytes[..])?;
    let codec = DistributedCodec::new_combined_with_user(ctx.state().config());
    physical_plan_from_bytes_with_extension_codec(&bytes, &ctx.task_ctx(), &codec)
}

pub fn encode_batches(schema: &SchemaRef, batches: &[RecordBatch]) -> Result<String> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(BASE64_STANDARD.encode(writer.into_inner()?))
}

pub fn decode_batches(batches: &str) -> Result<Vec<RecordBatch>> {
    let bytes = BASE64_STANDARD
        .decode(batches)
        .map_err(|e| DataFusionError::External(e.into()))?;
    StreamReader::try_new(bytes.as_slice(), None)?
        .collect::<std::result::Result<_, _>>()
        .map_err(Into::into)
}

pub(crate) fn external(e: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// Run `task`, its network boundaries reading its inputs, returning each of
/// its output partitions and what DataFusion recorded running it.
pub async fn run_task(ctx: &SessionContext, task: &Task) -> Result<Output> {
    let (start, cold, requests) = (Instant::now(), metrics::cold(), s3::Requests::so_far());
    let mut inputs = task.inputs.iter();
    let mut shuffles = HashMap::new();
    let plan = decode_plan(ctx, &task.plan)?
        .transform_down(|node| {
            let Some(boundary) = node.as_network_boundary() else {
                return Ok(Transformed::no(node));
            };
            let input = match inputs.next() {
                Some(Input::Partitions(input)) => input,
                Some(Input::Shuffle(read)) => {
                    let Stage::Remote(stage) = boundary.input_stage() else {
                        return internal_err!("a shuffle of a stage never routed");
                    };
                    // The node stays, to read them through a `ShuffleChannel`.
                    shuffles.insert(stage.num, (read.clone(), node.schema()));
                    return Ok(Transformed::no(node));
                }
                None => return internal_err!("no input for {}", node.name()),
            };
            let mut partitions = Vec::with_capacity(input.len());
            for streams in input {
                let mut batches = Vec::new();
                for stream in streams {
                    batches.extend(decode_batches(stream)?);
                }
                partitions.push(batches);
            }
            let source = MemorySourceConfig::try_new_exec(&partitions, node.schema(), None)?;
            Ok(Transformed::yes(source as Arc<dyn ExecutionPlan>))
        })?
        .data;
    if inputs.next().is_some() {
        return internal_err!("more inputs than network boundaries");
    }
    let reads = Arc::new(Reads::default());
    let shuffles_read = !shuffles.is_empty();
    // Plan nodes such as a union's isolator pick their share by it.
    let config = ctx
        .copied_config()
        .with_extension(Arc::new(DistributedTaskContext {
            task_index: task.number,
            task_count: task.count,
        }))
        .with_distributed_channel_resolver(ShuffleChannel::new(shuffles, Arc::clone(&reads)));
    let task_ctx = Arc::new(TaskContext::from(&ctx.state()).with_session_config(config));
    let (partitions, shuffled) = match &task.shuffle {
        Some(to) => {
            let shuffled = shuffle::write(&plan, task_ctx, task.number, to).await?;
            (vec![], Some(shuffled))
        }
        None => {
            let schema = plan.schema();
            let partitions = collect_partitioned(Arc::clone(&plan), task_ctx)
                .await?
                .iter()
                .map(|batches| encode_batches(&schema, batches))
                .collect::<Result<_>>()?;
            (partitions, None)
        }
    };
    let nodes = metrics::plan_metrics(&plan)?;
    let shuffle_bytes = ShuffleBytes {
        read: shuffles_read.then(|| reads.bytes()),
        written: shuffled.as_ref().map(Shuffled::bytes),
    };
    Ok(Output {
        partitions,
        shuffled,
        task: task.number,
        metrics: Metrics::new(
            &nodes,
            &metrics::task_metrics(
                start.elapsed(),
                cold,
                s3::Requests::so_far().since(requests),
                shuffle_bytes,
            ),
        )?,
        leaves: vec![],
    })
}

/// Run a combine stage's plan over `batches`, in place of the stage it reads,
/// returning its rows and each of its nodes' metrics, in pre-order.
async fn reduce(
    ctx: &SessionContext,
    plan: &Arc<dyn ExecutionPlan>,
    batches: Vec<RecordBatch>,
) -> Result<(Vec<RecordBatch>, Vec<MetricsSet>)> {
    let partitions = [batches];
    let plan = Arc::clone(plan)
        .transform_up(|node| {
            if !node.is_network_boundary() {
                return Ok(Transformed::no(node));
            }
            let source = MemorySourceConfig::try_new_exec(&partitions, node.schema(), None)?;
            Ok(Transformed::yes(source as Arc<dyn ExecutionPlan>))
        })?
        .data;
    let batches = collect(Arc::clone(&plan), ctx.task_ctx()).await?;
    Ok((batches, metrics::plan_metrics(&plan)?))
}
