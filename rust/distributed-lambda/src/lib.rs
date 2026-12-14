//! SQL planned by DFD, each of its stages run on map-lambda:
//!
//! ```no_run
//! # use datafusion_distributed_lambda::MapLambdaExt;
//! # use datafusion::execution::SessionStateBuilder;
//! # use datafusion::prelude::SessionContext;
//! # use datafusion_distributed::DistributedExt;
//! # async fn run() -> datafusion::common::Result<()> {
//! let state = SessionStateBuilder::new()
//!     .with_default_features()
//!     .with_map_lambda_planner()
//!     .with_distributed_max_tasks_per_stage(16)?
//!     .with_map_lambda_dispatchers(4)?
//!     .build();
//! let ctx = SessionContext::from(state);
//! ctx.sql("select 1").await?.collect().await?;
//! # Ok(())
//! # }
//! ```

use datafusion::common::{DataFusionError, Result, internal_datafusion_err};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use datafusion_distributed_lambda_worker::partial_reduce::Reducer;
use datafusion_distributed_lambda_worker::{self as worker, Output, Task};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use map_lambda_client::{
    Chunks, Combine, DispatcherStats, InvocationStats, Invoker, Partitioning, Record, Session,
    Settings,
};
use serde::Serialize;
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use url::Url;

mod exchange;
mod planner;
mod reduction_tree;

pub use datafusion_distributed_lambda_worker::runtime_env;
pub use planner::{MapLambdaConfig, MapLambdaExt};

/// map-lambda's records of each stage a session runs, collected when the
/// session's config has one as an extension:
/// `SessionConfig::with_extension(Arc::new(StageCalls::default()))`.
#[derive(Debug, Default)]
pub struct StageCalls(Mutex<Vec<StageCall>>);

impl StageCalls {
    /// The calls since the last `take`, in the order they finished.
    pub fn take(&self) -> Vec<StageCall> {
        std::mem::take(&mut *self.0.lock().unwrap())
    }

    pub(crate) fn push(&self, call: StageCall) {
        self.0.lock().unwrap().push(call);
    }
}

/// One stage's map-lambda call. A combine is one call for two stages: its
/// leaf stage's tasks as the workers, and its own as the dispatchers.
#[derive(Debug, Clone, Serialize)]
pub struct StageCall {
    pub stage: usize,
    /// The stage whose tasks were the workers, if not `stage`'s own.
    pub leaf_stage: Option<usize>,
    /// The workers.
    pub tasks: usize,
    /// When the client started the call and when it had every output, as
    /// epoch seconds.
    pub start: f64,
    pub end: f64,
    /// One per worker invocation, as map-lambda's `invocation_stats`.
    pub invocations: Vec<Record<InvocationStats>>,
    /// One per dispatcher, as map-lambda's `dispatcher_stats`.
    pub dispatchers: Vec<Record<DispatcherStats>>,
    /// One per dispatcher, as the client sent it, in the order their streams
    /// ended.
    pub requests: Vec<DispatcherRequest>,
}

/// A dispatcher's request, timed in epoch seconds by the client.
#[derive(Debug, Clone, Serialize)]
pub struct DispatcherRequest {
    pub bytes: usize,
    pub sent: f64,
    /// When Lambda's response began.
    pub responded: f64,
    /// When the dispatcher's stream ended.
    pub ended: f64,
}

type Requests = Arc<Mutex<Vec<DispatcherRequest>>>;

/// Times each dispatcher's request through `inner`.
struct Timed {
    inner: Arc<dyn Invoker>,
    requests: Requests,
}

impl Invoker for Timed {
    fn invoke_streaming<'a>(
        &'a self,
        function_name: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<Chunks, map_lambda_client::Error>> {
        async move {
            let bytes = payload.len();
            let sent = epoch_seconds();
            let chunks = self.inner.invoke_streaming(function_name, payload).await?;
            let responded = epoch_seconds();
            let requests = Arc::clone(&self.requests);
            let ended = futures::stream::once(async move {
                requests.lock().unwrap().push(DispatcherRequest {
                    bytes,
                    sent,
                    responded,
                    ended: epoch_seconds(),
                });
            })
            .filter_map(|()| async { None });
            Ok(chunks.chain(ended).boxed())
        }
        .boxed()
    }

    fn invoke_detached<'a>(
        &'a self,
        function_name: &'a str,
        payload: Vec<u8>,
    ) -> BoxFuture<'a, Result<(), map_lambda_client::Error>> {
        self.inner.invoke_detached(function_name, payload)
    }
}

pub(crate) fn epoch_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// For tests, and trying a query out without Lambda.
pub mod testing {
    use crate::InProcess;
    use crate::planner::with_planner;
    use datafusion::common::Result;
    use datafusion::execution::SessionStateBuilder;
    use datafusion_distributed_lambda_worker::{
        self as worker, DefaultWorkerSession, WorkerSession,
    };
    use std::sync::Arc;

    pub trait InProcessExt: Sized {
        /// As [`crate::MapLambdaExt::with_map_lambda_planner`], but running
        /// the tasks here, one after another, through the same encodings,
        /// each combine group reduced as a dispatcher would.
        fn with_in_process_planner(self) -> Result<Self>;

        /// As [`Self::with_in_process_planner`], in `W`'s session, as a
        /// deployment built with `W` would.
        fn with_in_process_planner_for<W: WorkerSession>(self) -> Result<Self>;
    }

    impl InProcessExt for SessionStateBuilder {
        fn with_in_process_planner(self) -> Result<Self> {
            self.with_in_process_planner_for::<DefaultWorkerSession>()
        }

        fn with_in_process_planner_for<W: WorkerSession>(self) -> Result<Self> {
            Ok(with_planner(
                self,
                Arc::new(InProcess(worker::context::<W>()?)),
            ))
        }
    }
}

/// Where a stage's tasks run, as map-lambda's two kinds of call.
pub(crate) trait Backend: Send + Sync {
    /// Run each task, returning their outputs in task order.
    fn map(
        &self,
        tasks: Vec<Task>,
        options: MapLambdaConfig,
        stats: bool,
    ) -> BoxFuture<'static, Result<Ran>>;

    /// Run the leaf tasks and combine their outputs in `dispatchers` groups
    /// of consecutive `leaves`, as [`groups`] makes them. Returns each
    /// group's state, in group order, with no partitions for a group with
    /// no tasks.
    fn map_combine(
        &self,
        leaves: Vec<Task>,
        combine: String,
        dispatchers: usize,
        options: MapLambdaConfig,
        stats: bool,
    ) -> BoxFuture<'static, Result<Ran>>;
}

/// A call's outputs, and with `stats`, map-lambda's records of it.
#[derive(Default)]
pub(crate) struct Ran {
    pub(crate) outputs: Vec<Output>,
    pub(crate) invocations: Vec<Record<InvocationStats>>,
    pub(crate) dispatchers: Vec<Record<DispatcherStats>>,
    pub(crate) requests: Vec<DispatcherRequest>,
}

/// Each endpoint's invoker.
type Invokers = Arc<Mutex<HashMap<Option<String>, Arc<dyn Invoker>>>>;

/// map-lambda calls of the `stage` worker, through the plain dispatcher or
/// the `partial-reduce` one, at the session's endpoint and project.
#[derive(Default)]
pub(crate) struct OnLambda {
    /// By endpoint, each connected on first use: connecting is async, and
    /// a session's builder isn't.
    invokers: Invokers,
}

/// A session for one call of `tasks` tasks, all at once: map-lambda fixes a
/// session's dispatchers, and runs 100 at once unless told otherwise. With
/// `stats`, its dispatchers' requests are timed into the `Requests`.
async fn session(
    invokers: Invokers,
    options: MapLambdaConfig,
    tasks: usize,
    dispatchers: Option<usize>,
    stats: bool,
) -> (Session, Requests) {
    let endpoint = options.endpoint_url;
    let connected = invokers.lock().unwrap().get(&endpoint).cloned();
    let invoker = match connected {
        Some(invoker) => invoker,
        None => {
            let invoker = map_lambda_client::connect(endpoint.as_deref()).await;
            invokers
                .lock()
                .unwrap()
                .insert(endpoint.clone(), Arc::clone(&invoker));
            invoker
        }
    };
    let mut settings = Settings::default();
    settings.project = Some(options.project);
    settings.concurrency = tasks.max(1);
    settings.return_stats = stats;
    if let Some(dispatchers) = dispatchers {
        settings.dispatchers = Some(dispatchers);
        settings.partitioning = Partitioning::Contiguous;
    }
    let requests = Requests::default();
    let invoker: Arc<dyn Invoker> = match stats {
        true => Arc::new(Timed {
            inner: invoker,
            requests: Arc::clone(&requests),
        }),
        false => invoker,
    };
    (
        Session::new(invoker, endpoint).with_settings(settings),
        requests,
    )
}

impl Backend for OnLambda {
    fn map(
        &self,
        tasks: Vec<Task>,
        options: MapLambdaConfig,
        stats: bool,
    ) -> BoxFuture<'static, Result<Ran>> {
        let invokers = Arc::clone(&self.invokers);
        async move {
            let (session, requests) = session(invokers, options, tasks.len(), None, stats).await;
            let count = tasks.len();
            let mut batches = session
                .map_unordered("stage", to_values(&tasks)?, "task", Map::new())
                .map_err(external)?;
            let mut done = vec![None; count];
            let mut ran = Ran::default();
            while let Some(batch) = batches.next().await {
                let batch = batch.map_err(external)?;
                for (index, output) in batch.outputs {
                    done[index] = Some(serde_json::from_str(output.get()).map_err(external)?);
                }
                ran.invocations.extend(batch.invocation_stats);
                ran.dispatchers.extend(batch.dispatcher_stats);
            }
            ran.requests = std::mem::take(&mut *requests.lock().unwrap());
            ran.outputs = done
                .into_iter()
                .enumerate()
                .map(|(i, output)| {
                    output.ok_or_else(|| internal_datafusion_err!("no output from task {i}"))
                })
                .collect::<Result<_>>()?;
            Ok(ran)
        }
        .boxed()
    }

    fn map_combine(
        &self,
        leaves: Vec<Task>,
        combine: String,
        dispatchers: usize,
        options: MapLambdaConfig,
        stats: bool,
    ) -> BoxFuture<'static, Result<Ran>> {
        let invokers = Arc::clone(&self.invokers);
        async move {
            let (session, requests) =
                session(invokers, options, leaves.len(), Some(dispatchers), stats).await;
            let combine = Combine {
                combiner: worker::partial_reduce::NAME.to_string(),
                config: json!({ "plan": combine }),
            };
            let mut batches = session
                .map_combine("stage", to_values(&leaves)?, "task", Map::new(), combine)
                .map_err(external)?;
            let mut ran = Ran {
                outputs: vec![Output::default(); dispatchers],
                ..Ran::default()
            };
            while let Some(batch) = batches.next().await {
                let batch = batch.map_err(external)?;
                for state in batch.states {
                    ran.outputs[state.partition] =
                        serde_json::from_str(state.state.get()).map_err(external)?;
                }
                ran.invocations.extend(batch.invocation_stats);
                ran.dispatchers.extend(batch.dispatcher_stats);
            }
            ran.requests = std::mem::take(&mut *requests.lock().unwrap());
            Ok(ran)
        }
        .boxed()
    }
}

fn to_values(tasks: &[Task]) -> Result<Vec<Value>> {
    tasks
        .iter()
        .map(|task| serde_json::to_value(task).map_err(external))
        .collect()
}

/// The tasks run here, one after another, a combine's in [`groups`], each
/// group reduced as a dispatcher would.
pub(crate) struct InProcess(pub(crate) SessionContext);

impl Backend for InProcess {
    fn map(
        &self,
        tasks: Vec<Task>,
        _: MapLambdaConfig,
        _: bool,
    ) -> BoxFuture<'static, Result<Ran>> {
        let ctx = self.0.clone();
        async move {
            let mut outputs = Vec::with_capacity(tasks.len());
            for task in &tasks {
                outputs.push(worker::run_task(&ctx, task).await?);
            }
            Ok(Ran {
                outputs,
                ..Ran::default()
            })
        }
        .boxed()
    }

    fn map_combine(
        &self,
        leaves: Vec<Task>,
        combine: String,
        dispatchers: usize,
        _: MapLambdaConfig,
        _: bool,
    ) -> BoxFuture<'static, Result<Ran>> {
        let ctx = self.0.clone();
        async move {
            let mut states = Vec::with_capacity(dispatchers);
            for group in groups(leaves, dispatchers) {
                let mut reducer = Reducer::new(ctx.clone(), &combine)?;
                for leaf in &group {
                    if reducer.add(worker::run_task(&ctx, leaf).await?)? {
                        reducer.merge().await?;
                    }
                }
                states.push(reducer.finish().await?.unwrap_or_default());
            }
            Ok(Ran {
                outputs: states,
                ..Ran::default()
            })
        }
        .boxed()
    }
}

/// `tasks` in `count` runs of consecutive tasks, the earliest one longer
/// when they don't divide evenly: DFD's groups, and map-lambda's
/// contiguous partitions.
pub(crate) fn groups<T>(tasks: Vec<T>, count: usize) -> Vec<Vec<T>> {
    let (base, extra) = (tasks.len() / count, tasks.len() % count);
    let mut tasks = tasks.into_iter();
    (0..count)
        .map(|group| {
            tasks
                .by_ref()
                .take(base + usize::from(group < extra))
                .collect()
        })
        .collect()
}

/// Register each of `tables` as the Parquet files in its directory under
/// `data`.
pub async fn register_tables(ctx: &SessionContext, data: &Url, tables: &[String]) -> Result<()> {
    let base = data.as_str().trim_end_matches('/');
    for table in tables {
        let path = format!("{base}/{table}/");
        ctx.register_parquet(table, &path, ParquetReadOptions::default())
            .await?;
    }
    Ok(())
}

pub(crate) fn external(e: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// DFD's `task_group` in `execution_plans/network_coalesce.rs`.
    fn dfd_group(tasks: usize, group: usize, groups: usize) -> Vec<usize> {
        let (base, extra) = (tasks / groups, tasks % groups);
        let start = group * base + group.min(extra);
        (start..start + base + usize::from(group < extra)).collect()
    }

    #[test]
    fn groups_are_dfds() {
        for tasks in 0..40 {
            for count in 1..12 {
                let expected: Vec<_> = (0..count).map(|g| dfd_group(tasks, g, count)).collect();
                assert_eq!(
                    groups((0..tasks).collect(), count),
                    expected,
                    "{tasks} over {count}"
                );
            }
        }
    }
}
