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

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result, internal_datafusion_err};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use datafusion_distributed_lambda_worker::{self as worker, Output, Task};
use futures::future::BoxFuture;
use futures::{FutureExt, StreamExt};
use map_lambda_client::{Combine, Invoker, Partitioning, Session, Settings};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use url::Url;

mod exchange;
mod planner;
mod reduction_tree;

pub use datafusion_distributed_lambda_worker::runtime_env;
pub use planner::{MapLambdaConfig, MapLambdaExt};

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
    ) -> BoxFuture<'static, Result<Vec<Output>>>;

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
    ) -> BoxFuture<'static, Result<Vec<Output>>>;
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
/// session's dispatchers, and runs 100 at once unless told otherwise.
async fn session(
    invokers: Invokers,
    options: MapLambdaConfig,
    tasks: usize,
    dispatchers: Option<usize>,
) -> Session {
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
    if let Some(dispatchers) = dispatchers {
        settings.dispatchers = Some(dispatchers);
        settings.partitioning = Partitioning::Contiguous;
    }
    Session::new(invoker, endpoint).with_settings(settings)
}

impl Backend for OnLambda {
    fn map(
        &self,
        tasks: Vec<Task>,
        options: MapLambdaConfig,
    ) -> BoxFuture<'static, Result<Vec<Output>>> {
        let invokers = Arc::clone(&self.invokers);
        async move {
            let session = session(invokers, options, tasks.len(), None).await;
            let count = tasks.len();
            let mut outputs = session
                .map_unordered("stage", to_values(&tasks)?, "task", Map::new())
                .map_err(external)?
                .outputs();
            let mut done = vec![None; count];
            while let Some(output) = outputs.next().await {
                let (index, output) = output.map_err(external)?;
                done[index] = Some(serde_json::from_str(output.get()).map_err(external)?);
            }
            done.into_iter()
                .enumerate()
                .map(|(i, output)| {
                    output.ok_or_else(|| internal_datafusion_err!("no output from task {i}"))
                })
                .collect()
        }
        .boxed()
    }

    fn map_combine(
        &self,
        leaves: Vec<Task>,
        combine: String,
        dispatchers: usize,
        options: MapLambdaConfig,
    ) -> BoxFuture<'static, Result<Vec<Output>>> {
        let invokers = Arc::clone(&self.invokers);
        async move {
            let session = session(invokers, options, leaves.len(), Some(dispatchers)).await;
            let combine = Combine {
                combiner: worker::partial_reduce::NAME.to_string(),
                config: json!({ "plan": combine }),
            };
            let mut batches = session
                .map_combine("stage", to_values(&leaves)?, "task", Map::new(), combine)
                .map_err(external)?;
            let mut states = vec![Output::default(); dispatchers];
            while let Some(batch) = batches.next().await {
                for state in batch.map_err(external)?.states {
                    states[state.partition] =
                        serde_json::from_str(state.state.get()).map_err(external)?;
                }
            }
            Ok(states)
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
    fn map(&self, tasks: Vec<Task>, _: MapLambdaConfig) -> BoxFuture<'static, Result<Vec<Output>>> {
        let ctx = self.0.clone();
        async move {
            let mut outputs = Vec::with_capacity(tasks.len());
            for task in &tasks {
                let partitions = worker::run_task(&ctx, task).await?;
                outputs.push(Output { partitions });
            }
            Ok(outputs)
        }
        .boxed()
    }

    fn map_combine(
        &self,
        leaves: Vec<Task>,
        combine: String,
        dispatchers: usize,
        _: MapLambdaConfig,
    ) -> BoxFuture<'static, Result<Vec<Output>>> {
        let ctx = self.0.clone();
        async move {
            let plan = worker::decode_plan(&ctx, &combine)?;
            let mut states = Vec::with_capacity(dispatchers);
            for group in groups(leaves, dispatchers) {
                let mut batches = Vec::new();
                for leaf in &group {
                    let partitions = worker::run_task(&ctx, leaf).await?;
                    batches.extend(decode(&Output { partitions })?);
                }
                if batches.is_empty() {
                    states.push(Output::default());
                    continue;
                }
                let state = worker::reduce(&ctx, &plan, batches).await?;
                let state = worker::encode_batches(&plan.schema(), &state)?;
                states.push(Output {
                    partitions: vec![state],
                });
            }
            Ok(states)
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

fn decode(output: &Output) -> Result<Vec<RecordBatch>> {
    let mut batches = Vec::new();
    for partition in &output.partitions {
        batches.extend(worker::decode_batches(partition)?);
    }
    Ok(batches)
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
