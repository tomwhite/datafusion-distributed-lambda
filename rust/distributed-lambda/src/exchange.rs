//! DFD's transport and router, run on a [`Backend`]: DFD routes every task
//! here, which never dials a worker. It keeps each task's plan, and runs a
//! stage when the head reads it, first running the stages it reads. A
//! combine stage, the reduction-tree rule's `PartialReduce` over a leaf
//! stage, runs with that leaf as one `map_combine` call: the leaf's tasks
//! as workers, the combine stage's as combining dispatchers. Any other
//! stage is one `map_unordered` call. Once a stage has run, each of its
//! tasks' metrics go back on its coordinator channel, as a worker's would. A
//! query's plans and outputs are dropped when DFD closes its coordinator
//! channels, as the query ends.
//!
//! A stage's outputs pass through here to the stage that reads them, but for
//! the larger ones of a shuffle, or of a broadcast, whose every reader is sent
//! all of its rows. Those go by an object store, as [`worker::shuffle`]
//! describes, and are deleted once they've been read, or once their query has
//! failed.

use crate::{
    Backend, MapLambdaConfig, Ran, StageCall, StageCalls, epoch_seconds, external, groups,
};
use async_trait::async_trait;
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::{DataFusionError, Result, internal_datafusion_err, internal_err};
use datafusion::execution::TaskContext;
use datafusion::execution::runtime_env::RuntimeEnv;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};
use datafusion_distributed::{
    BroadcastExec, ChannelResolver, ChildrenIsolatorUnionExec, CoordinatorToWorkerMsg,
    DistributedConfig, ExecuteTaskRequest, GetWorkerInfoRequest, GetWorkerInfoResponse,
    MaybeEncoded, NetworkBoundaryExt, NetworkBroadcastExec, NetworkShuffleExec, RouteTaskEvent,
    RouteTaskEventResponse, RouteTaskHandler, SetPlanRequest, Stage, TaskMetrics, WorkerChannel,
    WorkerToCoordinatorMsg,
};
use datafusion_distributed_lambda_worker::shuffle::{
    self, ShuffleRead, ShuffleSource, ShuffleWrite, Shuffled,
};
use datafusion_distributed_lambda_worker::{self as worker, Input, Output, Task};
use futures::channel::mpsc::{UnboundedSender, unbounded};
use futures::future::{BoxFuture, Shared, join_all};
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use http::HeaderMap;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::{OnceCell, Semaphore};
use tokio::time::timeout;
use url::Url;
use uuid::Uuid;

/// How long a query that has returned its rows, or failed, waits for its
/// shuffles' objects to be deleted.
const DELETION_TIMEOUT: Duration = Duration::from_secs(30);

/// Every task routed to a URL of its own, and no worker behind any of them.
#[derive(Clone)]
pub(crate) struct Exchange(Arc<Inner>);

struct Inner {
    backend: Arc<dyn Backend>,
    queries: Mutex<HashMap<Uuid, Query>>,
    /// Shared by every read of a shuffle that the client makes itself, for a
    /// plan's head.
    reads: Arc<Semaphore>,
}

#[derive(Default)]
struct Query {
    stages: HashMap<usize, Arc<StageRun>>,
    open_channels: usize,
    /// Of its shuffles' objects, begun and perhaps finished.
    deletions: Vec<Deletion>,
    /// The first error of any of its stages, or of the head reading one.
    failure: Option<Arc<DataFusionError>>,
}

/// A stage's objects being deleted, in a task of its own. Shared, as every
/// reader of a stage that fails waits for it.
type Deletion = Shared<BoxFuture<'static, ()>>;

#[derive(Default)]
struct StageRun {
    plans: Mutex<Vec<Option<Arc<dyn ExecutionPlan>>>>,
    /// Each task's coordinator channel, until its metrics are sent.
    reports: Mutex<Vec<Option<UnboundedSender<TaskMetrics>>>>,
    /// Run once, however many tasks read it.
    outputs: OnceCell<Arc<Vec<Output>>>,
    /// The objects holding its shuffled rows, until they're deleted.
    objects: Mutex<Vec<String>>,
    /// Where to find them.
    runtime: OnceLock<Arc<RuntimeEnv>>,
}

/// A network boundary's read of another stage.
struct Read {
    stage: usize,
    kind: ReadKind,
    /// The boundary's partitions in each consumer task.
    partitions: usize,
    /// The reading task's index and count as the boundary sees them, which a
    /// union's child differs in, or `None` in a task not running it.
    consumer: Option<(usize, usize)>,
}

#[derive(PartialEq)]
enum ReadKind {
    Coalesce,
    Shuffle,
    Broadcast,
}

impl Exchange {
    pub(crate) fn new(backend: Arc<dyn Backend>) -> Self {
        Self(Arc::new(Inner {
            backend,
            queries: Mutex::default(),
            reads: shuffle::reads(),
        }))
    }

    fn set_plan(&self, request: SetPlanRequest) -> Result<Arc<StageRun>> {
        let MaybeEncoded::Decoded(plan) = request.plan else {
            return internal_err!("an encoded plan from the coordinator");
        };
        let key = request.task_key;
        let stage = {
            let mut queries = self.0.queries.lock().unwrap();
            let query = queries.entry(key.query_id).or_default();
            query.open_channels += 1;
            Arc::clone(query.stages.entry(key.stage_id).or_default())
        };
        let mut plans = stage.plans.lock().unwrap();
        plans.resize(request.task_count, None);
        plans[key.task_number] = Some(plan);
        drop(plans);
        Ok(stage)
    }

    /// Sends each of `stage`'s tasks its metrics, in task order, and ends its
    /// coordinator channel. DFD takes a channel ended without metrics as a
    /// task that recorded none.
    fn report(&self, query: Uuid, stage: usize, metrics: Vec<Option<TaskMetrics>>) -> Result<()> {
        let run = self.stage(query, stage)?;
        let mut reports = run.reports.lock().unwrap();
        for (tx, metrics) in reports.drain(..).zip(metrics) {
            if let (Some(tx), Some(metrics)) = (tx, metrics) {
                // The coordinator may have gone, its query cancelled.
                let _ = tx.unbounded_send(metrics);
            }
        }
        Ok(())
    }

    /// Closes one of `query`'s coordinator channels. The last also deletes
    /// any objects its shuffles have left, and waits for all its deletions.
    async fn close_channel(&self, query: Uuid) {
        let ended = {
            let mut queries = self.0.queries.lock().unwrap();
            let Some(q) = queries.get_mut(&query) else {
                return;
            };
            q.open_channels -= 1;
            if q.open_channels > 0 {
                return;
            }
            queries.remove(&query)
        };
        if let Some(mut ended) = ended {
            wait_for(ended.delete_objects(), query).await;
        }
    }

    /// Deletes the objects of `query`, which has failed with `error`, before
    /// the client is given the error, as it may exit once it is. Returns the
    /// query's first error: deleting the objects can cause others, in what's
    /// still reading them.
    async fn fail(&self, query: Uuid, error: DataFusionError) -> DataFusionError {
        let error = self.failed(query, error);
        let deletions = {
            let mut queries = self.0.queries.lock().unwrap();
            queries.get_mut(&query).map(|q| q.delete_objects())
        };
        wait_for(deletions.unwrap_or_default(), query).await;
        error
    }

    /// Records that `query` failed with `error`, unless it already had, and
    /// returns its first error.
    fn failed(&self, query: Uuid, error: DataFusionError) -> DataFusionError {
        let mut queries = self.0.queries.lock().unwrap();
        match queries.get_mut(&query) {
            Some(q) => {
                let first = q.failure.get_or_insert_with(|| Arc::new(error));
                DataFusionError::Shared(Arc::clone(first))
            }
            None => error,
        }
    }

    /// The error `query` has failed with, if it has.
    fn check(&self, query: Uuid) -> Result<()> {
        let queries = self.0.queries.lock().unwrap();
        match queries.get(&query).and_then(|q| q.failure.as_ref()) {
            Some(failure) => Err(DataFusionError::Shared(Arc::clone(failure))),
            None => Ok(()),
        }
    }

    /// Starts deleting the objects of `query`'s `stage`, all of them read.
    fn delete_objects(&self, query: Uuid, stage: usize) {
        let mut queries = self.0.queries.lock().unwrap();
        if let Some(q) = queries.get_mut(&query) {
            let deletion = q.stages.get(&stage).and_then(|run| run.delete_objects());
            q.deletions.extend(deletion);
        }
    }

    fn stage(&self, query: Uuid, stage: usize) -> Result<Arc<StageRun>> {
        let queries = self.0.queries.lock().unwrap();
        match queries.get(&query).and_then(|q| q.stages.get(&stage)) {
            Some(run) => Ok(Arc::clone(run)),
            None => internal_err!("stage {stage} of query {query} was never routed"),
        }
    }

    fn plans(&self, query: Uuid, stage: usize) -> Result<Vec<Arc<dyn ExecutionPlan>>> {
        let plans = self.stage(query, stage)?.plans.lock().unwrap().clone();
        plans
            .into_iter()
            .enumerate()
            .map(|(task, plan)| {
                plan.ok_or_else(|| {
                    internal_datafusion_err!("task {task} of stage {stage} was never routed")
                })
            })
            .collect()
    }

    fn outputs(
        &self,
        query: Uuid,
        stage: usize,
        ctx: Arc<TaskContext>,
    ) -> BoxFuture<'static, Result<Arc<Vec<Output>>>> {
        let this = self.clone();
        async move {
            let run = this.stage(query, stage)?;
            let outputs = run.outputs.get_or_try_init(|| async {
                // Another reader of the stage may have waited while it
                // failed, and mustn't run it again.
                this.check(query)?;
                let ran = this.run(query, stage, ctx).await;
                ran.map_err(|e| this.failed(query, e))
            });
            Ok(Arc::clone(outputs.await?))
        }
        .boxed()
    }

    async fn run(
        &self,
        query: Uuid,
        stage: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<Arc<Vec<Output>>> {
        let cfg = ctx.session_config();
        let Some(options) = cfg.options().extensions.get::<MapLambdaConfig>().cloned() else {
            return internal_err!("no map_lambda options");
        };
        let calls = cfg.get_extension::<StageCalls>();
        let plans = self.plans(query, stage)?;
        if let Some(leaf) = self.combined_leaf(query, &plans[0])? {
            let leaf_plans = self.plans(query, leaf)?;
            let leaf_tasks = leaf_plans.len();
            let leaves = leaf_plans
                .into_iter()
                .enumerate()
                .map(|(number, plan)| {
                    let plan = worker::encode_plan(cfg, plan)?;
                    Ok(Task {
                        plan,
                        inputs: vec![],
                        number,
                        count: leaf_tasks,
                        shuffle: None,
                    })
                })
                .collect::<Result<Vec<_>>>()?;
            let combine = worker::encode_plan(cfg, Arc::clone(&plans[0]))?;
            let start = epoch_seconds();
            let ran = self
                .0
                .backend
                .map_combine(leaves, combine, plans.len(), options, calls.is_some())
                .await?;
            let states = record(calls.as_deref(), stage, Some(leaf), leaf_tasks, start, ran);
            let mut leaf_metrics = vec![None; leaf_tasks];
            for state in &states {
                for (task, metrics) in &state.leaves {
                    if let Some(slot) = leaf_metrics.get_mut(*task) {
                        *slot = Some(metrics.to_task_metrics()?);
                    }
                }
            }
            self.report(query, leaf, leaf_metrics)?;
            self.report(query, stage, task_metrics(&states)?)?;
            return Ok(Arc::new(states));
        }
        let copies = copies(&plans[0]);
        let mut tasks = Vec::with_capacity(plans.len());
        for (index, plan) in plans.iter().enumerate() {
            let inputs = self.inputs(query, plan, index, plans.len(), &ctx).await?;
            let plan = worker::encode_plan(cfg, one_copy(plan)?)?;
            tasks.push(Task {
                plan,
                inputs,
                number: index,
                count: plans.len(),
                shuffle: match copies {
                    Some(copies) => Some(shuffle_write(&ctx, query, stage, plans.len() * copies)?),
                    None => None,
                },
            });
        }
        let count = tasks.len();
        let start = epoch_seconds();
        let ran = self.0.backend.map(tasks, options, calls.is_some()).await?;
        let outputs = record(calls.as_deref(), stage, None, count, start, ran);
        let run = self.stage(query, stage)?;
        let _ = run.runtime.set(ctx.runtime_env());
        if let Some(location) = shuffle_location(&ctx, query, stage)? {
            *run.objects.lock().unwrap() = outputs
                .iter()
                .filter_map(|o| o.shuffled.as_ref()?.object(&location))
                .collect();
        }
        // Nothing else reads the stages this one did. Any it leaves, as when
        // a query fails, are deleted as the query ends.
        for read in reads(&plans[0], 0, plans.len())? {
            self.delete_objects(query, read.stage);
        }
        self.report(query, stage, task_metrics(&outputs)?)?;
        Ok(Arc::new(outputs))
    }

    /// The leaf stage `plan` reduces, if it is a combine stage's: a
    /// `PartialReduce` reading, through a coalesce, one stage that reads
    /// none.
    fn combined_leaf(&self, query: Uuid, plan: &Arc<dyn ExecutionPlan>) -> Result<Option<usize>> {
        let reduces = plan
            .downcast_ref::<AggregateExec>()
            .is_some_and(|a| *a.mode() == AggregateMode::PartialReduce);
        match (reduces, &reads(plan, 0, 1)?[..]) {
            (true, [read])
                if read.kind == ReadKind::Coalesce
                    && reads(&self.plans(query, read.stage)?[0], 0, 1)?.is_empty() =>
            {
                Ok(Some(read.stage))
            }
            _ => Ok(None),
        }
    }

    /// The inputs of task `index` of `tasks`, for each network boundary in
    /// `plan`.
    async fn inputs(
        &self,
        query: Uuid,
        plan: &Arc<dyn ExecutionPlan>,
        index: usize,
        tasks: usize,
        ctx: &Arc<TaskContext>,
    ) -> Result<Vec<Input>> {
        let mut inputs = Vec::new();
        for read in reads(plan, index, tasks)? {
            let Some((index, tasks)) = read.consumer else {
                inputs.push(Input::Partitions(vec![Vec::new(); read.partitions]));
                continue;
            };
            let producers = self.outputs(query, read.stage, Arc::clone(ctx)).await?;
            // The partitions of each producer that consumer task `index`
            // reads, as DFD numbers them.
            let run = index * read.partitions..(index + 1) * read.partitions;
            let slice = match read.kind {
                ReadKind::Shuffle => Some(run.clone()),
                // DFD numbers a copy for each consumer task, but all read the
                // one that `one_copy` made.
                ReadKind::Broadcast => Some(0..read.partitions),
                ReadKind::Coalesce => None,
            };
            if let Some(slice) = slice {
                inputs.push(Input::Shuffle(ShuffleRead {
                    location: shuffle_location(ctx, query, read.stage)?,
                    first: run.start,
                    producers: producers
                        .iter()
                        .map(|o| shuffled(o)?.slice(slice.clone()))
                        .collect::<Result<_>>()?,
                }));
                continue;
            }
            // Of a coalesce, every partition of its group of producers.
            let mut partitions: Vec<Vec<String>> = groups(producers.iter().collect(), tasks)
                .swap_remove(index)
                .into_iter()
                .flat_map(|o| o.partitions.iter().map(|p| vec![p.clone()]))
                .collect();
            if partitions.len() > read.partitions {
                return internal_err!("{} partitions for {}", partitions.len(), read.partitions);
            }
            partitions.resize(read.partitions, Vec::new());
            inputs.push(Input::Partitions(partitions));
        }
        Ok(inputs)
    }
}

impl Query {
    /// Starts deleting all its stages' objects, and returns the deletions to
    /// wait for, with those begun before.
    fn delete_objects(&mut self) -> Vec<Deletion> {
        let begun = self.stages.values().filter_map(|run| run.delete_objects());
        self.deletions.extend(begun);
        self.deletions.clone()
    }
}

async fn wait_for(deletions: Vec<Deletion>, query: Uuid) {
    if timeout(DELETION_TIMEOUT, join_all(deletions))
        .await
        .is_err()
    {
        log::warn!("still deleting query {query}'s shuffles after {DELETION_TIMEOUT:?}");
    }
}

impl StageRun {
    /// Starts deleting its objects, if it has any. It can't know of some,
    /// such as those of a task that failed, or of the attempt not used of a
    /// task that ran twice, which a lifecycle rule on the bucket is to
    /// delete.
    fn delete_objects(&self) -> Option<Deletion> {
        let objects = std::mem::take(&mut *self.objects.lock().unwrap());
        if objects.is_empty() {
            return None;
        }
        let runtime = Arc::clone(self.runtime.get()?);
        let deletion = tokio::spawn(async move {
            let count = objects.len();
            if let Err(e) = shuffle::delete(&runtime, objects).await {
                log::warn!("couldn't delete all of a shuffle's {count} objects: {e}");
            }
        });
        Some(deletion.map(|_| ()).boxed().shared())
    }
}

/// How many times each row of the tasks running `plan` is read: once if they
/// split their rows by hash, for a shuffle, or by every consumer task if they
/// broadcast them. `None` if they do neither.
fn copies(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    if let Some(broadcast) = plan.downcast_ref::<BroadcastExec>() {
        return Some(broadcast.consumer_task_count());
    }
    plan.downcast_ref::<RepartitionExec>()
        .is_some_and(|r| matches!(r.partitioning(), Partitioning::Hash(..)))
        .then_some(1)
}

/// How each of a stage's tasks is to pass its rows on, with one of `shares`
/// of what may pass through the client.
fn shuffle_write(
    ctx: &TaskContext,
    query: Uuid,
    stage: usize,
    shares: usize,
) -> Result<ShuffleWrite> {
    let extensions = &ctx.session_config().options().extensions;
    let (Some(d_cfg), Some(options)) = (
        extensions.get::<DistributedConfig>(),
        extensions.get::<MapLambdaConfig>(),
    ) else {
        return internal_err!("a session not set up with_map_lambda_planner");
    };
    Ok(ShuffleWrite {
        location: shuffle_location(ctx, query, stage)?,
        inline_bytes: options.shuffle_inline_bytes / shares,
        compression: d_cfg.compression.clone(),
    })
}

/// The URL `stage`'s tasks write their objects under, if they may write any.
fn shuffle_location(ctx: &TaskContext, query: Uuid, stage: usize) -> Result<Option<String>> {
    let extensions = &ctx.session_config().options().extensions;
    let Some(options) = extensions.get::<MapLambdaConfig>() else {
        return internal_err!("no map_lambda options");
    };
    Ok(options.shuffle_location.as_ref().map(|location| {
        let location = location.trim_end_matches('/');
        format!("{location}/{query}/stage-{stage}")
    }))
}

fn shuffled(output: &Output) -> Result<&Shuffled> {
    match &output.shuffled {
        Some(shuffled) => Ok(shuffled),
        None => internal_err!("a shuffle of a task that didn't write one"),
    }
}

/// `ran`'s outputs, its records kept in `calls` if the session collects them.
fn record(
    calls: Option<&StageCalls>,
    stage: usize,
    leaf_stage: Option<usize>,
    tasks: usize,
    start: f64,
    ran: Ran,
) -> Vec<Output> {
    if let Some(calls) = calls {
        calls.push(StageCall {
            stage,
            leaf_stage,
            tasks,
            start,
            end: epoch_seconds(),
            invocations: ran.invocations,
            dispatchers: ran.dispatchers,
            requests: ran.requests,
        });
    }
    ran.outputs
}

/// `plan` broadcasting one copy of its partitions, rather than one for each
/// consumer task, as each is sent the same copy. The node is kept, so the
/// task's metrics line up with its plan's nodes.
fn one_copy(plan: &Arc<dyn ExecutionPlan>) -> Result<Arc<dyn ExecutionPlan>> {
    match plan.downcast_ref::<BroadcastExec>() {
        Some(broadcast) => Ok(Arc::new(BroadcastExec::new(
            Arc::clone(broadcast.input()),
            1,
        ))),
        None => Ok(Arc::clone(plan)),
    }
}

fn task_metrics(outputs: &[Output]) -> Result<Vec<Option<TaskMetrics>>> {
    outputs
        .iter()
        .map(|output| output.metrics.to_task_metrics().map(Some))
        .collect()
}

/// What task `index` of `count` running `plan` reads from other stages, in
/// pre-order.
fn reads(plan: &Arc<dyn ExecutionPlan>, index: usize, count: usize) -> Result<Vec<Read>> {
    let mut reads = Vec::new();
    collect_reads(plan, Some((index, count)), &mut reads)?;
    Ok(reads)
}

fn collect_reads(
    node: &Arc<dyn ExecutionPlan>,
    consumer: Option<(usize, usize)>,
    reads: &mut Vec<Read>,
) -> Result<()> {
    if let Some(boundary) = node.as_network_boundary() {
        let Stage::Remote(stage) = boundary.input_stage() else {
            return internal_err!("a local stage once routed");
        };
        reads.push(Read {
            stage: stage.num,
            kind: if node.is::<NetworkShuffleExec>() {
                ReadKind::Shuffle
            } else if node.is::<NetworkBroadcastExec>() {
                ReadKind::Broadcast
            } else {
                ReadKind::Coalesce
            },
            partitions: node.output_partitioning().partition_count(),
            consumer,
        });
    }
    let union = node.downcast_ref::<ChildrenIsolatorUnionExec>();
    for (i, child) in node.children().into_iter().enumerate() {
        let consumer = match union {
            Some(union) => consumer.and_then(|(index, _)| {
                union
                    .children_in_task(index)
                    .iter()
                    .find(|(c, _)| *c == i)
                    .map(|(_, d)| (d.task_index, d.task_count))
            }),
            None => consumer,
        };
        collect_reads(child, consumer, reads)?;
    }
    Ok(())
}

#[async_trait]
impl RouteTaskHandler for Exchange {
    async fn handle(&self, ev: RouteTaskEvent<'_>) -> Option<Result<RouteTaskEventResponse>> {
        let key = ev.task_key;
        let url = format!(
            "map-lambda://{}/stage-{}/task-{}",
            key.query_id, key.stage_id, key.task_number
        );
        Some(match Url::parse(&url) {
            Ok(url) => ev.dialer.dial(url).await,
            Err(e) => Err(external(e)),
        })
    }
}

#[async_trait]
impl ChannelResolver for Exchange {
    async fn get_worker_client_for_url(&self, _: &Url) -> Result<Box<dyn WorkerChannel>> {
        Ok(Box::new(self.clone()))
    }
}

#[async_trait]
impl WorkerChannel for Exchange {
    async fn coordinator_channel(
        &mut self,
        _: HeaderMap,
        set_plan_request: SetPlanRequest,
        from_coordinator: BoxStream<'static, CoordinatorToWorkerMsg>,
        _: ExecutionPlanMetricsSet,
        _: &Arc<TaskContext>,
    ) -> Result<BoxStream<'static, Result<WorkerToCoordinatorMsg>>> {
        let key = set_plan_request.task_key;
        let task_count = set_plan_request.task_count;
        let run = self.set_plan(set_plan_request)?;
        let (tx, rx) = unbounded();
        {
            let mut reports = run.reports.lock().unwrap();
            reports.resize_with(task_count, || None);
            reports[key.task_number] = Some(tx);
        }
        let this = self.clone();
        let closed = tokio::spawn(async move {
            from_coordinator.for_each(|_| async {}).await;
            this.close_channel(key.query_id).await;
        });
        // A query's result ends only once its tasks' streams have. So this
        // one ends after its channel is closed, and a client that exits when
        // it has its result has deleted its shuffles' objects.
        let closed = stream::once(closed).filter_map(|_| async { None });
        Ok(rx
            .map(|metrics| Ok(WorkerToCoordinatorMsg::TaskMetrics(metrics)))
            .chain(closed)
            .boxed())
    }

    async fn execute_task(
        &mut self,
        _: HeaderMap,
        request: ExecuteTaskRequest,
        _: ExecutionPlanMetricsSet,
        task_ctx: &Arc<TaskContext>,
    ) -> Result<Vec<BoxStream<'static, Result<RecordBatch>>>> {
        let key = request.task_key;
        let query = key.query_id;
        let outputs = self.outputs(query, key.stage_id, Arc::clone(task_ctx));
        let outputs = match outputs.await {
            Ok(outputs) => outputs,
            Err(e) => return Err(self.fail(query, e).await),
        };
        let Some(output) = outputs.get(key.task_number) else {
            return internal_err!("no output from task {}", key.task_number);
        };
        let partitions = request.target_partition_start..request.target_partition_end;
        if let Some(shuffled) = &output.shuffled {
            let producer = &self.plans(query, key.stage_id)?[key.task_number];
            let streams = shuffled.slice(partitions)?.streams(&ShuffleSource {
                location: shuffle_location(task_ctx, query, key.stage_id)?.as_deref(),
                schema: &producer.schema(),
                runtime: &task_ctx.runtime_env(),
                reads: &self.0.reads,
            });
            return Ok(streams
                .into_iter()
                .map(|rows| {
                    let this = self.clone();
                    rows.or_else(move |e| {
                        let this = this.clone();
                        async move { Err(this.fail(query, e).await) }
                    })
                    .boxed()
                })
                .collect());
        }
        partitions
            .map(|p| {
                // A combine task with no leaves to reduce has no state.
                let batches = match output.partitions.get(p) {
                    Some(partition) => worker::decode_batches(partition)?,
                    None => vec![],
                };
                Ok(stream::iter(batches.into_iter().map(Ok)).boxed())
            })
            .collect()
    }

    async fn get_worker_info(&mut self, _: GetWorkerInfoRequest) -> Result<GetWorkerInfoResponse> {
        Ok(GetWorkerInfoResponse {
            version: String::new(),
        })
    }
}
