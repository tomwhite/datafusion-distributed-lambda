//! A session that plans with DFD and runs each stage on map-lambda, as
//! [`MapLambdaExt::with_map_lambda_planner`] sets it up.

use crate::exchange::Exchange;
use crate::reduction_tree::ReductionTree;
use crate::{Backend, OnLambda};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{Result, extensions_options, internal_err, not_impl_err, plan_err};
use datafusion::config::{ConfigExtension, ConfigOptions};
use datafusion::datasource::memory::{DataSourceExec, MemorySourceConfig};
use datafusion::datasource::physical_plan::FileScanConfig;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::empty::EmptyExec;
use datafusion::physical_plan::explain::ExplainExec;
use datafusion::physical_plan::placeholder_row::PlaceholderRowExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::streaming::StreamingTableExec;
use datafusion::prelude::SessionConfig;
use datafusion_distributed::{
    DesiredTaskCountEvent, DesiredTaskCountEventResponse, DistributedConfig, DistributedExt,
    DistributedLeafExec, NetworkBoundaryExt, NetworkBroadcastExec, NetworkCoalesceExec,
    NetworkShuffleExec, SessionStateBuilderExt,
};
use object_store::path::Path;
use std::sync::Arc;
use url::Url;

extensions_options! {
    /// map-lambda's options, set as `map_lambda.*`.
    pub struct MapLambdaConfig {
        /// The combine stage's tasks: how many dispatchers. At least two, as
        /// DFD folds a one-task stage into the stage above it.
        pub dispatchers: usize, default = 2
        /// Whether an aggregate of one scan is combined by the dispatchers, in
        /// a tree, and finished in the client. That suits few groups, as each
        /// dispatcher returns all of its own in one Lambda response, of at
        /// most 6 MB. Otherwise the groups are shuffled, as any other
        /// aggregate's are, and finished by a stage of Lambdas.
        pub reduction_tree: bool, default = true
        /// The project the lambdas were deployed as, which prefixes their
        /// names on AWS. Must match the project in
        /// `datafusion_distributed_lambda/deploy.toml`.
        pub project: String, default = "datafusion-distributed-lambda".to_string()
        /// A `cargo lambda watch` to call, such as `http://localhost:9000`,
        /// rather than AWS.
        pub endpoint_url: Option<String>, default = None
        /// Where a shuffle's rows are written on their way from one stage to
        /// the next, such as `s3://<bucket>/dfl-shuffle/`. Unset, a query
        /// that shuffles rows is refused. The rows of a broadcast, a table
        /// sent whole to every task of a join, are written here too, and
        /// unset, pass through the client.
        pub shuffle_location: Option<String>, default = None
        /// The most bytes one shuffle may pass through the client, rather
        /// than by `shuffle_location`. Each of a stage's tasks has an equal
        /// share, and writes its rows to `shuffle_location` if they're over
        /// it. If all the rows have one key, one task is sent them all, a
        /// third larger in base64, from every shuffle it reads. Lambda takes
        /// at most 6 MiB, so the default leaves room for four. For a
        /// broadcast, the bytes sent to every task count.
        pub shuffle_inline_bytes: usize, default = 1024 * 1024
    }
}

impl ConfigExtension for MapLambdaConfig {
    const PREFIX: &'static str = "map_lambda";
}

impl MapLambdaConfig {
    fn ensure_in_config(cfg: &mut SessionConfig) {
        let extensions = &mut cfg.options_mut().extensions;
        if extensions.get::<Self>().is_none() {
            extensions.insert(Self::default());
        }
    }
}

pub trait MapLambdaExt: Sized {
    /// Plan with DFD, and run each stage on Lambda. The leaf stage's tasks
    /// are DFD's `max_tasks_per_stage`, which must be set. A query that
    /// can't run this way is refused while it's planned.
    fn with_map_lambda_planner(self) -> Self;

    /// Sets [`MapLambdaConfig::dispatchers`].
    fn with_map_lambda_dispatchers(self, dispatchers: usize) -> Result<Self>;

    /// Sets [`MapLambdaConfig::reduction_tree`].
    fn with_map_lambda_reduction_tree(self, reduction_tree: bool) -> Result<Self>;

    /// Sets [`MapLambdaConfig::project`].
    fn with_map_lambda_project(self, project: &str) -> Result<Self>;

    /// Sets [`MapLambdaConfig::endpoint_url`].
    fn with_map_lambda_endpoint_url(self, endpoint_url: &str) -> Result<Self>;

    /// Sets [`MapLambdaConfig::shuffle_location`].
    fn with_map_lambda_shuffle_location(self, shuffle_location: &str) -> Result<Self>;

    /// Sets [`MapLambdaConfig::shuffle_inline_bytes`].
    fn with_map_lambda_shuffle_inline_bytes(self, shuffle_inline_bytes: usize) -> Result<Self>;
}

impl MapLambdaExt for SessionStateBuilder {
    fn with_map_lambda_planner(self) -> Self {
        with_planner(self, Arc::new(OnLambda::default()))
    }

    fn with_map_lambda_dispatchers(self, dispatchers: usize) -> Result<Self> {
        Ok(set(self, |options| options.dispatchers = dispatchers))
    }

    fn with_map_lambda_reduction_tree(self, reduction_tree: bool) -> Result<Self> {
        Ok(set(self, |options| options.reduction_tree = reduction_tree))
    }

    fn with_map_lambda_project(self, project: &str) -> Result<Self> {
        Ok(set(self, |options| options.project = project.to_string()))
    }

    fn with_map_lambda_endpoint_url(self, endpoint_url: &str) -> Result<Self> {
        Ok(set(self, |options| {
            options.endpoint_url = Some(endpoint_url.to_string())
        }))
    }

    fn with_map_lambda_shuffle_location(self, shuffle_location: &str) -> Result<Self> {
        Ok(set(self, |options| {
            options.shuffle_location = Some(shuffle_location.to_string())
        }))
    }

    fn with_map_lambda_shuffle_inline_bytes(self, shuffle_inline_bytes: usize) -> Result<Self> {
        Ok(set(self, |options| {
            options.shuffle_inline_bytes = shuffle_inline_bytes
        }))
    }
}

fn set(
    mut builder: SessionStateBuilder,
    change: impl FnOnce(&mut MapLambdaConfig),
) -> SessionStateBuilder {
    let cfg = builder.config().get_or_insert_default();
    MapLambdaConfig::ensure_in_config(cfg);
    if let Some(options) = cfg.options_mut().extensions.get_mut::<MapLambdaConfig>() {
        change(options);
    }
    builder
}

/// The `distributed.two_step_shuffle_fanout_threshold` that makes every
/// shuffle direct, its consumers reading every producer. For a shuffle of more
/// partitions than the threshold, DFD plans a two-step one, whose partitions
/// are laid out in a way that [`Exchange`] doesn't read.
const DIRECT_SHUFFLES: usize = usize::MAX;

/// DFD's planner, set up to run each stage with `backend`.
pub(crate) fn with_planner(
    builder: SessionStateBuilder,
    backend: Arc<dyn Backend>,
) -> SessionStateBuilder {
    let exchange = Exchange::new(backend);
    let mut builder = builder
        .with_physical_optimizer_rule(Arc::new(ReductionTree))
        .with_distributed_planner()
        .with_distributed_desired_task_count_handler(file_scan_tasks)
        .with_distributed_channel_resolver(exchange.clone())
        .with_distributed_route_task_handler(exchange);
    let cfg = builder.config().get_or_insert_default();
    MapLambdaConfig::ensure_in_config(cfg);
    if let Some(d_cfg) = cfg.options_mut().extensions.get_mut::<DistributedConfig>() {
        d_cfg.two_step_shuffle_fanout_threshold = DIRECT_SHUFFLES;
    }
    let prev = std::mem::take(builder.query_planner());
    builder.with_query_planner(Arc::new(MapLambdaQueryPlanner { prev }))
}

/// Whether the session's [`MapLambdaConfig::reduction_tree`] is on.
pub(crate) fn reduction_tree(options: &ConfigOptions) -> bool {
    let map_lambda = options.extensions.get::<MapLambdaConfig>();
    map_lambda.is_some_and(|options| options.reduction_tree)
}

/// The leaf stage's tasks, and the combine stage's, for a session set up
/// [`MapLambdaExt::with_map_lambda_planner`].
pub(crate) fn tasks(options: &ConfigOptions) -> Result<(usize, usize)> {
    let (Some(d_cfg), Some(map_lambda)) = (
        options.extensions.get::<DistributedConfig>(),
        options.extensions.get::<MapLambdaConfig>(),
    ) else {
        return internal_err!("a session not set up with_map_lambda_planner");
    };
    if d_cfg.max_tasks_per_stage == 0 {
        return plan_err!("set distributed.max_tasks_per_stage: the leaf stage's tasks");
    }
    if map_lambda.dispatchers < 2 {
        return not_impl_err!("a combine stage of fewer than two dispatchers");
    }
    Ok((d_cfg.max_tasks_per_stage, map_lambda.dispatchers))
}

/// Whether `plan` reads anything, so needs its stages' tasks: other
/// statements, such as `SET` or `CREATE EXTERNAL TABLE`, are planned too.
pub(crate) fn scans(plan: &Arc<dyn ExecutionPlan>) -> Result<bool> {
    plan.exists(|node| Ok(is_scan(node)))
}

/// Whether `node` reads data: any leaf, such as a `DataSourceExec` or an
/// extension's own scan, but those whose rows are already in the client,
/// such as `EXPLAIN`'s plan text, `VALUES` or `information_schema`.
pub(crate) fn is_scan(node: &Arc<dyn ExecutionPlan>) -> bool {
    let in_client = node.is::<EmptyExec>()
        || node.is::<PlaceholderRowExec>()
        || node.is::<ExplainExec>()
        || node.is::<StreamingTableExec>()
        || node
            .downcast_ref::<DataSourceExec>()
            .is_some_and(|d| d.data_source().is::<MemorySourceConfig>());
    let leaf = node.children().is_empty() && !in_client;
    leaf || node.is::<DistributedLeafExec>()
}

/// DFD's planner, then refusing what can't run.
#[derive(Debug)]
struct MapLambdaQueryPlanner {
    prev: Option<Arc<dyn QueryPlanner + Send + Sync>>,
}

#[async_trait]
impl QueryPlanner for MapLambdaQueryPlanner {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let Some(prev) = &self.prev else {
            return internal_err!("no distributed planner to wrap");
        };
        let plan = prev.create_physical_plan(logical_plan, session).await?;
        refuse_what_cant_run(&plan, session)?;
        Ok(plan)
    }
}

/// Refuses a plan whose head would scan anything, as the client runs it,
/// or whose stages meet in a way [`Exchange`] can't run. Without a
/// `shuffle_location`, a shuffle passes through the client, so only partial
/// aggregates may be shuffled, not rows.
fn refuse_what_cant_run(plan: &Arc<dyn ExecutionPlan>, session: &dyn Session) -> Result<()> {
    let extensions = &session.config_options().extensions;
    let two_step_threshold = extensions
        .get::<DistributedConfig>()
        .map(|d_cfg| d_cfg.two_step_shuffle_fanout_threshold);
    let location = extensions
        .get::<MapLambdaConfig>()
        .and_then(|options| options.shuffle_location.as_deref());
    plan.apply(|node| {
        let supported = node.is::<NetworkCoalesceExec>()
            || node.is::<NetworkShuffleExec>()
            || node.is::<NetworkBroadcastExec>();
        if node.is_network_boundary() && !supported {
            return not_impl_err!("{} between stages", node.name());
        }
        if let (true, Some(location)) = (node.is::<NetworkBroadcastExec>(), location) {
            check_shuffle_location(location, session)?;
        }
        if node.is::<NetworkShuffleExec>() {
            if two_step_threshold != Some(DIRECT_SHUFFLES) {
                return not_impl_err!(
                    "a two-step shuffle, which distributed.two_step_shuffle_fanout_threshold \
                     asks for: leave it unset"
                );
            }
            match location {
                Some(location) => check_shuffle_location(location, session)?,
                None if shuffles_partial_aggregate(node) => {}
                None => {
                    return not_impl_err!(
                        "a shuffle of rows, which would pass through the client: \
                         set map_lambda.shuffle_location"
                    );
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })?;
    let mut scans_in_head = false;
    plan.apply(|node| {
        if node.is_network_boundary() {
            return Ok(TreeNodeRecursion::Jump);
        }
        scans_in_head = is_scan(node);
        Ok(match scans_in_head {
            true => TreeNodeRecursion::Stop,
            false => TreeNodeRecursion::Continue,
        })
    })?;
    if scans_in_head {
        return not_impl_err!("a plan whose head scans, which the client would run");
    }
    Ok(())
}

/// Refuses a location that tasks can't add their objects' names to, or that
/// the client, which deletes the objects, has no object store for.
fn check_shuffle_location(location: &str, session: &dyn Session) -> Result<()> {
    let url = match Url::parse(location) {
        Ok(url) => url,
        Err(e) => {
            return plan_err!("map_lambda.shuffle_location is {location}, not a URL: {e}");
        }
    };
    // Names added after either wouldn't be part of the path, so every task
    // would write the same object.
    if url.query().is_some() || url.fragment().is_some() {
        return plan_err!("map_lambda.shuffle_location is {location}, which has a ? or #");
    }
    // An object store's paths have no empty segments, as `a//b` does.
    if let Err(e) = Path::from_url_path(url.path().trim_end_matches('/')) {
        return plan_err!("map_lambda.shuffle_location is {location}, not a usable path: {e}");
    }
    let stores = &session.runtime_env().object_store_registry;
    if let Err(e) = stores.get_store(&url) {
        return plan_err!(
            "map_lambda.shuffle_location is {location}, which this session can't access. \
             Register an object store for it, as creating a table in the same bucket does \
             in dfl: {e}"
        );
    }
    Ok(())
}

/// Whether `shuffle`'s producer stage hashes a partial aggregate's output.
fn shuffles_partial_aggregate(shuffle: &Arc<dyn ExecutionPlan>) -> bool {
    let [producer] = shuffle.children()[..] else {
        return false;
    };
    producer
        .downcast_ref::<RepartitionExec>()
        .and_then(|r| r.input().downcast_ref::<AggregateExec>())
        .is_some_and(|a| *a.mode() == AggregateMode::Partial)
}

/// A file scan's stage at `max_tasks_per_stage`, however few bytes it reads,
/// rather than the one task DFD would fold into the head.
fn file_scan_tasks(ev: DesiredTaskCountEvent) -> Option<Result<DesiredTaskCountEventResponse>> {
    let scan = ev.plan.downcast_ref::<DataSourceExec>()?;
    scan.data_source().downcast_ref::<FileScanConfig>()?;
    let d_cfg = ev
        .session_config
        .options()
        .extensions
        .get::<DistributedConfig>()?;
    Some(Ok(DesiredTaskCountEventResponse::soft(
        d_cfg.max_tasks_per_stage,
    )))
}
