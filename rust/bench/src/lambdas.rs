//! What dfbench doesn't record of each iteration: its planning time, each
//! stage's map-lambda call, its Lambdas' time, cold starts and estimated
//! cost, and its result, in files per query beside dfbench's results.

use crate::capture::{Batches, CaptureExec, table_and_digest};
use async_trait::async_trait;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::error::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::execution::context::QueryPlanner;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::metrics::MetricValue;
use datafusion::physical_plan::{ExecutionPlan, replace_children_if_necessary};
use datafusion_distributed::{
    DistributedExec, DistributedMetricsFormat, NetworkBoundaryExt, Stage,
    rewrite_distributed_plan_with_metrics,
};
use datafusion_distributed_benchmarks::RESULTS_DIR;
use datafusion_distributed_benchmarks::results::{BenchResult, dataset_path, get_current_branch};
use datafusion_distributed_lambda::{StageCall, StageCalls};
use serde::Serialize;
use serde_json::Value;
use std::collections::HashMap;
use std::fs;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

// arm64 and S3 Standard list prices in the standard US and EU regions, as
// map-lambda's cost module has them.
const GB_SECOND_USD: f64 = 0.0000133334;
const REQUEST_USD: f64 = 0.20 / 1_000_000.0;
const S3_GET_USD: f64 = 0.0004 / 1000.0;
const S3_PUT_USD: f64 = 0.005 / 1000.0;
const S3_LIST_USD: f64 = 0.005 / 1000.0;

/// A failed iteration's metrics may never all arrive.
const METRICS_WAIT: Duration = Duration::from_secs(30);

/// Each physical plan made, in order: one per iteration, as dfbench plans
/// each once.
pub(crate) type Plans = Arc<Mutex<Vec<Planned>>>;

#[derive(Debug)]
pub(crate) struct Planned {
    /// Epoch seconds.
    start: f64,
    elapsed: Duration,
    plan: Option<Arc<dyn ExecutionPlan>>,
    /// The stage calls made running it.
    calls: Vec<StageCall>,
    result: Batches,
}

/// Records each plan `builder`'s query planner makes in `plans`, with the
/// stage calls `calls` collects running it.
pub(crate) fn record(
    mut builder: SessionStateBuilder,
    plans: &Plans,
    calls: &Arc<StageCalls>,
) -> SessionStateBuilder {
    builder
        .config()
        .get_or_insert_default()
        .set_extension(Arc::clone(calls));
    let Some(prev) = std::mem::take(builder.query_planner()) else {
        return builder;
    };
    builder.with_query_planner(Arc::new(Recording {
        prev,
        plans: Arc::clone(plans),
        calls: Arc::clone(calls),
    }))
}

#[derive(Debug)]
struct Recording {
    prev: Arc<dyn QueryPlanner + Send + Sync>,
    plans: Plans,
    calls: Arc<StageCalls>,
}

#[async_trait]
impl QueryPlanner for Recording {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // dfbench runs one plan at a time, so the calls so far were the last one's.
        finish_last(&self.plans, &self.calls);
        let start = epoch_seconds();
        let started = Instant::now();
        let result = Batches::default();
        let plan = self
            .prev
            .create_physical_plan(logical_plan, session)
            .await
            .and_then(|plan| capture(plan, &result));
        self.plans.lock().unwrap().push(Planned {
            start,
            elapsed: started.elapsed(),
            plan: plan.as_ref().ok().cloned(),
            calls: vec![],
            result,
        });
        plan
    }
}

/// Under a `DistributedExec`, which must stay the root for its metrics to be
/// read.
fn capture(plan: Arc<dyn ExecutionPlan>, result: &Batches) -> Result<Arc<dyn ExecutionPlan>> {
    let wrap = |plan| Arc::new(CaptureExec::new(plan, Arc::clone(result))) as Arc<_>;
    if plan.is::<DistributedExec>() {
        let head = Arc::clone(plan.children()[0]);
        return replace_children_if_necessary(plan, vec![wrap(head)]);
    }
    Ok(wrap(plan))
}

fn finish_last(plans: &Plans, calls: &StageCalls) {
    let calls = calls.take();
    if let Some(last) = plans.lock().unwrap().last_mut() {
        last.calls.extend(calls);
    }
}

#[derive(Serialize)]
struct QueryLambdas {
    id: String,
    memory_mb: u64,
    iterations: Vec<IterationLambdas>,
}

#[derive(Serialize)]
struct IterationLambdas {
    /// dfbench's, from before planning to the last row.
    elapsed_ms: f64,
    plan_ms: f64,
    #[serde(flatten)]
    lambdas: Option<Lambdas>,
    cost_usd: Option<f64>,
    stages: Vec<StageSummary>,
    /// From the last call's end to the last row: the client's head.
    after_ms: Option<f64>,
    /// Of the result as a table, to compare runs by.
    result_digest: Option<String>,
    /// The result as a table, if it has at most `RESULT_ROWS_KEPT` rows.
    result: Option<String>,
}

const RESULT_ROWS_KEPT: usize = 100;

#[derive(Default, Serialize)]
struct Lambdas {
    invocations: usize,
    cold_starts: usize,
    lambda_seconds: f64,
    /// The workers' S3 requests: `None` from a deployment that doesn't count
    /// them.
    s3_gets: Option<usize>,
    s3_puts: Option<usize>,
    s3_lists: Option<usize>,
    /// The bytes the workers wrote to shuffles and broadcasts, if any did.
    shuffle_bytes_written: Option<usize>,
    /// And read from them, which is more for a broadcast.
    shuffle_bytes_read: Option<usize>,
}

/// One stage call, seen from the client and from its dispatchers and
/// workers. Durations in milliseconds.
#[derive(Serialize)]
struct StageSummary {
    stage: usize,
    leaf_stage: Option<usize>,
    tasks: usize,
    /// When the client started the call, from the start of planning.
    from_ms: f64,
    /// The call, from the client.
    call_ms: f64,
    dispatchers: usize,
    dispatchers_cold: usize,
    /// Each dispatcher's request body, in KB.
    request_kb: Option<Spread>,
    /// From the call's start to each dispatcher's response beginning.
    responded_ms: Option<Spread>,
    /// From the call's start to each worker's invoke.
    worker_start_ms: Option<Spread>,
    /// Each dispatcher's, from its first invoke to its last output.
    dispatcher_ms: Option<Spread>,
    /// Each worker invocation, from its dispatcher's invoke to its response.
    invoke_ms: Option<Spread>,
    /// Each worker's time in its Lambda (`lambda_time`).
    worker_ms: Option<Spread>,
    /// Each dispatcher's time combining its workers' outputs, for a combine.
    combine_ms: Option<Spread>,
}

#[derive(Serialize)]
struct Spread {
    min: f64,
    p50: f64,
    max: f64,
}

impl Spread {
    fn of(mut values: Vec<f64>) -> Option<Self> {
        if values.is_empty() {
            return None;
        }
        values.sort_by(f64::total_cmp);
        Some(Self {
            min: values[0],
            p50: values[values.len() / 2],
            max: values[values.len() - 1],
        })
    }
}

impl std::fmt::Display for Spread {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "min {:.0} p50 {:.0} max {:.0}",
            self.min, self.p50, self.max
        )
    }
}

/// Writes, for each query of the run started at `since`, pairing `plans` with
/// its iterations in order, `<dataset>/lambdas/<branch>/<query>.json`, and
/// map-lambda's records of each iteration's calls as JSONL in
/// `<dataset>/lambdas/<branch>/<query>/`.
pub(crate) async fn write(
    dataset: &str,
    since: SystemTime,
    plans: &Plans,
    calls: &StageCalls,
    memory_mb: u64,
) -> Result<()> {
    finish_last(plans, calls);
    let branch = get_current_branch();
    let results: Vec<_> = BenchResult::load_many(dataset, &branch)
        .into_iter()
        .filter(|result| stored_since(dataset, &branch, &result.id, since))
        .collect();
    let plans = std::mem::take(&mut *plans.lock().unwrap());
    let iterations: usize = results.iter().map(|r| r.iterations.len()).sum();
    if plans.len() != iterations {
        eprintln!(
            "Not writing the Lambdas' metrics: {} plans for {iterations} iterations",
            plans.len()
        );
        return Ok(());
    }

    let dir = dataset_path(dataset).join("lambdas").join(&branch);
    let mut plans = plans.into_iter();
    for result in results {
        let records = dir.join(&result.id);
        fs::create_dir_all(&records)?;
        let mut query = QueryLambdas {
            id: result.id.clone(),
            memory_mb,
            iterations: vec![],
        };
        for (i, iteration) in result.iterations.iter().enumerate() {
            let planned = plans.next().expect("one plan per iteration");
            write_records(&records, i, &planned.calls)?;
            let tasks = match (&iteration.error, &planned.plan) {
                (None, Some(plan)) => task_metrics(Arc::clone(plan)).await,
                _ => None,
            };
            let lambdas = tasks.as_ref().map(TaskMetrics::lambdas);
            let cost_usd = lambdas.as_ref().map(|l| cost_usd(l, memory_mb));
            let stages: Vec<_> = planned
                .calls
                .iter()
                .map(|call| summarize(call, planned.start, tasks.as_ref()))
                .collect();
            let elapsed_ms = iteration.elapsed.as_secs_f64() * 1000.0;
            let after_ms = planned
                .calls
                .iter()
                .map(|c| c.end)
                .reduce(f64::max)
                .map(|end| elapsed_ms - (end - planned.start) * 1000.0);
            let (result_digest, table) = match iteration.error {
                Some(_) => (None, None),
                None => {
                    let batches = planned.result.lock().unwrap();
                    let (table, digest) = table_and_digest(&batches)?;
                    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                    (Some(digest), (rows <= RESULT_ROWS_KEPT).then_some(table))
                }
            };
            let summary = IterationLambdas {
                elapsed_ms,
                plan_ms: planned.elapsed.as_secs_f64() * 1000.0,
                lambdas,
                cost_usd,
                stages,
                after_ms,
                result_digest,
                result: table,
            };
            if iteration.error.is_none() {
                print(&result.id, i, &summary);
            }
            query.iterations.push(summary);
        }
        let mut digests: Vec<_> = query
            .iterations
            .iter()
            .filter_map(|i| i.result_digest.as_deref())
            .collect();
        digests.dedup();
        if digests.len() > 1 {
            eprintln!(
                "Query {} returned different results across iterations: {}",
                result.id,
                digests.join(", ")
            );
        }
        let json = serde_json::to_string_pretty(&query).expect("serializable");
        fs::write(dir.join(format!("{}.json", result.id)), json)?;
    }
    Ok(())
}

fn print(id: &str, i: usize, s: &IterationLambdas) {
    let mut line = format!(
        "Query {id} iteration {i}: {:.0} ms; planned in {:.1} ms",
        s.elapsed_ms, s.plan_ms
    );
    if let (Some(l), Some(cost)) = (&s.lambdas, s.cost_usd) {
        line += &format!(
            "; {} Lambdas ({} cold) for {:.1} s",
            l.invocations, l.cold_starts, l.lambda_seconds
        );
        if let Some(gets) = l.s3_gets {
            line += &format!(", {gets} S3 GETs");
        }
        if let Some(puts) = l.s3_puts.filter(|puts| *puts > 0) {
            line += &format!(", {puts} S3 PUTs");
        }
        if let Some(bytes) = l.shuffle_bytes_written {
            line += &format!(", {:.1} MB shuffled", bytes as f64 / 1e6);
        }
        line += &format!(", ~${cost:.4}");
    }
    if let Some(digest) = &s.result_digest {
        line += &format!("; result {digest}");
    }
    eprintln!("{line}");
    for stage in &s.stages {
        let workers = match stage.leaf_stage {
            Some(leaf) => format!("stage {leaf}'s {} tasks", stage.tasks),
            None => format!("{} tasks", stage.tasks),
        };
        eprintln!(
            "  stage {} ({workers}, {} dispatchers, {} cold): from {:.0} ms, call {:.0} ms",
            stage.stage, stage.dispatchers, stage.dispatchers_cold, stage.from_ms, stage.call_ms
        );
        for (name, spread) in [
            ("requests (KB)", &stage.request_kb),
            ("responses from (ms)", &stage.responded_ms),
            ("worker starts from (ms)", &stage.worker_start_ms),
            ("dispatchers (ms)", &stage.dispatcher_ms),
            ("invokes (ms)", &stage.invoke_ms),
            ("workers (ms)", &stage.worker_ms),
            ("combines (ms)", &stage.combine_ms),
        ] {
            if let Some(spread) = spread {
                eprintln!("    {name:<23} {spread}");
            }
        }
    }
    if let Some(after) = s.after_ms {
        eprintln!("  after the last call: {after:.0} ms");
    }
}

fn summarize(call: &StageCall, plan_start: f64, tasks: Option<&TaskMetrics>) -> StageSummary {
    let worker_stage = call.leaf_stage.unwrap_or(call.stage);
    let times = |stage| {
        tasks
            .and_then(|t| t.lambda_ms.get(&stage))
            .and_then(|ms| Spread::of(ms.clone()))
    };
    StageSummary {
        stage: call.stage,
        leaf_stage: call.leaf_stage,
        tasks: call.tasks,
        from_ms: (call.start - plan_start) * 1000.0,
        call_ms: (call.end - call.start) * 1000.0,
        dispatchers: call.dispatchers.len(),
        dispatchers_cold: call
            .dispatchers
            .iter()
            .filter(|d| d.record.cold == Some(true))
            .count(),
        request_kb: Spread::of(
            call.requests
                .iter()
                .map(|r| r.bytes as f64 / 1000.0)
                .collect(),
        ),
        responded_ms: Spread::of(
            call.requests
                .iter()
                .map(|r| (r.responded - call.start) * 1000.0)
                .collect(),
        ),
        worker_start_ms: Spread::of(
            call.invocations
                .iter()
                .map(|r| (r.record.invoke_start - call.start) * 1000.0)
                .collect(),
        ),
        dispatcher_ms: Spread::of(
            call.dispatchers
                .iter()
                .map(|d| d.record.elapsed_ms)
                .collect(),
        ),
        invoke_ms: Spread::of(
            call.invocations
                .iter()
                .map(|r| (r.record.invoke_end - r.record.invoke_start) * 1000.0)
                .collect(),
        ),
        worker_ms: times(worker_stage),
        combine_ms: call.leaf_stage.and_then(|_| times(call.stage)),
    }
}

/// map-lambda's records of iteration `i`'s calls, as
/// `<i>-invocations.jsonl` and `<i>-dispatchers.jsonl`, and the client's of
/// its dispatchers' requests as `<i>-requests.jsonl`, each numbered by its
/// call within the iteration as `call`, with its `stage` and whether it was a
/// `combine`, so map-lambda's stats, timeline and cost modules read them as
/// their own.
fn write_records(dir: &Path, i: usize, calls: &[StageCall]) -> Result<()> {
    let mut invocations = String::new();
    let mut dispatchers = String::new();
    let mut requests = String::new();
    for (number, call) in calls.iter().enumerate() {
        let line = |out: &mut String, record: Value| {
            let mut record = record;
            record["call"] = number.into();
            record["stage"] = call.stage.into();
            record["combine"] = call.leaf_stage.is_some().into();
            *out += &record.to_string();
            *out += "\n";
        };
        for r in &call.invocations {
            line(
                &mut invocations,
                serde_json::to_value(r).expect("serializable"),
            );
        }
        for r in &call.dispatchers {
            line(
                &mut dispatchers,
                serde_json::to_value(r).expect("serializable"),
            );
        }
        for r in &call.requests {
            line(
                &mut requests,
                serde_json::to_value(r).expect("serializable"),
            );
        }
    }
    fs::write(dir.join(format!("{i}-invocations.jsonl")), invocations)?;
    fs::write(dir.join(format!("{i}-dispatchers.jsonl")), dispatchers)?;
    fs::write(dir.join(format!("{i}-requests.jsonl")), requests)?;
    Ok(())
}

fn stored_since(dataset: &str, branch: &str, id: &str, since: SystemTime) -> bool {
    let path = dataset_path(dataset)
        .join(RESULTS_DIR)
        .join(branch)
        .join(format!("{id}.json"));
    fs::metadata(path)
        .and_then(|m| m.modified())
        .is_ok_and(|modified| modified >= since)
}

fn epoch_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0.0, |d| d.as_secs_f64())
}

/// What each task reported of itself, by stage.
struct TaskMetrics {
    /// Each task's `lambda_time`, in milliseconds.
    lambda_ms: HashMap<usize, Vec<f64>>,
    cold_starts: usize,
    s3_gets: Option<usize>,
    s3_puts: Option<usize>,
    s3_lists: Option<usize>,
    shuffle_bytes_written: Option<usize>,
    shuffle_bytes_read: Option<usize>,
}

impl TaskMetrics {
    fn lambdas(&self) -> Lambdas {
        let all = self.lambda_ms.values().flatten();
        Lambdas {
            invocations: all.clone().count(),
            cold_starts: self.cold_starts,
            lambda_seconds: all.sum::<f64>() / 1000.0,
            s3_gets: self.s3_gets,
            s3_puts: self.s3_puts,
            s3_lists: self.s3_lists,
            shuffle_bytes_written: self.shuffle_bytes_written,
            shuffle_bytes_read: self.shuffle_bytes_read,
        }
    }
}

async fn task_metrics(plan: Arc<dyn ExecutionPlan>) -> Option<TaskMetrics> {
    let format = DistributedMetricsFormat::Aggregated;
    let rewrite = rewrite_distributed_plan_with_metrics(plan, format);
    let plan = tokio::time::timeout(METRICS_WAIT, rewrite)
        .await
        .ok()?
        .ok()?;
    let mut tasks = TaskMetrics {
        lambda_ms: HashMap::new(),
        cold_starts: 0,
        s3_gets: None,
        s3_puts: None,
        s3_lists: None,
        shuffle_bytes_written: None,
        shuffle_bytes_read: None,
    };
    plan.apply(|node| {
        if let Some(boundary) = node.as_network_boundary()
            && let Stage::Local(stage) = boundary.input_stage()
        {
            for metric in stage.metrics_set.iter() {
                match metric.value() {
                    MetricValue::Time { name, time } if name == "lambda_time" => {
                        let ms = time.value() as f64 / 1e6;
                        tasks.lambda_ms.entry(stage.num).or_default().push(ms);
                    }
                    MetricValue::Count { name, count } => {
                        let total = match name.as_ref() {
                            "lambda_cold_starts" => {
                                tasks.cold_starts += count.value();
                                continue;
                            }
                            "s3_gets" => &mut tasks.s3_gets,
                            "s3_puts" => &mut tasks.s3_puts,
                            "s3_lists" => &mut tasks.s3_lists,
                            "shuffle_bytes_written" => &mut tasks.shuffle_bytes_written,
                            "shuffle_bytes_read" => &mut tasks.shuffle_bytes_read,
                            _ => continue,
                        };
                        *total = Some(total.unwrap_or(0) + count.value());
                    }
                    _ => {}
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .ok()?;
    if tasks.lambda_ms.is_empty() {
        eprintln!("No task reported its lambda_time: is the deployment older than dflbench?");
        return None;
    }
    Some(tasks)
}

/// A dispatcher's `lambda_time` is its combining, not its wait for its
/// workers, which it's billed for too.
fn cost_usd(lambdas: &Lambdas, memory_mb: u64) -> f64 {
    let gb_seconds = lambdas.lambda_seconds * memory_mb as f64 / 1024.0;
    gb_seconds * GB_SECOND_USD
        + lambdas.invocations as f64 * REQUEST_USD
        + lambdas.s3_gets.unwrap_or(0) as f64 * S3_GET_USD
        + lambdas.s3_puts.unwrap_or(0) as f64 * S3_PUT_USD
        + lambdas.s3_lists.unwrap_or(0) as f64 * S3_LIST_USD
}
