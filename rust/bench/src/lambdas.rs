//! What dfbench doesn't record of each iteration: its planning time, its
//! Lambdas' time, cold starts and estimated cost, and its result, in a file
//! per query beside dfbench's results.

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
use serde::Serialize;
use std::fs;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

// arm64 list prices in the standard US and EU regions, as map-lambda's cost
// module has them.
const GB_SECOND_USD: f64 = 0.0000133334;
const REQUEST_USD: f64 = 0.20 / 1_000_000.0;

/// A failed iteration's metrics may never all arrive.
const METRICS_WAIT: Duration = Duration::from_secs(30);

/// Each physical plan made, in order: one per iteration, as dfbench plans
/// each once.
pub(crate) type Plans = Arc<Mutex<Vec<Planned>>>;

#[derive(Debug)]
pub(crate) struct Planned {
    elapsed: Duration,
    plan: Option<Arc<dyn ExecutionPlan>>,
    result: Batches,
}

/// Records each plan `builder`'s query planner makes in `plans`.
pub(crate) fn record(mut builder: SessionStateBuilder, plans: &Plans) -> SessionStateBuilder {
    let Some(prev) = std::mem::take(builder.query_planner()) else {
        return builder;
    };
    builder.with_query_planner(Arc::new(Recording {
        prev,
        plans: Arc::clone(plans),
    }))
}

#[derive(Debug)]
struct Recording {
    prev: Arc<dyn QueryPlanner + Send + Sync>,
    plans: Plans,
}

#[async_trait]
impl QueryPlanner for Recording {
    async fn create_physical_plan(
        &self,
        logical_plan: &LogicalPlan,
        session: &dyn Session,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let start = Instant::now();
        let result = Batches::default();
        let plan = self
            .prev
            .create_physical_plan(logical_plan, session)
            .await
            .and_then(|plan| capture(plan, &result));
        self.plans.lock().unwrap().push(Planned {
            elapsed: start.elapsed(),
            plan: plan.as_ref().ok().cloned(),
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

#[derive(Serialize)]
struct QueryLambdas {
    id: String,
    memory_mb: u64,
    iterations: Vec<IterationLambdas>,
}

#[derive(Serialize)]
struct IterationLambdas {
    plan_ms: f64,
    #[serde(flatten)]
    lambdas: Option<Lambdas>,
    cost_usd: Option<f64>,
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
}

/// Writes `<dataset>/lambdas/<branch>/<query>.json` for each query of the run
/// started at `since`, pairing `plans` with its iterations in order.
pub(crate) async fn write(
    dataset: &str,
    since: SystemTime,
    plans: &Plans,
    memory_mb: u64,
) -> Result<()> {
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
    fs::create_dir_all(&dir)?;
    let mut plans = plans.into_iter();
    for result in results {
        let mut query = QueryLambdas {
            id: result.id.clone(),
            memory_mb,
            iterations: vec![],
        };
        for (i, iteration) in result.iterations.iter().enumerate() {
            let planned = plans.next().expect("one plan per iteration");
            let lambdas = match (&iteration.error, planned.plan) {
                (None, Some(plan)) => lambdas(plan).await,
                _ => None,
            };
            let cost_usd = lambdas.as_ref().map(|l| cost_usd(l, memory_mb));
            let plan_ms = planned.elapsed.as_secs_f64() * 1000.0;
            let (result_digest, table) = match iteration.error {
                Some(_) => (None, None),
                None => {
                    let batches = planned.result.lock().unwrap();
                    let (table, digest) = table_and_digest(&batches)?;
                    let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
                    (Some(digest), (rows <= RESULT_ROWS_KEPT).then_some(table))
                }
            };
            if let (Some(l), Some(cost), Some(digest)) = (&lambdas, cost_usd, &result_digest) {
                eprintln!(
                    "Query {} iteration {i} planned in {plan_ms:.1} ms, ran {} Lambdas ({} cold) for {:.1} s, ~${cost:.4}; result {digest}",
                    result.id, l.invocations, l.cold_starts, l.lambda_seconds
                );
            }
            query.iterations.push(IterationLambdas {
                plan_ms,
                lambdas,
                cost_usd,
                result_digest,
                result: table,
            });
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

fn stored_since(dataset: &str, branch: &str, id: &str, since: SystemTime) -> bool {
    let path = dataset_path(dataset)
        .join(RESULTS_DIR)
        .join(branch)
        .join(format!("{id}.json"));
    fs::metadata(path)
        .and_then(|m| m.modified())
        .is_ok_and(|modified| modified >= since)
}

/// The sum over every task of each stage, from the metrics each reports.
async fn lambdas(plan: Arc<dyn ExecutionPlan>) -> Option<Lambdas> {
    let format = DistributedMetricsFormat::Aggregated;
    let rewrite = rewrite_distributed_plan_with_metrics(plan, format);
    let plan = tokio::time::timeout(METRICS_WAIT, rewrite)
        .await
        .ok()?
        .ok()?;
    let mut lambdas = Lambdas::default();
    plan.apply(|node| {
        if let Some(boundary) = node.as_network_boundary()
            && let Stage::Local(stage) = boundary.input_stage()
        {
            for metric in stage.metrics_set.iter() {
                match metric.value() {
                    MetricValue::Time { name, time } if name == "lambda_time" => {
                        lambdas.invocations += 1;
                        lambdas.lambda_seconds += time.value() as f64 / 1e9;
                    }
                    MetricValue::Count { name, count } if name == "lambda_cold_starts" => {
                        lambdas.cold_starts += count.value();
                    }
                    _ => {}
                }
            }
        }
        Ok(TreeNodeRecursion::Continue)
    })
    .ok()?;
    if lambdas.invocations == 0 {
        eprintln!("No task reported its lambda_time: is the deployment older than dflbench?");
        return None;
    }
    Some(lambdas)
}

/// Compute and requests only. A dispatcher's `lambda_time` is its reducing,
/// not its wait for its leaves, which it's billed for too.
fn cost_usd(lambdas: &Lambdas, memory_mb: u64) -> f64 {
    let gb_seconds = lambdas.lambda_seconds * memory_mb as f64 / 1024.0;
    gb_seconds * GB_SECOND_USD + lambdas.invocations as f64 * REQUEST_USD
}
