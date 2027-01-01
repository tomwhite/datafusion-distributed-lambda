//! What DataFusion records running a task, carried back to the client in the
//! form DFD's coordinator takes from its own workers.

use crate::s3::Requests;
use base64::prelude::*;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::{Count, Metric, MetricValue, MetricsSet, Time};
use datafusion_distributed::{TaskMetrics, decode_metrics_set, encode_metrics_set};
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

/// A task's metrics, each set encoded for JSON.
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct Metrics {
    /// Each plan node's, in pre-order: the order DFD's coordinator matches
    /// them to its own plan's nodes in. Empty for a task that never ran.
    #[serde(default)]
    pub nodes: Vec<String>,
    /// The task's own, as a whole.
    #[serde(default)]
    pub task: Option<String>,
}

impl Metrics {
    pub(crate) fn new(nodes: &[MetricsSet], task: &MetricsSet) -> Result<Self> {
        Ok(Self {
            nodes: nodes.iter().map(encode).collect::<Result<_>>()?,
            task: Some(encode(task)?),
        })
    }

    /// As DFD's coordinator takes them from a worker.
    pub fn to_task_metrics(&self) -> Result<TaskMetrics> {
        Ok(TaskMetrics {
            pre_order_plan_metrics: self
                .nodes
                .iter()
                .map(|n| decode(n))
                .collect::<Result<_>>()?,
            task_metrics: match &self.task {
                Some(task) => decode(task)?,
                None => MetricsSet::new(),
            },
        })
    }
}

fn encode(metrics: &MetricsSet) -> Result<String> {
    Ok(BASE64_STANDARD.encode(encode_metrics_set(metrics)?))
}

fn decode(metrics: &str) -> Result<MetricsSet> {
    let bytes = BASE64_STANDARD
        .decode(metrics)
        .map_err(|e| DataFusionError::External(e.into()))?;
    decode_metrics_set(&bytes)
}

/// Each node's metrics in `plan`, in pre-order, aggregated by name as DFD's
/// workers do by default. `plan` has no network boundaries left, so this
/// visits the nodes DFD's walk does, which stops at them.
pub(crate) fn plan_metrics(plan: &Arc<dyn ExecutionPlan>) -> Result<Vec<MetricsSet>> {
    let mut nodes = vec![];
    plan.apply(|node| {
        nodes.push(node.metrics().unwrap_or_default().aggregate_by_name());
        Ok(TreeNodeRecursion::Continue)
    })?;
    Ok(nodes)
}

/// Adds `more`, another run of the same plan's nodes, to `nodes`.
pub(crate) fn add_plan_metrics(nodes: &mut Vec<MetricsSet>, more: Vec<MetricsSet>) {
    if nodes.is_empty() {
        *nodes = more;
        return;
    }
    for (node, more) in nodes.iter_mut().zip(more) {
        for metric in more.iter() {
            node.push(Arc::clone(metric));
        }
    }
}

/// The bytes of shuffles, or of broadcasts, that a task read and wrote, as
/// they were encoded, whether they went by an object store or the client.
/// `None` if it had none to read, or to write.
#[derive(Default)]
pub(crate) struct ShuffleBytes {
    pub read: Option<usize>,
    pub written: Option<usize>,
}

/// A task's own metrics: how long it took in the Lambda, whether it was the
/// first in its execution environment, so paid for the cold start, the S3
/// requests it made, and the bytes of shuffles and broadcasts it passed on.
pub(crate) fn task_metrics(
    elapsed: Duration,
    cold: bool,
    requests: Requests,
    shuffled: ShuffleBytes,
) -> MetricsSet {
    let time = Time::new();
    time.add_duration(elapsed);
    let mut task = MetricsSet::new();
    task.push(Arc::new(Metric::new(
        MetricValue::Time {
            name: "lambda_time".into(),
            time,
        },
        None,
    )));
    task.push(count("lambda_cold_starts", usize::from(cold)));
    task.push(count("s3_gets", requests.gets));
    task.push(count("s3_puts", requests.puts));
    task.push(count("s3_lists", requests.lists));
    // Only of a task that does either, as most stages' don't.
    for (name, bytes) in [
        ("shuffle_bytes_read", shuffled.read),
        ("shuffle_bytes_written", shuffled.written),
    ] {
        if let Some(bytes) = bytes {
            task.push(count(name, bytes));
        }
    }
    task
}

fn count(name: &'static str, value: usize) -> Arc<Metric> {
    let count = Count::new();
    count.add(value);
    Arc::new(Metric::new(
        MetricValue::Count {
            name: name.into(),
            count,
        },
        None,
    ))
}

static COLD: AtomicBool = AtomicBool::new(true);

/// Whether this is the first task in this process.
pub(crate) fn cold() -> bool {
    COLD.swap(false, Ordering::Relaxed)
}
