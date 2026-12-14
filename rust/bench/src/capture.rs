//! A query's result, kept as it streams to dfbench, which keeps only its
//! row count.

use datafusion::arrow::record_batch::RecordBatch;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::error::Result;
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::TryStreamExt;
use std::sync::{Arc, Mutex};

pub(crate) type Batches = Arc<Mutex<Vec<RecordBatch>>>;

/// Passes `input`'s batches on, keeping a copy of each in `batches`.
#[derive(Debug)]
pub(crate) struct CaptureExec {
    input: Arc<dyn ExecutionPlan>,
    batches: Batches,
}

impl CaptureExec {
    pub(crate) fn new(input: Arc<dyn ExecutionPlan>, batches: Batches) -> Self {
        Self { input, batches }
    }
}

impl DisplayAs for CaptureExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "CaptureExec")
    }
}

impl ExecutionPlan for CaptureExec {
    fn name(&self) -> &str {
        "CaptureExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }

    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(
            children.swap_remove(0),
            Arc::clone(&self.batches),
        )))
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let input = self.input.execute(partition, context)?;
        let schema = input.schema();
        let batches = Arc::clone(&self.batches);
        let kept = input.inspect_ok(move |batch| batches.lock().unwrap().push(batch.clone()));
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, kept)))
    }
}

/// `batches` as a table, and a digest of it, stable across builds and
/// machines, to compare runs by.
pub(crate) fn table_and_digest(batches: &[RecordBatch]) -> Result<(String, String)> {
    let table = pretty_format_batches(batches)?.to_string();
    // FNV-1a: std's hashers may change between Rust releases.
    let digest = table.bytes().fold(0xcbf29ce484222325_u64, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x100000001b3)
    });
    Ok((table, format!("{digest:016x}")))
}
