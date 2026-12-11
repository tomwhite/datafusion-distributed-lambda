//! A dispatcher that runs a combine stage DFD planned over its workers'
//! outputs, so it returns one partial aggregate rather than one a worker.

use crate::{Output, WorkerSession};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;
use map_lambda_combiner::{Combiner, Error};
use serde::Deserialize;
use serde_json::Value;
use std::marker::PhantomData;
use std::mem::take;
use std::sync::Arc;
use tokio::runtime::Handle;

pub const NAME: &str = "partial-reduce";

/// Merged once the rows waiting outnumber both these and the rows merged so
/// far, so that a small key set isn't merged after every output.
const MIN_MERGE_ROWS: usize = 65_536;

/// The combiner, decoding and running the plan in `W`'s session.
pub struct PartialReduce<W> {
    ctx: SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    runtime: Handle,
    merged: Vec<RecordBatch>,
    waiting: Vec<RecordBatch>,
    combined: bool,
    session: PhantomData<W>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    /// The combine stage's plan, from [`crate::encode_plan`].
    plan: String,
}

impl<W: WorkerSession> Combiner for PartialReduce<W> {
    const NAME: &'static str = NAME;
    type Partial = Output;

    fn new(config: Value) -> Result<Self, Error> {
        let config: Config = serde_json::from_value(config)?;
        let ctx = crate::context::<W>()?;
        let plan = crate::decode_plan(&ctx, &config.plan)?;
        Ok(Self {
            ctx,
            plan,
            // The dispatcher calls `combine` and `into_state` on a blocking
            // thread, which may block on its runtime.
            runtime: Handle::try_current()?,
            merged: vec![],
            waiting: vec![],
            combined: false,
            session: PhantomData,
        })
    }

    fn combine(&mut self, partial: Output) -> Result<(), Error> {
        for partition in &partial.partitions {
            self.waiting.extend(crate::decode_batches(partition)?);
        }
        self.combined = true;
        if rows(&self.waiting) > rows(&self.merged).max(MIN_MERGE_ROWS) {
            self.merge()?;
        }
        Ok(())
    }

    fn into_state(mut self) -> Result<Option<Output>, Error> {
        if !self.combined {
            return Ok(None);
        }
        self.merge()?;
        let batches = crate::encode_batches(&self.plan.schema(), &self.merged)?;
        Ok(Some(Output {
            partitions: vec![batches],
        }))
    }
}

impl<W> PartialReduce<W> {
    fn merge(&mut self) -> Result<(), Error> {
        if self.waiting.is_empty() {
            return Ok(());
        }
        let states = [take(&mut self.merged), take(&mut self.waiting)].concat();
        self.merged = self
            .runtime
            .block_on(crate::reduce(&self.ctx, &self.plan, states))?;
        Ok(())
    }
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}
