//! A dispatcher that runs a combine stage DFD planned over its workers'
//! outputs, so it returns one partial aggregate rather than one a worker.

use crate::metrics::{self, Metrics, ShuffleBytes};
use crate::s3::Requests;
use crate::{Output, WorkerSession};
use datafusion::arrow::record_batch::RecordBatch;
use datafusion::common::Result;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::metrics::MetricsSet;
use datafusion::prelude::SessionContext;
use map_lambda_combiner::{Combiner, Error};
use serde::Deserialize;
use serde_json::Value;
use std::marker::PhantomData;
use std::mem::take;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::runtime::Handle;

pub const NAME: &str = "partial-reduce";

/// Merged once the rows waiting outnumber both these and the rows merged so
/// far, so that a small key set isn't merged after every output.
const MIN_MERGE_ROWS: usize = 65_536;

/// A combine stage's task: its group of leaf tasks' outputs, reduced by its
/// plan as they come. What a combining dispatcher runs.
pub struct Reducer {
    ctx: SessionContext,
    plan: Arc<dyn ExecutionPlan>,
    merged: Vec<RecordBatch>,
    waiting: Vec<RecordBatch>,
    combined: bool,
    nodes: Vec<MetricsSet>,
    leaves: Vec<(usize, Metrics)>,
    elapsed: Duration,
    cold: bool,
}

impl Reducer {
    /// Runs `plan`, from [`crate::encode_plan`], in `ctx`.
    pub fn new(ctx: SessionContext, plan: &str) -> Result<Self> {
        let cold = metrics::cold();
        let plan = crate::decode_plan(&ctx, plan)?;
        Ok(Self {
            ctx,
            plan,
            merged: vec![],
            waiting: vec![],
            combined: false,
            nodes: vec![],
            leaves: vec![],
            elapsed: Duration::ZERO,
            cold,
        })
    }

    /// Takes a leaf task's output, returning whether enough waits that it
    /// should [`Self::merge`].
    pub fn add(&mut self, leaf: Output) -> Result<bool> {
        let start = Instant::now();
        for partition in &leaf.partitions {
            self.waiting.extend(crate::decode_batches(partition)?);
        }
        self.leaves.push((leaf.task, leaf.metrics));
        self.combined = true;
        self.elapsed += start.elapsed();
        Ok(rows(&self.waiting) > rows(&self.merged).max(MIN_MERGE_ROWS))
    }

    pub async fn merge(&mut self) -> Result<()> {
        if self.waiting.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        let states = [take(&mut self.merged), take(&mut self.waiting)].concat();
        let (merged, nodes) = crate::reduce(&self.ctx, &self.plan, states).await?;
        self.merged = merged;
        metrics::add_plan_metrics(&mut self.nodes, nodes);
        self.elapsed += start.elapsed();
        Ok(())
    }

    /// The reduced state, with this task's metrics and its leaves', or none
    /// if no leaf task ran.
    pub async fn finish(mut self) -> Result<Option<Output>> {
        if !self.combined {
            return Ok(None);
        }
        self.merge().await?;
        let start = Instant::now();
        let batches = crate::encode_batches(&self.plan.schema(), &self.merged)?;
        let nodes: Vec<_> = self
            .nodes
            .iter()
            .map(MetricsSet::aggregate_by_name)
            .collect();
        // Its inputs are its workers' outputs, not S3.
        let task = metrics::task_metrics(
            self.elapsed + start.elapsed(),
            self.cold,
            Requests::default(),
            ShuffleBytes::default(),
        );
        Ok(Some(Output {
            partitions: vec![batches],
            shuffled: None,
            task: 0,
            metrics: Metrics::new(&nodes, &task)?,
            leaves: self.leaves,
        }))
    }
}

/// The combiner, decoding and running the plan in `W`'s session.
pub struct PartialReduce<W> {
    reducer: Reducer,
    runtime: Handle,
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
        Ok(Self {
            reducer: Reducer::new(crate::context::<W>()?, &config.plan)?,
            // The dispatcher calls `combine` and `into_state` on a blocking
            // thread, which may block on its runtime.
            runtime: Handle::try_current()?,
            session: PhantomData,
        })
    }

    fn combine(&mut self, partial: Output) -> Result<(), Error> {
        if self.reducer.add(partial)? {
            self.runtime.block_on(self.reducer.merge())?;
        }
        Ok(())
    }

    fn into_state(self) -> Result<Option<Output>, Error> {
        Ok(self.runtime.block_on(self.reducer.finish())?)
    }
}

fn rows(batches: &[RecordBatch]) -> usize {
    batches.iter().map(RecordBatch::num_rows).sum()
}
