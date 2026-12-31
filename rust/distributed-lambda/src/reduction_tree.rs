//! A two-phase aggregate of one scan rewritten as a tree of partial
//! reductions, after datafusion-distributed's
//! `examples/custom_distributed_partial_reduction_tree.rs`:
//!
//! ```text
//! Final            (1 task)
//!   NetworkCoalesceExec  M -> 1
//! PartialReduce    (M tasks)
//!   NetworkCoalesceExec  N -> M
//! Partial          (N tasks)
//! ```
//!
//! A plan holding network boundaries when it reaches DFD's planner is not
//! distributed any further, so this rule decides every stage of the plan:
//! N is DFD's `max_tasks_per_stage`, and M map-lambda's dispatchers. For the
//! same reason, it merges the plan's output into one partition, which is all
//! the client reads, as DFD's planner does for the plans it distributes.

use crate::planner;
use datafusion::common::Result;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::config::ConfigOptions;
use datafusion::physical_expr::PhysicalExpr;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode, PhysicalGroupBy};
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::expressions::Column;
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::{ExecutionPlan, ExecutionPlanProperties, Partitioning};
use datafusion_distributed::NetworkCoalesceExec;
use std::sync::Arc;

#[derive(Debug)]
pub(crate) struct ReductionTree;

impl PhysicalOptimizerRule for ReductionTree {
    fn name(&self) -> &str {
        "reduction_tree"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        options: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !planner::scans(&plan)? {
            return Ok(plan);
        }
        let (leaf_tasks, mid_tasks) = planner::tasks(options)?;
        let tree = plan.transform_down(|node| match rewrite(&node, leaf_tasks, mid_tasks)? {
            Some(tree) => Ok(Transformed::new(tree, true, TreeNodeRecursion::Jump)),
            // A join's inputs must stay co-partitioned, which an input made
            // a tree, of one partition, wouldn't be.
            None if node.children().len() > 1 => {
                Ok(Transformed::new(node, false, TreeNodeRecursion::Jump))
            }
            None => Ok(Transformed::no(node)),
        })?;
        // The operators above a tree may have more partitions than it does,
        // such as the upper of the two aggregates of a `count(DISTINCT ...)`.
        if tree.transformed && tree.data.output_partitioning().partition_count() > 1 {
            return Ok(Arc::new(CoalescePartitionsExec::new(tree.data)));
        }
        Ok(tree.data)
    }
}

/// The tree in place of `node`, if it finishes a two-phase aggregate:
/// `Final` over a coalesce, or `FinalPartitioned` over a hash repartition,
/// directly over the `Partial` of one scan.
fn rewrite(
    node: &Arc<dyn ExecutionPlan>,
    leaf_tasks: usize,
    mid_tasks: usize,
) -> Result<Option<Arc<dyn ExecutionPlan>>> {
    let Some(top) = node.downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    let gather = top.input();
    let gathers = match top.mode() {
        AggregateMode::Final => gather.is::<CoalescePartitionsExec>(),
        AggregateMode::FinalPartitioned => gather
            .downcast_ref::<RepartitionExec>()
            .is_some_and(|r| matches!(r.partitioning(), Partitioning::Hash(..))),
        _ => false,
    };
    if !gathers {
        return Ok(None);
    }
    let partial_node = gather.children()[0];
    let Some(partial) = partial_node.downcast_ref::<AggregateExec>() else {
        return Ok(None);
    };
    // A pushed-down limit would be lost by the aggregates rebuilt here.
    if *partial.mode() != AggregateMode::Partial
        || top.limit_options().is_some()
        || partial.limit_options().is_some()
        || !one_scan(partial.input())
    {
        return Ok(None);
    }

    let group_by = positional(partial.group_expr());
    let aggr = partial.aggr_expr().to_vec();
    let filter = partial.filter_expr().to_vec();
    let input_schema = partial.input_schema();

    let leaves = NetworkCoalesceExec::try_new(Arc::clone(partial_node), leaf_tasks, mid_tasks)?;
    let reduce = AggregateExec::try_new(
        AggregateMode::PartialReduce,
        group_by.clone(),
        aggr.clone(),
        filter.clone(),
        Arc::new(CoalescePartitionsExec::new(Arc::new(leaves))),
        Arc::clone(&input_schema),
    )?;
    let reduced = NetworkCoalesceExec::try_new(Arc::new(reduce), mid_tasks, 1)?;
    let last = AggregateExec::try_new(
        AggregateMode::Final,
        group_by,
        aggr,
        filter,
        Arc::new(CoalescePartitionsExec::new(Arc::new(reduced))),
        input_schema,
    )?;
    Ok(Some(Arc::new(last)))
}

/// Whether `plan` is one scan under nodes that each take one row stream,
/// so that DFD splitting the scan across tasks splits `plan`'s output.
fn one_scan(plan: &Arc<dyn ExecutionPlan>) -> bool {
    if planner::is_scan(plan) {
        return true;
    }
    let passes_through = plan.is::<FilterExec>()
        || plan.is::<ProjectionExec>()
        || plan
            .downcast_ref::<RepartitionExec>()
            .is_some_and(|r| matches!(r.partitioning(), Partitioning::RoundRobinBatch(_)));
    match plan.children()[..] {
        [child] if passes_through => one_scan(child),
        _ => false,
    }
}

/// The group-by read from a partial aggregate's output, where its columns
/// come first.
fn positional(group_by: &PhysicalGroupBy) -> PhysicalGroupBy {
    let columns = |exprs: &[(Arc<dyn PhysicalExpr>, String)]| {
        exprs
            .iter()
            .enumerate()
            .map(|(i, (_, name))| (Arc::new(Column::new(name, i)) as _, name.clone()))
            .collect()
    };
    PhysicalGroupBy::new(
        columns(group_by.expr()),
        columns(group_by.null_expr()),
        group_by.groups().to_vec(),
        group_by.has_grouping_set(),
    )
}
