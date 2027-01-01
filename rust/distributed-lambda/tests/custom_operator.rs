//! A query with an operator and a function that DataFusion doesn't have, run
//! in-process as a deployment built with them would run it.
//!
//! Reads the data DFD's own TPC-H tests generate, or `TPCH_DATA`.

use datafusion::arrow::array::{AsArray, BooleanArray};
use datafusion::arrow::compute::filter_record_batch;
use datafusion::arrow::datatypes::{DataType, Int64Type};
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result, internal_err};
use datafusion::config::ConfigOptions;
use datafusion::execution::{SendableRecordBatchStream, SessionStateBuilder, TaskContext};
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};
use datafusion::physical_expr::{EquivalenceProperties, PhysicalExpr};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, ExecutionPlanProperties, PlanProperties,
};
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use datafusion_distributed::{DistributedExt, display_plan_ascii};
use datafusion_distributed_lambda::MapLambdaExt;
use datafusion_distributed_lambda::testing::InProcessExt;
use datafusion_distributed_lambda_worker::WorkerSession;
use datafusion_proto::physical_plan::{PhysicalExtensionCodec, PhysicalProtoConverterExtension};
use futures::StreamExt;
use std::fmt;
use std::sync::Arc;

const DFD_TPCH: &str = "../../../datafusion-distributed/testdata/tpch_parquet/scale_factor=0.02/max_file_size=400000/dictionary=pages/sorted=false";

/// An operator that keeps the rows whose first column, an integer, is a
/// multiple of `divisor`.
#[derive(Debug)]
struct MultiplesExec {
    divisor: i64,
    input: Arc<dyn ExecutionPlan>,
    properties: Arc<PlanProperties>,
}

impl MultiplesExec {
    fn new(divisor: i64, input: Arc<dyn ExecutionPlan>) -> Self {
        let properties = PlanProperties::new(
            EquivalenceProperties::new(input.schema()),
            input.output_partitioning().clone(),
            EmissionType::Incremental,
            Boundedness::Bounded,
        );
        Self {
            divisor,
            input,
            properties: Arc::new(properties),
        }
    }
}

impl DisplayAs for MultiplesExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "MultiplesExec: divisor={}", self.divisor)
    }
}

impl ExecutionPlan for MultiplesExec {
    fn name(&self) -> &str {
        "MultiplesExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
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
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self::new(self.divisor, Arc::clone(&children[0]))))
    }

    fn execute(
        &self,
        partition: usize,
        ctx: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let divisor = self.divisor;
        let rows = self.input.execute(partition, ctx)?.map(move |batch| {
            let batch = batch?;
            let values = batch.column(0).as_primitive::<Int64Type>();
            let keep = BooleanArray::from_unary(values, |value| value % divisor == 0);
            Ok(filter_record_batch(&batch, &keep)?)
        });
        let schema = self.schema();
        Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)))
    }
}

/// Puts a [`MultiplesExec`] over every scan.
#[derive(Debug)]
struct KeepMultiples(i64);

impl PhysicalOptimizerRule for KeepMultiples {
    fn name(&self) -> &str {
        "keep_multiples"
    }

    fn schema_check(&self) -> bool {
        true
    }

    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let plan = plan.transform_up(|node| {
            if !node.children().is_empty() {
                return Ok(Transformed::no(node));
            }
            let over = MultiplesExec::new(self.0, node);
            Ok(Transformed::yes(Arc::new(over) as Arc<dyn ExecutionPlan>))
        })?;
        Ok(plan.data)
    }
}

/// How a [`MultiplesExec`] is sent to a Lambda: its divisor, as DataFusion
/// sends its input.
#[derive(Debug)]
struct MultiplesCodec;

impl PhysicalExtensionCodec for MultiplesCodec {
    fn try_decode(
        &self,
        buf: &[u8],
        inputs: &[Arc<dyn ExecutionPlan>],
        _: &TaskContext,
        _: &dyn PhysicalProtoConverterExtension,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let (Ok(divisor), [input]) = (buf.try_into(), inputs) else {
            return internal_err!("not a MultiplesExec");
        };
        let divisor = i64::from_le_bytes(divisor);
        Ok(Arc::new(MultiplesExec::new(divisor, Arc::clone(input))))
    }

    fn try_encode(
        &self,
        node: Arc<dyn ExecutionPlan>,
        buf: &mut Vec<u8>,
        _: &dyn PhysicalProtoConverterExtension,
    ) -> Result<()> {
        let Some(multiples) = node.downcast_ref::<MultiplesExec>() else {
            return internal_err!("{} isn't a MultiplesExec", node.name());
        };
        buf.extend(multiples.divisor.to_le_bytes());
        Ok(())
    }
}

/// A function that returns its argument.
fn same() -> ScalarUDF {
    let body = Arc::new(|args: &[ColumnarValue]| Ok::<_, DataFusionError>(args[0].clone()));
    let integer = DataType::Int64;
    create_udf(
        "same",
        vec![integer.clone()],
        integer,
        Volatility::Immutable,
        body,
    )
}

/// What the deployment's Lambdas need to run the operator and the function.
/// The rule that plans the operator isn't among them, as only the client
/// plans.
struct CustomSession;

impl WorkerSession for CustomSession {
    fn context(builder: SessionStateBuilder) -> Result<SessionContext> {
        let builder = builder.with_distributed_user_codec(MultiplesCodec);
        let ctx = SessionContext::from(builder.build());
        ctx.register_udf(same());
        Ok(ctx)
    }
}

async fn register_lineitem(ctx: &SessionContext) -> Result<()> {
    let data = std::env::var("TPCH_DATA").unwrap_or(DFD_TPCH.to_string());
    let lineitem = format!("{data}/lineitem/");
    ctx.register_parquet("lineitem", &lineitem, ParquetReadOptions::default())
        .await
}

/// The Lambdas run an operator, with the client's settings for it, and a
/// function, each of which they have only from their [`WorkerSession`].
#[tokio::test]
async fn a_deployments_own_operator_and_function() -> Result<()> {
    let state = SessionStateBuilder::new()
        .with_default_features()
        .with_physical_optimizer_rule(Arc::new(KeepMultiples(7)))
        .with_distributed_user_codec(MultiplesCodec)
        .with_in_process_planner_for::<CustomSession>()?
        .with_distributed_max_tasks_per_stage(3)?
        .with_map_lambda_dispatchers(2)?
        .build();
    let ctx = SessionContext::from(state);
    ctx.register_udf(same());
    register_lineitem(&ctx).await?;
    let sql = "SELECT sum(same(l_orderkey)), sum(l_quantity) FROM lineitem";
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let plan = display_plan_ascii(plan.as_ref(), false);
    assert!(plan.contains("MultiplesExec: divisor=7"), "{plan}");
    let got = ctx.sql(sql).await?.collect().await?;

    let single = SessionContext::new();
    register_lineitem(&single).await?;
    let want = "SELECT sum(l_orderkey) AS \"sum(same(lineitem.l_orderkey))\", sum(l_quantity)
        FROM lineitem WHERE l_orderkey % 7 = 0";
    let want = single.sql(want).await?.collect().await?;
    assert_eq!(
        pretty_format_batches(&got)?.to_string(),
        pretty_format_batches(&want)?.to_string()
    );
    Ok(())
}
