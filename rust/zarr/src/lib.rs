//! zarr-datafusion's deployment of DFD-lambda: the Lambdas built with what
//! its plans need to execute.

use datafusion::common::Result;
use datafusion::execution::SessionStateBuilder;
use datafusion::prelude::SessionContext;
use datafusion_distributed_lambda_worker::WorkerSession;
use zarr_datafusion::distributed::configure_distributed_builder;
use zarr_datafusion::udfs::register_metric_udfs;

/// zarr-datafusion's codec, to decode its operators, and its functions.
pub struct ZarrWorkerSession;

impl WorkerSession for ZarrWorkerSession {
    fn context(builder: SessionStateBuilder) -> Result<SessionContext> {
        let ctx = SessionContext::from(configure_distributed_builder(builder).build());
        // Appended to the registry: setting them on the builder would replace
        // DataFusion's own.
        register_metric_udfs(&ctx);
        Ok(ctx)
    }
}
