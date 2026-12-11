use datafusion_distributed_lambda_worker::run_stage;
use datafusion_distributed_lambda_zarr::ZarrWorkerSession;
use lambda_runtime::Error;

#[tokio::main]
async fn main() -> Result<(), Error> {
    run_stage::<ZarrWorkerSession>().await
}
