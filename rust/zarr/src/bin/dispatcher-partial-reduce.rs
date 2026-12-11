use datafusion_distributed_lambda_worker::partial_reduce::PartialReduce;
use datafusion_distributed_lambda_zarr::ZarrWorkerSession;
use lambda_runtime::Error;

#[tokio::main]
async fn main() -> Result<(), Error> {
    map_lambda_dispatcher::run_with::<PartialReduce<ZarrWorkerSession>>().await
}
