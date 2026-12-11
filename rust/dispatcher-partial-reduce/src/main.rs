use datafusion_distributed_lambda_worker::DefaultWorkerSession;
use datafusion_distributed_lambda_worker::partial_reduce::PartialReduce;
use lambda_runtime::Error;

#[tokio::main]
async fn main() -> Result<(), Error> {
    map_lambda_dispatcher::run_with::<PartialReduce<DefaultWorkerSession>>().await
}
