use datafusion_distributed_lambda_worker::{DefaultWorkerSession, run_stage};
use lambda_runtime::Error;

#[tokio::main]
async fn main() -> Result<(), Error> {
    run_stage::<DefaultWorkerSession>().await
}
