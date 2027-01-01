# dflbench

DFD's benchmark runner, dfbench, with each query's stages run on map-lambda.
`run` and `compare` are dfbench's; `run` adds map-lambda's options.

```shell
cargo run --release -- run \
  --dataset ~/dfl-bench/tpch_parquet/scale_factor=100 \
  --data s3://<bucket>/tpch_parquet/scale_factor=100/ \
  -q q1 -i 1 -c distributed.max_tasks_per_stage=128 --dispatchers 12
```

- `--dataset` is a local directory, created if missing. Its path names the
  query suite and scale as dfbench expects (`tpch_parquet/scale_factor=100`),
  and it holds the results. `--data` is where the tables are.
- `--tables` limits the tables registered, such as `--tables lineitem` for
  Q1 and Q6.
- `--shuffle-location` is where [shuffles](../../README.md#shuffles) are
  written, such as `s3://<bucket>/dfl-shuffle/`. Queries that shuffle rows need
  it.
- `--local` runs against a `cargo lambda watch`; `--in-process` invokes no
  Lambda.
- S3 credentials come from the AWS SDK's chain (environment, profiles,
  SSO). `--in-process` with `s3://` data needs them in the environment, as
  its tasks read S3 as a Lambda does.

Besides dfbench's results in `<dataset>/.results/<branch>/`, `dflbench`
writes, for each query, `<dataset>/lambdas/<branch>/<query>.json`: per
iteration, its planning time, each stage's map-lambda call (from the
client: its dispatchers' request sizes, when their responses began and
when their workers started; and its dispatchers', invocations' and
workers' times), the time after the last call, the Lambdas' summed
`lambda_time`, cold starts, the workers' S3 requests, the bytes they wrote
to and read from shuffles, and an estimated cost, and the result: a digest of it, to compare runs by, and the table
itself when it's at most 100 rows. dfbench itself keeps only the row
count. It prints the same at the end of a run. The estimate covers
compute (`--memory-mb`, the deployment's memory), Lambda requests and the
workers' S3 requests at list prices, but not the dispatchers' wait for
their workers, nor the client's own S3 requests in planning.

map-lambda's own records of each iteration's calls go in
`<dataset>/lambdas/<branch>/<query>/<i>-invocations.jsonl` and
`<i>-dispatchers.jsonl`, and the client's timings of its dispatchers'
requests in `<i>-requests.jsonl`. From the top of the repository, `report` finds
their CloudWatch REPORT lines and gives the billed time and the cost of
iteration `<i>`, dispatchers and the workers' S3 requests included, and
draws its timeline:

```shell
uv run --extra diagnostics datafusion-distributed-lambda report \
  ~/dfl-bench/tpch_parquet/scale_factor=100/lambdas/<branch>/q1 <i> --timeline q1.svg
```

Runs from the same git branch replace each other's results.
