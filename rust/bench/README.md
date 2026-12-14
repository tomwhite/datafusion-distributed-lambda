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
- `--local` runs against a `cargo lambda watch`; `--in-process` invokes no
  Lambda.
- S3 credentials come from the AWS SDK's chain (environment, profiles,
  SSO). `--in-process` with `s3://` data needs them in the environment, as
  its tasks read S3 as a Lambda does.

Besides dfbench's results in `<dataset>/.results/<branch>/`, each query's
planning time, Lambda invocations, cold starts, summed `lambda_time`,
estimated cost and result per iteration go in
`<dataset>/lambdas/<branch>/<query>.json`. The result is a digest, to
compare runs by, and the table itself when it's at most 100 rows: dfbench
keeps only the row count. The cost covers compute (`--memory-mb`, the
deployment's memory) and requests at arm64 list prices. It leaves out S3
requests, and the dispatchers' time waiting for their leaves, so it's an
underestimate.

Runs from the same git branch replace each other's results.
