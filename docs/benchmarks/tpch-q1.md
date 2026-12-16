# TPC-H Q1 at scale factor 1000

| Lambdas | Time | Cost |
|---|---|---|
| all cold | 4.2s | $0.072 |
| warm | 1.7–8.9s | $0.044–0.049 |

Q1 aggregates almost every row of `lineitem` into four groups: 6 billion
rows, in 1,000 Parquet files of 240 GB, with 64 MB row groups, in S3 in
eu-west-1.

## How it ran

DFD plans Q1 as a leaf stage, which scans and partially aggregates, under
the head, which finishes the aggregate and sorts. The leaf stage ran as 900
tasks, each a Lambda reading its share of the files' row groups. 30
dispatchers each invoked 30 of them and merged their partial aggregates, so
only 30 partial states reached the client. The client ran in CloudShell, in
the data's region. The Lambdas had 3,538 MB of memory.

The files' statistics weren't collected
(`datafusion.execution.collect_statistics=false`). With them, planning took
2.2s longer the first time in a session, reading every file's footer, and
the result was the same.

## Results

From cold, with every Lambda's first invocation after a redeploy, on
2026-12-15:

| | |
|---|---|
| Time | 4.16s |
| Planning | 20 ms |
| Dispatchers invoked from | 249 ms |
| First workers started | 630–803 ms |
| Workers ran | 1.35s (p50), 2.6s (max) |
| Lambda cost | $0.0672 (5,023 GB-s, 930 requests) |
| S3 cost | $0.0049 (12,268 GETs) |
| Total | $0.0721 |

Its 900 workers, from the client's call to the dispatchers, 249 ms into the
query: each worker's invocation by its dispatcher (orange), then its run
(green), after its cold start.

![The cold run's timeline: 900 workers, invoked at 0.6-0.8s, running from about 1.0s, finishing at 2.0-3.1s, and one at 3.8s](tpch-q1-cold.png)

An earlier cold run took 3.99s.

Warm, in two runs of five iterations each (the first iteration of each was
cold, or partly cold):

| Run | Iterations 2–5 | Median |
|---|---|---|
| 1 | 2.35s, 2.02s, 2.25s, 1.75s | 2.1s |
| 2 | 8.87s, 4.28s, 3.40s, 3.14s | 3.8s |

The second run's warm iterations cost $0.044–0.049 each, $0.0049 of it S3.

A query waits for its slowest worker. In every warm iteration, 90% of the
workers finished within 1.3s, but the slowest took 1.4–8.5s: a different
task each time, so not a slow file.

## Cost

The cost is at list prices for arm64 Lambdas and S3 Standard: each
Lambda's billed duration and memory, from CloudWatch's REPORT lines, the
dispatchers' included, and its requests, plus the workers' S3 requests,
which they count. It leaves out the free tier, retries, and the client's
own S3 requests in planning, which list the files.

## Checks

Every iteration of both runs, with statistics collected and not, returned
the same result. DFD-lambda's tests check Q1 against single-node DataFusion
at scale factor 0.02, with statistics collected and not.

| l_returnflag | l_linestatus | sum_qty | sum_base_price | sum_disc_price | sum_charge | avg_qty | avg_price | avg_disc | count_order |
|---|---|---|---|---|---|---|---|---|---|
| A | F | 37757113842.00 | 56616527268757.16 | 53785665800278.9760 | 55937071471055.032234 | 25.499822 | 38236.804903 | 0.050001 | 1480681438 |
| N | F | 985802167.00 | 1478169401727.62 | 1404256464466.5467 | 1460443979681.068902 | 25.501163 | 38237.936090 | 0.050007 | 38657144 |
| N | O | 74347064143.00 | 111483624189730.73 | 105909477456030.4316 | 110145903709854.811179 | 25.500019 | 38237.348017 | 0.049999 | 2915568939 |
| R | F | 37757365731.00 | 56617015277627.19 | 53786163003732.8549 | 55937599335813.158419 | 25.500100 | 38237.295578 | 0.049999 | 1480675200 |

## Running it

Deploy [tpchgen-lambda](https://github.com/tomwhite/tpchgen-lambda),
v0.1.0.dev2 or later, and this project's Lambdas, as in the
[quickstart](../../README.md#quickstart), then generate `lineitem`:

```shell
uvx --python 3.12 tpchgen-lambda generate -s 1000 -p 1000 --row-group-bytes 64MB -T lineitem \
  -o s3://<bucket>/tpch_parquet/scale_factor=1000/
```

Then, in [CloudShell](https://console.aws.amazon.com/cloudshell/) in the
bucket's region, download `dflbench` from the release and run Q1:

```shell
curl -sL https://github.com/tomwhite/datafusion-distributed-lambda/releases/download/v0.1.0.dev1/dflbench-linux-x86_64.tar.gz | tar xz
./dflbench run --dataset ~/dfl-bench/tpch_parquet/scale_factor=1000 \
  --data s3://<bucket>/tpch_parquet/scale_factor=1000/ --tables lineitem \
  -q q1 -i 5 -c distributed.max_tasks_per_stage=900 --dispatchers 30 \
  -c datafusion.execution.collect_statistics=false
```

It prints each iteration's time, Lambdas, S3 GETs and estimated cost, and
keeps them in `~/dfl-bench/tpch_parquet/scale_factor=1000/lambdas/`, as
[dflbench's README](../../rust/bench/README.md) describes. For the cost from
CloudWatch, copy that directory to a checkout and run `report` on an
iteration:

```shell
uv run --extra diagnostics datafusion-distributed-lambda report \
  <dir>/lambdas/q1 <iteration> --timeline q1.svg
```
