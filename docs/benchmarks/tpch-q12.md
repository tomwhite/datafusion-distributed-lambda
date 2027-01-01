# TPC-H Q12 at scale factor 1000

| Lambdas | Time | Cost |
|---|---|---|
| warm | 22.5–69.5s, median 27.2s | $0.21–0.22 |

Q12 joins `orders` to `lineitem`, which have 1.5 billion and 6 billion rows,
and counts the matches in two groups. Both tables are too large to send whole
to every Lambda, so the join needs a [shuffle](../../README.md#shuffles): the
rows of each table are split by a hash of their order's key, and passed through
S3 to the Lambda that joins that share of the keys. The tables were 400 Parquet
files of 356 GB, in S3 in us-east-1.

## How it ran

DataFusion Distributed (DFD) plans Q12 as four stages, and a head that the
client runs. Each stage ran as 200 tasks, each a Lambda, and one after another:

| Stage | Typical worker (p50) | Slowest worker |
|---|---|---|
| Two that each scan a table, and write its rows to S3 | 7.5–8.2s and 3.7–4.0s | 12.3–50.9s and 5.1–13.8s |
| One that reads both tables' rows, joins them, and partly aggregates | 1.3–2.2s | 1.4–2.6s |
| One that finishes the aggregate | 3ms | 9–10ms |

The client ran on an EC2 instance in the data's region. The Lambdas had 3,538 MB
of memory, of which none used more than 1,037 MB. At most 200 ran at once.

The times leave out reading the files' footers, for their statistics, which
`dflbench` does as it registers the tables, before the query. In `dfl`, which
does it on first use, that took about 16s.

## Results

On 2026-12-31, every Lambda already warm:

| Iteration | Time | Slowest worker | Cost |
|---|---|---|---|
| 0 | 22.5s | 12.3s | $0.217 |
| 1 | 27.2s | 18.5s | $0.211 |
| 2 | 30.5s | 20.8s | $0.213 |
| 3 | 69.5s | 50.9s | $0.222 |
| 4 | 24.7s | 16.0s | $0.210 |

Each passed 12.4 GB between its stages, nearly all of it through S3, with 400
PUTs, and made about 217,800 GETs, those of the tables' files included.

A stage waits for its slowest worker, and the next can't start before it. In
the first stage of every iteration, 90% of the workers finished within 8.7s, but
a few took longer, and the slowest was a different task each time, so not a
slow file.
What held them up isn't known. Iteration 1's four stages, from the first call:

![Iteration 1's timeline: in the first stage, 199 of 200 workers finish by 17s and most by 8s, but the last at 18.5s, when the second stage starts; the query's last stage ends at 26s](tpch-q12.png)

## Cost

As for [Q1](tpch-q1.md#cost), at list prices, from CloudWatch's REPORT lines
and the workers' S3 requests. About $0.09 of each iteration is S3's. It leaves out
the client's instance, and storing the shuffle, whose objects are deleted as
the query ends.

## Checks

Every iteration returned the same result, which DuckDB also gives from the same
files. Each iteration's workers read exactly as many bytes of the shuffles as
were written, and no objects were left in the bucket.

| l_shipmode | high_line_count | low_line_count |
|---|---|---|
| MAIL | 6233248 | 9344850 |
| SHIP | 6235412 | 9349394 |

## Running it

Generate `orders` and `lineitem` at scale factor 1000, in 200 files each. This
run's came from [tpchgen-cli](https://pypi.org/project/tpchgen-cli/), on an
instance with a 1.9 TB disk, copied to S3:

```shell
for table in orders lineitem; do
  uvx tpchgen-cli@4.0.0 parquet -s 1000 -p 200 -T $table -o scale_factor=1000
done
```

Deploy this project's Lambdas, with `--allow-bucket` for the bucket, as in the
[quickstart](../../README.md#quickstart). Then, on a machine in the bucket's
region, with a `dflbench` [built from source](../../rust/bench/README.md):

```shell
./dflbench run --dataset ~/dfl-bench/tpch_parquet/scale_factor=1000 \
  --data s3://<bucket>/tpch_parquet/scale_factor=1000/ --tables lineitem,orders \
  -q q12 -i 5 --dispatchers 4 --shuffle-location s3://<bucket>/dfl-shuffle/ \
  -c distributed.max_tasks_per_stage=200 -c datafusion.execution.target_partitions=2
```
