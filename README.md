# datafusion-distributed-lambda

Run [Apache DataFusion](https://github.com/apache/datafusion) on AWS Lambda.
SQL is planned and run by
[DataFusion Distributed](https://github.com/datafusion-contrib/datafusion-distributed)
(DFD), with its stages run on
[map-lambda](https://github.com/tomwhite/map-lambda).

**TPC-H Q1 over the `lineitem` table at scale factor 1000 (6 billion rows,
240 GB of Parquet), run from cold on 930 Lambdas, takes ~4s and costs
~$0.07** ([benchmarks](#benchmarks))

> [!NOTE]
> This project is not part of Apache DataFusion or DataFusion Distributed.

## Quickstart

This needs [uv](https://docs.astral.sh/uv/), AWS credentials, found as the
`aws` CLI finds them, and an S3 bucket in the region to run in.

Generate TPC-H's `lineitem` at scale factor 100 (600 million rows) in the
bucket, with [tpchgen-lambda](https://github.com/tomwhite/tpchgen-lambda):

```shell
export UV_FIND_LINKS=https://github.com/tomwhite/tpchgen-lambda/releases/expanded_assets/v0.1.0.dev2
uvx --python 3.12 tpchgen-lambda deploy --allow-bucket <bucket>
uvx --python 3.12 tpchgen-lambda generate -s 100 -p 100 --row-group-bytes 64MB -T lineitem \
  -o s3://<bucket>/tpch_parquet/scale_factor=100/
```

Deploy this project's Lambdas from the latest release, letting them read the
bucket:

```shell
export UV_FIND_LINKS=https://github.com/tomwhite/datafusion-distributed-lambda/releases/expanded_assets/v0.1.0.dev1
uvx --python 3.12 datafusion-distributed-lambda deploy --allow-bucket <bucket>
```

Then run TPC-H Q1 with `dfl`, on 128 Lambdas reading the data and 12
combining their partial aggregates:

```shell
curl -sO https://raw.githubusercontent.com/tomwhite/datafusion-distributed-lambda/main/queries/q1.sql
uvx --python 3.12 --from datafusion-distributed-lambda-cli dfl \
  -c "CREATE EXTERNAL TABLE lineitem STORED AS PARQUET LOCATION 's3://<bucket>/tpch_parquet/scale_factor=100/lineitem/'" \
  -c "SET distributed.max_tasks_per_stage = 128" \
  -c "SET map_lambda.dispatchers = 12" \
  -c "$(cat q1.sql)"
```

`dfl` is in a package of its own, `datafusion-distributed-lambda-cli`, a
wheel with the binary built for macOS (arm64) and Linux (x86_64, arm64).

The Lambdas cost nothing while they aren't running, apart from storing their
logs. `uvx --python 3.12 datafusion-distributed-lambda delete` removes them,
and `tpchgen-lambda delete` removes the Lambdas for the generator.

## Benchmarks

Each benchmark has a page explaining how it was run, and how to run it.

| Benchmark | Data | Lambdas | Time | Cost | Checked against |
|---|---|---|---|---|---|
| [TPC-H Q1](docs/benchmarks/tpch-q1.md), cold | `lineitem`, scale factor 1000 | 930 | 4.2s | $0.072 | DataFusion (scale factor 0.02) |
| [TPC-H Q12](docs/benchmarks/tpch-q12.md), warm | `orders` and `lineitem`, scale factor 1000 | 800 | 27s | $0.21 | DuckDB |

## How it works

DFD's hooks hand each stage to map-lambda, which runs its tasks as Lambda
invocations, and the client runs the head over their outputs. An aggregate
over one scan, such as Q1, is reduced in a tree: map-lambda's dispatchers
run a combine stage, each merging its leaf tasks' partial aggregates, so
only the dispatchers' states reach the client. A join of two large tables
passes rows between stages through S3, if it's given [somewhere to write
them](#shuffles). A plan that can't run in these ways is refused when it's
planned.

The plan for `top-lineitems`, a top-N rather than an aggregate, on DFD
workers, and on AWS Lambda:

![top-lineitems' plan on DFD workers, and on AWS Lambda](docs/architecture.svg)

It runs on AWS, or locally with `cargo lambda watch` standing in for Lambda.

## Shuffles

To join two large tables, or to aggregate a join, rows with the same key have
to meet in the same task. DFD does this with a shuffle: each task of one
stage, a producer, splits its rows by a hash of their key, and each task of
the next, a consumer, reads its share from every producer. On DFD's workers
the shares are streamed between them. A Lambda can't be connected to by
another, so here they're passed through S3, in a location to set first:

```sql
SET map_lambda.shuffle_location = 's3://<bucket>/dfl-shuffle/';
```

Without it, a query that shuffles rows is refused. The Lambdas may write only
under `dfl-shuffle/`, in the buckets given to `--allow-bucket`.

Each producer writes one object holding every consumer's share, and each
consumer reads its own with a range request, so a shuffle makes one PUT per
producer, and at most one GET per producer and consumer. A producer with few
rows sends them through the client instead, as a stage's other outputs are.
Few means at most its share of `map_lambda.shuffle_inline_bytes` (1 MiB by
default), which the producers split equally, so when one of them has most of
the rows, even a small shuffle may use S3. The objects are compressed as
`distributed.compression` says.

Each consumer's share is itself split into partitions, as many as
`datafusion.execution.target_partitions`, which it works on in parallel. By
default that's the number of CPUs of the machine the client runs on, though a
`stage` Lambda has two. Each partition of each producer adds a little to what's
written, about 1.6 KB for 16 columns, so for a shuffle between hundreds of tasks,
set it to 2.

The client deletes a shuffle's objects once they've been read, with the
credentials the session has for their bucket. In `dfl` it has those once a
table in the bucket has been created, and until then a query that shuffles is
refused.

Some objects can be left behind, even by a query that succeeds. If a request
to a Lambda is lost, map-lambda runs its task again, and the client only hears
of the objects written by the run whose answer it gets. The same goes for a
task that fails, or a client that's stopped. So add a [lifecycle
rule](https://docs.aws.amazon.com/AmazonS3/latest/userguide/object-lifecycle-mgmt.html)
to the bucket that expires objects under `dfl-shuffle/` after a day.

An aggregate of one table, such as Q1, isn't shuffled unless you ask for it.
Its groups are combined by the dispatchers and finished in the client, which is
fastest when there are few of them. When there are many, a dispatcher's are too
large for a Lambda's response, of at most 6 MB, and the query fails with
`Response payload size exceeded maximum allowed payload size`. To shuffle the
groups instead, and finish them in a stage of Lambdas:

```sql
SET map_lambda.reduction_tree = false;
```

A small enough table in a join is broadcast, a copy sent to every task of the
join, which needs no shuffle. DFD finds which are small from the files'
statistics, so leave `datafusion.execution.collect_statistics` on for joins.

A broadcast table's rows are written to `map_lambda.shuffle_location` too. As
for a shuffle, a producer with few rows sends them through the client instead,
but here each row counts once for every task it's sent to. So a small table
may use S3 if one producer has all of it. Without a location all the rows
pass through the client, and a table that's too large fails with `Response
payload size exceeded maximum allowed payload size`, as Lambda's responses are
limited to 6 MB.

## Building

From `rust/`:

```
cargo build --workspace
cargo test --workspace
```

The tests run TPC-H queries in-process, reading the data DFD's own tests
generate in a DFD checkout beside this one, or the directory in
`TPCH_DATA`, such as one made as CI makes it:

```
uvx tpchgen-cli@4.0.0 parquet -s 0.02 -p 18 -o <dir>
```

The map-lambda crates are pinned to its `v0.4.0` tag, and DFD to a commit
of upstream's `main`. `dflbench` reads DFD's benchmark queries from beside
its binary, where its release ships them, or else from the DFD checkout it
was built from.

## As a library

The `datafusion-distributed-lambda` crate sets up a DataFusion session as DFD
does, with `with_map_lambda_planner()` in place of `with_distributed_planner()`:

```rust
let state = SessionStateBuilder::new()
    .with_default_features()
    .with_runtime_env(datafusion_distributed_lambda::runtime_env()?) // reads s3:// URLs
    .with_map_lambda_planner()
    .with_distributed_max_tasks_per_stage(16)? // the leaf stage's tasks
    .with_map_lambda_dispatchers(4)?           // the combine stage's
    .build();
let ctx = SessionContext::from(state);
ctx.sql(sql).await?.collect().await?;
```

A query that can't run this way is refused while it's planned. The
settings are session options, so `SET distributed.max_tasks_per_stage = 16`
and `SET map_lambda.dispatchers = 4` work too. `map_lambda.project` is the
deployed project, `datafusion-distributed-lambda` by default, and
`map_lambda.endpoint_url` a `cargo lambda watch` to call rather than AWS.

## The CLI

`dfl` is datafusion-cli, with `with_map_lambda_planner()`, as DFD's `dfd
query` is with its in-memory workers. Tables and settings are SQL, run with
`-c`, from files with `-f`, or in the shell it starts with neither. From
`rust/`:

```
cargo run -p datafusion-distributed-lambda-cli -- --local \
  -c "CREATE EXTERNAL TABLE lineitem STORED AS PARQUET LOCATION '<dir or s3:// URL>/lineitem/'" \
  -c "SET distributed.max_tasks_per_stage = 16" \
  -c "SET map_lambda.dispatchers = 4" \
  -c "$(cat ../queries/q6.sql)"
```

`--local` calls `cargo lambda watch` rather than the project deployed on
AWS, and `--in-process` runs the tasks in the client, invoking no Lambda.
As in datafusion-cli, every `-f` file runs before any `-c` command, and
statements in `~/.datafusionrc`, or the files given with `-r`, run before
the shell starts. `EXPLAIN` shows the stages; `EXPLAIN ANALYZE` runs the
query and shows them with what each Lambda recorded: its operators'
metrics, and in each stage's header, each task's time in its Lambda
(`lambda_time`), whether it was a cold start, and its S3 requests. For a
stage that takes part in a [shuffle](#shuffles) or a broadcast, the header also
has the bytes each task wrote to it (`shuffle_bytes_written`) or read from it
(`shuffle_bytes_read`), compressed, whether they went by S3 or the client.

In CloudShell, a table of many files can fail with `Non-success status from
HTTP credential provider: StatusCode(429)`: datafusion-cli fetches
credentials for every S3 request, and CloudShell's credential endpoint
throttles them. `dflbench` caches them, so isn't affected.

## Deploying from source

`datafusion_distributed_lambda/deploy.toml` is the map-lambda deploy spec.
From a checkout, with AWS credentials, Rust, Zig and cargo lambda:

```
uvx --python 3.12 --from 'map-lambda[deploy]==0.4.0' map-lambda-deploy \
  --spec datafusion_distributed_lambda/deploy.toml deploy --from-source --allow-bucket <bucket>
```

`--allow-bucket` lets the `stage` workers read the data's bucket, and write
[shuffles](#shuffles) under `dfl-shuffle/` in it. It takes
the bucket's name, not its `s3://` URL.

## AI usage

Code and tests were written with AI assistance from Claude.
