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

## How it works

DFD's hooks hand each stage to map-lambda, which runs its tasks as Lambda
invocations, and the client runs the head over their outputs. An aggregate
over one scan, such as Q1, is reduced in a tree: map-lambda's dispatchers
run a combine stage, each merging its leaf tasks' partial aggregates, so
only the dispatchers' states reach the client. A plan that can't run this
way, such as one that shuffles rows, is refused when it's planned.

The plan for `top-lineitems`, a top-N rather than an aggregate, on DFD
workers, and on AWS Lambda:

![top-lineitems' plan on DFD workers, and on AWS Lambda](docs/architecture.svg)

It runs on AWS, or locally with `cargo lambda watch` standing in for Lambda.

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

### Your own operators and functions

A query can use what DataFusion doesn't have, such as an operator that reads
another file format, or a function of your own. The client plans with it, but
the Lambdas run it, so they have to be built with it too.

An operator is a DataFusion `ExecutionPlan`. To send one to a Lambda takes a
codec, which turns it into bytes and back: an implementation of DataFusion's
`PhysicalExtensionCodec`. Give the codec to the Lambdas by implementing
`WorkerSession`, from the `datafusion-distributed-lambda-worker` crate, which
sets up the DataFusion session that their tasks run in:

```rust
struct MySession;

impl WorkerSession for MySession {
    fn context(builder: SessionStateBuilder) -> Result<SessionContext> {
        let builder = builder.with_distributed_user_codec(MyCodec);
        let ctx = SessionContext::from(builder.build());
        ctx.register_udf(my_function());
        Ok(ctx)
    }
}
```

Then build three binaries to deploy, as this project's own do, but with your
session in two of them:

| Binary | Its `main` |
|---|---|
| [`stage`](rust/stage/src/main.rs) | `run_stage::<MySession>().await` |
| [`dispatcher-partial-reduce`](rust/dispatcher-partial-reduce/src/main.rs) | `map_lambda_dispatcher::run_with::<PartialReduce<MySession>>().await` |
| [`dispatcher`](rust/dispatcher/src/main.rs) | unchanged |

Deploy them with a [`deploy.toml`](datafusion_distributed_lambda/deploy.toml)
that names a project of your own, as in [Deploying from
source](#deploying-from-source). In the client, register the same codec and
functions, and call `with_map_lambda_project` with the project's name.

To test without Lambda, `with_in_process_planner_for::<MySession>()` runs the
tasks in the client, in the session that the Lambdas would have.
[`custom_operator.rs`](rust/distributed-lambda/tests/custom_operator.rs) is a
whole example.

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
(`lambda_time`) and whether it was a cold start.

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

`--allow-bucket` lets the `stage` workers read the data's bucket. It takes
the bucket's name, not its `s3://` URL.

## AI usage

Code and tests were written with AI assistance from Claude.
