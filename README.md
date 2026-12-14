# datafusion-distributed-lambda

Run [Apache DataFusion](https://github.com/apache/datafusion) on AWS Lambda.
SQL is planned and run by
[DataFusion Distributed](https://github.com/datafusion-contrib/datafusion-distributed)
(DFD), with its stages run on
[map-lambda](https://github.com/tomwhite/map-lambda).

> [!NOTE]
> This project is not part of Apache DataFusion or DataFusion Distributed.

DFD's hooks hand each stage to map-lambda, which runs its tasks as Lambda
invocations, and the client runs the head over their outputs. An aggregate
over one scan is reduced in a tree, map-lambda's dispatchers combining the
leaf tasks' partial aggregates before they reach the client. A plan that
can't run this way, such as one that shuffles rows, is refused when it's
planned.

The plan for `top-lineitems`, a top-N rather than an aggregate, on DFD
workers, and on AWS Lambda:

![top-lineitems' plan on DFD workers, and on AWS Lambda](docs/architecture.svg)

It runs on AWS, or locally with `cargo lambda watch` standing in for Lambda.

## Building

From `rust/`:

```
cargo build
cargo test
```

The tests run TPC-H queries in-process, reading the data DFD's own tests
generate in a DFD checkout beside this one, or the directory in
`TPCH_DATA`.

The map-lambda crates are pinned to its `v0.4.0` tag. DFD is the
`dfd-lambda` branch of a fork: upstream's `main` with a public encoding of
metrics sets, which `EXPLAIN ANALYZE` needs to carry each Lambda's metrics
back, and the benchmark queries embedded in `dflbench`, so it runs away
from where it was built.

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
(`lambda_time`) and whether it was a cold start.

## The query example

For experiments, `examples/query.rs` runs one query file with the tables
and settings as flags, times it, and can check it single-node. From
`rust/`, with Parquet in a directory per table, such as the TPC-H data
DFD's tests generate:

```
cargo test -p datafusion-distributed-lambda
cargo run -p datafusion-distributed-lambda --example query -- ../queries/q6.sql --data <dir> --tables lineitem --explain
cargo run -p datafusion-distributed-lambda --example query -- ../queries/q6.sql --data <dir> --tables lineitem --graphviz q6.dot
cargo run -p datafusion-distributed-lambda --example query -- ../queries/q6.sql --data <dir> --tables lineitem --in-process --check
cargo run -p datafusion-distributed-lambda --example query -- ../queries/q6.sql --data <dir> --tables lineitem --local --tasks 16 --dispatchers 4 --check
```

`--tables` names the tables the query reads, each a directory under
`--data`, which is a local directory or an `s3://` URL. `--explain` prints
the plan as DFD runs it: for a combine, stage 1 is the workers, stage 2 the
dispatchers, and the rest the client. `--graphviz` writes it as Graphviz
DOT instead, for `dot -Tsvg`. `--in-process` runs the tasks in the client
through the same encoding, reducing each dispatcher's share as the
dispatcher would. `--local` sends the calls to `cargo lambda watch` started
in `rust/`; without either, they go to the project deployed on AWS. There
must be at least two dispatchers, since DFD folds a one-task stage into the
head.

## Deploying

`rust/deploy.toml` is the map-lambda deploy spec. From `rust/`, with AWS
credentials, Rust, Zig and cargo lambda:

```
uvx --python 3.12 --from 'map-lambda[deploy]==0.4.0' map-lambda-deploy --spec deploy.toml deploy --from-source --allow-bucket <bucket>
```

`--allow-bucket` lets the `stage` workers read the data's bucket. It takes
the bucket's name, not its `s3://` URL.

## AI usage

Code and tests were written with AI assistance from Claude.
