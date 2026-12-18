# zarr-datafusion's deployment

The Lambdas built with `ZarrWorkerSession`: zarr-datafusion's codec, to
decode its operators, and its functions, with Icechunk support. Its own workspace and project, so
it deploys beside the default deployment.

```
cargo test                          # in-process, in ZarrWorkerSession
cargo lambda watch                  # the three Lambdas, locally
cargo run --example query -- --local --zarr <store> "SELECT avg(temperature) FROM data"
```

Needs zarr-datafusion's `datafusion-56` branch beside this checkout.
Deploying is as for the default deployment, with this directory's
`deploy.toml`.
