"""The `datafusion-distributed-lambda` command line."""

import click
import map_lambda.deploy

from datafusion_distributed_lambda.deploy import SPEC


@click.group()
def cli() -> None:
    """Deploy the Lambdas that run DataFusion Distributed's stages; query them with `dfl`."""


for _command in map_lambda.deploy.commands(SPEC):
    cli.add_command(_command)
