"""The `datafusion-distributed-lambda` command line."""

from pathlib import Path

import click
import map_lambda.deploy

from datafusion_distributed_lambda.deploy import SPEC


@click.group()
def cli() -> None:
    """Deploy the Lambdas that run DataFusion Distributed's stages; query them with `dfl`."""


for _command in map_lambda.deploy.commands(SPEC):
    cli.add_command(_command)


@cli.command("report")
@click.argument("directory", type=click.Path(exists=True, file_okay=False, path_type=Path))
@click.argument("iteration", type=int, default=0)
@click.option(
    "--timeline",
    type=click.Path(dir_okay=False, path_type=Path),
    help="Draw the iteration's timeline to this SVG (needs the diagnostics extra).",
)
def report(directory: Path, iteration: int, timeline: Path | None) -> None:
    """Price one iteration of a dflbench run, from its Lambdas' CloudWatch REPORT lines.

    DIRECTORY is the query's in a run's results: <dataset>/lambdas/<branch>/<query>.
    """
    from datafusion_distributed_lambda import report as reports

    reports.report(directory, iteration, timeline)
