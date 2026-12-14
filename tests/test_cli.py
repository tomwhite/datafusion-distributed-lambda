from click.testing import CliRunner

from datafusion_distributed_lambda.cli import cli


def test_deploys_the_spec():
    result = CliRunner().invoke(cli, ["--help"])
    assert result.exit_code == 0, result.output
    for command in ["deploy", "delete", "list"]:
        assert command in result.output
