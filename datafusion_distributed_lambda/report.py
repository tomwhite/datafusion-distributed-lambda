"""
What CloudWatch's REPORT lines say about one iteration of a `dflbench` run:
its workers' and dispatchers' billed time, its cost, and its timeline.

`dflbench` writes map-lambda's records of each iteration's calls as
`<i>-invocations.jsonl` and `<i>-dispatchers.jsonl`, in
`<dataset>/lambdas/<branch>/<query>/`, and its summary of each iteration,
with the workers' S3 requests, beside them in `<query>.json`.
"""

import json
from pathlib import Path

from map_lambda import DISPATCHER, Session
from map_lambda import cost as lambda_cost
from map_lambda.stats import Stats, distribution, read_jsonl

from datafusion_distributed_lambda.deploy import COMBINER, PROJECT, WORKER


def load(directory: Path, iteration: int) -> tuple[list[Stats], list[Stats]]:
    """The iteration's worker invocations and dispatchers."""
    return (
        read_jsonl(directory / f"{iteration}-invocations.jsonl"),
        read_jsonl(directory / f"{iteration}-dispatchers.jsonl"),
    )


def s3_requests(directory: Path, iteration: int) -> Stats:
    """The iteration's S3 requests, as map-lambda's cost module takes them,
    if the summary has them: deployments before they were counted don't."""
    summary = directory.parent / f"{directory.name}.json"
    if not summary.exists():
        return {}
    iterations = json.loads(summary.read_text())["iterations"]
    if iteration >= len(iterations):
        return {}
    counts = iterations[iteration]
    kinds = ("s3_gets", "s3_puts", "s3_lists")
    return {k: counts[k] for k in kinds if counts.get(k) is not None}


def dispatcher_function(record: Stats) -> str:
    """The name of the dispatcher that made `record`'s call, before the project's."""
    return f"{DISPATCHER}-{COMBINER}" if record.get("combine") else DISPATCHER


def report(directory: Path, iteration: int, timeline: Path | None = None) -> None:
    invocations, dispatcher_records = load(directory, iteration)
    if not invocations:
        print(f"no invocations recorded in {directory} for iteration {iteration}")
        return
    deployed = Session(project=PROJECT)

    def progress(line: str) -> None:
        print(f"  {line}", flush=True)

    print("waiting for CloudWatch Logs Insights...", flush=True)
    workers = lambda_cost.fetch_reports(
        invocations, deployed.function_name(WORKER), on_progress=progress
    )
    dispatchers: list[Stats] = []
    for name in sorted({dispatcher_function(d) for d in dispatcher_records}):
        records = [d for d in dispatcher_records if dispatcher_function(d) == name]
        dispatchers += lambda_cost.fetch_reports(
            records, deployed.function_name(name), on_progress=progress
        )

    print(
        f"{len(workers):,} of {len(invocations):,} workers "
        f"({sum(w['init_ms'] is not None for w in workers):,} cold), "
        f"{len(dispatchers):,} of {len(dispatcher_records):,} dispatchers "
        f"({sum(d['init_ms'] is not None for d in dispatchers):,} cold) found in CloudWatch"
    )
    for label, records in [("workers", workers), ("dispatchers", dispatchers)]:
        if records:
            print(distribution(f"{label} ran", [r["execution_ms"] for r in records]))
            inits = [r["init_ms"] for r in records if r["init_ms"] is not None]
            if inits:
                print(distribution(f"{label} init", inits))
    priced = workers + dispatchers
    if priced:
        # The cost module sums each kind over the records, so the
        # iteration's total can ride on any one.
        priced[0] = {**priced[0], **s3_requests(directory, iteration)}
    expected = len(invocations) + len(dispatcher_records)
    print(lambda_cost.estimate_cost(priced, missing=expected - len(priced)))

    if timeline is not None:
        # needs map-lambda's diagnostics extra, for matplotlib
        from map_lambda.timeline import generate_timeline

        ran = {w["req_id"]: w for w in workers}
        figure = generate_timeline(
            [ran.get(r["req_id"], r) for r in invocations],
            title=f"{directory.name}, iteration {iteration}",
        )
        figure.savefig(timeline)
        print(f"timeline in {timeline}")
