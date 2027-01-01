import json

from datafusion_distributed_lambda.report import dispatcher_function, load, s3_requests


def test_a_combine_is_dispatched_by_the_partial_reduce_dispatcher():
    assert dispatcher_function({"combine": True}) == "dispatcher-partial-reduce"
    assert dispatcher_function({"combine": False}) == "dispatcher"


def test_loads_an_iterations_records(tmp_path):
    invocation = {"call": 0, "call_start": 1.0, "index": 0, "req_id": "w", "stage": 2}
    dispatcher = {"call": 0, "call_start": 1.0, "req_id": "d", "combine": True, "stage": 2}
    (tmp_path / "1-invocations.jsonl").write_text(json.dumps(invocation) + "\n")
    (tmp_path / "1-dispatchers.jsonl").write_text(json.dumps(dispatcher) + "\n")
    assert load(tmp_path, 1) == ([invocation], [dispatcher])


def test_reads_an_iterations_s3_requests_from_its_summary(tmp_path):
    counted = {"s3_gets": 5, "s3_puts": 2, "s3_lists": 0}
    iterations = [counted, dict.fromkeys(counted), {}]
    (tmp_path / "q1.json").write_text(json.dumps({"iterations": iterations}))
    assert s3_requests(tmp_path / "q1", 0) == counted
    assert s3_requests(tmp_path / "q1", 1) == {}
    assert s3_requests(tmp_path / "q1", 2) == {}
    assert s3_requests(tmp_path / "q1", 3) == {}
    assert s3_requests(tmp_path / "q6", 0) == {}
