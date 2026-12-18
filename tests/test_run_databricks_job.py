from types import SimpleNamespace

import pytest

from orchestration.run_databricks_job import find_job_id, main, parse_params, run_job


class FakeJobs:
    def __init__(self, jobs, result="SUCCESS"):
        self.jobs = jobs
        self.result_state = result
        self.started = []

    def list(self, name=None):
        return [j for j in self.jobs if j.settings.name == name]

    def run_now(self, job_id, job_parameters):
        self.started.append((job_id, job_parameters))
        state = SimpleNamespace(result_state=SimpleNamespace(value=self.result_state), state_message="boom")
        run = SimpleNamespace(run_id=7, run_page_url="https://x/run/7", state=state)
        return SimpleNamespace(run_id=7, result=lambda timeout: run)


def client(*names, result="SUCCESS"):
    jobs = [SimpleNamespace(job_id=i + 1, settings=SimpleNamespace(name=n)) for i, n in enumerate(names)]
    return SimpleNamespace(jobs=FakeJobs(jobs, result))


def test_finds_job_by_exact_name():
    assert find_job_id(client("[dev me] bronze_stops", "bronze_stops"), "bronze_stops") == 2


def test_missing_or_duplicate_job_is_an_error():
    with pytest.raises(LookupError, match="deploy the bundle"):
        find_job_id(client("other"), "bronze_stops")
    with pytest.raises(LookupError, match="several"):
        find_job_id(client("bronze_stops", "bronze_stops"), "bronze_stops")


def test_run_passes_params_and_returns_run():
    c = client("bronze_stops")
    assert run_job(c, 1, {"month": "2026-11"}).run_id == 7
    assert c.jobs.started == [(1, {"month": "2026-11"})]


def test_failed_run_raises():
    with pytest.raises(RuntimeError, match="FAILED"):
        run_job(client("bronze_stops", result="FAILED"), 1, {})


def test_parse_params():
    assert parse_params(["month=2026-11", "x=a=b"]) == {"month": "2026-11", "x": "a=b"}
    with pytest.raises(ValueError):
        parse_params(["month"])


def test_cli_end_to_end_with_fake_client():
    c = client("bronze_stops")
    assert main(["--job-name", "bronze_stops", "--param", "month=2026-11"], client=c) == 0
    assert c.jobs.started == [(1, {"month": "2026-11"})]
