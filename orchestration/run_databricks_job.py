"""Trigger a Databricks job by name, wait for it, and fail loudly if it fails.

    python -m orchestration.run_databricks_job --job-name bronze_stops --param month=2026-11

Auth comes from the environment / .env (DATABRICKS_CONFIG_PROFILE or DATABRICKS_HOST + DATABRICKS_TOKEN).
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import timedelta

log = logging.getLogger("run_databricks_job")


def find_job_id(client, name: str) -> int:
    jobs = list(client.jobs.list(name=name))
    if not jobs:
        raise LookupError(f"no Databricks job named {name!r}: deploy the bundle (prod target) first")
    if len(jobs) > 1:
        ids = ", ".join(str(j.job_id) for j in jobs)
        raise LookupError(f"several jobs are named {name!r} ({ids}): keep only one")
    return jobs[0].job_id


def run_job(client, job_id: int, params: dict[str, str], timeout_min: int = 90):
    """Start the job and block until it ends. Returns the finished run; raises if it did not succeed."""
    waiter = client.jobs.run_now(job_id=job_id, job_parameters=params)
    log.info("started run %s of job %s with %s", waiter.run_id, job_id, params)
    run = waiter.result(timeout=timedelta(minutes=timeout_min))
    result = run.state.result_state.value if run.state and run.state.result_state else "UNKNOWN"
    log.info("run %s finished: %s (%s)", run.run_id, result, run.run_page_url)
    if result != "SUCCESS":
        message = run.state.state_message if run.state else ""
        raise RuntimeError(f"job run {run.run_id} ended with {result}: {message} {run.run_page_url}")
    return run


def parse_params(pairs: list[str]) -> dict[str, str]:
    params = {}
    for pair in pairs:
        key, sep, value = pair.partition("=")
        if not sep or not key:
            raise ValueError(f"--param must look like key=value, got {pair!r}")
        params[key] = value
    return params


def main(argv: list[str] | None = None, client=None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--job-name", required=True)
    parser.add_argument("--param", action="append", default=[], help="job parameter, key=value")
    parser.add_argument("--timeout-min", type=int, default=90)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    try:
        params = parse_params(args.param)
    except ValueError as err:
        parser.error(str(err))

    if client is None:
        from databricks.sdk import WorkspaceClient
        from dotenv import load_dotenv

        load_dotenv()
        client = WorkspaceClient()

    run_job(client, find_job_id(client, args.job_name), params, args.timeout_min)
    return 0


if __name__ == "__main__":
    sys.exit(main())
