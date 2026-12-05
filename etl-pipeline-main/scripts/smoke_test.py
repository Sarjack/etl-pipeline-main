"""Smoke test for the running Docker stack (docker compose up -d).

Checks the API, the dashboard, the seeded data and the refund model, then runs
Dagster's refresh_all_job end to end and waits for it to succeed.

    python scripts/smoke_test.py [--api http://localhost:8000] [--dagster http://localhost:3000]

Only the standard library, so it runs anywhere. Exits 1 on the first failure.
"""
import argparse
import json
import sys
import time
import urllib.error
import urllib.request

LOCATION = {"repositoryLocationName": "src.orchestration.definitions", "repositoryName": "__repository__"}


def fetch(url, data=None, timeout=30):
    body = json.dumps(data).encode() if data is not None else None
    req = urllib.request.Request(url, body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read()
    try:
        return json.loads(raw)
    except ValueError:
        return raw.decode("utf-8", "replace")


def wait_for(url, seconds):
    deadline = time.time() + seconds
    while True:
        try:
            return fetch(url)
        except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
            if time.time() > deadline:
                raise SystemExit(f"FAIL  {url} not reachable after {seconds}s: {e}")
            time.sleep(3)


def check(name, ok, detail=""):
    print(f"{'ok  ' if ok else 'FAIL'}  {name}{': ' + str(detail) if detail else ''}")
    if not ok:
        sys.exit(1)


def gql(dagster, query, variables=None):
    out = fetch(f"{dagster}/graphql", {"query": query, "variables": variables or {}})
    if out.get("errors"):
        raise SystemExit(f"FAIL  Dagster GraphQL: {out['errors']}")
    return out["data"]


def check_api(api):
    health = wait_for(f"{api}/health", 180)
    check("API health", health.get("database") == "connected", health)

    status = fetch(f"{api}/status")
    names = sorted(status.get("pipelines", {}))
    check("pipelines registered", len(names) == 3 and status.get("database_connected"), names)

    page = fetch(f"{api}/dashboard")
    check("dashboard served", "Ask your data" in page and "Refunds to review" in page)

    risk = fetch(f"{api}/refund-risk?days=90&limit=5")
    summary = risk.get("summary") or {}
    check("refund model trained and tickets scored",
          bool(risk.get("model")) and summary.get("reviewed", 0) > 0 and summary.get("high_risk", 0) > 0,
          summary)

    ask = fetch(f"{api}/ask/status")
    # Ollama is optional (not available in CI): the endpoint must answer either way
    check("ask status answers", "ollama" in ask, f"ollama={ask.get('ollama')}")


def check_dagster(dagster, timeout):
    wait_for(f"{dagster}/server_info", 180)
    data = gql(dagster, """query($s: RepositorySelector!) { repositoryOrError(repositorySelector: $s) {
        ... on Repository { jobs { name } schedules { name } }
        ... on PythonError { message } } }""", {"s": LOCATION})
    repo = data["repositoryOrError"]
    check("Dagster code loaded", "jobs" in repo, repo.get("message", ""))
    jobs = {j["name"] for j in repo["jobs"]}
    check("Dagster jobs", {"pipelines_job", "warehouse_job", "refresh_all_job"} <= jobs, sorted(jobs))
    check("Dagster schedules", len(repo["schedules"]) == 2, [s["name"] for s in repo["schedules"]])

    launch = gql(dagster, """mutation($p: ExecutionParams!) { launchRun(executionParams: $p) {
        __typename ... on LaunchRunSuccess { run { runId } } ... on PythonError { message } } }""",
                 {"p": {"selector": {**LOCATION, "jobName": "refresh_all_job"}}})["launchRun"]
    check("refresh_all_job launched", launch["__typename"] == "LaunchRunSuccess", launch.get("message", ""))
    run_id = launch["run"]["runId"]

    start = time.time()
    while True:
        run = gql(dagster, """query($id: ID!) { runOrError(runId: $id) { ... on Run { status
            stats { ... on RunStatsSnapshot { stepsSucceeded stepsFailed materializations } } } } }""",
                  {"id": run_id})["runOrError"]
        if run["status"] in ("SUCCESS", "FAILURE", "CANCELED"):
            break
        if time.time() - start > timeout:
            check("refresh_all_job finished", False, f"still {run['status']} after {timeout}s")
        time.sleep(3)
    check(f"refresh_all_job succeeded in {time.time() - start:.0f}s", run["status"] == "SUCCESS", run["stats"])


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--api", default="http://localhost:8000")
    parser.add_argument("--dagster", default="http://localhost:3000")
    parser.add_argument("--run-timeout", type=int, default=600, help="Seconds to wait for the Dagster run")
    args = parser.parse_args()
    check_api(args.api.rstrip("/"))
    check_dagster(args.dagster.rstrip("/"), args.run_timeout)
    print("All smoke tests passed")


if __name__ == "__main__":
    main()
