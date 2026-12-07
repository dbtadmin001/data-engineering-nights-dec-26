"""Run and monitor a Fabric notebook job with the current Azure CLI identity."""

from __future__ import annotations

import argparse
import json
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.request


API_ROOT = "https://api.fabric.microsoft.com/v1"
TOKEN_RESOURCE = "https://api.fabric.microsoft.com"
TERMINAL_STATES = {"completed", "failed", "cancelled", "canceled"}


def get_access_token() -> str:
    if shutil.which("az") is None:
        raise RuntimeError("Azure CLI is required. Install it and run `az login` first.")
    result = subprocess.run(
        ["az", "account", "get-access-token", "--resource", TOKEN_RESOURCE, "--output", "json"],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError("Could not obtain a Fabric API token. Run `az login` and retry.")
    try:
        token = json.loads(result.stdout)["accessToken"]
    except (json.JSONDecodeError, KeyError) as error:
        raise RuntimeError("Azure CLI returned an unexpected token response.") from error
    if not token:
        raise RuntimeError("Azure CLI returned an empty Fabric API token.")
    return token


def api_request(url: str, token: str, method: str = "GET", body: dict | None = None):
    data = None if body is None else json.dumps(body).encode("utf-8")
    headers = {"Authorization": f"Bearer {token}", "Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    request = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        return urllib.request.urlopen(request, timeout=60)
    except urllib.error.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Fabric API returned HTTP {error.code}: {detail}") from error


def run_job(
    workspace_id: str,
    notebook_id: str,
    lakehouse_id: str | None,
    poll_seconds: int,
    timeout_seconds: int,
) -> int:
    token = get_access_token()
    submit_url = (
        f"{API_ROOT}/workspaces/{workspace_id}/items/{notebook_id}/jobs/instances"
        "?jobType=RunNotebook"
    )
    execution_data = {"compute": "Spark"}
    if lakehouse_id:
        execution_data["computeConfiguration"] = {
            "defaultLakehouse": {
                "referenceType": "ById",
                "itemId": lakehouse_id,
                "workspaceId": workspace_id,
            }
        }
    payload = {"executionData": execution_data}
    with api_request(submit_url, token, method="POST", body=payload) as response:
        location = response.headers.get("Location")
        retry_after = int(response.headers.get("Retry-After", poll_seconds))
    if not location:
        raise RuntimeError("Fabric accepted the notebook job but returned no Location header.")

    print(f"Notebook job submitted. First status check in {retry_after} seconds.")
    deadline = time.monotonic() + timeout_seconds
    time.sleep(max(retry_after, 1))
    while time.monotonic() < deadline:
        with api_request(location, token) as response:
            job = json.loads(response.read().decode("utf-8"))
            retry_after = int(response.headers.get("Retry-After", poll_seconds))
        status = str(job.get("status", "Unknown"))
        print(f"Job status: {status}")
        if status.lower() in TERMINAL_STATES:
            if status.lower() == "completed":
                print(f"Notebook job completed. Instance ID: {job.get('id', 'unknown')}")
                return 0
            print(f"Notebook job {status.lower()}: {job.get('failureReason') or 'no failure detail returned'}")
            return 1
        time.sleep(max(retry_after, 1))

    raise TimeoutError(f"Notebook job did not finish within {timeout_seconds} seconds.")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace-id", required=True, help="Fabric workspace ID")
    parser.add_argument("--notebook-id", required=True, help="Fabric notebook item ID")
    parser.add_argument(
        "--lakehouse-id",
        help="Optional Lakehouse ID override; the notebook defaults to worldimporters001",
    )
    parser.add_argument("--poll-seconds", type=int, default=20)
    parser.add_argument("--timeout-seconds", type=int, default=3600)
    args = parser.parse_args()
    try:
        return run_job(
            args.workspace_id,
            args.notebook_id,
            args.lakehouse_id,
            args.poll_seconds,
            args.timeout_seconds,
        )
    except Exception as error:
        print(f"ERROR: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
