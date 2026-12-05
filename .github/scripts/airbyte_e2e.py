"""
End-to-end test of the connector on a real Airbyte instance.

Drives a local Airbyte (installed with abctl) through its API the way a user
would through the UI:

 1. registers the connector image as a custom source definition (Airbyte runs `spec`),
 2. creates a source with a real CrUX API key and runs `check`,
 3. runs `discover` and checks the built-in streams and a custom report are there,
 4. creates a connection to the End-to-End Testing (/dev/null) destination,
 5. runs a sync and checks every stream emitted records from the real API,
 6. runs a second sync and checks the incremental state skipped what was already synced.

Configuration comes from environment variables:
    AIRBYTE_URL            default http://localhost:8000
    AIRBYTE_CLIENT_ID      from `abctl local credentials`
    AIRBYTE_CLIENT_SECRET  from `abctl local credentials`
    IMAGE_REPOSITORY       connector image repository, already loaded into the cluster
    IMAGE_TAG              connector image tag
    CRUX_API_KEY           Google Cloud API key with the Chrome UX Report API enabled

Uses only the standard library so it runs on a bare GitHub runner.
"""

import json
import os
import sys
import time
import urllib.error
import urllib.request

AIRBYTE_URL = os.environ.get("AIRBYTE_URL", "http://localhost:8000").rstrip("/")
DEV_NULL_REPOSITORY = "airbyte/destination-dev-null"
SYNC_TIMEOUT_SECONDS = 20 * 60

CUSTOM_REPORT = "e2e_desktop_history"
SOURCE_CONFIG = {
    "api_key": os.environ.get("CRUX_API_KEY", ""),
    "origins": ["https://www.google.com"],
    "urls": ["https://www.google.com/"],
    "form_factors": ["ALL_FORM_FACTORS", "PHONE"],
    "custom_reports": [
        {
            "name": CUSTOM_REPORT,
            "report_type": "history",
            "aggregation": "origin",
            "targets": ["https://www.google.com"],
            "form_factors": ["DESKTOP"],
            "collection_period_count": 4,
        }
    ],
}
EXPECTED_STREAMS = {"origin_records", "url_records", "origin_history", "url_history", CUSTOM_REPORT}


class E2EFailure(Exception):
    pass


def step(message):
    print(f"\n==> {message}", flush=True)


class Airbyte:
    def __init__(self):
        self.token = None

    def _call(self, path, body, authenticated=True, method="POST"):
        request = urllib.request.Request(
            f"{AIRBYTE_URL}{path}",
            data=json.dumps(body).encode() if body is not None else None,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
            method=method,
        )
        if authenticated:
            request.add_header("Authorization", f"Bearer {self.token}")
        try:
            with urllib.request.urlopen(request, timeout=600) as response:
                text = response.read().decode()
                return json.loads(text) if text else {}
        except urllib.error.HTTPError as error:
            raise E2EFailure(f"{method} {path} returned {error.code}: {error.read().decode()[:2000]}") from None

    def login(self):
        for attempt in range(30):
            try:
                response = self._call(
                    "/api/v1/applications/token",
                    {
                        "client_id": os.environ["AIRBYTE_CLIENT_ID"],
                        "client_secret": os.environ["AIRBYTE_CLIENT_SECRET"],
                        "grant-type": "client_credentials",
                    },
                    authenticated=False,
                )
                self.token = response["access_token"]
                return
            except (E2EFailure, urllib.error.URLError, ConnectionError) as error:
                print(f"  Airbyte API not ready yet ({error}), retrying...")
                time.sleep(10)
        raise E2EFailure("Could not get an Airbyte API token")

    def _with_refresh(self, path, body, method):
        # Tokens are short-lived; refresh on 401 once.
        try:
            return self._call(path, body, method=method)
        except E2EFailure as error:
            if " 401:" not in str(error):
                raise
            self.login()
            return self._call(path, body, method=method)

    def api(self, path, body):
        """Configuration API (the one the Airbyte UI uses)."""
        return self._with_refresh(f"/api/v1/{path}", body, "POST")

    def public_get(self, path):
        """Public API."""
        return self._with_refresh(f"/api/public/v1/{path}", None, "GET")

    def workspace_id(self):
        # workspaces/list needs instance admin rights in recent versions, so use
        # the public API, falling back to the default organization's workspaces.
        try:
            workspaces = self.public_get("workspaces").get("data") or []
            if workspaces:
                return workspaces[0]["workspaceId"]
        except E2EFailure as error:
            print(f"  public API workspaces failed ({error}), trying the default organization")
        response = self.api(
            "workspaces/list_by_organization_id",
            {"organizationId": "00000000-0000-0000-0000-000000000000", "pagination": {"pageSize": 10, "rowOffset": 0}},
        )
        return response["workspaces"][0]["workspaceId"]


def job_logs(airbyte, job_id):
    try:
        job = airbyte.api("jobs/get", {"id": job_id})
    except E2EFailure as error:
        return f"(could not fetch logs: {error})"
    lines = []
    for attempt in job.get("attempts", []):
        logs = attempt.get("logs") or {}
        lines.extend(logs.get("logLines") or [])
        for event in logs.get("events") or []:
            lines.append(event.get("message", ""))
    return "\n".join(lines[-300:])


def print_group(title, text):
    print(f"::group::{title}")
    print(text)
    print("::endgroup::")


def check_job_info(airbyte, what, response):
    info = response.get("jobInfo") or {}
    if info.get("succeeded") is False:
        print_group(f"{what} job logs", "\n".join((info.get("logs") or {}).get("logLines") or [])[-20000:])
        failure = info.get("failureReason") or {}
        raise E2EFailure(f"{what} failed: {failure.get('externalMessage') or failure or 'see logs above'}")


def run_sync(airbyte, connection_id, label):
    job = airbyte.api("connections/sync", {"connectionId": connection_id})["job"]
    job_id = job["id"]
    print(f"  {label}: job {job_id} started")
    deadline = time.time() + SYNC_TIMEOUT_SECONDS
    while True:
        response = airbyte.api("jobs/get", {"id": job_id})
        status = response["job"]["status"]
        if status in ("succeeded", "failed", "cancelled", "incomplete"):
            break
        if time.time() > deadline:
            raise E2EFailure(f"{label}: job {job_id} still {status} after {SYNC_TIMEOUT_SECONDS // 60} minutes")
        time.sleep(15)
    print(f"  {label}: job {job_id} {status}")
    if status != "succeeded":
        print_group(f"{label} logs", job_logs(airbyte, job_id))
        raise E2EFailure(f"{label} ended with status {status}")

    attempt = response["attempts"][-1]
    attempt = attempt.get("attempt", attempt)
    total = attempt.get("totalStats") or {}
    per_stream = {}
    for stream in attempt.get("streamStats") or []:
        stats = stream.get("stats") or {}
        per_stream[stream["streamName"]] = stats.get("recordsEmitted") or stats.get("recordsCommitted") or 0
    emitted = total.get("recordsEmitted") or sum(per_stream.values())
    for name in sorted(per_stream):
        print(f"    {name}: {per_stream[name]} records")
    print(f"  {label}: {emitted} records in total")
    return emitted, per_stream


def main():
    if not SOURCE_CONFIG["api_key"]:
        raise E2EFailure("CRUX_API_KEY is not set")
    airbyte = Airbyte()

    step("Logging in to the Airbyte API")
    airbyte.login()
    workspace_id = airbyte.workspace_id()
    print(f"  workspace {workspace_id}")

    step(f"Registering {os.environ['IMAGE_REPOSITORY']}:{os.environ['IMAGE_TAG']} as a custom source (runs spec)")
    definition = airbyte.api(
        "source_definitions/create_custom",
        {
            "workspaceId": workspace_id,
            "sourceDefinition": {
                "name": "Chrome UX Report (CrUX) - E2E",
                "dockerRepository": os.environ["IMAGE_REPOSITORY"],
                "dockerImageTag": os.environ["IMAGE_TAG"],
                "documentationUrl": "https://github.com/grimaldi89/airbyte-source-chrome-ux-report",
            },
        },
    )
    source_definition_id = definition["sourceDefinitionId"]
    print(f"  source definition {source_definition_id}")

    spec = airbyte.api(
        "source_definition_specifications/get",
        {"sourceDefinitionId": source_definition_id, "workspaceId": workspace_id},
    )
    properties = spec["connectionSpecification"].get("properties", {})
    if properties.get("api_key", {}).get("airbyte_secret") is not True:
        raise E2EFailure("api_key is not marked airbyte_secret in the spec Airbyte stored")
    print(f"  spec fields: {', '.join(properties)}")

    step("Creating the source")
    source_id = airbyte.api(
        "sources/create",
        {
            "workspaceId": workspace_id,
            "sourceDefinitionId": source_definition_id,
            "name": "CrUX E2E",
            "connectionConfiguration": SOURCE_CONFIG,
        },
    )["sourceId"]
    print(f"  source {source_id}")

    step("Checking the source against the real CrUX API")
    check = airbyte.api("sources/check_connection", {"sourceId": source_id})
    check_job_info(airbyte, "check", check)
    if check.get("status") != "succeeded":
        raise E2EFailure(f"check returned {check.get('status')}: {check.get('message')}")
    print("  check succeeded")

    step("Discovering streams")
    discovered = airbyte.api("sources/discover_schema", {"sourceId": source_id, "disable_cache": True})
    check_job_info(airbyte, "discover", discovered)
    catalog = discovered["catalog"]
    names = {entry["stream"]["name"] for entry in catalog["streams"]}
    print(f"  streams: {', '.join(sorted(names))}")
    missing = EXPECTED_STREAMS - names
    if missing:
        raise E2EFailure(f"Streams missing from discover: {', '.join(sorted(missing))}")

    step("Creating the /dev/null destination")
    definitions = airbyte.api("destination_definitions/list_for_workspace", {"workspaceId": workspace_id})
    dev_null = next(
        (d for d in definitions["destinationDefinitions"] if d["dockerRepository"] == DEV_NULL_REPOSITORY),
        None,
    )
    if dev_null is None:
        raise E2EFailure(f"{DEV_NULL_REPOSITORY} is not in this Airbyte's registry")
    destination_id = airbyte.api(
        "destinations/create",
        {
            "workspaceId": workspace_id,
            "destinationDefinitionId": dev_null["destinationDefinitionId"],
            "name": "dev-null",
            "connectionConfiguration": {"test_destination": {"test_destination_type": "SILENT"}},
        },
    )["destinationId"]
    print(f"  destination {destination_id} ({dev_null['dockerImageTag']})")

    step("Creating the connection (all streams, incremental append)")
    for entry in catalog["streams"]:
        stream, config = entry["stream"], entry["config"]
        if "incremental" not in stream["supportedSyncModes"]:
            raise E2EFailure(f"Stream {stream['name']} doesn't support incremental sync")
        config.update(selected=True, syncMode="incremental", destinationSyncMode="append")
        config["cursorField"] = stream.get("defaultCursorField") or ["collection_period_last_date"]
        config["primaryKey"] = stream.get("sourceDefinedPrimaryKey") or []
    connection_id = airbyte.api(
        "connections/create",
        {
            "name": "CrUX E2E",
            "sourceId": source_id,
            "destinationId": destination_id,
            "syncCatalog": catalog,
            "sourceCatalogId": discovered.get("catalogId"),
            "scheduleType": "manual",
            "status": "active",
        },
    )["connectionId"]
    print(f"  connection {connection_id}")

    step("First sync: records from the real API")
    first_total, first_streams = run_sync(airbyte, connection_id, "sync 1")
    if first_total == 0:
        raise E2EFailure("The first sync emitted no records")
    empty = sorted(name for name in EXPECTED_STREAMS if first_streams and not first_streams.get(name))
    if empty:
        raise E2EFailure(f"These streams emitted no records: {', '.join(empty)}")

    step("Second sync: incremental state skips what was already synced")
    second_total, _ = run_sync(airbyte, connection_id, "sync 2")
    if second_total >= first_total:
        raise E2EFailure(
            f"The second sync emitted {second_total} records, not fewer than the first ({first_total}). "
            "Incremental state isn't being applied."
        )

    print(f"\nE2E OK: sync 1 emitted {first_total} records, sync 2 emitted {second_total}.")


if __name__ == "__main__":
    try:
        main()
    except E2EFailure as failure:
        print(f"::error::E2E failed: {failure}")
        sys.exit(1)
