"""
Validate the Airbyte protocol messages a connector command wrote to a JSONL file.

Usage:
    check_output.py spec <file>
    check_output.py discover <file> <expected stream>...
    check_output.py check <file>
    check_output.py check-fails <file>
    check_output.py read <file>

Exits with status 1 and prints GitHub Actions error annotations when a check fails.
"""

import json
import sys
from collections import Counter


def load(path):
    messages = []
    with open(path) as file:
        for line in file:
            line = line.strip()
            if line.startswith("{"):
                try:
                    messages.append(json.loads(line))
                except json.JSONDecodeError:
                    pass
    return messages


def errors_in(messages):
    return [
        m["trace"]["error"]
        for m in messages
        if m.get("type") == "TRACE" and m.get("trace", {}).get("type") == "ERROR"
    ]


def fail(reason, messages=()):
    print(f"::error::{reason}")
    for error in errors_in(messages):
        print(f"  {error.get('failure_type')}: {error.get('message')}")
        if error.get("internal_message"):
            print(f"    {error['internal_message']}")
    sys.exit(1)


def only(messages, message_type):
    found = [m for m in messages if m.get("type") == message_type]
    if len(found) != 1:
        fail(f"Expected exactly one {message_type} message, got {len(found)}", messages)
    return found[0]


def check_spec(messages):
    spec = only(messages, "SPEC")["spec"]["connectionSpecification"]
    properties = spec.get("properties", {})
    if "api_key" not in spec.get("required", []):
        fail("api_key must be a required field")
    if properties.get("api_key", {}).get("airbyte_secret") is not True:
        fail("api_key must be marked airbyte_secret so Airbyte masks it")
    print(f"spec OK: {len(properties)} fields: {', '.join(properties)}")


def check_discover(messages, expected_streams):
    streams = {s["name"]: s for s in only(messages, "CATALOG")["catalog"]["streams"]}
    missing = sorted(set(expected_streams) - set(streams))
    if missing:
        fail(f"Streams missing from the catalog: {', '.join(missing)}")
    for name, stream in streams.items():
        if not stream.get("json_schema", {}).get("properties"):
            fail(f"Stream {name} has no schema properties")
        if not stream.get("source_defined_primary_key"):
            fail(f"Stream {name} has no primary key")
        if "incremental" not in stream.get("supported_sync_modes", []):
            fail(f"Stream {name} doesn't support incremental sync")
        if stream.get("default_cursor_field") != ["collection_period_last_date"]:
            fail(f"Stream {name} has an unexpected cursor field: {stream.get('default_cursor_field')}")
    print(f"discover OK: {', '.join(streams)}")


def connection_status(messages):
    return only(messages, "CONNECTION_STATUS")["connectionStatus"]


def check_check(messages):
    status = connection_status(messages)
    if status["status"] != "SUCCEEDED":
        fail(f"check failed: {status.get('message')}", messages)
    print("check OK: SUCCEEDED")


def check_check_fails(messages):
    status = connection_status(messages)
    if status["status"] != "FAILED":
        fail("check with an invalid API key should fail but succeeded")
    print(f"check with invalid key OK: FAILED ({status.get('message', '')[:200]})")


def check_read(messages):
    errors = errors_in(messages)
    if errors:
        fail(f"read emitted {len(errors)} error(s)", messages)
    records = Counter(m["record"]["stream"] for m in messages if m.get("type") == "RECORD")
    if not records:
        fail("read returned no records")
    states = [m for m in messages if m.get("type") == "STATE"]
    if not states:
        fail("read emitted no state, so incremental syncs would start over every time")
    for stream, count in sorted(records.items()):
        print(f"  {stream}: {count} records")
    print(f"read OK: {sum(records.values())} records, {len(states)} state messages")


def main(argv):
    if len(argv) < 3:
        print(__doc__)
        sys.exit(2)
    command, path, *rest = argv[1:]
    messages = load(path)
    if not messages:
        fail(f"{path} contains no Airbyte messages")
    checks = {
        "spec": lambda: check_spec(messages),
        "discover": lambda: check_discover(messages, rest),
        "check": lambda: check_check(messages),
        "check-fails": lambda: check_check_fails(messages),
        "read": lambda: check_read(messages),
    }
    if command not in checks:
        print(__doc__)
        sys.exit(2)
    checks[command]()


if __name__ == "__main__":
    main(sys.argv)
