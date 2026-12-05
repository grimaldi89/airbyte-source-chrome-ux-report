#!/usr/bin/env bash
# Runs an Airbyte protocol command (spec, check, discover, read) against the
# connector in the current directory, using the declarative manifest base image.
# Mounts secrets/ and integration_tests/ so configs can be passed as
# /secrets/<file> and /integration_tests/<file>.
#
# Usage, from source-chrome-ux-report/:
#   ../.github/scripts/run_connector.sh check --config /secrets/config.json
#
# The exit code of the connector is not propagated: check_output.py validates
# the Airbyte messages instead, so failures are reported with their reason.
set -uo pipefail

image="${SDM_IMAGE:-airbyte/source-declarative-manifest:7.49.0}"
code_dir=/airbyte/integration_code/source_declarative_manifest

mounts=(
  -v "$PWD/manifest.yaml:$code_dir/manifest.yaml:ro"
  -v "$PWD/components.py:$code_dir/components.py:ro"
  -v "$PWD/integration_tests:/integration_tests:ro"
)
if [ -d secrets ]; then
  mounts+=(-v "$PWD/secrets:/secrets:ro")
fi

docker run --rm -e AIRBYTE_ENABLE_UNSAFE_CODE=true "${mounts[@]}" "$image" "$@" \
  || echo "connector exited with status $?" >&2
