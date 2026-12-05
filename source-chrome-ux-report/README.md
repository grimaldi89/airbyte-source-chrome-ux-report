# Chrome UX Report (CrUX) source connector

This directory contains the manifest-only connector for `source-chrome-ux-report`.
It reads real-user Core Web Vitals from the [CrUX API](https://developer.chrome.com/docs/crux/api)
and the [CrUX History API](https://developer.chrome.com/docs/crux/history-api).

For information about how to configure and use this connector within Airbyte, see
[the connector's full documentation](https://docs.airbyte.com/integrations/sources/chrome-ux-report).

## Files

| File | Purpose |
| :--- | :--- |
| `manifest.yaml` | Declarative (low-code) definition: spec, streams, schemas, error handling, rate limiting |
| `components.py` | `CruxRecordExtractor`: normalizes API responses and explodes history responses into one record per collection period |
| `metadata.yaml` | Airbyte registry metadata |
| `unit_tests/` | Unit tests (mocked HTTP) for the manifest and the custom component |
| `integration_tests/` | Catalog and config fixtures used by the acceptance tests |

## Local development

The connector runs on the `airbyte/source-declarative-manifest` base image, so no build step is needed to try it.

Create `secrets/config.json` (see `integration_tests/sample_config.json`), then from this directory:

```bash
IMG=airbyte/source-declarative-manifest:7.49.0
D=/airbyte/integration_code/source_declarative_manifest
run() {
  docker run --rm -e AIRBYTE_ENABLE_UNSAFE_CODE=true \
    -v "$PWD/manifest.yaml:$D/manifest.yaml:ro" \
    -v "$PWD/components.py:$D/components.py:ro" \
    -v "$PWD/secrets:/secrets:ro" \
    -v "$PWD/integration_tests:/integration_tests:ro" \
    "$IMG" "$@"
}

run spec
run check --config /secrets/config.json
run discover --config /secrets/config.json
run read --config /secrets/config.json --catalog /integration_tests/configured_catalog.json
```

### Unit tests

```bash
cd unit_tests
poetry install
poetry run pytest
```

### Building and testing inside the Airbyte repository

Once this folder lives at `airbyte-integrations/connectors/source-chrome-ux-report`:

```bash
airbyte-cdk image build        # builds airbyte/source-chrome-ux-report:dev
airbyte-cdk connector test     # runs the standard connector tests
```

See the [Connector Builder guide](https://docs.airbyte.com/platform/connector-development/connector-builder-ui/overview)
and the [contribution guide](https://docs.airbyte.com/platform/connector-development/submit-new-connector).
