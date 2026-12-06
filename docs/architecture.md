# Architecture: source-chrome-ux-report

This document describes how the Chrome UX Report (CrUX) source connector is built, and how it follows the conventions Airbyte sets for connectors. It is written for contributors and reviewers. For setup and usage, see the [user documentation](integrations/sources/chrome-ux-report.md).

## Overview

The connector is a **manifest-only, low-code** Airbyte source. It has no Python package and no Dockerfile of its own:

- [`manifest.yaml`](../source-chrome-ux-report/manifest.yaml) declares the spec, streams, requests, pagination-free partitioning, incremental sync, error handling and schemas with the [Declarative (low-code) framework](https://docs.airbyte.com/platform/connector-development/config-based/low-code-cdk-overview).
- [`components.py`](../source-chrome-ux-report/components.py) holds the one custom component, `CruxRecordExtractor`, for the response reshaping YAML can't express.
- The runtime is Airbyte's `source-declarative-manifest` base image, pinned in [`metadata.yaml`](../source-chrome-ux-report/metadata.yaml). The image copies the manifest and components into the base image; nothing else is built.

```mermaid
flowchart LR
  subgraph Airbyte["Airbyte platform"]
    P["Scheduler / worker"]
    D[("Destination")]
  end
  subgraph Image["source-chrome-ux-report image"]
    SDM["source-declarative-manifest<br/>(airbyte-cdk 7.49.0)"]
    M["manifest.yaml"]
    C["components.py<br/>CruxRecordExtractor"]
    SDM --> M
    SDM --> C
  end
  subgraph Google["Google"]
    Q["CrUX API<br/>records:queryRecord"]
    H["CrUX History API<br/>records:queryHistoryRecord"]
  end
  P -- "spec / check / discover / read<br/>(Airbyte Protocol over stdout)" --> SDM
  SDM -- "HTTPS POST<br/>X-Goog-Api-Key" --> Q
  SDM -- "HTTPS POST<br/>X-Goog-Api-Key" --> H
  P --> D
```

## Airbyte Protocol commands

The connector speaks the [Airbyte Protocol](https://docs.airbyte.com/platform/understanding-airbyte/airbyte-protocol): each command reads JSON files and writes JSON messages to stdout.

| Command    | What it does here | API calls |
| :--------- | :---------------- | :-------- |
| `spec`     | Returns `spec.connection_specification` from the manifest: `api_key` (marked `airbyte_secret`), `origins`, `urls`, `form_factors`, `metrics`, `custom_reports`. | None |
| `check`    | `CheckStream` reads the first partition of `origin_records` and `url_records`, and of one custom report through `dynamic_streams_check_configs`. A 401/403/400 becomes a `config_error` with an actionable message. | 1 per checked stream |
| `discover` | Returns the 4 built-in streams plus one stream per entry in `custom_reports`, each with its JSON schema, primary key and cursor. | None |
| `read`     | Reads the configured streams, emitting `RECORD` messages and per-partition `STATE` messages. | 1 per target × form factor × stream |

## Streams

| Stream | Endpoint | Partitioned by | Primary key |
| :----- | :------- | :------------- | :---------- |
| `origin_records` | `records:queryRecord` | `origins` × `form_factors` | `origin`, `form_factor`, `collection_period_last_date` |
| `url_records` | `records:queryRecord` | `urls` × `form_factors` | `url`, `form_factor`, `collection_period_last_date` |
| `origin_history` | `records:queryHistoryRecord` | `origins` × `form_factors` | `origin`, `form_factor`, `collection_period_last_date` |
| `url_history` | `records:queryHistoryRecord` | `urls` × `form_factors` | `url`, `form_factor`, `collection_period_last_date` |
| *custom report* | either | its own `targets` × `form_factors` | `origin` or `url`, `form_factor`, `collection_period_last_date` |

The four built-in streams are composed from shared definitions (`base_requester`, `daily_requester`, `history_requester`, `record_selector`, `incremental_sync` and the partition routers), so they differ only in endpoint and target list.

### Custom reports (dynamic streams)

`custom_reports` is a `DynamicDeclarativeStream`. A `ConfigComponentsResolver` reads each item of the `custom_reports` config array and patches a single `stream_template` with `ComponentMappingDefinition`s:

| Config field | Patched into the template |
| :----------- | :------------------------ |
| `name` | stream name |
| `aggregation` (`origin` / `url`) | first primary key field, partition cursor field, request body field |
| `targets` | values of the target partition router |
| `form_factors` | values of the form factor partition router |
| `report_type` (`latest` / `history`) | request URL; `history` also sets `collectionPeriodCount` |
| `metrics` | request body `metrics`, without the soft navigation metrics for `history` |
| `collection_period_count` | request body `collectionPeriodCount` |

This lets users add streams without a code change, while every custom stream keeps the record shape, primary key and sync modes of the built-in ones.

## Request flow

The CrUX API takes one origin or URL per request and has no pagination and no date filter. Each stream therefore fans out into one request per partition:

```mermaid
sequenceDiagram
  autonumber
  participant R as Partition routers
  participant Q as HttpRequester
  participant B as api_budget
  participant API as CrUX API
  participant E as Error handler
  participant X as CruxRecordExtractor
  participant I as Client-side cursor

  R->>Q: partition {origin|url, form_factor}
  Q->>B: acquire call (140/min)
  Q->>API: POST {origin|url, formFactor, metrics[, collectionPeriodCount]}
  API-->>E: response
  alt 200
    E->>X: response
    X->>I: 1 record (daily) or N records (history, one per week)
    I-->>R: records newer than the partition's state
  else 404 not enough data
    E-->>R: IGNORE, log and skip the partition
  else 429
    E->>Q: RATE_LIMITED, exponential backoff and retry
  else 400 / 401 / 403
    E-->>R: FAIL with config_error
  end
```

### Request body

| Field | Source |
| :---- | :----- |
| `origin` or `url` | the partition, injected with `RequestOption` into `body_json` |
| `formFactor` | the partition; omitted for `ALL_FORM_FACTORS` so the API aggregates every device class |
| `metrics` | `config.metrics`; omitted when empty so the API returns every metric. History requests drop the `*_with_softnavs` metrics the History API rejects |
| `collectionPeriodCount` | 40 for the built-in history streams, configurable for custom reports |

Empty values are dropped from the JSON body by the CDK, which is how optional fields are omitted.

## Record model

`CruxRecordExtractor` turns both response shapes into one record shape, so the daily and history streams can share a schema:

- **History explosion:** a history response holds parallel arrays, one item per weekly collection period. The extractor emits one record per period, with metrics shaped like a daily response.
- **Normalization:** dates become ISO 8601 strings; CLS values, which the API sends as strings, become numbers; `"NaN"` and missing history data points become `null`; `form_factor` defaults to `ALL_FORM_FACTORS`.
- **Core Web Vitals summary:** the p75 of LCP, INP and CLS is copied to `lcp_p75`, `inp_p75` and `cls_p75` and rated `good`, `needs_improvement` or `poor` with the official thresholds. `core_web_vitals_status` is the worst of the three, which matches how Search Console rates a URL.
- **Forward compatibility:** the full `metrics` object is kept and the schemas set `additionalProperties: true`, so metrics Google adds later reach the destination without a connector release.

Schemas are declared inline in the manifest (`InlineSchemaLoader`) under `schemas:`, one for origin records, one for URL records and one for custom reports.

## Incremental sync and state

The API always returns the latest collection period (daily) or the last N weeks (history); it can't be asked for "data since X". Incremental sync is therefore **client-side**:

- `DatetimeBasedCursor` on `collection_period_last_date`, with `is_client_side_incremental: true`. Every sync makes the same requests, and the connector drops the records at or before the saved cursor.
- State is kept **per partition**, so adding an origin or a form factor backfills only that partition:

```json
{
  "states": [
    { "partition": { "origin": "https://example.com", "form_factor": "PHONE" },
      "cursor": { "collection_period_last_date": "2026-10-24" } }
  ],
  "state": { "collection_period_last_date": "2026-10-24" },
  "use_global_cursor": false
}
```

Because the cursor is part of the primary key, `Incremental | Append + Deduped` is the recommended sync mode, and re-syncing the same period is idempotent.

## Error handling and rate limiting

| Situation | Handling | Failure type |
| :-------- | :------- | :----------- |
| `404 NOT_FOUND`: CrUX has no data for this target and form factor | `IGNORE`: logged, the partition is skipped, the sync continues | none |
| `429` | `RATE_LIMITED`: retried with `ExponentialBackoffStrategy` | transient |
| `401`, `403`: invalid key, API disabled or key restrictions | `FAIL` with a message on how to fix the key | `config_error` |
| `400`: invalid origin, URL or metric | `FAIL` with the API's own message | `config_error` |
| `5xx`, network errors | CDK default retries with exponential backoff | `system_error` after retries |

The CrUX quota is 150 queries per minute per Google Cloud project, shared by both endpoints. The manifest declares an `api_budget` with a `MovingWindowCallRatePolicy` of 140 calls per minute, which keeps a margin for other clients of the same project and applies across all streams of a sync.

Marking user-fixable errors as `config_error` follows Airbyte's error-handling convention: the platform shows them to the user instead of retrying the sync or alerting Airbyte.

## Security

- `api_key` is declared with `airbyte_secret: true`, so Airbyte encrypts it and masks it in the UI and logs.
- The key is sent in the `X-Goog-Api-Key` header, never in the URL, so it doesn't end up in request logs.
- `metadata.yaml` declares `allowedHosts: chromeuxreport.googleapis.com`, so the platform can restrict the connector's network access to that host.
- Real configs live in `secrets/`, which is git-ignored. CI runs a [gitleaks](https://github.com/gitleaks/gitleaks) scan on every pull request.

## How the connector follows Airbyte conventions

| Convention | Where it's met |
| :--------- | :------------- |
| Manifest-only connector on the pinned `source-declarative-manifest` base image | `metadata.yaml` → `connectorBuildOptions.baseImage`, tags `cdk:low-code` and `language:manifest-only` |
| Manifest `version` matches the base image's CDK | `manifest.yaml` → `version: 7.49.0`; checked in CI |
| Connector folder named `source-<name>`, image `airbyte/source-<name>` | `source-chrome-ux-report/`, `dockerRepository` |
| Registry metadata: definition ID, release stage, support level, license, docs URL, icon | `metadata.yaml`, `icon.svg` |
| Network access declared | `allowedHosts` |
| Secrets marked `airbyte_secret` | `spec` → `api_key`; checked in CI |
| Every stream has a schema, a primary key and a cursor | `schemas:`, `primary_key`, `incremental_sync`; checked in CI |
| User-fixable errors are `config_error` with actionable messages | `error_handler.response_filters` |
| Rate limits respected | `api_budget`, `RATE_LIMITED` on 429 |
| User docs with prerequisites, setup guide, sync modes, streams, limitations and changelog | `docs/integrations/sources/chrome-ux-report.md` |
| Changelog row for every `dockerImageTag` | docs changelog; checked in CI |
| Unit tests with mocked HTTP in `unit_tests/` (Poetry project) | `unit_tests/test_source.py` |
| Connector Acceptance Test configuration | `acceptance-test-config.yml` |
| Semantic versioning | `dockerImageTag` |
| Elastic License 2.0 | `metadata.yaml` → `license: ELv2`, `LICENSE` |

The folder layout mirrors the Airbyte monorepo (`airbyte-integrations/connectors/source-chrome-ux-report/` and `docs/integrations/sources/chrome-ux-report.md`), so the connector can be contributed upstream by copying the two paths.

## Testing

```mermaid
flowchart LR
  PR["Pull request"] --> U["Unit tests<br/>Python 3.10–3.12<br/>mocked HTTP"]
  PR --> K["Connector checks<br/>spec, discover,<br/>metadata, changelog"]
  PR --> S["Secret scan<br/>gitleaks"]
  PR --> L["Live tests<br/>check, read<br/>(needs CRUX_API_KEY)"]
```

| Layer | What it covers | Where |
| :---- | :------------- | :---- |
| Unit tests | The extractor's normalization and Core Web Vitals rating; request bodies; partitioning; history explosion; 404/429/401 handling; `check`; `discover`; incremental state; custom reports. All HTTP is mocked with `requests-mock`. | [`unit_tests/test_source.py`](../source-chrome-ux-report/unit_tests/test_source.py) |
| Connector checks | Runs `spec` and `discover` in the real base image, validates the protocol output, and checks that `metadata.yaml`, `manifest.yaml` and the changelog agree. No API key needed. | [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) |
| Live tests | `check` with a valid and an invalid key, and a `read` of the configured catalog against the real API. Runs only when the `CRUX_API_KEY` repository secret is set, and never for pull requests from forks. | [`.github/workflows/ci.yml`](../.github/workflows/ci.yml) |
| Acceptance tests | Airbyte's Connector Acceptance Tests (spec, connection, discovery, basic read, full refresh). Incremental CAT is bypassed: the API publishes new data at most daily, so two consecutive reads return nothing new. Run inside the Airbyte monorepo. | [`acceptance-test-config.yml`](../source-chrome-ux-report/acceptance-test-config.yml) |

## Release process

Changes reach `main` through `dev`, and every pull request runs the checks above plus an end-to-end test on a real Airbyte instance. See [CONTRIBUTING.md](../CONTRIBUTING.md) for the branch model and the versioning rules.

```mermaid
flowchart LR
  F["feature/* branch"] -- "PR: all checks + E2E" --> D["dev"]
  D -- "PR: branch policy + all checks + E2E" --> M["main"]
  M --> R["Release workflow:<br/>CI + E2E on main"]
  R -- "tests pass and<br/>new dockerImageTag" --> I["ghcr.io image<br/>amd64 + arm64"]
  R --> T["tag v&lt;version&gt;<br/>+ GitHub release"]
```

The image is built by [`.github/docker/Dockerfile`](../.github/docker/Dockerfile) the same way `airbyte-cdk image build` builds manifest-only connectors: the base image from `metadata.yaml` plus `manifest.yaml` and `components.py` in `source_declarative_manifest/`.

### End-to-end test

[`.github/workflows/e2e.yml`](../.github/workflows/e2e.yml) tests the image the way Airbyte runs it, which unit tests and plain `docker run` can't cover: the platform registering a custom connector, running `spec`, `check` and `discover` as Kubernetes jobs, storing the catalog, applying a configured catalog, and passing state between syncs.

```mermaid
sequenceDiagram
  participant GH as GitHub runner
  participant AB as Airbyte (abctl, kind)
  participant C as Connector pod
  participant API as CrUX API
  GH->>GH: build image from the PR
  GH->>AB: abctl local install, load image
  GH->>AB: create custom source definition
  AB->>C: spec
  GH->>AB: create source, check, discover
  AB->>C: check / discover
  C->>API: real requests
  GH->>AB: create connection to /dev/null, sync
  AB->>C: read (no state)
  C->>API: real requests
  GH->>AB: sync again
  AB->>C: read (with state)
  GH->>GH: every stream has records; sync 2 emits fewer
```

## Design decisions

| Decision | Why | Trade-off |
| :------- | :-- | :-------- |
| Low-code manifest instead of a Python CDK connector | Smaller, reviewable, upgradable with the base image, and editable in Airbyte's Connector Builder | Response reshaping still needs one custom component |
| Custom extractor for history responses | YAML transformations can't turn parallel arrays into one record per period | `AIRBYTE_ENABLE_UNSAFE_CODE=true` is required to load `components.py` |
| One record per target × form factor × period, keyed on the period end date | Gives a stable primary key and lets the daily and history streams share a schema | History and daily streams overlap for recent weeks; the stream names keep them apart |
| Client-side incremental sync | The API has no date filter | Each sync makes the same number of requests as a full refresh; only the output is smaller |
| Ignore 404 instead of failing | Missing data for small sites or tablet traffic is normal for CrUX | A typo in an origin is silent; it shows up as a log line and as no records |
| Built-in streams plus dynamic custom reports | Simple setup for most users, flexibility for segmented reporting | Custom report names must not clash with the built-in stream names |
