# Airbyte source: Chrome UX Report (CrUX)

An [Airbyte](https://airbyte.com) source connector that syncs real-user **Core Web Vitals** (LCP, INP, CLS and the other CrUX metrics) from Google's [Chrome UX Report](https://developer.chrome.com/docs/crux) for the origins and page URLs you choose.

It reads the [CrUX API](https://developer.chrome.com/docs/crux/api) for the latest 28-day data and the [CrUX History API](https://developer.chrome.com/docs/crux/history-api) for up to 40 weeks of weekly data. Each record includes the 75th percentile of each Core Web Vital, rated `good`, `needs_improvement` or `poor`, so you can rebuild the Search Console Core Web Vitals report in your warehouse.

> **Status:** alpha (`0.0.1`). The connector isn't in the Airbyte connector catalog yet. This repository uses the same folder layout as the [Airbyte monorepo](https://github.com/airbytehq/airbyte) so it can be submitted there.

## Streams

| Stream           | Data                                                         | Updated |
| :--------------- | :----------------------------------------------------------- | :------ |
| `origin_records` | Latest 28-day aggregate per origin and form factor           | Daily   |
| `url_records`    | Latest 28-day aggregate per page URL and form factor         | Daily   |
| `origin_history` | Last 40 weekly periods per origin and form factor            | Weekly  |
| `url_history`    | Last 40 weekly periods per page URL and form factor          | Weekly  |

All streams support Full Refresh and Incremental sync.

You can also define **custom reports**: extra streams, each with its own origins or URLs, form factors, metrics, and report type (`latest` or `history`). See [Custom reports](docs/integrations/sources/chrome-ux-report.md#custom-reports).

## Requirements

- A Google Cloud project with the **Chrome UX Report API** enabled, and an [API key](https://developer.chrome.com/docs/crux/api#crux-api-key) for it. The API is free.
- Public origins or URLs with enough Chrome traffic to appear in CrUX.

## Repository layout

| Path | Contents |
| :--- | :------- |
| [`source-chrome-ux-report/`](source-chrome-ux-report/) | The connector: a low-code `manifest.yaml`, a custom record extractor in `components.py`, metadata and tests |
| [`docs/integrations/sources/chrome-ux-report.md`](docs/integrations/sources/chrome-ux-report.md) | User documentation: setup, configuration fields, record schema, SQL to replicate the Search Console report, limitations |

## Docker image

A prebuilt image (linux/amd64) is published to the GitHub Container Registry:

```bash
docker pull ghcr.io/grimaldi89/source-chrome-ux-report:0.0.1
```

To use it in a self-managed Airbyte instance, add it as a custom Docker connector (**Settings → Sources → New connector → Add a new Docker connector**) with the image `ghcr.io/grimaldi89/source-chrome-ux-report` and the tag `0.0.1`.

## Local development

The connector runs on the `airbyte/source-declarative-manifest` image, so you only need Docker. Create `source-chrome-ux-report/secrets/config.json` from [`sample_config.json`](source-chrome-ux-report/integration_tests/sample_config.json) with your API key; `secrets/` is git-ignored. Then follow [Local development](source-chrome-ux-report/README.md#local-development) to run `spec`, `check`, `discover` and `read`.

To run the unit tests:

```bash
cd source-chrome-ux-report/unit_tests
poetry install
poetry run pytest
```

## Documentation

See [the full connector documentation](docs/integrations/sources/chrome-ux-report.md) for the configuration fields, the record schema, how the connector differs from raw API responses, and rate limits.

## License

[Elastic License 2.0 (ELv2)](LICENSE), the license Airbyte uses for its connectors.
