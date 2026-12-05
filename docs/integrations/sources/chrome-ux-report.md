# Chrome UX Report (CrUX)

This page contains the setup guide and reference information for the Chrome UX Report (CrUX) source connector.

The [Chrome UX Report](https://developer.chrome.com/docs/crux) is Google's public dataset of real-user experience data, collected from Chrome users. It's the official data source for [Core Web Vitals](https://web.dev/articles/vitals). This connector reads it through the [CrUX API](https://developer.chrome.com/docs/crux/api) and the [CrUX History API](https://developer.chrome.com/docs/crux/history-api), for the origins and page URLs you choose.

## Prerequisites

- A Google Cloud project with the **Chrome UX Report API** enabled.
- An API key for that project. See [Get an API key](https://developer.chrome.com/docs/crux/api#crux-api-key). The API is free to use.
- The list of origins, for example `https://www.example.com`, and/or page URLs you want to track. CrUX only has data for public sites and pages with enough Chrome traffic.

## Setup guide

1. In Airbyte, click **Sources**, then **New source**, and select **Chrome UX Report (CrUX)**.
2. For **API Key**, enter your Google Cloud API key.
3. For **Origins**, enter the origins to fetch site-wide metrics for. An origin is a scheme and a host without a path, for example `https://www.example.com`.
4. For **Page URLs**, enter the individual pages to fetch page-level metrics for. This field is optional.
5. For **Form Factors**, select the device classes to segment by. `ALL_FORM_FACTORS` returns the data aggregated over every device class.
6. For **Metrics**, optionally select the metrics to fetch. Leave it empty to fetch every metric available.
7. For **Custom Reports**, optionally add reports that are synced as their own streams. See [Custom reports](#custom-reports).
8. Click **Set up source**.

Provide at least one origin, one page URL, or one custom report. Streams with no origins or URLs configured return no records.

## Supported sync modes

The Chrome UX Report (CrUX) source connector supports the following [sync modes](https://docs.airbyte.com/platform/using-airbyte/core-concepts/sync-modes/):

| Feature           | Supported? | Notes                                                                         |
| :---------------- | :--------- | :---------------------------------------------------------------------------- |
| Full Refresh Sync | Yes        |                                                                               |
| Incremental Sync  | Yes        | Client-side. The API has no date filters, so the connector skips the collection periods it already synced. |

## Supported streams

| Stream           | API endpoint                 | Primary key                                              | What you get |
| :--------------- | :--------------------------- | :------------------------------------------------------- | :----------- |
| `origin_records` | `records:queryRecord`        | `origin`, `form_factor`, `collection_period_last_date` | The latest 28-day aggregate for each origin and form factor. Updated daily. |
| `url_records`    | `records:queryRecord`        | `url`, `form_factor`, `collection_period_last_date`    | The latest 28-day aggregate for each page URL and form factor. Updated daily. |
| `origin_history` | `records:queryHistoryRecord` | `origin`, `form_factor`, `collection_period_last_date` | The last 40 weekly collection periods for each origin and form factor, one record per period. Updated weekly. |
| `url_history`    | `records:queryHistoryRecord` | `url`, `form_factor`, `collection_period_last_date`    | The last 40 weekly collection periods for each page URL and form factor, one record per period. Updated weekly. |

All four streams share the same record shape:

```json
{
  "origin": "https://www.example.com",
  "form_factor": "PHONE",
  "collection_period_first_date": "2026-10-01",
  "collection_period_last_date": "2026-10-28",
  "lcp_p75": 1800,
  "lcp_status": "good",
  "inp_p75": 240,
  "inp_status": "needs_improvement",
  "cls_p75": 0.05,
  "cls_status": "good",
  "core_web_vitals_status": "needs_improvement",
  "metrics": {
    "largest_contentful_paint": {
      "histogram": [
        { "start": 0, "end": 2500, "density": 0.9 },
        { "start": 2500, "end": 4000, "density": 0.06 },
        { "start": 4000, "density": 0.04 }
      ],
      "percentiles": { "p75": 1800 }
    },
    "cumulative_layout_shift": {
      "histogram": [
        { "start": 0, "end": 0.1, "density": 0.8 },
        { "start": 0.1, "end": 0.25, "density": 0.15 },
        { "start": 0.25, "density": 0.05 }
      ],
      "percentiles": { "p75": 0.05 }
    },
    "navigation_types": {
      "fractions": { "navigate": 0.7, "reload": 0.1, "back_forward_cache": 0.2 }
    }
  }
}
```

The connector differs from the raw API responses in these ways:

- History responses contain one array item per week for every metric. The connector turns them into one record per collection period, shaped like the daily records.
- Dates are ISO 8601 strings instead of `year`/`month`/`day` objects.
- The API encodes Cumulative Layout Shift values as strings. The connector converts them to numbers.
- Data points the History API reports as missing (`"NaN"` or `null`) are `null`.
- `form_factor` is `ALL_FORM_FACTORS` when the record isn't segmented by device class.
- The 75th percentile of each Core Web Vital is copied to `lcp_p75`, `inp_p75`, and `cls_p75`, and rated in `lcp_status`, `inp_status`, and `cls_status`. `core_web_vitals_status` is the worst of the three, ignoring metrics without data.

| Metric | `good`   | `needs_improvement` | `poor`    |
| :----- | :------- | :------------------ | :-------- |
| LCP    | ≤ 2500 ms | ≤ 4000 ms           | > 4000 ms |
| INP    | ≤ 200 ms  | ≤ 500 ms            | > 500 ms  |
| CLS    | ≤ 0.1     | ≤ 0.25              | > 0.25    |

### Custom reports

The built-in streams share one list of origins, URLs, form factors, and metrics. Custom reports let you define more streams, each with its own settings. For example, you can create one report for the mobile experience of your product pages and another for the weekly trend of your whole site.

Each custom report has these options:

| Option          | Description |
| :-------------- | :---------- |
| Name            | Name of the stream. Use lowercase letters, numbers, and underscores, and a name different from the built-in streams. |
| Report Type     | `latest` returns the most recent 28-day aggregate, like the `*_records` streams. `history` returns one record per weekly collection period, like the `*_history` streams. |
| Aggregation     | `origin` aggregates every page of a site. `url` reports on individual pages. |
| Origins or URLs | Origins when the aggregation is `origin`, or full page URLs when it's `url`. |
| Form Factors    | Device classes to segment by. Leave empty to use every option. |
| Metrics         | Metrics to include. Leave empty to fetch every metric available. |
| Weeks of History | Number of weekly collection periods to fetch, from 1 to 40. Only used by `history` reports. |

Custom report streams have the same record shape, primary key, and sync modes as the built-in streams. The CrUX API can only filter by origin or URL, form factor, and metric, so those are the filters a custom report offers.

### Choosing between the records and history streams

- Use the `*_records` streams with a daily incremental sync to build a daily time series from the day you start syncing. Each record is a 28-day rolling aggregate.
- Use the `*_history` streams to backfill up to 40 weeks and to track weekly trends. Some metrics, such as the soft navigation experiments, aren't available in the History API.

## Replicate the Search Console Core Web Vitals report

The [Core Web Vitals report](https://support.google.com/webmasters/answer/9205520) in Google Search Console is built on CrUX data. It counts the URLs of a property by status (Good, Need improvement, Poor), separately for mobile and desktop, and lists the issues behind each status. You can rebuild it from the `url_records` and `url_history` streams.

1. In **Page URLs**, enter the pages of your site. Good sources are your sitemap or the pages returned by the Search Console source connector.
2. In **Form Factors**, select `PHONE` (the Mobile report) and `DESKTOP` (the Desktop report).
3. Sync `url_records` daily in an incremental mode to build the daily chart from now on, and sync `url_history` once to backfill up to 40 weeks of weekly data points.

URL counts by status over time, the chart at the top of the report:

```sql
SELECT
  collection_period_last_date AS date,
  form_factor,
  COUNT(CASE WHEN core_web_vitals_status = 'poor' THEN 1 END) AS poor_urls,
  COUNT(CASE WHEN core_web_vitals_status = 'needs_improvement' THEN 1 END) AS need_improvement_urls,
  COUNT(CASE WHEN core_web_vitals_status = 'good' THEN 1 END) AS good_urls
FROM url_records
WHERE core_web_vitals_status IS NOT NULL
GROUP BY 1, 2
ORDER BY 1, 2;
```

Issues and affected URLs, the "Why URLs aren't considered good" table. A URL appears once per metric that isn't good:

```sql
WITH latest AS (
  SELECT * FROM url_records
  WHERE collection_period_last_date = (SELECT MAX(collection_period_last_date) FROM url_records)
),
issues AS (
  SELECT form_factor, url, 'LCP' AS metric, lcp_status AS status FROM latest
  UNION ALL
  SELECT form_factor, url, 'INP', inp_status FROM latest
  UNION ALL
  SELECT form_factor, url, 'CLS', cls_status FROM latest
)
SELECT form_factor, metric, status, COUNT(*) AS urls
FROM issues
WHERE status IN ('poor', 'needs_improvement')
GROUP BY 1, 2, 3
ORDER BY 1, 3, 2;
```

Expect the numbers to be close to Search Console, not identical:

- Search Console groups similar URLs and gives every URL in a group the group's status, including URLs that don't have enough data on their own. The CrUX API has no URL groups and only returns pages that have enough data individually, so this connector usually reports fewer URLs.
- Search Console counts the URLs it knows for the property. This connector only covers the URLs you list.
- The data in Search Console can lag behind the CrUX API by a few days.

## Limitations and troubleshooting

- **No data for an origin or URL**: the API answers `404 NOT_FOUND` when Chrome hasn't collected enough data for an origin, URL, or form factor. The connector logs it and skips that combination. Tablet data is often missing for smaller sites.
- **Rate limits**: the API allows 150 queries per minute per Google Cloud project, shared by all endpoints. The connector limits itself to 140 requests per minute and retries with backoff when the API answers `429`. Each sync makes one request per origin or URL, per form factor, per enabled stream.
- **Data freshness**: daily data is updated around 04:00 UTC with a lag of about two days. History data is updated on Mondays. Syncing more often than once a day returns no new data.
- **URL normalization**: the API may normalize a page URL, for example by removing query parameters. The `url` field contains the normalized URL, and `url_normalization_details` contains the original one.

## IP allow list

If you use Airbyte Cloud and your organization restricts access to specific IPs, add the [Airbyte Cloud IP addresses](https://docs.airbyte.com/platform/operating-airbyte/ip-allowlist) to your allow list.

## Changelog

<details>
  <summary>Expand to review</summary>

| Version | Date       | Pull Request | Subject         |
| :------ | :--------- | :----------- | :-------------- |
| 0.0.1   | 2026-11-26 | TBD          | Initial release |

</details>
