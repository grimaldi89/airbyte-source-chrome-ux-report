# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

from dataclasses import dataclass
from typing import Any, Iterable, Mapping, MutableMapping, Optional

import requests

from airbyte_cdk.sources.declarative.extractors.record_extractor import RecordExtractor


def _to_number(value: Any) -> Any:
    """
    Normalize a CrUX numeric value.

    The API encodes Cumulative Layout Shift values as strings ("0.10") while every other metric
    uses JSON numbers, and the History API reports missing data points as the string "NaN" (or null).
    Returns an int/float when the value is numeric and None when it is missing.
    """
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return None if value != value else value  # NaN check
    if isinstance(value, str):
        text = value.strip()
        if not text or text.lower() == "nan":
            return None
        try:
            number = float(text)
        except ValueError:
            return value
        if number != number:
            return None
        return int(number) if number.is_integer() and "." not in text and "e" not in text.lower() else number
    return value


def _to_iso_date(date: Optional[Mapping[str, Any]]) -> Optional[str]:
    if not date:
        return None
    return f"{int(date['year']):04d}-{int(date['month']):02d}-{int(date['day']):02d}"


def _normalize_bin(histogram_bin: Mapping[str, Any], density: Any) -> MutableMapping[str, Any]:
    normalized: MutableMapping[str, Any] = {"start": _to_number(histogram_bin.get("start"))}
    if "end" in histogram_bin:
        normalized["end"] = _to_number(histogram_bin.get("end"))
    normalized["density"] = _to_number(density)
    return normalized


def _daily_metric(metric: Mapping[str, Any]) -> MutableMapping[str, Any]:
    """Normalize a metric object returned by `records:queryRecord`."""
    result: MutableMapping[str, Any] = {}
    if "histogram" in metric:
        result["histogram"] = [_normalize_bin(b, b.get("density")) for b in metric.get("histogram") or []]
    if "percentiles" in metric:
        result["percentiles"] = {name: _to_number(value) for name, value in (metric.get("percentiles") or {}).items()}
    if "fractions" in metric:
        result["fractions"] = {name: _to_number(value) for name, value in (metric.get("fractions") or {}).items()}
    return result


def _at(values: Any, index: int) -> Any:
    if isinstance(values, list) and index < len(values):
        return values[index]
    return None


def _history_metric(metric: Mapping[str, Any], index: int) -> MutableMapping[str, Any]:
    """
    Extract the data point at `index` from a metric timeseries returned by `records:queryHistoryRecord`,
    using the same shape as the metric objects returned by `records:queryRecord`.
    """
    result: MutableMapping[str, Any] = {}
    if "histogramTimeseries" in metric:
        result["histogram"] = [_normalize_bin(b, _at(b.get("densities"), index)) for b in metric.get("histogramTimeseries") or []]
    if "percentilesTimeseries" in metric:
        result["percentiles"] = {
            # "p75s" -> "p75"
            (name[:-1] if name.endswith("s") else name): _to_number(_at(values, index))
            for name, values in (metric.get("percentilesTimeseries") or {}).items()
        }
    if "fractionTimeseries" in metric:
        result["fractions"] = {
            name: _to_number(_at((series or {}).get("fractions"), index))
            for name, series in (metric.get("fractionTimeseries") or {}).items()
        }
    return result


# Core Web Vitals thresholds, as (short name, metric, upper bound of "good", upper bound of "needs improvement").
# These are the thresholds used by the Search Console Core Web Vitals report and by PageSpeed Insights.
CORE_WEB_VITALS = (
    ("lcp", "largest_contentful_paint", 2500, 4000),
    ("inp", "interaction_to_next_paint", 200, 500),
    ("cls", "cumulative_layout_shift", 0.1, 0.25),
)
GOOD = "good"
NEEDS_IMPROVEMENT = "needs_improvement"
POOR = "poor"
_SEVERITY = {GOOD: 0, NEEDS_IMPROVEMENT: 1, POOR: 2}


def _status(p75: Any, good_max: float, needs_improvement_max: float) -> Optional[str]:
    if not isinstance(p75, (int, float)) or isinstance(p75, bool):
        return None
    if p75 <= good_max:
        return GOOD
    if p75 <= needs_improvement_max:
        return NEEDS_IMPROVEMENT
    return POOR


def _core_web_vitals_summary(metrics: Mapping[str, Any]) -> MutableMapping[str, Any]:
    """
    Flatten the p75 of the three Core Web Vitals into top-level fields and rate them.

    `core_web_vitals_status` is the worst status among the Core Web Vitals that have data, which is how the
    Search Console Core Web Vitals report rates a URL. It is null when none of them has data.
    """
    summary: MutableMapping[str, Any] = {}
    statuses = []
    for short_name, metric_name, good_max, needs_improvement_max in CORE_WEB_VITALS:
        p75 = ((metrics.get(metric_name) or {}).get("percentiles") or {}).get("p75")
        status = _status(p75, good_max, needs_improvement_max)
        summary[f"{short_name}_p75"] = p75 if status else None
        summary[f"{short_name}_status"] = status
        if status:
            statuses.append(status)
    summary["core_web_vitals_status"] = max(statuses, key=_SEVERITY.__getitem__) if statuses else None
    return summary


@dataclass
class CruxRecordExtractor(RecordExtractor):
    """
    Extracts records from both the CrUX API (`records:queryRecord`) and the CrUX History API
    (`records:queryHistoryRecord`).

    * A `queryRecord` response becomes a single record.
    * A `queryHistoryRecord` response contains parallel arrays (one item per weekly collection period).
      It is exploded into one record per collection period, shaped exactly like a `queryRecord` record.

    Every record looks like:

        {
          "origin": "https://example.com",            # or "url"
          "form_factor": "PHONE",                     # "ALL_FORM_FACTORS" when not segmented
          "collection_period_first_date": "2026-10-01",
          "collection_period_last_date": "2026-10-28",
          "lcp_p75": 1234, "lcp_status": "good",      # same for inp_* and cls_*
          "core_web_vitals_status": "good",           # worst status of LCP, INP and CLS
          "metrics": {"largest_contentful_paint": {"histogram": [...], "percentiles": {"p75": 1234}}, ...}
        }

    Numeric values encoded as strings (CLS) are converted to numbers, and missing history data points
    ("NaN" / null) are emitted as null.
    """

    ALL_FORM_FACTORS = "ALL_FORM_FACTORS"

    def extract_records(self, response: requests.Response) -> Iterable[Mapping[str, Any]]:
        try:
            body = response.json()
        except ValueError:
            return
        if not isinstance(body, dict):
            return
        record = body.get("record")
        if not isinstance(record, dict):
            return

        key = record.get("key") or {}
        base: MutableMapping[str, Any] = {}
        if "origin" in key:
            base["origin"] = key["origin"]
        if "url" in key:
            base["url"] = key["url"]
        base["form_factor"] = key.get("formFactor") or self.ALL_FORM_FACTORS
        normalization = body.get("urlNormalizationDetails")
        if normalization:
            base["url_normalization_details"] = normalization

        metrics = record.get("metrics") or {}

        if "collectionPeriods" in record:
            for index, period in enumerate(record.get("collectionPeriods") or []):
                period_metrics = {name: _history_metric(metric, index) for name, metric in metrics.items()}
                yield {
                    **base,
                    "collection_period_first_date": _to_iso_date(period.get("firstDate")),
                    "collection_period_last_date": _to_iso_date(period.get("lastDate")),
                    **_core_web_vitals_summary(period_metrics),
                    "metrics": period_metrics,
                }
        else:
            period = record.get("collectionPeriod") or {}
            daily_metrics = {name: _daily_metric(metric) for name, metric in metrics.items()}
            yield {
                **base,
                "collection_period_first_date": _to_iso_date(period.get("firstDate")),
                "collection_period_last_date": _to_iso_date(period.get("lastDate")),
                **_core_web_vitals_summary(daily_metrics),
                "metrics": daily_metrics,
            }
