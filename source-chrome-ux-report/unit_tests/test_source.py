# Copyright (c) 2026 Airbyte, Inc., all rights reserved.

import json
import sys
from pathlib import Path
from typing import Any, List, Mapping, Optional

import pytest
import requests

from airbyte_cdk.models import ConfiguredAirbyteCatalog, Status, SyncMode
from airbyte_cdk.sources.declarative.yaml_declarative_source import YamlDeclarativeSource
from airbyte_cdk.test.catalog_builder import CatalogBuilder
from airbyte_cdk.test.entrypoint_wrapper import read
from airbyte_cdk.test.state_builder import StateBuilder


def _connector_dir() -> Path:
    ci_path = Path("/airbyte/integration_code/source_declarative_manifest")
    if ci_path.exists():
        return ci_path
    return Path(__file__).resolve().parent.parent


_CONNECTOR_DIR = _connector_dir()
sys.path.append(str(_CONNECTOR_DIR))

from components import CruxRecordExtractor  # noqa: E402


BASE_URL = "https://chromeuxreport.googleapis.com/v1"
DAILY_URL = f"{BASE_URL}/records:queryRecord"
HISTORY_URL = f"{BASE_URL}/records:queryHistoryRecord"

CONFIG = {
    "api_key": "test-key",
    "origins": ["https://example.com"],
    "urls": ["https://example.com/pricing"],
    "form_factors": ["ALL_FORM_FACTORS", "PHONE"],
}


def _daily_response(key: Mapping[str, Any], last_day: int = 28) -> Mapping[str, Any]:
    return {
        "record": {
            "key": key,
            "metrics": {
                "largest_contentful_paint": {
                    "histogram": [
                        {"start": 0, "end": 2500, "density": 0.9},
                        {"start": 2500, "end": 4000, "density": 0.06},
                        {"start": 4000, "density": 0.04},
                    ],
                    "percentiles": {"p75": 1800},
                },
                "cumulative_layout_shift": {
                    "histogram": [
                        {"start": "0.00", "end": "0.10", "density": 0.8},
                        {"start": "0.10", "end": "0.25", "density": 0.15},
                        {"start": "0.25", "density": 0.05},
                    ],
                    "percentiles": {"p75": "0.05"},
                },
                "navigation_types": {"fractions": {"navigate": 0.7, "reload": 0.1, "back_forward_cache": 0.2}},
                "experimental_ad_count": {"percentiles": {"p75": 2.5}},
            },
            "collectionPeriod": {
                "firstDate": {"year": 2026, "month": 10, "day": 1},
                "lastDate": {"year": 2026, "month": 10, "day": last_day},
            },
        }
    }


def _history_response(key: Mapping[str, Any]) -> Mapping[str, Any]:
    return {
        "record": {
            "key": key,
            "metrics": {
                "largest_contentful_paint": {
                    "histogramTimeseries": [
                        {"start": 0, "end": 2500, "densities": [0.9, "NaN", 0.92]},
                        {"start": 2500, "end": 4000, "densities": [0.06, "NaN", 0.05]},
                        {"start": 4000, "densities": [0.04, "NaN", 0.03]},
                    ],
                    "percentilesTimeseries": {"p75s": [1800, None, 1700]},
                },
                "cumulative_layout_shift": {
                    "histogramTimeseries": [
                        {"start": "0.00", "end": "0.10", "densities": [0.8, 0.81, 0.82]},
                        {"start": "0.10", "end": "0.25", "densities": [0.15, 0.14, 0.13]},
                        {"start": "0.25", "densities": [0.05, 0.05, 0.05]},
                    ],
                    "percentilesTimeseries": {"p75s": ["0.05", "0.04", "0.04"]},
                },
                "navigation_types": {
                    "fractionTimeseries": {
                        "navigate": {"fractions": [0.7, "NaN", 0.72]},
                        "reload": {"fractions": [0.3, "NaN", 0.28]},
                    }
                },
            },
            "collectionPeriods": [
                {"firstDate": {"year": 2026, "month": 9, "day": 13}, "lastDate": {"year": 2026, "month": 10, "day": 10}},
                {"firstDate": {"year": 2026, "month": 9, "day": 20}, "lastDate": {"year": 2026, "month": 10, "day": 17}},
                {"firstDate": {"year": 2026, "month": 9, "day": 27}, "lastDate": {"year": 2026, "month": 10, "day": 24}},
            ],
        }
    }


def _response(body: Any) -> requests.Response:
    response = requests.Response()
    response.status_code = 200
    response._content = json.dumps(body).encode()
    return response


def _source(config: Mapping[str, Any], catalog: Optional[ConfiguredAirbyteCatalog] = None, state: Optional[List[Any]] = None):
    return YamlDeclarativeSource(
        path_to_yaml=str(_CONNECTOR_DIR / "manifest.yaml"),
        catalog=catalog or CatalogBuilder().build(),
        config=config,
        state=state if state is not None else StateBuilder().build(),
    )


def _read(stream: str, config: Mapping[str, Any], sync_mode: SyncMode = SyncMode.full_refresh, state: Optional[List[Any]] = None):
    catalog = CatalogBuilder().with_stream(stream, sync_mode).build()
    return read(_source(config, catalog, state), config, catalog, state)


def _echo_key(request, context):
    """Answer a daily request by echoing the requested key, like the API does."""
    body = request.json()
    key = {name: body[name] for name in ("origin", "url") if name in body}
    if "formFactor" in body:
        key["formFactor"] = body["formFactor"]
    return _daily_response(key)


def _echo_history_key(request, context):
    body = request.json()
    key = {name: body[name] for name in ("origin", "url") if name in body}
    if "formFactor" in body:
        key["formFactor"] = body["formFactor"]
    return _history_response(key)


# --------------------------------------------------------------------------------------
# Extractor
# --------------------------------------------------------------------------------------


def test_extractor_daily_record_is_normalized():
    extractor = CruxRecordExtractor()
    records = list(extractor.extract_records(_response(_daily_response({"origin": "https://example.com", "formFactor": "PHONE"}))))

    assert len(records) == 1
    record = records[0]
    assert record["origin"] == "https://example.com"
    assert "url" not in record
    assert record["form_factor"] == "PHONE"
    assert record["collection_period_first_date"] == "2026-10-01"
    assert record["collection_period_last_date"] == "2026-10-28"
    assert record["metrics"]["largest_contentful_paint"] == {
        "histogram": [
            {"start": 0, "end": 2500, "density": 0.9},
            {"start": 2500, "end": 4000, "density": 0.06},
            {"start": 4000, "density": 0.04},
        ],
        "percentiles": {"p75": 1800},
    }
    # CLS is string-encoded by the API and must be converted to numbers
    assert record["metrics"]["cumulative_layout_shift"] == {
        "histogram": [
            {"start": 0.0, "end": 0.1, "density": 0.8},
            {"start": 0.1, "end": 0.25, "density": 0.15},
            {"start": 0.25, "density": 0.05},
        ],
        "percentiles": {"p75": 0.05},
    }
    assert record["metrics"]["navigation_types"] == {"fractions": {"navigate": 0.7, "reload": 0.1, "back_forward_cache": 0.2}}
    assert record["metrics"]["experimental_ad_count"] == {"percentiles": {"p75": 2.5}}


def test_extractor_defaults_form_factor_and_keeps_url_normalization():
    body = dict(_daily_response({"url": "https://example.com/pricing"}))
    body["urlNormalizationDetails"] = {"originalUrl": "https://example.com/pricing?x=1", "normalizedUrl": "https://example.com/pricing"}

    record = next(iter(CruxRecordExtractor().extract_records(_response(body))))

    assert record["url"] == "https://example.com/pricing"
    assert "origin" not in record
    assert record["form_factor"] == "ALL_FORM_FACTORS"
    assert record["url_normalization_details"]["originalUrl"] == "https://example.com/pricing?x=1"


def test_extractor_history_is_exploded_per_collection_period():
    records = list(CruxRecordExtractor().extract_records(_response(_history_response({"origin": "https://example.com"}))))

    assert [r["collection_period_last_date"] for r in records] == ["2026-10-10", "2026-10-17", "2026-10-24"]
    assert [r["collection_period_first_date"] for r in records] == ["2026-09-13", "2026-09-20", "2026-09-27"]
    assert all(r["origin"] == "https://example.com" and r["form_factor"] == "ALL_FORM_FACTORS" for r in records)

    assert records[0]["metrics"]["largest_contentful_paint"] == {
        "histogram": [
            {"start": 0, "end": 2500, "density": 0.9},
            {"start": 2500, "end": 4000, "density": 0.06},
            {"start": 4000, "density": 0.04},
        ],
        "percentiles": {"p75": 1800},
    }
    assert records[2]["metrics"]["cumulative_layout_shift"]["percentiles"] == {"p75": 0.04}
    assert records[2]["metrics"]["cumulative_layout_shift"]["histogram"][1] == {"start": 0.1, "end": 0.25, "density": 0.13}
    assert records[2]["metrics"]["navigation_types"] == {"fractions": {"navigate": 0.72, "reload": 0.28}}


def test_extractor_history_missing_data_points_become_null():
    records = list(CruxRecordExtractor().extract_records(_response(_history_response({"origin": "https://example.com"}))))

    missing = records[1]["metrics"]
    assert missing["largest_contentful_paint"]["percentiles"] == {"p75": None}
    assert [b["density"] for b in missing["largest_contentful_paint"]["histogram"]] == [None, None, None]
    assert missing["navigation_types"] == {"fractions": {"navigate": None, "reload": None}}
    # metrics with data for that period are untouched
    assert missing["cumulative_layout_shift"]["percentiles"] == {"p75": 0.04}


def test_extractor_adds_core_web_vitals_summary():
    record = next(iter(CruxRecordExtractor().extract_records(_response(_daily_response({"origin": "https://example.com"})))))

    assert (record["lcp_p75"], record["lcp_status"]) == (1800, "good")
    assert (record["cls_p75"], record["cls_status"]) == (0.05, "good")
    # INP is not in the response: it is ignored when rating the record
    assert (record["inp_p75"], record["inp_status"]) == (None, None)
    assert record["core_web_vitals_status"] == "good"


@pytest.mark.parametrize(
    "lcp, inp, cls, expected_statuses, expected_overall",
    [
        (2500, 200, "0.10", ("good", "good", "good"), "good"),
        (2501, 200, "0.10", ("needs_improvement", "good", "good"), "needs_improvement"),
        (4000, 500, "0.25", ("needs_improvement", "needs_improvement", "needs_improvement"), "needs_improvement"),
        (1000, 501, "0.01", ("good", "poor", "good"), "poor"),
        (4001, 100, "0.26", ("poor", "good", "poor"), "poor"),
        (1000, 300, "0.30", ("good", "needs_improvement", "poor"), "poor"),
    ],
)
def test_core_web_vitals_thresholds(lcp, inp, cls, expected_statuses, expected_overall):
    body = {
        "record": {
            "key": {"url": "https://example.com/"},
            "metrics": {
                "largest_contentful_paint": {"percentiles": {"p75": lcp}},
                "interaction_to_next_paint": {"percentiles": {"p75": inp}},
                "cumulative_layout_shift": {"percentiles": {"p75": cls}},
            },
            "collectionPeriod": {"firstDate": {"year": 2026, "month": 10, "day": 1}, "lastDate": {"year": 2026, "month": 10, "day": 28}},
        }
    }

    record = next(iter(CruxRecordExtractor().extract_records(_response(body))))

    assert (record["lcp_status"], record["inp_status"], record["cls_status"]) == expected_statuses
    assert record["core_web_vitals_status"] == expected_overall


def test_core_web_vitals_summary_is_null_without_core_metrics():
    body = {
        "record": {
            "key": {"url": "https://example.com/"},
            "metrics": {"first_contentful_paint": {"percentiles": {"p75": 900}}},
            "collectionPeriod": {"firstDate": {"year": 2026, "month": 10, "day": 1}, "lastDate": {"year": 2026, "month": 10, "day": 28}},
        }
    }

    record = next(iter(CruxRecordExtractor().extract_records(_response(body))))

    assert record["core_web_vitals_status"] is None
    assert record["lcp_p75"] is None and record["lcp_status"] is None


def test_history_summary_is_computed_per_collection_period():
    records = list(CruxRecordExtractor().extract_records(_response(_history_response({"origin": "https://example.com"}))))

    assert [r["lcp_p75"] for r in records] == [1800, None, 1700]
    assert [r["lcp_status"] for r in records] == ["good", None, "good"]
    assert [r["cls_p75"] for r in records] == [0.05, 0.04, 0.04]
    # the period without LCP data is rated on the metrics that do have data
    assert [r["core_web_vitals_status"] for r in records] == ["good", "good", "good"]


@pytest.mark.parametrize("body", [{}, {"error": {"code": 404, "status": "NOT_FOUND"}}, [], {"record": None}])
def test_extractor_returns_nothing_without_record(body):
    assert list(CruxRecordExtractor().extract_records(_response(body))) == []


# --------------------------------------------------------------------------------------
# Manifest: requests
# --------------------------------------------------------------------------------------


def test_origin_records_requests_and_records(requests_mock):
    requests_mock.post(DAILY_URL, json=_echo_key)

    output = _read("origin_records", CONFIG)

    bodies = [r.json() for r in requests_mock.request_history]
    assert sorted(bodies, key=lambda b: b.get("formFactor", "")) == [
        {"origin": "https://example.com"},  # ALL_FORM_FACTORS -> no formFactor sent
        {"origin": "https://example.com", "formFactor": "PHONE"},
    ]
    assert all(r.headers["X-Goog-Api-Key"] == "test-key" for r in requests_mock.request_history)
    assert all("key=" not in (r.query or "") for r in requests_mock.request_history)

    records = sorted((r.record.data for r in output.records), key=lambda r: r["form_factor"])
    assert [(r["origin"], r["form_factor"], r["collection_period_last_date"]) for r in records] == [
        ("https://example.com", "ALL_FORM_FACTORS", "2026-10-28"),
        ("https://example.com", "PHONE", "2026-10-28"),
    ]
    assert records[0]["metrics"]["cumulative_layout_shift"]["percentiles"]["p75"] == 0.05
    assert not output.errors


def test_url_records_send_url_and_selected_metrics(requests_mock):
    requests_mock.post(DAILY_URL, json=_echo_key)
    config = {**CONFIG, "form_factors": ["DESKTOP"], "metrics": ["largest_contentful_paint", "interaction_to_next_paint"]}

    output = _read("url_records", config)

    assert [r.json() for r in requests_mock.request_history] == [
        {
            "url": "https://example.com/pricing",
            "formFactor": "DESKTOP",
            "metrics": ["largest_contentful_paint", "interaction_to_next_paint"],
        }
    ]
    assert [(r.record.data["url"], r.record.data["form_factor"]) for r in output.records] == [("https://example.com/pricing", "DESKTOP")]


def test_form_factors_default_to_all_four(requests_mock):
    requests_mock.post(DAILY_URL, json=_echo_key)
    config = {"api_key": "test-key", "origins": ["https://example.com"]}

    output = _read("origin_records", config)

    assert sorted(r.json().get("formFactor", "") for r in requests_mock.request_history) == ["", "DESKTOP", "PHONE", "TABLET"]
    assert len(output.records) == 4


def test_origin_history_requests_40_periods_and_explodes_them(requests_mock):
    requests_mock.post(HISTORY_URL, json=_echo_history_key)
    config = {**CONFIG, "form_factors": ["PHONE"]}

    output = _read("origin_history", config)

    assert [r.json() for r in requests_mock.request_history] == [
        {"origin": "https://example.com", "formFactor": "PHONE", "collectionPeriodCount": 40}
    ]
    assert [r.record.data["collection_period_last_date"] for r in output.records] == ["2026-10-10", "2026-10-17", "2026-10-24"]
    assert all(r.record.data["form_factor"] == "PHONE" for r in output.records)


def test_history_skips_metrics_the_history_api_does_not_support(requests_mock):
    requests_mock.post(HISTORY_URL, json=_echo_history_key)
    config = {
        **CONFIG,
        "form_factors": ["PHONE"],
        "metrics": ["largest_contentful_paint", "experimental_largest_contentful_paint_with_softnavs", "cumulative_layout_shift"],
    }

    _read("origin_history", config)

    assert [r.json()["metrics"] for r in requests_mock.request_history] == [["largest_contentful_paint", "cumulative_layout_shift"]]


def test_history_requests_all_metrics_when_only_unsupported_ones_are_selected(requests_mock):
    requests_mock.post(HISTORY_URL, json=_echo_history_key)
    config = {**CONFIG, "form_factors": ["PHONE"], "metrics": ["experimental_navigation_types_with_softnavs"]}

    _read("origin_history", config)

    assert ["metrics" in r.json() for r in requests_mock.request_history] == [False]


def test_url_history(requests_mock):
    requests_mock.post(HISTORY_URL, json=_echo_history_key)
    config = {**CONFIG, "form_factors": ["ALL_FORM_FACTORS"]}

    output = _read("url_history", config)

    assert [r.json() for r in requests_mock.request_history] == [{"url": "https://example.com/pricing", "collectionPeriodCount": 40}]
    assert len(output.records) == 3
    assert all(r.record.data["url"] == "https://example.com/pricing" for r in output.records)


def test_stream_without_targets_makes_no_requests(requests_mock):
    requests_mock.post(DAILY_URL, json=_echo_key)
    config = {"api_key": "test-key", "origins": ["https://example.com"]}

    output = _read("url_records", config)

    assert requests_mock.request_history == []
    assert output.records == []
    assert not output.errors


# --------------------------------------------------------------------------------------
# Manifest: errors
# --------------------------------------------------------------------------------------


def test_missing_crux_data_is_skipped(requests_mock):
    def _callback(request, context):
        if request.json().get("formFactor") == "PHONE":
            context.status_code = 404
            return {"error": {"code": 404, "message": "chrome ux report data not found", "status": "NOT_FOUND"}}
        return _echo_key(request, context)

    requests_mock.post(DAILY_URL, json=_callback)

    output = _read("origin_records", CONFIG)

    assert [r.record.data["form_factor"] for r in output.records] == ["ALL_FORM_FACTORS"]
    assert not output.errors


def test_rate_limit_is_handled_with_backoff(requests_mock, mocker):
    # Sleeping is mocked, so the call budget never frees up and the retry itself cannot complete here.
    # What matters is that a 429 is classified as rate limiting and scheduled for a retry, not treated as a failure.
    mocker.patch("time.sleep")
    requests_mock.post(DAILY_URL, status_code=429, json={"error": {"code": 429, "status": "RESOURCE_EXHAUSTED"}})

    output = _read("origin_records", {**CONFIG, "form_factors": ["PHONE"]})

    messages = [log.log.message for log in output.logs]
    assert any("HTTP 429" in message and "Retrying in" in message for message in messages)


def test_invalid_api_key_fails_with_config_error(requests_mock):
    requests_mock.post(
        DAILY_URL,
        status_code=400,
        json={"error": {"code": 400, "message": "API key not valid. Please pass a valid API key.", "status": "INVALID_ARGUMENT"}},
    )

    output = _read("origin_records", {**CONFIG, "form_factors": ["PHONE"]})

    assert output.records == []
    assert output.errors
    assert output.errors[0].trace.error.failure_type.value == "config_error"
    assert "API key not valid" in output.errors[0].trace.error.message


# --------------------------------------------------------------------------------------
# Manifest: check, discover, incremental
# --------------------------------------------------------------------------------------


def test_check_succeeds(requests_mock):
    requests_mock.post(DAILY_URL, json=_echo_key)

    status = _source(CONFIG).check(logger=__import__("logging").getLogger("airbyte"), config=CONFIG)

    assert status.status == Status.SUCCEEDED


def test_check_fails_with_invalid_api_key(requests_mock):
    requests_mock.post(
        DAILY_URL,
        status_code=400,
        json={"error": {"code": 400, "message": "API key not valid. Please pass a valid API key.", "status": "INVALID_ARGUMENT"}},
    )

    status = _source(CONFIG).check(logger=__import__("logging").getLogger("airbyte"), config=CONFIG)

    assert status.status == Status.FAILED


def test_discover_exposes_four_incremental_streams():
    catalog = _source(CONFIG).discover(logger=__import__("logging").getLogger("airbyte"), config=CONFIG)

    streams = {s.name: s for s in catalog.streams}
    assert set(streams) == {"origin_records", "url_records", "origin_history", "url_history"}
    for name, stream in streams.items():
        target = "origin" if name.startswith("origin") else "url"
        assert stream.source_defined_primary_key == [[target], ["form_factor"], ["collection_period_last_date"]]
        assert SyncMode.incremental in stream.supported_sync_modes
        assert stream.default_cursor_field == ["collection_period_last_date"]
        metrics = stream.json_schema["properties"]["metrics"]["properties"]
        assert "p75" in metrics["largest_contentful_paint"]["properties"]["percentiles"]["properties"]
        assert "fractions" in metrics["navigation_types"]["properties"]
        for field in ("lcp_p75", "lcp_status", "inp_p75", "inp_status", "cls_p75", "cls_status", "core_web_vitals_status"):
            assert field in stream.json_schema["properties"]


def test_incremental_history_only_emits_new_collection_periods(requests_mock):
    requests_mock.post(HISTORY_URL, json=_echo_history_key)
    config = {**CONFIG, "form_factors": ["PHONE"]}

    first = _read("origin_history", config, SyncMode.incremental)
    assert len(first.records) == 3
    state = first.most_recent_state.stream_state.__dict__
    assert "2026-10-24" in json.dumps(state)

    # Second sync: the API returns the same three periods plus nothing new
    second = _read(
        "origin_history",
        config,
        SyncMode.incremental,
        StateBuilder().with_stream_state("origin_history", state).build(),
    )
    assert [r.record.data["collection_period_last_date"] for r in second.records] in ([], ["2026-10-24"])


def test_incremental_daily_emits_new_collection_period(requests_mock):
    requests_mock.post(DAILY_URL, json=_daily_response({"origin": "https://example.com", "formFactor": "PHONE"}, last_day=28))
    config = {**CONFIG, "form_factors": ["PHONE"]}

    first = _read("origin_records", config, SyncMode.incremental)
    assert [r.record.data["collection_period_last_date"] for r in first.records] == ["2026-10-28"]
    state = first.most_recent_state.stream_state.__dict__

    requests_mock.post(DAILY_URL, json=_daily_response({"origin": "https://example.com", "formFactor": "PHONE"}, last_day=29))
    second = _read(
        "origin_records",
        config,
        SyncMode.incremental,
        StateBuilder().with_stream_state("origin_records", state).build(),
    )
    assert [r.record.data["collection_period_last_date"] for r in second.records] == ["2026-10-29"]


# --------------------------------------------------------------------------------------
# Manifest: custom reports
# --------------------------------------------------------------------------------------

CUSTOM_REPORTS_CONFIG = {
    "api_key": "test-key",
    "custom_reports": [
        {
            "name": "mobile_product_pages",
            "report_type": "latest",
            "aggregation": "url",
            "targets": ["https://example.com/p/1", "https://example.com/p/2"],
            "form_factors": ["PHONE"],
            "metrics": ["largest_contentful_paint", "interaction_to_next_paint", "cumulative_layout_shift"],
        },
        {
            "name": "site_trend",
            "report_type": "history",
            "aggregation": "origin",
            "targets": ["https://example.com"],
            "form_factors": ["DESKTOP"],
            "metrics": ["largest_contentful_paint", "experimental_largest_contentful_paint_with_softnavs"],
            "collection_period_count": 12,
        },
        {"name": "all_defaults", "report_type": "history", "aggregation": "url", "targets": ["https://example.com/"]},
    ],
}


def test_custom_reports_are_discovered_as_streams():
    catalog = _source(CUSTOM_REPORTS_CONFIG).discover(logger=__import__("logging").getLogger("airbyte"), config=CUSTOM_REPORTS_CONFIG)

    streams = {s.name: s for s in catalog.streams}
    assert {"mobile_product_pages", "site_trend", "all_defaults"} <= set(streams)
    assert {"origin_records", "url_records", "origin_history", "url_history"} <= set(streams)
    assert streams["mobile_product_pages"].source_defined_primary_key == [["url"], ["form_factor"], ["collection_period_last_date"]]
    assert streams["site_trend"].source_defined_primary_key == [["origin"], ["form_factor"], ["collection_period_last_date"]]
    assert SyncMode.incremental in streams["site_trend"].supported_sync_modes
    assert "core_web_vitals_status" in streams["site_trend"].json_schema["properties"]


def test_no_custom_reports_means_only_builtin_streams():
    catalog = _source(CONFIG).discover(logger=__import__("logging").getLogger("airbyte"), config=CONFIG)

    assert {s.name for s in catalog.streams} == {"origin_records", "url_records", "origin_history", "url_history"}


def test_custom_latest_report_by_url(requests_mock):
    requests_mock.post(DAILY_URL, json=_echo_key)

    output = _read("mobile_product_pages", CUSTOM_REPORTS_CONFIG)

    metrics = ["largest_contentful_paint", "interaction_to_next_paint", "cumulative_layout_shift"]
    assert sorted((r.json() for r in requests_mock.request_history), key=lambda b: b["url"]) == [
        {"url": "https://example.com/p/1", "formFactor": "PHONE", "metrics": metrics},
        {"url": "https://example.com/p/2", "formFactor": "PHONE", "metrics": metrics},
    ]
    assert sorted((r.record.data["url"], r.record.data["form_factor"]) for r in output.records) == [
        ("https://example.com/p/1", "PHONE"),
        ("https://example.com/p/2", "PHONE"),
    ]
    assert not output.errors


def test_custom_history_report_by_origin(requests_mock):
    requests_mock.post(HISTORY_URL, json=_echo_history_key)

    output = _read("site_trend", CUSTOM_REPORTS_CONFIG)

    # the soft navigation metric is dropped: the History API does not support it
    assert [r.json() for r in requests_mock.request_history] == [
        {"origin": "https://example.com", "formFactor": "DESKTOP", "metrics": ["largest_contentful_paint"], "collectionPeriodCount": 12}
    ]
    assert [r.record.data["collection_period_last_date"] for r in output.records] == ["2026-10-10", "2026-10-17", "2026-10-24"]
    assert all(r.record.data["origin"] == "https://example.com" for r in output.records)


def test_custom_report_defaults(requests_mock):
    requests_mock.post(HISTORY_URL, json=_echo_history_key)

    output = _read("all_defaults", CUSTOM_REPORTS_CONFIG)

    bodies = sorted((r.json() for r in requests_mock.request_history), key=lambda b: b.get("formFactor", ""))
    assert bodies == [
        {"url": "https://example.com/", "collectionPeriodCount": 40},
        {"url": "https://example.com/", "formFactor": "DESKTOP", "collectionPeriodCount": 40},
        {"url": "https://example.com/", "formFactor": "PHONE", "collectionPeriodCount": 40},
        {"url": "https://example.com/", "formFactor": "TABLET", "collectionPeriodCount": 40},
    ]
    assert len(output.records) == 12


def test_check_uses_custom_reports_when_no_top_level_targets(requests_mock):
    requests_mock.post(
        DAILY_URL,
        status_code=400,
        json={"error": {"code": 400, "message": "API key not valid. Please pass a valid API key.", "status": "INVALID_ARGUMENT"}},
    )
    requests_mock.post(
        HISTORY_URL, status_code=400, json={"error": {"code": 400, "message": "API key not valid.", "status": "INVALID_ARGUMENT"}}
    )

    status = _source(CUSTOM_REPORTS_CONFIG).check(logger=__import__("logging").getLogger("airbyte"), config=CUSTOM_REPORTS_CONFIG)

    assert status.status == Status.FAILED
