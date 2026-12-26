"""Tests verifying API connectors fail loud by default and support openFDA pagination."""

from __future__ import annotations

import pytest

from healthcare_elt.ingestion.cdc import extract_cdc_chronic_disease
from healthcare_elt.ingestion.openfda import extract_openfda_events, extract_openfda_recalls
from healthcare_elt.ingestion.surveillance import extract_surveillance_timeseries


class _OfflineSession:
    def get(self, *_args, **_kwargs):
        raise ConnectionError("network down")

    def close(self) -> None:
        return None


class _MockResponse:
    def __init__(self, payload: dict):
        self._payload = payload

    def raise_for_status(self) -> None:
        return None

    def json(self) -> dict:
        return self._payload


class _PagedFdaSession:
    def __init__(self) -> None:
        self.calls: list[dict] = []

    def get(self, _url: str, params: dict, timeout: int):
        self.calls.append({"params": dict(params), "timeout": timeout})
        skip = params.get("skip", 0)
        count = min(params["limit"], max(0, 120 - skip))
        items = [
            {
                "safetyreportid": f"REP-{skip + i}",
                "receivedate": "20250110",
                "serious": "1" if i % 2 == 0 else "0",
                "patient": {
                    "patientsex": "2",
                    "patientonsetage": 55,
                    "reaction": [
                        {"reactionmeddrapt": "Nausea"},
                        {"reactionmeddrapt": "Headache"},
                    ],
                    "drug": [{"medicinalproduct": "ASPIRIN"}],
                },
            }
            for i in range(count)
        ]
        return _MockResponse({"results": items})

    def close(self) -> None:
        return None


@pytest.mark.parametrize(
    "fn",
    [
        extract_openfda_events,
        extract_openfda_recalls,
        extract_cdc_chronic_disease,
        extract_surveillance_timeseries,
    ],
)
def test_connectors_fail_loud_when_mock_fallback_disabled(fn) -> None:
    with pytest.raises(RuntimeError):
        fn("run-offline", allow_mock_fallback=False, session=_OfflineSession())


def test_openfda_pagination_fetches_beyond_100_records() -> None:
    session = _PagedFdaSession()
    df, res = extract_openfda_events("run-paged", limit=120, session=session)
    assert res.is_synthetic is False
    assert len(df) == 120
    assert len(session.calls) == 2
    assert session.calls[0]["params"]["skip"] == 0
    assert session.calls[1]["params"]["skip"] == 100
    assert df.iloc[0]["receive_date"] == "2025-01-10"
    assert df.iloc[0]["reaction_count"] == 2
