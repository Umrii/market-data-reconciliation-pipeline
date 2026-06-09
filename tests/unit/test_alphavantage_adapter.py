from datetime import datetime, timezone

import httpx
import pytest
import respx

from ingestion.alphavantage_adapter import AlphaVantageAdapter
from ingestion.base_adapter import RateLimitError, VendorError

FROM = datetime(2025, 1, 15, 8, 0, tzinfo=timezone.utc)
TO = datetime(2025, 1, 15, 10, 5, tzinfo=timezone.utc)
URL = "https://www.alphavantage.co/query"


@respx.mock
def test_av_success(av_settings, load_fixture):
    respx.get(URL).mock(return_value=httpx.Response(200, json=load_fixture("alphavantage_intraday.json")))
    data = AlphaVantageAdapter(settings=av_settings, api_key="DUMMY").fetch("BARC.L", FROM, TO)
    assert any(str(k).startswith("Time Series") for k in data)


@respx.mock
def test_av_note_is_rate_limit_not_retried(av_settings, load_fixture):
    route = respx.get(URL).mock(return_value=httpx.Response(200, json=load_fixture("alphavantage_note.json")))
    with pytest.raises(RateLimitError):
        AlphaVantageAdapter(settings=av_settings, api_key="DUMMY").fetch("BARC.L", FROM, TO)
    assert route.call_count == 1


@respx.mock
def test_av_information_is_rate_limit(av_settings, load_fixture):
    respx.get(URL).mock(
        return_value=httpx.Response(200, json=load_fixture("alphavantage_information.json"))
    )
    with pytest.raises(RateLimitError):
        AlphaVantageAdapter(settings=av_settings, api_key="DUMMY").fetch("BARC.L", FROM, TO)


@respx.mock
def test_av_error_message_is_vendor(av_settings, load_fixture):
    respx.get(URL).mock(return_value=httpx.Response(200, json=load_fixture("alphavantage_error.json")))
    with pytest.raises(VendorError):
        AlphaVantageAdapter(settings=av_settings, api_key="DUMMY").fetch("BARC.L", FROM, TO)


@respx.mock
def test_av_http_429_is_rate_limit(av_settings):
    route = respx.get(URL).mock(return_value=httpx.Response(429))
    with pytest.raises(RateLimitError):
        AlphaVantageAdapter(settings=av_settings, api_key="DUMMY").fetch("BARC.L", FROM, TO)
    assert route.call_count == 1


@respx.mock
def test_av_sends_key_and_function(av_settings, load_fixture):
    route = respx.get(URL).mock(
        return_value=httpx.Response(200, json=load_fixture("alphavantage_intraday.json"))
    )
    AlphaVantageAdapter(settings=av_settings, api_key="SECRET123").fetch("BARC.L", FROM, TO)
    params = route.calls.last.request.url.params
    assert params["apikey"] == "SECRET123"
    assert params["function"] == "TIME_SERIES_INTRADAY"
    assert params["interval"] == "1min"
