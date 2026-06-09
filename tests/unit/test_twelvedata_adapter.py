from datetime import datetime, timezone

import httpx
import pytest
import respx

from ingestion.base_adapter import RateLimitError, VendorError
from ingestion.twelvedata_adapter import TwelveDataAdapter

FROM = datetime(2025, 1, 15, 8, 0, tzinfo=timezone.utc)
TO = datetime(2025, 1, 15, 10, 5, tzinfo=timezone.utc)
URL = "https://api.twelvedata.com/time_series"


@respx.mock
def test_td_success(td_settings, load_fixture):
    respx.get(URL).mock(return_value=httpx.Response(200, json=load_fixture("twelvedata_series.json")))
    data = TwelveDataAdapter(settings=td_settings, api_key="DUMMY").fetch("BARC.L", FROM, TO)
    assert data["values"]


@respx.mock
def test_td_ratelimit_body_is_rate_limit(td_settings, load_fixture):
    route = respx.get(URL).mock(
        return_value=httpx.Response(200, json=load_fixture("twelvedata_ratelimit.json"))
    )
    with pytest.raises(RateLimitError):
        TwelveDataAdapter(settings=td_settings, api_key="DUMMY").fetch("BARC.L", FROM, TO)
    assert route.call_count == 1


@respx.mock
def test_td_error_body_is_vendor(td_settings, load_fixture):
    respx.get(URL).mock(return_value=httpx.Response(200, json=load_fixture("twelvedata_error.json")))
    with pytest.raises(VendorError):
        TwelveDataAdapter(settings=td_settings, api_key="DUMMY").fetch("BARC.L", FROM, TO)


@respx.mock
def test_td_sends_key_and_symbol(td_settings, load_fixture):
    route = respx.get(URL).mock(
        return_value=httpx.Response(200, json=load_fixture("twelvedata_series.json"))
    )
    TwelveDataAdapter(settings=td_settings, api_key="SECRET456").fetch("BARC.L", FROM, TO)
    params = route.calls.last.request.url.params
    assert params["apikey"] == "SECRET456"
    assert params["symbol"] == "BARC.L"
    assert params["interval"] == "1min"
