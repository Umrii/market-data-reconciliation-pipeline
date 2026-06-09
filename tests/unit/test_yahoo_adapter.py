from datetime import datetime, timezone

import httpx
import pytest
import respx

from ingestion.base_adapter import VendorError
from ingestion.yahoo_adapter import YahooAdapter

FROM = datetime(2025, 1, 15, 8, 0, tzinfo=timezone.utc)
TO = datetime(2025, 1, 15, 10, 5, tzinfo=timezone.utc)


@respx.mock
def test_yahoo_success(yahoo_settings, load_fixture):
    route = respx.get("https://query1.finance.yahoo.com/v8/finance/chart/BARC.L").mock(
        return_value=httpx.Response(200, json=load_fixture("yahoo_chart.json"))
    )
    data = YahooAdapter(settings=yahoo_settings).fetch("BARC.L", FROM, TO)
    assert data["chart"]["result"]
    assert route.called
    assert route.calls.last.request.url.params["interval"] == "1m"


@respx.mock
def test_yahoo_error_payload_is_vendor_error(yahoo_settings, load_fixture):
    respx.get("https://query1.finance.yahoo.com/v8/finance/chart/BADSYM.L").mock(
        return_value=httpx.Response(200, json=load_fixture("yahoo_error.json"))
    )
    with pytest.raises(VendorError):
        YahooAdapter(settings=yahoo_settings).fetch("BADSYM.L", FROM, TO)
