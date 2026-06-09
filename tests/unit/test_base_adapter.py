from datetime import datetime, timezone

import httpx
import pytest
import respx

from core.config import SourceSettings
from ingestion.base_adapter import (
    BaseAdapter,
    RateLimitError,
    RequestSpec,
    TransientError,
    VendorError,
)

URL = "https://example.test/data"
FROM = datetime(2025, 1, 15, 8, 0, tzinfo=timezone.utc)
TO = datetime(2025, 1, 15, 10, 5, tzinfo=timezone.utc)


class _Echo(BaseAdapter):
    source_id = "echo"

    def _request_spec(self, instrument, from_dt, to_dt):
        return RequestSpec(url=URL, params={"s": instrument})


def _settings(**kw):
    base = dict(base_url=URL, timeout_seconds=5, max_retries=3, backoff_base_seconds=0)
    base.update(kw)
    return SourceSettings(**base)


def test_missing_source_id_raises():
    class NoId(BaseAdapter):
        def _request_spec(self, instrument, from_dt, to_dt):
            return RequestSpec(url=URL)

    with pytest.raises(ValueError):
        NoId(settings=_settings())


@respx.mock
def test_success_returns_payload():
    respx.get(URL).mock(return_value=httpx.Response(200, json={"ok": True}))
    assert _Echo(settings=_settings()).fetch("BARC.L", FROM, TO) == {"ok": True}


@respx.mock
def test_429_is_rate_limit_and_not_retried():
    route = respx.get(URL).mock(return_value=httpx.Response(429))
    with pytest.raises(RateLimitError):
        _Echo(settings=_settings()).fetch("BARC.L", FROM, TO)
    assert route.call_count == 1  # rate limits are not retried (preserve quota)


@respx.mock
def test_500_is_transient_and_retried_to_limit():
    route = respx.get(URL).mock(return_value=httpx.Response(500))
    with pytest.raises(TransientError):
        _Echo(settings=_settings(max_retries=3)).fetch("BARC.L", FROM, TO)
    assert route.call_count == 3


@respx.mock
def test_transport_error_is_retried_then_transient():
    route = respx.get(URL).mock(side_effect=httpx.ConnectError("down"))
    with pytest.raises(TransientError):
        _Echo(settings=_settings(max_retries=2)).fetch("BARC.L", FROM, TO)
    assert route.call_count == 2


@respx.mock
def test_4xx_is_vendor_error_not_retried():
    route = respx.get(URL).mock(return_value=httpx.Response(404))
    with pytest.raises(VendorError):
        _Echo(settings=_settings()).fetch("BARC.L", FROM, TO)
    assert route.call_count == 1


@respx.mock
def test_non_json_body_is_vendor_error():
    respx.get(URL).mock(return_value=httpx.Response(200, text="not json"))
    with pytest.raises(VendorError):
        _Echo(settings=_settings()).fetch("BARC.L", FROM, TO)
