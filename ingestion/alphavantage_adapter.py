"""Alpha Vantage adapter — TIME_SERIES_INTRADAY.

Alpha Vantage signals free-tier throttling as HTTP 200 with a 'Note' or
'Information' field (not a 429), so we detect those in the body.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from ingestion.base_adapter import BaseAdapter, RateLimitError, RequestSpec, VendorError


class AlphaVantageAdapter(BaseAdapter):
    source_id = "alphavantage"

    def _request_spec(self, instrument: str, from_dt: datetime, to_dt: datetime) -> RequestSpec:
        params = {
            "function": "TIME_SERIES_INTRADAY",
            "symbol": instrument,
            "interval": "1min",
            "outputsize": "full",
            "datatype": "json",
            "apikey": self.api_key or "",
        }
        return RequestSpec(url=self.settings.base_url, params=params)

    def _validate_payload(self, instrument: str, data: Any) -> None:
        if not isinstance(data, dict):
            raise VendorError(f"alphavantage: {instrument}: unexpected non-object response")
        if "Error Message" in data:
            raise VendorError(f"alphavantage: {instrument}: {data['Error Message']}")
        # Throttling messages come back as HTTP 200 with one of these keys:
        if "Note" in data:
            raise RateLimitError(f"alphavantage: {instrument}: {data['Note']}")
        if "Information" in data:
            raise RateLimitError(f"alphavantage: {instrument}: {data['Information']}")
        if not any(str(key).startswith("Time Series") for key in data):
            raise VendorError(
                f"alphavantage: {instrument}: no time-series key in response "
                f"(keys: {list(data)[:5]})"
            )
