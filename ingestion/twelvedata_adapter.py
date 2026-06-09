"""Twelve Data adapter — /time_series.

Errors (including rate limits) come back as {"status": "error", "code": N, ...}.
Code 429 is a rate limit; anything else is a non-retryable vendor error.
"""
from __future__ import annotations

from datetime import datetime
from typing import Any

from ingestion.base_adapter import BaseAdapter, RateLimitError, RequestSpec, VendorError


class TwelveDataAdapter(BaseAdapter):
    source_id = "twelvedata"

    def _request_spec(self, instrument: str, from_dt: datetime, to_dt: datetime) -> RequestSpec:
        params = {
            "symbol": instrument,
            "interval": "1min",
            "outputsize": 5000,
            "timezone": "UTC",
            "format": "JSON",
            "apikey": self.api_key or "",
        }
        return RequestSpec(url=self.settings.base_url, params=params)

    def _validate_payload(self, instrument: str, data: Any) -> None:
        if isinstance(data, dict) and data.get("status") == "error":
            code = data.get("code")
            message = data.get("message", "")
            if code == 429:
                raise RateLimitError(f"twelvedata: {instrument}: {message}")
            raise VendorError(f"twelvedata: {instrument}: [{code}] {message}")
        if not (isinstance(data, dict) and data.get("values")):
            raise VendorError(f"twelvedata: {instrument}: no 'values' in response")
