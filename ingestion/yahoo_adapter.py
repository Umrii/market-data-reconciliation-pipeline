"""Yahoo Finance adapter — public v8 chart endpoint (no API key)."""
from __future__ import annotations

from datetime import datetime
from typing import Any

from core.timeutils import to_utc
from ingestion.base_adapter import BaseAdapter, RequestSpec, VendorError

_USER_AGENT = "Mozilla/5.0 (compatible; market-data-reconciliation/0.1)"


class YahooAdapter(BaseAdapter):
    source_id = "yahoo"

    def _request_spec(self, instrument: str, from_dt: datetime, to_dt: datetime) -> RequestSpec:
        url = f"{self.settings.base_url.rstrip('/')}/{instrument}"
        params = {
            "interval": "1m",
            "period1": int(to_utc(from_dt).timestamp()),
            "period2": int(to_utc(to_dt).timestamp()),
            "includePrePost": "false",
            "events": "div,splits",
        }
        return RequestSpec(url=url, params=params, headers={"User-Agent": _USER_AGENT})

    def _validate_payload(self, instrument: str, data: Any) -> None:
        chart = data.get("chart") if isinstance(data, dict) else None
        if not isinstance(chart, dict):
            raise VendorError(f"yahoo: {instrument}: missing 'chart' in response")
        if chart.get("error"):
            raise VendorError(f"yahoo: {instrument}: {chart['error']}")
        if not chart.get("result"):
            raise VendorError(f"yahoo: {instrument}: empty result set")
