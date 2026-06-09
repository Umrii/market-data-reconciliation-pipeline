"""BaseAdapter: the common interface + shared HTTP machinery for every source.

Per NFR-05, adding a new source means writing one subclass — no changes to
orchestration or storage. Subclasses implement `_request_spec` (how to call the
vendor) and optionally `_validate_payload` (how the vendor signals errors). The
base handles timeouts, retries, and HTTP-status -> exception mapping.
"""
from __future__ import annotations

import abc
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any

import httpx
from tenacity import (
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from core.config import SourceSettings


class AdapterError(Exception):
    """Base class for all adapter failures."""


class TransientError(AdapterError):
    """Retryable failure: network/transport error or HTTP 5xx."""


class RateLimitError(AdapterError):
    """Rate limited (HTTP 429 or a vendor rate-limit body).

    Deliberately NOT retried at the adapter level: on free tiers a retry just
    burns more of a scarce daily quota. The runner isolates it per source.
    """


class VendorError(AdapterError):
    """Non-retryable vendor/client failure: HTTP 4xx, bad symbol, malformed body."""


@dataclass(frozen=True)
class RequestSpec:
    """Everything a subclass needs to express one HTTP GET."""

    url: str
    params: dict[str, Any] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=dict)


class BaseAdapter(abc.ABC):
    #: Stable source identifier; also the raw-zone partition name.
    source_id: str = ""

    def __init__(
        self,
        settings: SourceSettings,
        api_key: str | None = None,
        client: httpx.Client | None = None,
    ) -> None:
        if not self.source_id:
            raise ValueError(f"{type(self).__name__} must set a class-level source_id")
        self.settings = settings
        self.api_key = api_key
        self._client = client
        self._owns_client = client is None

    # ------------------------------------------------------------------ hooks
    @abc.abstractmethod
    def _request_spec(self, instrument: str, from_dt: datetime, to_dt: datetime) -> RequestSpec:
        """Return the URL/params/headers needed to fetch one instrument."""

    def _validate_payload(self, instrument: str, data: Any) -> None:
        """Inspect a 200-OK body for vendor-level errors. Override per source."""
        return None

    # --------------------------------------------------------------- internals
    @property
    def client(self) -> httpx.Client:
        if self._client is None:
            self._client = httpx.Client()
        return self._client

    def fetch(self, instrument: str, from_dt: datetime, to_dt: datetime) -> dict:
        """Fetch one instrument's raw payload, retrying only on transient errors."""
        retrying = Retrying(
            stop=stop_after_attempt(max(1, self.settings.max_retries)),
            wait=wait_exponential(multiplier=self.settings.backoff_base_seconds),
            retry=retry_if_exception_type(TransientError),
            reraise=True,
        )
        return retrying(self._fetch_once, instrument, from_dt, to_dt)

    def _fetch_once(self, instrument: str, from_dt: datetime, to_dt: datetime) -> dict:
        spec = self._request_spec(instrument, from_dt, to_dt)
        try:
            response = self.client.get(
                spec.url,
                params=spec.params,
                headers=spec.headers,
                timeout=self.settings.timeout_seconds,
            )
        except httpx.TransportError as exc:  # timeouts, connection errors -> retry
            raise TransientError(
                f"{self.source_id}: transport error for {instrument}: {exc}"
            ) from exc

        self._raise_for_status(instrument, response)

        try:
            data = response.json()
        except ValueError as exc:
            raise VendorError(f"{self.source_id}: non-JSON response for {instrument}") from exc

        self._validate_payload(instrument, data)
        return data

    def _raise_for_status(self, instrument: str, response: httpx.Response) -> None:
        code = response.status_code
        if code == 429:
            raise RateLimitError(f"{self.source_id}: HTTP 429 (rate limited) for {instrument}")
        if code >= 500:
            raise TransientError(f"{self.source_id}: HTTP {code} for {instrument}")
        if code >= 400:
            raise VendorError(f"{self.source_id}: HTTP {code} for {instrument}")

    def close(self) -> None:
        if self._owns_client and self._client is not None:
            self._client.close()
            self._client = None

    def __enter__(self) -> "BaseAdapter":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()
