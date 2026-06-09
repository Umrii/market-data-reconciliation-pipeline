"""Ingestion runner: fetch every instrument from every enabled source and land
the raw payloads.

A failure for one source (rate limit, outage) never blocks the others
(FR-01-5 / NFR-01 / AT-S1-3): each (source, instrument) fetch is isolated.
"""
from __future__ import annotations

import argparse
import time
from dataclasses import dataclass
from datetime import datetime, timedelta

import httpx

from core.config import AppConfig, Secrets, load_config, load_secrets, resolve_api_key
from core.logging import get_logger
from core.timeutils import floor_run_ts, now_utc, to_utc
from ingestion.alphavantage_adapter import AlphaVantageAdapter
from ingestion.base_adapter import AdapterError, BaseAdapter, RateLimitError
from ingestion.raw_writer import write_raw
from ingestion.twelvedata_adapter import TwelveDataAdapter
from ingestion.yahoo_adapter import YahooAdapter

logger = get_logger("ingestion.run")

ADAPTER_REGISTRY: dict[str, type[BaseAdapter]] = {
    "yahoo": YahooAdapter,
    "alphavantage": AlphaVantageAdapter,
    "twelvedata": TwelveDataAdapter,
}


@dataclass
class IngestOutcome:
    source: str
    instrument: str
    status: str  # "ok" | "error"
    path: str | None = None
    error: str | None = None


def build_adapters(
    config: AppConfig, secrets: Secrets, client: httpx.Client | None = None
) -> dict[str, BaseAdapter]:
    """Instantiate an adapter per enabled, registered, key-satisfied source."""
    adapters: dict[str, BaseAdapter] = {}
    for source_id, source in config.sources.items():
        if not source.enabled:
            logger.info("source disabled; skipping", extra={"source": source_id})
            continue
        adapter_cls = ADAPTER_REGISTRY.get(source_id)
        if adapter_cls is None:
            logger.warning("no adapter registered; skipping", extra={"source": source_id})
            continue
        api_key = resolve_api_key(source, secrets)
        if source.api_key_env and not api_key:
            logger.warning(
                "missing API key; skipping source",
                extra={"source": source_id, "api_key_env": source.api_key_env},
            )
            continue
        adapters[source_id] = adapter_cls(settings=source, api_key=api_key, client=client)
    return adapters


def run_ingestion(
    config: AppConfig,
    secrets: Secrets,
    run_ts: datetime | None = None,
    instruments: list[str] | None = None,
    client: httpx.Client | None = None,
) -> list[IngestOutcome]:
    instruments = instruments or config.instruments
    if run_ts is None:
        run_ts = floor_run_ts(now_utc(), config.ingestion.schedule_granularity_minutes)
    else:
        run_ts = to_utc(run_ts)
    to_dt = run_ts
    from_dt = run_ts - timedelta(minutes=config.ingestion.lookback_minutes)
    run_id = run_ts.strftime("%Y%m%dT%H%M%SZ")

    owns_client = client is None
    if owns_client:
        client = httpx.Client()

    outcomes: list[IngestOutcome] = []
    try:
        adapters = build_adapters(config, secrets, client=client)
        logger.info(
            "ingestion run starting",
            extra={"run_id": run_id, "sources": list(adapters), "instruments": len(instruments)},
        )
        for source_id, adapter in adapters.items():
            for instrument in instruments:
                started = time.monotonic()
                try:
                    payload = adapter.fetch(instrument, from_dt, to_dt)
                    path = write_raw(config.storage.raw_dir, source_id, instrument, run_ts, payload)
                    duration_ms = int((time.monotonic() - started) * 1000)
                    logger.info(
                        "ingest ok",
                        extra={
                            "run_id": run_id, "source": source_id, "instrument": instrument,
                            "status": "ok", "duration_ms": duration_ms, "path": str(path),
                        },
                    )
                    outcomes.append(IngestOutcome(source_id, instrument, "ok", path=str(path)))
                except RateLimitError as exc:
                    duration_ms = int((time.monotonic() - started) * 1000)
                    logger.warning(
                        "ingest rate-limited",
                        extra={
                            "run_id": run_id, "source": source_id, "instrument": instrument,
                            "status": "error", "duration_ms": duration_ms, "error": str(exc),
                        },
                    )
                    outcomes.append(IngestOutcome(source_id, instrument, "error", error=str(exc)))
                except AdapterError as exc:
                    duration_ms = int((time.monotonic() - started) * 1000)
                    logger.error(
                        "ingest failed",
                        extra={
                            "run_id": run_id, "source": source_id, "instrument": instrument,
                            "status": "error", "duration_ms": duration_ms, "error": str(exc),
                        },
                    )
                    outcomes.append(IngestOutcome(source_id, instrument, "error", error=str(exc)))
                except Exception as exc:  # defensive: one bad instrument never aborts the run
                    duration_ms = int((time.monotonic() - started) * 1000)
                    logger.error(
                        "ingest crashed",
                        extra={
                            "run_id": run_id, "source": source_id, "instrument": instrument,
                            "status": "error", "duration_ms": duration_ms, "error": str(exc),
                        },
                        exc_info=True,
                    )
                    outcomes.append(IngestOutcome(source_id, instrument, "error", error=str(exc)))
    finally:
        if owns_client:
            client.close()

    ok = sum(1 for o in outcomes if o.status == "ok")
    errored = sum(1 for o in outcomes if o.status == "error")
    logger.info(
        "ingestion run complete",
        extra={"run_id": run_id, "ok": ok, "errored": errored, "total": len(outcomes)},
    )
    return outcomes


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="ingestion", description="Ingest raw OHLCV bars from all configured sources."
    )
    parser.add_argument("--config", default="config.yaml", help="Path to config.yaml")
    parser.add_argument(
        "--run-ts",
        default=None,
        help="Logical run timestamp, ISO-8601 UTC (default: now floored to schedule granularity).",
    )
    parser.add_argument(
        "--instruments",
        default=None,
        help="Comma-separated subset of instruments (default: all in config).",
    )
    args = parser.parse_args(argv)

    config = load_config(args.config)
    secrets = load_secrets()
    run_ts = datetime.fromisoformat(args.run_ts) if args.run_ts else None
    instruments = (
        [s.strip() for s in args.instruments.split(",") if s.strip()] if args.instruments else None
    )

    outcomes = run_ingestion(config, secrets, run_ts=run_ts, instruments=instruments)
    errored = sum(1 for o in outcomes if o.status == "error")
    # Partial success is acceptable (NFR-01); fail the process only if nothing landed.
    return 1 if outcomes and errored == len(outcomes) else 0


if __name__ == "__main__":
    raise SystemExit(main())
