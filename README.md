# Market Data Reconciliation Pipeline

A **trust layer** between raw market-data feeds and downstream consumers: it ingests multi-source
FTSE 100 price/volume data, reconciles cross-source disagreements, scores data quality, and surfaces
anomalies before they reach risk models and analytics.


> **Status:** Sprint 1 (Ingestion & Raw Storage) — complete and live-verified. Sprints 2–6 planned.

## What works right now (Sprint 1)

The ingestion layer — idempotent, fault-isolated landing of raw 1-minute OHLCV bars:

- **Pluggable adapters** — `BaseAdapter` defines one `fetch()` interface; Yahoo, Alpha Vantage and
  Twelve Data are thin subclasses (adding a source = one new class).
- **Resilient runner** — each (source, instrument) fetch is isolated, so one source failing or
  rate-limiting never blocks the others. Transient errors (5xx/timeouts) retry with exponential
  backoff; rate limits don't (to preserve scarce free-tier quota).
- **Idempotent raw zone** — payloads land unmodified at `raw/{source}/{instrument}/{date}/{run_ts}.json`.
  `run_ts` is a *logical* timestamp (floored to the schedule), so re-running a window overwrites
  rather than duplicates.
- **Typed config + structured logs** — all tuning lives in `config.yaml`; logs are JSON lines with
  `run_id`, `source`, `instrument`, `status`, `duration_ms`.

**35 tests, ~89% coverage, zero live API calls** (HTTP mocked with respx).

## Tech stack

Python 3.12 · uv · httpx · Pydantic · tenacity · pytest / respx.
*(Upcoming: Airflow, dbt + DuckDB, FastAPI, Streamlit, Docker.)*

## Layout

```
core/         config (Pydantic + secrets), JSON logging, UTC time helpers
ingestion/    base_adapter, {yahoo,alphavantage,twelvedata}_adapter, raw_writer, run, __main__
tests/        unit tests + runner/CLI tests + JSON fixtures
config.yaml   instrument universe, per-source settings, quality thresholds
```

## Quickstart

```bash
uv sync                          # create the environment + install dependencies
uv run pytest                    # run the test suite
uv run python -m ingestion       # ingest all 10 instruments -> raw/
uv run python -m ingestion --instruments BARC.L,HSBA.L
```

API keys (optional — Yahoo needs none) go in `dev.env`, which is git-ignored.

## Challenges & decisions

- **Free-tier data reality (2026).** The PRD assumed three free 1-minute sources, but Alpha Vantage
  intraday is now premium-only and Twelve Data's free plan excludes the LSE — **only Yahoo serves
  free FTSE 1-minute data**. Decision: keep FTSE + 1-minute with Yahoo live; the Alpha Vantage and
  Twelve Data adapters stay built and tested but `enabled: false`; multi-source reconciliation runs
  on **seeded** data (Sprint 5). The pipeline's per-source isolation means it degrades gracefully
  rather than failing.
- **Idempotency vs. timestamps.** Keying raw files on a logical, floored `run_ts` (not wall-clock)
  makes re-runs overwrite — meeting the no-duplicates requirement and matching how Airflow will pass
  its logical date in Sprint 2.
- **Secret hygiene.** httpx was logging request URLs containing `apikey=…`; logging was silenced so
  keys never reach the logs.

## Roadmap

- **Sprint 2 (next) — Airflow orchestration:** one DAG, parallel `ingest_*` tasks → `validate_raw`,
  3 retries + backoff, market-hours schedule, 90-second SLA.
- **3** dbt + DuckDB transformation · **4** quality engine (discrepancy / gap / staleness + scoring +
  alerts) · **5** FastAPI + Streamlit dashboard · **6** packaging & deploy.
