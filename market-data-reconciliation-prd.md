# Market Data Reconciliation Pipeline
### Product Requirements Document — v1.0

---

## 1. Problem Statement

Financial firms ingest price and volume data from multiple vendors simultaneously. These sources routinely disagree — different timestamps, missing intervals, stale prices, and bad ticks. When discrepancies propagate downstream undetected, they corrupt risk models, pricing engines, and analytics.

This project builds the **trust layer** between raw market data feeds and downstream consumers: a production-grade pipeline that ingests, validates, reconciles, and scores data quality across multiple sources, surfacing anomalies before they cause damage.

**Target audience for this portfolio project:** Data Engineering and ML Engineering hiring teams at fintech firms, trading companies, and FAANG-adjacent companies requiring UK sponsorship.

---

## 2. Scope

| In scope | Out of scope |
|---|---|
| FTSE 100 equities (10 instruments) | Options, futures, crypto |
| 3 free data sources | Paid vendors (Bloomberg, Refinitiv) |
| 1-minute OHLCV bars | Tick-level data |
| Batch pipeline (every 5 min) | Real-time streaming (Kafka) |
| Quality scoring + alerting | Automated remediation |
| REST API + dashboard | Mobile or embedded clients |

---

## 3. Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│                        INGESTION LAYER                          │
│                                                                 │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐         │
│  │ Yahoo Finance│  │Alpha Vantage │  │ Twelve Data  │         │
│  │ OHLCV 1-min  │  │ OHLCV 1-min  │  │ OHLCV 1-min  │         │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘         │
└─────────┼─────────────────┼─────────────────┼─────────────────┘
          │                 │                 │
┌─────────▼─────────────────▼─────────────────▼─────────────────┐
│                     ORCHESTRATION LAYER                         │
│                                                                 │
│   Airflow DAG — runs every 5 minutes during market hours        │
│   Tasks: ingest → validate → reconcile → score → alert         │
│   Features: retries (x3), SLA monitoring, failure email        │
└─────────────────────────────┬───────────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────────┐
│                        STORAGE LAYER                            │
│                                                                 │
│  ┌──────────────────────┐       ┌──────────────────────────┐   │
│  │   Raw Zone (local/S3)│──dbt──▶  Curated Zone (DuckDB)   │   │
│  │  Unmodified JSON     │       │  fact_prices             │   │
│  │  per source per run  │       │  dim_instruments         │   │
│  └──────────────────────┘       │  dim_sources             │   │
│                                 │  fct_quality_scores      │   │
│                                 └──────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────────┐
│                      QUALITY ENGINE                             │
│                                                                 │
│  ┌──────────────────┐  ┌──────────────┐  ┌──────────────────┐  │
│  │  Price           │  │  Gap         │  │  Staleness       │  │
│  │  Discrepancy     │  │  Detector    │  │  Detector        │  │
│  │  Detector        │  │              │  │                  │  │
│  │                  │  │  Missing     │  │  Repeated price  │  │
│  │  Cross-source    │  │  intervals   │  │  across N bars   │  │
│  │  price diff      │  │  vs expected │  │  flagged         │  │
│  └────────┬─────────┘  └──────┬───────┘  └────────┬─────────┘  │
│           └───────────────────▼───────────────────┘            │
│                    Quality Scorer (0–100)                       │
│              per source × instrument × day                     │
│              Alert fired if score < threshold                   │
└─────────────────────────────────────────────────────────────────┘
                              │
┌─────────────────────────────▼───────────────────────────────────┐
│                        SERVING LAYER                            │
│                                                                 │
│  ┌──────────────────────┐       ┌──────────────────────────┐   │
│  │  FastAPI             │       │  Streamlit Dashboard     │   │
│  │                      │       │                          │   │
│  │  GET /quality        │       │  Quality heatmap         │   │
│  │  GET /anomalies      │       │  Anomaly table           │   │
│  │  GET /scores/{inst}  │       │  Score trend over time   │   │
│  └──────────────────────┘       └──────────────────────────┘   │
└─────────────────────────────────────────────────────────────────┘
```

### Technology Choices

| Component | Technology | Rationale |
|---|---|---|
| Orchestration | Apache Airflow | Industry standard for DE roles; DAGs are interviewable |
| Transformation | dbt + DuckDB | dbt is on every DE job spec; DuckDB is free and fast |
| Raw storage | Local filesystem (S3-compatible structure) | Simulates S3 without cost; easy to swap |
| API | FastAPI | Already on your CV; async, typed, fast |
| Dashboard | Streamlit | Rapid visual layer; already on your CV |
| Testing | pytest | Unit + integration tests per sprint |
| Containerisation | Docker + docker-compose | Reproducible local setup; signals production mindset |

---

## 4. Functional Requirements

### FR-01: Ingestion
- **FR-01-1** The system shall ingest 1-minute OHLCV bars for a configurable list of instruments from three independent sources: Yahoo Finance, Alpha Vantage, and Twelve Data.
- **FR-01-2** Each ingestion run shall store raw response data (unmodified) as timestamped JSON files in a source-partitioned directory structure: `raw/{source}/{instrument}/{date}/{run_timestamp}.json`.
- **FR-01-3** Ingestion shall be idempotent — re-running a failed ingestion for the same time window shall overwrite, not duplicate, raw files.
- **FR-01-4** Each source adapter shall be independently configurable (API key, rate limit, timeout) via environment variables.
- **FR-01-5** Failed ingestion for one source shall not block ingestion from other sources.

### FR-02: Orchestration
- **FR-02-1** A single Airflow DAG (`market_data_reconciliation`) shall coordinate all pipeline tasks in dependency order.
- **FR-02-2** The DAG shall run on a 5-minute schedule during market hours (Mon–Fri, 08:00–16:35 UTC).
- **FR-02-3** Each task shall retry up to 3 times with exponential backoff before marking as failed.
- **FR-02-4** Task failures shall trigger an email or log-level alert.
- **FR-02-5** The DAG shall expose SLA monitoring — a task running beyond its expected duration shall trigger a warning.

### FR-03: Storage & Transformation
- **FR-03-1** dbt shall transform raw ingested data into a canonical schema with consistent field names, types, and timezones across all sources.
- **FR-03-2** The curated zone shall expose the following tables: `fact_prices`, `dim_instruments`, `dim_sources`, `fct_quality_scores`.
- **FR-03-3** `fact_prices` grain: one row per instrument × source × timestamp.
- **FR-03-4** dbt shall run built-in tests on every model: `not_null`, `unique` on primary keys, `accepted_values` on source names.
- **FR-03-5** dbt run results shall be logged and accessible for debugging.

### FR-04: Reconciliation & Quality Engine
- **FR-04-1 — Price discrepancy detection:** For each instrument and timestamp where data exists from 2+ sources, compute the absolute and percentage price difference. Flag any bar where the spread exceeds a configurable threshold (default: 0.5%).
- **FR-04-2 — Gap detection:** For each source and instrument, compare the expected number of 1-minute bars in a session against the actual count received. Flag any session where completeness falls below a configurable threshold (default: 95%).
- **FR-04-3 — Staleness detection:** Flag any sequence of N consecutive bars (default: N=5) from a single source where the closing price is identical, indicating a frozen feed.
- **FR-04-4 — Quality score:** Aggregate detector outputs into a single score (0–100) per source × instrument × day. Score formula: `100 - (discrepancy_penalty + gap_penalty + staleness_penalty)`, where each penalty is configurable.
- **FR-04-5 — Alerting:** When a quality score falls below a configurable threshold (default: 80), write an alert record to `fct_alerts` and log at WARNING level.

### FR-05: Serving
- **FR-05-1** FastAPI shall expose the following endpoints:
  - `GET /quality` — latest quality scores for all instruments and sources
  - `GET /quality/{instrument}` — score history for a specific instrument
  - `GET /anomalies` — all flagged anomalies, filterable by date, source, type
  - `GET /scores/summary` — daily aggregate scores across the full instrument universe
- **FR-05-2** All endpoints shall return JSON with consistent schema and HTTP status codes.
- **FR-05-3** Streamlit dashboard shall display: a quality heatmap (instrument × source), an anomaly log table, and a score trend chart over the past 30 days.
- **FR-05-4** Dashboard shall refresh automatically on page load from the live DuckDB store.

---

## 5. Non-Functional Requirements

### NFR-01: Reliability
- The pipeline shall complete a full run cycle within 4 minutes (leaving 1-minute buffer within the 5-minute schedule).
- Individual source ingestion shall timeout after 30 seconds.
- The system shall handle partial source availability — if one of three sources is down, the pipeline completes with degraded quality scores and logs the outage.

### NFR-02: Observability
- All pipeline tasks shall emit structured logs (JSON format) with: `run_id`, `task_name`, `instrument`, `source`, `timestamp`, `status`, `duration_ms`.
- dbt run results shall be persisted to a `pipeline_runs` table for historical debugging.
- Airflow task duration trends shall be visible in the Airflow UI.

### NFR-03: Testability
- Unit test coverage shall be ≥ 80% for all quality detector logic.
- Integration tests shall verify end-to-end pipeline execution against a fixture dataset (no live API calls in CI).
- dbt tests shall run as part of every pipeline execution and results stored.

### NFR-04: Reproducibility
- The full stack shall be runnable locally with a single `docker-compose up` command.
- All configuration shall be environment-variable driven — no hardcoded API keys or paths.
- A seed script shall populate DuckDB with 30 days of fixture data for development and demo purposes.

### NFR-05: Maintainability
- Each source adapter shall implement a common `BaseAdapter` interface — adding a fourth source requires only a new adapter class, no changes to orchestration or storage logic.
- All thresholds (discrepancy %, gap completeness %, staleness N, alert score) shall be configurable via a single `config.yaml` without code changes.

### NFR-06: Portfolio Presentability
- A live demo shall be deployed on Render (free tier) with the dashboard and API accessible via public URL.
- A README shall document: architecture, design decisions, what would change at production scale, and how to run locally.
- The GitHub repository shall have a clean commit history with meaningful messages per sprint.

---

## 6. Data Models

### fact_prices
```sql
instrument_id   VARCHAR    -- e.g. 'BARC.L'
source_id       VARCHAR    -- 'yahoo' | 'alphavantage' | 'twelvedata'
timestamp       TIMESTAMP  -- UTC, start of bar
open            DECIMAL(12,4)
high            DECIMAL(12,4)
low             DECIMAL(12,4)
close           DECIMAL(12,4)
volume          BIGINT
ingested_at     TIMESTAMP  -- when the pipeline wrote this row
run_id          VARCHAR    -- links to pipeline_runs
```

### fct_quality_scores
```sql
score_date      DATE
instrument_id   VARCHAR
source_id       VARCHAR
completeness    DECIMAL(5,2)   -- % bars present
discrepancy_count  INTEGER     -- bars flagged for price diff
staleness_count    INTEGER     -- bars flagged as stale
quality_score   DECIMAL(5,2)   -- 0–100
alert_fired     BOOLEAN
computed_at     TIMESTAMP
```

### fct_anomalies
```sql
anomaly_id      VARCHAR    -- UUID
detected_at     TIMESTAMP
instrument_id   VARCHAR
source_id       VARCHAR
anomaly_type    VARCHAR    -- 'discrepancy' | 'gap' | 'staleness'
severity        VARCHAR    -- 'low' | 'medium' | 'high'
detail          JSON       -- type-specific payload
run_id          VARCHAR
```

---

## 7. Iterative Sprint Plan

> Each sprint ends with a defined acceptance test. Do not begin the next sprint until all acceptance tests pass.

---

### Sprint 1 — Ingestion & Raw Storage
**Duration:** 5–7 days

**Goal:** Reliable, idempotent raw data landing from all three sources.

**Tasks:**
- [ ] Define instrument universe (`config.yaml` — 10 FTSE 100 tickers)
- [ ] Implement `BaseAdapter` abstract class with `fetch(instrument, from_dt, to_dt)` interface
- [ ] Implement `YahooAdapter`, `AlphaVantageAdapter`, `TwelveDataAdapter`
- [ ] Implement raw file writer: `raw/{source}/{instrument}/{date}/{run_ts}.json`
- [ ] Handle rate limits and timeouts per adapter
- [ ] Write unit tests for each adapter using mocked HTTP responses

**Acceptance Tests:**
```
AT-S1-1: Running the ingestion script produces raw JSON files for all 3 sources
          and all 10 instruments under the correct directory structure.

AT-S1-2: Re-running ingestion for the same time window overwrites existing files
          (no duplicates created).

AT-S1-3: If Alpha Vantage returns a 429 (rate limit), the Yahoo and Twelve Data
          adapters still complete successfully.

AT-S1-4: Unit tests pass for all three adapters with 0 live API calls (mocked).
```

---

### Sprint 2 — Airflow Orchestration
**Duration:** 5–7 days

**Goal:** All ingestion tasks run on schedule, with retries and dependency management.

**Tasks:**
- [ ] Set up Airflow via docker-compose (with LocalExecutor)
- [ ] Define `market_data_reconciliation` DAG
- [ ] Create tasks: `ingest_yahoo`, `ingest_alphavantage`, `ingest_twelvedata` (parallel), then `validate_raw` (downstream of all three)
- [ ] Configure retry logic: 3 retries, 2-minute exponential backoff
- [ ] Configure schedule: `*/5 8-17 * * 1-5` (every 5 min, market hours, weekdays)
- [ ] Implement SLA: each ingest task SLA = 90 seconds
- [ ] Test DAG structure with Airflow's `dag.test()` method

**Acceptance Tests:**
```
AT-S2-1: `airflow dags test market_data_reconciliation <date>` completes without errors
          and raw files appear on disk.

AT-S2-2: Simulating a source failure (mock a 500 response) causes that task to retry
          3 times then mark as failed, while sibling ingest tasks still succeed.

AT-S2-3: Airflow UI shows correct task dependency graph:
          [ingest_yahoo, ingest_alphavantage, ingest_twelvedata] → validate_raw.

AT-S2-4: A manually triggered DAG run completes within 4 minutes wall-clock time.
```

---

### Sprint 3 — dbt Transformation & Storage
**Duration:** 5–7 days

**Goal:** Raw JSON normalised into queryable, tested fact and dimension tables in DuckDB.

**Tasks:**
- [ ] Set up DuckDB + dbt project structure
- [ ] Write dbt source definitions pointing at raw JSON staging tables
- [ ] Implement `stg_yahoo`, `stg_alphavantage`, `stg_twelvedata` staging models (field renaming, type casting, UTC normalisation)
- [ ] Implement `fact_prices` model (union of staging tables, deduplication)
- [ ] Implement `dim_instruments`, `dim_sources` dimension tables
- [ ] Write dbt tests: `not_null`, `unique`, `accepted_values` on all models
- [ ] Add dbt run as an Airflow task downstream of `validate_raw`

**Acceptance Tests:**
```
AT-S3-1: `dbt run` completes with 0 errors and 0 warnings on a real ingestion payload.

AT-S3-2: `dbt test` passes all 100% of defined tests on the same payload.

AT-S3-3: fact_prices contains exactly one row per instrument × source × timestamp
          (no duplicates — verified with a SQL assertion).

AT-S3-4: Timestamps in fact_prices are UTC-normalised regardless of source
          (verified against known fixture data with known timezone offsets).

AT-S3-5: Introducing a row with a null close price into staging causes
          the not_null dbt test to fail and the pipeline to halt.
```

---

### Sprint 4 — Quality Engine
**Duration:** 7–10 days

**Goal:** Three detectors running, quality scores written to DuckDB, alerts firing on threshold breach.

**Tasks:**
- [ ] Implement `DiscrepancyDetector`: cross-source price comparison per bar
- [ ] Implement `GapDetector`: expected vs actual bar count per session
- [ ] Implement `StalenessDetector`: consecutive duplicate close price detection
- [ ] Implement `QualityScorer`: aggregate penalty formula → 0–100 score
- [ ] Write results to `fct_quality_scores` and `fct_anomalies`
- [ ] Implement alerting: log WARNING + write to `fct_alerts` when score < threshold
- [ ] All thresholds driven from `config.yaml`
- [ ] Unit tests for all detectors with fixture data covering edge cases
- [ ] Add quality engine as Airflow tasks downstream of dbt run

**Acceptance Tests:**
```
AT-S4-1: Given fixture data where Yahoo shows BARC.L close = 2.18 and
          Alpha Vantage shows 2.21 at the same timestamp (1.4% diff, above 0.5%
          threshold), the discrepancy detector flags that bar in fct_anomalies.

AT-S4-2: Given fixture data with 60 bars expected in a session but only 51 received
          from Twelve Data (85% completeness, below 95% threshold), the gap detector
          flags that session.

AT-S4-3: Given fixture data where Alpha Vantage returns the same close price
          for 6 consecutive bars, the staleness detector flags bars 5 and 6
          (threshold = 5).

AT-S4-4: A quality score of < 80 triggers a WARNING log entry and writes
          a record to fct_alerts with the correct instrument, source, and score.

AT-S4-5: Unit test coverage for detector logic is ≥ 80% (measured with pytest-cov).

AT-S4-6: Running the full quality engine against 30 days of fixture data
          completes in under 60 seconds.
```

---

### Sprint 5 — API & Dashboard
**Duration:** 5–7 days

**Goal:** Live REST API and Streamlit dashboard, deployed and publicly accessible.

**Tasks:**
- [ ] Implement FastAPI app with 4 endpoints (see FR-05-1)
- [ ] Add request validation (Pydantic models), error handling, and HTTP status codes
- [ ] Write integration tests for all API endpoints against fixture DuckDB
- [ ] Implement Streamlit dashboard: quality heatmap, anomaly log, score trend chart
- [ ] Dockerise FastAPI and Streamlit as separate services in docker-compose
- [ ] Deploy FastAPI + Streamlit to Render (free tier)
- [ ] Seed script: populate DuckDB with 30 days of realistic fixture data for the demo

**Acceptance Tests:**
```
AT-S5-1: GET /quality returns HTTP 200 with a JSON array containing one record
          per instrument × source combination.

AT-S5-2: GET /anomalies?source=yahoo&date=2025-01-15 returns only anomalies
          matching those filters.

AT-S5-3: GET /quality/nonexistent_instrument returns HTTP 404 with a
          descriptive error message.

AT-S5-4: The Streamlit dashboard loads within 5 seconds and displays
          the quality heatmap with data from the last 30 days.

AT-S5-5: The deployed Render URL is publicly accessible and returns
          live data (from the seed dataset) within 10 seconds of cold start.

AT-S5-6: Integration tests pass against the fixture DuckDB with 0 live API calls.
```

---

### Sprint 6 — Polish & Portfolio Packaging
**Duration:** 3–5 days

**Goal:** Repository is recruiter-ready. A hiring manager can understand the project in 5 minutes.

**Tasks:**
- [ ] Write comprehensive `README.md`: problem, architecture diagram, tech choices, how to run locally, what would change at scale
- [ ] Clean up commit history — squash any WIP commits, write meaningful messages
- [ ] Add `DECISIONS.md`: document 3–5 key architectural decisions with rationale (e.g. why DuckDB over Postgres, why batch over streaming, why dbt over raw SQL)
- [ ] Add a "What I'd do differently at production scale" section to README
- [ ] Record a 2-minute Loom walkthrough of the live dashboard + one API endpoint
- [ ] Add the project to anasatiq.com with a case study page: problem → architecture → result
- [ ] Update portfolio meta tags

**Acceptance Tests:**
```
AT-S6-1: `docker-compose up` from a clean clone brings the full stack up with
          seed data, with no manual steps beyond setting API keys in .env.

AT-S6-2: README contains: problem statement, architecture diagram, tech stack
          table, local setup instructions, and a "production scale" section.

AT-S6-3: The case study page on anasatiq.com is live and links to the
          GitHub repo and the Render demo.
```

---

## 8. Out-of-scope (but worth mentioning in interviews)

These are things a production version would have that this project intentionally omits — knowing *why* you omitted them shows maturity:

| What | Why omitted | What you'd use instead |
|---|---|---|
| Real-time streaming | Adds Kafka complexity; batch is sufficient for portfolio scope | Apache Kafka + Flink |
| Advanced data quality | Great Expectations adds setup overhead | Great Expectations or Soda |
| Cloud storage | Cost and credential complexity | AWS S3 with IAM roles |
| Column-oriented warehouse | DuckDB is sufficient for this volume | Snowflake or BigQuery |
| CI/CD pipeline | Out of scope but worth adding | GitHub Actions |
| Authentication on API | Not needed for public demo | OAuth2 + JWT in FastAPI |

---

## 9. Suggested Repository Structure

```
market-data-reconciliation/
├── dags/
│   └── reconciliation_dag.py
├── ingestion/
│   ├── base_adapter.py
│   ├── yahoo_adapter.py
│   ├── alphavantage_adapter.py
│   └── twelvedata_adapter.py
├── quality/
│   ├── discrepancy_detector.py
│   ├── gap_detector.py
│   ├── staleness_detector.py
│   └── scorer.py
├── dbt/
│   ├── models/
│   │   ├── staging/
│   │   └── marts/
│   └── tests/
├── api/
│   └── main.py
├── dashboard/
│   └── app.py
├── tests/
│   ├── unit/
│   ├── integration/
│   └── fixtures/
├── config.yaml
├── docker-compose.yml
├── Dockerfile.api
├── Dockerfile.dashboard
├── seed.py
└── README.md
```

---

*Generated for Anas Atiq — MSc Data Science, Northumbria University*
*Target: Data Engineering / AI-ML Engineering roles with UK sponsorship*
