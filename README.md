# Finance ELT Pipeline

An idempotent daily **ELT pipeline for multi-currency financial transactions**,
built with **Python + dbt + DuckDB**. It ingests FX rates and transactions,
enforces data-quality rules, reconciles every row, converts amounts to a base
currency, and publishes a small analytics layer plus a report.

The whole thing runs on a laptop with **one command and no infrastructure**
(`make demo`), and an **optional Airflow 3** setup runs the same steps one day at
a time under a real scheduler, with backfill, alerts and tests of its own.

> Portfolio project. All data is **synthetic** — generated locally — so there are
> no licensing or privacy concerns. See *Data sources & licence* below.

![Daily workflow](docs/images/workflow.svg)

## How it works (step by step)

The pipeline is **ELT**: load first, transform inside the warehouse. One daily run
is six steps.

1. **Ingest FX rates** — pull the daily rate per currency (live API, or a
   deterministic synthetic series offline). One row per `(date, currency)` covering
   the whole window, so no transaction is ever missing a rate.
2. **Ingest transactions** — generate multi-currency transactions with
   data-quality defects injected on purpose (duplicates, null currency, null or
   non-positive amount). Both feeds land in the **`raw`** schema exactly as
   received, with `ingested_at` and `source_name` for lineage. A batch is **one
   calendar day**: loading day D takes that day's transactions and rates and
   first deletes anything an earlier run loaded for D, so re-running a day
   replaces it and a backfill adds each day exactly once. (`make demo` loads the
   whole two-month window in one call, which is equivalent to loading each day.)
3. **Stage & classify** — in `staging`, cast types and tag every row as **valid /
   rejected / duplicate**. The clean feed (`stg_transactions`) is the deduplicated,
   valid rows only.
4. **Reconcile** — `quality` proves the split balances: `raw = valid + rejected +
   duplicate`, and the rejected rows are kept with a reason instead of being
   silently dropped.
5. **Model** — `marts` builds a star schema: `fct_transactions` (each amount
   converted to EUR using the rate of its *own* date), plus `dim_account`,
   `dim_currency`, `dim_date`, and an SCD2 account snapshot.
6. **Test & report** — `dbt build` runs every schema test and the reconciliation
   tests; then three charts answer the business questions. The whole thing is one
   command (`make demo`) and runs under Airflow unchanged.

## The problem it solves

Finance data arrives in several currencies, from sources that re-deliver rows and
occasionally send bad records. Downstream reporting needs **one trustworthy table
of transactions in a single currency**, with a guarantee that **no row was lost or
double-counted** along the way. This pipeline provides that, and proves it with an
automated reconciliation test on every run.

## Results (from the latest run)

| Metric | Value |
| --- | --- |
| Raw transactions ingested | **51,000** |
| Valid (loaded to marts) | **48,497** |
| Rejected (data-quality) | **1,503** |
| Duplicates removed | **1,000** |
| Raw → staging reconciliation difference | **0** |
| Marts count / amount difference | **0 / 0.00** |
| Converted volume | **€121,522,678.43** |

The invariant `raw = valid + rejected + duplicate` holds exactly, and is enforced
by the `assert_reconciliation_zero` dbt test, so a regression fails the build.

## How to run

```bash
# 1. install
pip install -r requirements.txt     # or: make install

# 2. run everything end to end (offline, synthetic FX)
make demo                           # ingest -> dbt build -> charts

# 3. run just the tests
make test                           # pytest + dbt tests
make test-sql                       # dbt unit tests: SQL logic on hand-written rows
make test-gates                     # data-quality gates only
make test-negative                  # inject incidents, check each gate catches its own
make dq                             # data-quality summary of the last run
```

Requirements: Python 3.10+. No database server, no API key — DuckDB is an
in-process file and FX rates fall back to a deterministic synthetic series when
offline. To try the live FX source, drop `--offline` (`python -m pipeline.run`).

Optional — run under Airflow 3 (see *Running under Airflow* below):

```bash
docker compose up -d
docker compose logs airflow | grep -i password      # admin password for http://localhost:8080
docker compose exec airflow airflow backfill create --dag-id finance_elt \
    --from-date 2026-10-01 --to-date 2026-11-30     # load the history, one day per run
```

## Tools, and why

| Tool | Why it was chosen |
| --- | --- |
| **DuckDB** | In-process analytical warehouse; the repo runs on any machine with zero setup. A `profiles.yml` switch is all it takes to point dbt at Postgres/BigQuery instead. |
| **dbt** | Industry-standard transform layer: models as SQL, built-in tests, lineage, and snapshots for SCD2 — far more defensible in review than hand-written SQL scripts. |
| **Faker + fixed seed** | Synthetic data avoids licensing/privacy issues and lets defects be injected on purpose, so the data-quality and reconciliation steps have real work to do — reproducibly. |
| **Airflow 3 (optional)** | Runs the same steps one day at a time under a real scheduler, with retries, failure alerts and backfill, without forcing Docker on a reviewer. |
| **Plain Python runner** | `pipeline/run.py` runs the identical three steps with no infrastructure, so there is one implementation of the logic, not two. |

## Design decisions & trade-offs

- **Idempotency by delete-and-reload per day.** Each batch is one calendar day;
  re-running a day first deletes that day's raw rows, then re-inserts — running
  the pipeline twice can never double-count, and a backfill adds each day once.
  Simple to reason about for a daily feed; for very large feeds you would switch
  to a MERGE/upsert on a natural key.
- **DuckDB and a plain runner as the default, Airflow optional.** The priority
  was a repo a reviewer can actually run in 30 seconds, so the project isn't
  gated behind Docker; the Airflow setup is there to show the same steps under a
  real scheduler.
- **Fixed-precision money (`DECIMAL(18,2)`), never floats.** Avoids the classic
  rounding errors in financial data. Amounts are generated in each currency's own
  units (a VND payment is in millions) so EUR conversion never rounds to zero.
- **FX conversion uses the rate of the transaction's own date**, so a later rate
  change never silently restates a past day.
- **Bad rows are quarantined, not dropped.** Rejected rows are kept with a reason
  in `quality.rejected_transactions`, so data issues are visible and auditable.

### Why this approach, not the alternatives

| Decision | Chosen | Alternative | Why the alternative was not used |
| --- | --- | --- | --- |
| Load pattern | **ELT** (load raw, transform in-warehouse with SQL) | ETL (transform in Python before loading) | ELT keeps raw data auditable, makes transforms testable with dbt, and scales with the warehouse instead of a Python box. |
| Warehouse | **DuckDB** (default) | Postgres / BigQuery / Snowflake | DuckDB needs no server, so the repo runs anywhere in seconds; a one-line `profiles.yml` change points dbt at a cloud warehouse when needed. |
| Transform tool | **dbt** | Hand-written SQL scripts / pandas | dbt gives tests, lineage, snapshots and reproducible runs out of the box — far more defensible than ad-hoc scripts, and reviewers recognise it. |
| Big-data engines | **none** | Spark / Kafka | At this data size they add operational weight and hide the logic; a reviewer could not run the project in a minute. Overkill is a real anti-pattern. |
| Idempotency | **delete + reload per day** | append-only, or MERGE on a key | Simplest correct option for a daily feed; MERGE is the next step once volume or late-arriving updates demand it. |
| Orchestration | **plain runner by default, Airflow optional** | Airflow required | Not forcing Docker on a reviewer keeps the project runnable; Airflow is there to show the same tasks under a real scheduler. |
| dbt inside Airflow | **BashOperator, dbt split in two tasks** | Astronomer Cosmos (one Airflow task per dbt model) | Cosmos adds per-model visibility but starts a dbt process per model, and DuckDB allows one writer, so model tasks couldn't run in parallel anyway. Two tasks still make the quality gates visible on their own in the UI. |
| Data | **synthetic (Faker, fixed seed)** | a real public dataset | Synthetic data sidesteps licence/privacy issues and lets defects be injected on purpose and reproducibly. |
| Data-quality tooling | **dbt-native** (unit tests, model contracts, severity-tagged tests) | Great Expectations / Soda Core | Everything already lives in dbt, so the checks sit next to the SQL they protect and run in the same `dbt build`; a second framework would duplicate config and add a dependency for no new capability at this size. |
| Where the gates hang | **on staging** | on the reporting view | A test only blocks the models *downstream* of what it reads. Gates on staging make dbt skip the marts when they fail; gates on a report view would fail the build but let the bad day reach the fact table first. |

## What the report shows

Three questions, three charts (regenerated on every run into `docs/images/`):

**Q1 — Daily transaction value (EUR)**
![Daily volume](docs/images/q1_daily_volume_eur.svg)

**Q2 — FX movement vs. start of window**
![FX movement](docs/images/q2_fx_movement.svg)

**Q3 — Data-quality issues caught per day**
![Data quality](docs/images/q3_data_quality.svg)

An optional interactive version is in `dashboard/app.py` (`streamlit run dashboard/app.py`).

## Project layout

```
finance-elt-pipeline/
├── ingestion/          # FX + synthetic transaction generators, raw loader
├── dbt/finance/        # staging, marts (star schema), quality, snapshot, tests
├── pipeline/run.py     # end-to-end runner (ingest -> dbt -> report)
├── pipeline/dq_summary.py  # data-quality summary for CI / the terminal
├── dags/               # optional Airflow 3 DAG: ingest -> gates -> publish -> report
├── dashboard/          # static report (matplotlib) + optional Streamlit app
├── dbt/finance/tests/quality_gate/  # threshold-based quality gates
├── tests/              # pytest: generator invariants, negative tests for the gates, DAG tests
├── docs/images/        # charts regenerated on each run
└── .github/workflows/  # CI: tests + full pipeline on every push
```

## Data model

A small star schema in the `marts` layer:

- `fct_transactions` — one row per valid transaction, with `amount_original`,
  `rate_per_eur` and `amount_eur`.
- `dim_account`, `dim_currency`, `dim_date` — conformed dimensions.
- `account_snapshot` — SCD Type 2 history of account tier/country (dbt snapshot).

## Data quality & testing

- **Schema tests** (dbt): `unique` / `not_null` on keys, `relationships` from fact
  to every dimension, `accepted_values` on currency and tier.
- **Reconciliation tests** (dbt singular tests): raw vs staging row split, and
  staging vs marts row count and original-currency total — all must be 0.
- **Unit tests** (pytest): the generator's reconciliation identity, that defects
  are actually injected, and that a fixed seed is reproducible.
- **Unit tests** (dbt), **model contracts**, **quality gates** and **negative
  tests**: see *Testing the pipeline itself* below.
- **CI**: GitHub Actions runs pytest, the full pipeline (`dbt build`, which
  includes every check above), the negative tests and a data-quality summary on
  every push and pull request, and uploads the charts and dbt results.

## Testing the pipeline itself (extension)

Data tests prove *today's data* is fine. This extension adds the other half a
QA engineer would ask for: tests that prove the **transform logic** is right,
that the **output shape** can't drift, that **bad deliveries are stopped before
publication**, and — the part most pipelines skip — that **each of those checks
actually fires** when its incident happens.

![Testing layers](docs/images/quality-gates.svg)

| Layer | What it guards against | Where |
| --- | --- | --- |
| **dbt unit tests** (5) | wrong SQL logic: a CASE branch in the wrong order, converting with another day's FX rate, rounding | `dbt/finance/models/_unit_tests.yml` |
| **Model contracts** | a renamed or re-typed column silently breaking reports | `config.contract.enforced` in `models/marts/_marts.yml` |
| **Quality gates** (4) | a broken or partial delivery being published | `dbt/finance/tests/quality_gate/` |
| **Negative tests** (6) | a gate that never fires — i.e. a check that only *looks* like protection | `tests/test_quality_gates.py` |
| **CI** | any of the above reaching `main` | `.github/workflows/ci.yml` |

**Quality gates and their thresholds** (normal days run 4–6% because defects are
injected on purpose; thresholds are dbt `vars`, so they can be tuned per run):

| Gate | Severity | Fires when |
| --- | --- | --- |
| `gate_error_rate_warn` | warn | a day's error rate (rejected + duplicate) is above 7% |
| `gate_error_rate_max` | **error** | a day's error rate is above 10% |
| `gate_daily_volume_not_collapsed` | **error** | a day has under 50% of the median day's rows (partial delivery) |
| `gate_every_transaction_has_an_fx_rate` | **error** | a valid transaction has no FX rate for its own date — which the fact table's inner join would otherwise drop silently |

**Negative tests — each injects one incident into a copy of the warehouse:**

| Incident | Expected and verified |
| --- | --- |
| clean data | every check passes |
| 20% of one day loses its currency | `gate_error_rate_max` fails, fact table **not** rebuilt |
| one day drifts to ~8.5% errors | `gate_error_rate_warn` warns, build still green |
| FX feed skips USD for one day | FX gate fails, fact table and reports skipped |
| only ~20% of one day's file arrives | volume gate fails, fact table **not** rebuilt |
| 20 rows re-delivered | build green, fact row count unchanged (deduplicated) |

Two things these tests caught while building them, both now fixed:

- The first version hung the error-rate and volume gates on the reporting view.
  They failed correctly — but the fact table, which isn't downstream of that
  view, had already been rebuilt with the bad day. Moving the gates onto
  staging (via the `daily_quality()` macro) makes dbt skip everything
  downstream instead. The negative tests now assert `fct_transactions` is
  *skipped*, not just that something went red.
- The unit tests were mutation-checked once: changing `amount <= 0` to
  `amount < 0`, or multiplying by the rate instead of dividing, makes the
  matching unit tests fail.

Every CI run (and every pull-request check) ends with a **data-quality summary**
— gate results plus the five worst days — written to the GitHub job summary by
`pipeline/dq_summary.py`. To make CI actually block merges, mark the `pipeline`
check as required in the repository's branch protection settings.

**Why dbt-native instead of Great Expectations or Soda:** the transforms, tests
and lineage already live in dbt, and since dbt 1.8 it covers all three layers
this project needs — unit tests for logic, contracts for shape, data tests with
`warn` / `error` severity for content. Adding a second framework would mean a
second config format and a second place to look when something fails, without
catching anything the dbt checks above don't. Great Expectations or Soda earn
their place when the data being validated never passes through dbt (raw files,
streams, other teams' tables).

## Running under Airflow (extension)

The DAG runs the pipeline **one day at a time** on Airflow 3.4 (pinned), with the
quality gates as their own task so a bad delivery is visible in the UI as
"gates failed" and nothing downstream starts.

![Airflow DAG](docs/images/airflow-dag.svg)

| Setting | Value | Why |
| --- | --- | --- |
| Batch date | `{{ ds }}` | ingestion loads exactly that day (delete + insert) |
| `max_active_runs` | 1 | DuckDB allows one writer; runs, including backfill runs, go one after another instead of fighting for the lock |
| `catchup` | off | history is loaded deliberately with `airflow backfill create`, not by accident when the DAG is unpaused |
| Retries | 2, exponential backoff, on every task **except the gate task** (0) | retries are for transient errors; a failed quality gate is a data problem, and retrying it only delays the alert |
| `execution_timeout` | 30 min per task | a hung task fails instead of blocking the single run slot forever |
| `on_failure_callback` | log + optional webhook | one-line alert (task, batch date, try, error); posted to `ALERT_WEBHOOK_URL` (Slack-compatible) if set |

dbt is split with two named selectors in `dbt/finance/selectors.yml`:
`staging_and_gates` (22 nodes) and `publish` (30 nodes). A test asserts that
together they are exactly a full `dbt build`: no node twice, none missed.

**How it is tested** (`tests/test_dag.py`, its own CI job with Airflow
installed from the official constraints file):

| Test | Checks |
| --- | --- |
| DAG integrity (6) | imports cleanly on Airflow 3; one chain of four tasks; one active run; catchup off; no retries on the gate task; every task has a timeout and the failure callback |
| 3-day backfill | `airflow dags test` on an empty warehouse, three consecutive days: every task succeeds and each day's raw row count equals the source's |
| re-run one day | row counts and the fact table are unchanged (idempotent) |
| corrupted day | an earlier day loses the currency on 20% of rows; the next run fails at `dbt_staging_and_gates` on the first try, `dbt_publish` and `build_report` are `upstream_failed`, and the alert fires |

**A real bug these tests found.** The original loader tagged the *whole*
two-month feed with the batch date. Re-running the same date was safe, but
loading a second date, which is exactly what a backfill or a normal second day
does, loaded every row again. The DAG's own docstring said backfill was safe.
Reproduced by hand first: after one extra date, all 61 days failed the
error-rate gate (the gate did its job and nothing was published). The loader
now loads only the requested day (or range), the full run still produces the
same numbers as before to the cent, and the backfill test keeps it that way.

## Limitations & next steps

- Data is synthetic and FX movement is a smooth synthetic series; the live source
  path exists but isn't exercised in CI.
- Single-node DuckDB; a production version would target a cloud warehouse and add
  incremental models for the fact table.
- The anomaly rule (large transactions) is a simple threshold; a real system would
  use per-account baselines.
- The Docker setup is single-container `airflow standalone`, fine for a demo; a
  production deployment would run the scheduler, API server and workers
  separately, keep Airflow's metadata in Postgres, and bake dependencies into an
  image instead of installing them at start-up.

## Data sources & licence

- **Transactions, accounts:** generated locally with Faker (synthetic, no real
  people or companies).
- **FX rates:** a synthetic daily series by default; optionally the public
  [Frankfurter](https://www.frankfurter.app/) API (ECB data) when run online.
- Code is MIT-licensed (see `LICENSE`).

---

*Reference check before building:* surveyed existing open-source dbt + DuckDB
portfolio pipelines (e.g. the common "Python + dbt ELT into star-schema marts with
data tests, example data only" pattern) and followed that structure rather than
inventing a new one; chose DuckDB + an optional Airflow layer as the best fit for a
runnable, reviewable portfolio project. For the Airflow layer, compared running
dbt through Astronomer Cosmos with a plain BashOperator (see the table above).
