"""Load the generated feeds into the DuckDB `raw` schema.

The raw layer is append-only and never edited: it stores each source exactly as
received, plus two lineage columns — `ingested_at` and `source_name` — so you can
always trace a mart figure back to the batch it came from.

Daily, idempotent loads: a batch is one calendar day. Loading batch D takes
the transactions dated D and the FX rates for D, tags them `batch_date = D`,
and first deletes whatever an earlier run loaded for D (delete + insert). So:

* re-running the same day replaces it, never double-counts;
* loading different days (a daily schedule, or an Airflow backfill) adds each
  day exactly once.

`--start-date` loads a whole range in one call (used to bootstrap history and
by `make demo`); it is exactly equivalent to loading each day in turn, just
faster because the synthetic feed is generated once.
"""
from __future__ import annotations

import argparse
import datetime as dt

import duckdb

from . import config
from .fx_rates import fetch_fx_rates
from .transactions import generate_accounts, generate_transactions

RAW_SCHEMA = "raw"


def _connect() -> duckdb.DuckDBPyConnection:
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(config.WAREHOUSE_PATH))
    con.execute(f"CREATE SCHEMA IF NOT EXISTS {RAW_SCHEMA}")
    return con


def _ensure_tables(con: duckdb.DuckDBPyConnection) -> None:
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.raw_fx_rates (
            rate_date     DATE,
            currency      VARCHAR,
            rate_per_eur  DOUBLE,
            source        VARCHAR,
            batch_date    DATE,
            ingested_at   TIMESTAMP,
            source_name   VARCHAR
        )
        """
    )
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.raw_transactions (
            transaction_id  VARCHAR,
            account_id      VARCHAR,
            txn_date        DATE,
            currency        VARCHAR,
            amount          DOUBLE,
            merchant        VARCHAR,
            txn_type        VARCHAR,
            batch_date      DATE,
            ingested_at     TIMESTAMP,
            source_name     VARCHAR
        )
        """
    )
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS {RAW_SCHEMA}.raw_accounts (
            account_id     VARCHAR,
            customer_name  VARCHAR,
            country        VARCHAR,
            account_tier   VARCHAR,
            opened_date    DATE,
            batch_date     DATE,
            ingested_at    TIMESTAMP,
            source_name    VARCHAR
        )
        """
    )


def load(batch_date: str, allow_network: bool = True,
         start_date: str | None = None) -> dict[str, int]:
    """Load the days start_date..batch_date (inclusive; one day by default)."""
    con = _connect()
    _ensure_tables(con)
    now = dt.datetime.now(dt.timezone.utc)
    last = dt.date.fromisoformat(batch_date)
    first = dt.date.fromisoformat(start_date) if start_date else last
    if first > last:
        raise ValueError(f"start date {first} is after batch date {last}")

    def in_batch(day: dt.date) -> bool:
        return first <= day <= last

    # The synthetic feed is deterministic (fixed seed), so slicing it by date
    # behaves like a real source that is queried one day at a time.
    accounts = generate_accounts()
    transactions = [t for t in generate_transactions(accounts) if in_batch(t.txn_date)]
    fx = [r for r in fetch_fx_rates(allow_network=allow_network) if in_batch(r.rate_date)]

    # Idempotent reload: clear these days first, then insert.
    for table in ("raw_fx_rates", "raw_transactions", "raw_accounts"):
        con.execute(
            f"DELETE FROM {RAW_SCHEMA}.{table} WHERE batch_date BETWEEN ? AND ?",
            [first, last],
        )

    # Accounts are a full snapshot per load (staging keeps the newest version).
    con.executemany(
        f"INSERT INTO {RAW_SCHEMA}.raw_accounts VALUES (?,?,?,?,?,?,?,?)",
        [
            (a.account_id, a.customer_name, a.country, a.account_tier,
             a.opened_date, last, now, "synthetic_accounts")
            for a in accounts
        ],
    )
    con.executemany(
        f"INSERT INTO {RAW_SCHEMA}.raw_transactions VALUES (?,?,?,?,?,?,?,?,?,?)",
        [
            (t.transaction_id, t.account_id, t.txn_date, t.currency, t.amount,
             t.merchant, t.txn_type, t.txn_date, now, "synthetic_transactions")
            for t in transactions
        ],
    )
    con.executemany(
        f"INSERT INTO {RAW_SCHEMA}.raw_fx_rates VALUES (?,?,?,?,?,?,?)",
        [
            (r.rate_date, r.currency, r.rate_per_eur, r.source,
             r.rate_date, now, "fx_feed")
            for r in fx
        ],
    )

    counts = {
        "raw_accounts": len(accounts),
        "raw_transactions": len(transactions),
        "raw_fx_rates": len(fx),
    }
    con.close()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Load raw feeds into DuckDB.")
    parser.add_argument(
        "--batch-date",
        default=dt.date.today().isoformat(),
        help="Day to load (YYYY-MM-DD). Re-running the same day is safe.",
    )
    parser.add_argument(
        "--start-date",
        help="Load every day from this date up to --batch-date (bootstrap / catch-up).",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Skip the live FX source and use the synthetic series.",
    )
    args = parser.parse_args()
    counts = load(args.batch_date, allow_network=not args.offline, start_date=args.start_date)
    span = f"{args.start_date}..{args.batch_date}" if args.start_date else args.batch_date
    print(f"[load_raw] batch {span} loaded: {counts}")


if __name__ == "__main__":
    main()
