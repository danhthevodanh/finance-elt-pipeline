"""Load the generated feeds into the DuckDB `raw` schema.

The raw layer is append-only and never edited: it stores each source exactly as
received, plus two lineage columns — `ingested_at` and `source_name` — so you can
always trace a mart figure back to the batch it came from.

Idempotency: each load is scoped to a logical batch date. Re-running the same
batch date first deletes that date's rows, then re-inserts, so running the
pipeline twice for the same day can never double-count. This is the delete+insert
flavour of idempotency, which is simple to reason about for a daily feed.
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


def load(batch_date: str, allow_network: bool = True) -> dict[str, int]:
    con = _connect()
    _ensure_tables(con)
    now = dt.datetime.now(dt.timezone.utc)
    bdate = dt.date.fromisoformat(batch_date)

    accounts = generate_accounts()
    transactions = generate_transactions(accounts)
    fx = fetch_fx_rates(allow_network=allow_network)

    # Idempotent reload: clear this batch first, then insert.
    for table in ("raw_fx_rates", "raw_transactions", "raw_accounts"):
        con.execute(f"DELETE FROM {RAW_SCHEMA}.{table} WHERE batch_date = ?", [bdate])

    con.executemany(
        f"INSERT INTO {RAW_SCHEMA}.raw_accounts VALUES (?,?,?,?,?,?,?,?)",
        [
            (a.account_id, a.customer_name, a.country, a.account_tier,
             a.opened_date, bdate, now, "synthetic_accounts")
            for a in accounts
        ],
    )
    con.executemany(
        f"INSERT INTO {RAW_SCHEMA}.raw_transactions VALUES (?,?,?,?,?,?,?,?,?,?)",
        [
            (t.transaction_id, t.account_id, t.txn_date, t.currency, t.amount,
             t.merchant, t.txn_type, bdate, now, "synthetic_transactions")
            for t in transactions
        ],
    )
    con.executemany(
        f"INSERT INTO {RAW_SCHEMA}.raw_fx_rates VALUES (?,?,?,?,?,?,?)",
        [
            (r.rate_date, r.currency, r.rate_per_eur, r.source,
             bdate, now, "fx_feed")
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
        help="Logical batch date (YYYY-MM-DD). Re-running the same date is safe.",
    )
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Skip the live FX source and use the synthetic series.",
    )
    args = parser.parse_args()
    counts = load(args.batch_date, allow_network=not args.offline)
    print(f"[load_raw] batch {args.batch_date} loaded: {counts}")


if __name__ == "__main__":
    main()
