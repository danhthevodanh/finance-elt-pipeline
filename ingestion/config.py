"""Central configuration for the finance ELT pipeline.

Keeping every knob in one module means the ingestion code, the dbt profile and
the tests all read the same values, so there is a single source of truth for the
date range, the currency list and where the warehouse file lives.
"""
from __future__ import annotations

import os
from pathlib import Path

# --- Paths ----------------------------------------------------------------
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DATA_DIR = PROJECT_ROOT / "data"
WAREHOUSE_PATH = Path(os.getenv("WAREHOUSE_PATH", DATA_DIR / "warehouse.duckdb"))
SEED_FX_PATH = DATA_DIR / "seed_fx_rates.csv"  # offline fallback for FX rates

# --- Business parameters --------------------------------------------------
# EUR is the reporting (base) currency. Every amount is converted to EUR in the
# marts layer using the FX rate that applies on the transaction date.
BASE_CURRENCY = "EUR"
CURRENCIES = ["EUR", "USD", "GBP", "JPY", "VND", "TWD"]

# Date window the demo covers. Both FX rates and transactions are generated for
# this range so every (currency, date) join in the marts layer resolves.
START_DATE = os.getenv("START_DATE", "2026-10-01")
END_DATE = os.getenv("END_DATE", "2026-11-30")

N_TRANSACTIONS = int(os.getenv("N_TRANSACTIONS", "50000"))
N_ACCOUNTS = int(os.getenv("N_ACCOUNTS", "500"))

# A fixed seed makes every run reproducible: the same rows, the same injected
# data-quality problems, so reviewers can reproduce the reconciliation numbers.
RANDOM_SEED = int(os.getenv("RANDOM_SEED", "42"))

# Fraction of raw transaction rows that get a deliberate data-quality problem,
# so the cleaning and reconciliation steps have real work to do.
DUPLICATE_RATE = 0.02   # rows repeated verbatim (same transaction_id)
NULL_AMOUNT_RATE = 0.01
NULL_CURRENCY_RATE = 0.01
NON_POSITIVE_AMOUNT_RATE = 0.01  # amount set to 0 or a negative value

# Approximate FX rate per 1 EUR, used only when the live source is unreachable.
# These are illustrative round numbers, not market data.
FALLBACK_RATES_PER_EUR = {
    "EUR": 1.0,
    "USD": 1.08,
    "GBP": 0.85,
    "JPY": 165.0,
    "VND": 27000.0,
    "TWD": 34.0,
}
