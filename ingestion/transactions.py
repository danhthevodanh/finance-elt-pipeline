"""Generate synthetic accounts and transactions.

Why synthetic: using invented data sidesteps any licence or privacy problem and
lets us inject known data-quality defects on purpose, so the cleaning and
reconciliation steps downstream have something real to catch and so the numbers
are reproducible from a fixed seed.

Every raw transaction row ends up in exactly one bucket downstream:
  - duplicate   (a repeated transaction_id, kept once in staging)
  - rejected    (null amount, null currency, or amount <= 0)
  - valid       (everything else)
so that  raw_count == valid + rejected + duplicates_removed  holds exactly.
"""
from __future__ import annotations

import datetime as dt
import random
from dataclasses import dataclass

from faker import Faker

from . import config


@dataclass
class Account:
    account_id: str
    customer_name: str
    country: str
    account_tier: str  # BASIC / PLUS / PREMIUM — the column the snapshot tracks
    opened_date: dt.date


@dataclass
class Transaction:
    transaction_id: str
    account_id: str
    txn_date: dt.date
    currency: str | None
    amount: float | None  # may be None / 0 / negative on purpose
    merchant: str
    txn_type: str


def _rng() -> tuple[random.Random, Faker]:
    rnd = random.Random(config.RANDOM_SEED)
    fake = Faker()
    Faker.seed(config.RANDOM_SEED)
    return rnd, fake


def generate_accounts() -> list[Account]:
    rnd, fake = _rng()
    tiers = ["BASIC", "PLUS", "PREMIUM"]
    start = dt.date.fromisoformat(config.START_DATE)
    accounts: list[Account] = []
    for i in range(config.N_ACCOUNTS):
        accounts.append(
            Account(
                account_id=f"ACC{i:06d}",
                customer_name=fake.name(),
                country=fake.country_code(),
                account_tier=rnd.choices(tiers, weights=[6, 3, 1])[0],
                opened_date=start - dt.timedelta(days=rnd.randint(30, 2000)),
            )
        )
    return accounts


def _clean_transactions(accounts: list[Account]) -> list[Transaction]:
    rnd, fake = _rng()
    start = dt.date.fromisoformat(config.START_DATE)
    end = dt.date.fromisoformat(config.END_DATE)
    span = (end - start).days
    types = ["PAYMENT", "TRANSFER", "REFUND", "FEE"]
    rows: list[Transaction] = []
    for i in range(config.N_TRANSACTIONS):
        acc = rnd.choice(accounts)
        currency = rnd.choice(config.CURRENCIES)
        # Pick a realistic EUR value first, then express it in the transaction
        # currency's own units. This keeps local amounts sensible (a VND payment
        # is in millions, a JPY one in thousands) and avoids sub-cent conversions
        # that would round to zero in EUR.
        base_eur = rnd.uniform(1.0, 5000.0)
        local_amount = round(base_eur * config.FALLBACK_RATES_PER_EUR[currency], 2)
        rows.append(
            Transaction(
                transaction_id=f"TXN{i:09d}",
                account_id=acc.account_id,
                txn_date=start + dt.timedelta(days=rnd.randint(0, span)),
                currency=currency,
                amount=local_amount,
                merchant=fake.company(),
                txn_type=rnd.choices(types, weights=[6, 2, 1, 1])[0],
            )
        )
    return rows


def generate_transactions(accounts: list[Account]) -> list[Transaction]:
    """Produce the raw transaction feed with deliberate defects injected."""
    rnd = random.Random(config.RANDOM_SEED + 1)
    rows = _clean_transactions(accounts)

    # Inject invalid values in place (null currency / null or non-positive amount).
    for row in rows:
        roll = rnd.random()
        if roll < config.NULL_CURRENCY_RATE:
            row.currency = None
        elif roll < config.NULL_CURRENCY_RATE + config.NULL_AMOUNT_RATE:
            row.amount = None
        elif roll < (
            config.NULL_CURRENCY_RATE
            + config.NULL_AMOUNT_RATE
            + config.NON_POSITIVE_AMOUNT_RATE
        ):
            row.amount = rnd.choice([0.0, -abs(row.amount or 1.0)])

    # Append verbatim duplicates (same transaction_id) to simulate a source that
    # re-delivers rows — the classic reason a pipeline must be idempotent.
    n_dupes = int(len(rows) * config.DUPLICATE_RATE)
    for row in rnd.sample(rows, n_dupes):
        rows.append(
            Transaction(
                transaction_id=row.transaction_id,
                account_id=row.account_id,
                txn_date=row.txn_date,
                currency=row.currency,
                amount=row.amount,
                merchant=row.merchant,
                txn_type=row.txn_type,
            )
        )

    rnd.shuffle(rows)
    return rows
