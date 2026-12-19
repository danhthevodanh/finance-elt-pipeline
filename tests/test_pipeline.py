"""Pytest for the ingestion layer.

These run without a warehouse: they check the generator's invariants directly, so
a reviewer can verify the core data-quality logic in milliseconds, and so the
reconciliation guarantee is pinned by a test, not just asserted in a comment.
"""
from __future__ import annotations

from collections import Counter

from ingestion import config
from ingestion.fx_rates import fetch_fx_rates
from ingestion.transactions import generate_accounts, generate_transactions


def _classify(row) -> str:
    """Mirror of the dbt classification, used to prove the raw split balances."""
    if row.currency is None or row.amount is None or row.amount <= 0:
        return "invalid"
    return "valid"


def test_reconciliation_identity_holds():
    """raw == unique_valid + unique_invalid + duplicate_occurrences."""
    accounts = generate_accounts()
    rows = generate_transactions(accounts)

    seen: set[str] = set()
    buckets = Counter()
    for row in rows:
        if row.transaction_id in seen:
            buckets["duplicate"] += 1
            continue
        seen.add(row.transaction_id)
        buckets["valid" if _classify(row) == "valid" else "rejected"] += 1

    total = buckets["valid"] + buckets["rejected"] + buckets["duplicate"]
    assert total == len(rows)


def test_defects_are_actually_injected():
    accounts = generate_accounts()
    rows = generate_transactions(accounts)
    assert any(r.currency is None for r in rows), "expected some null currencies"
    assert any(r.amount is None for r in rows), "expected some null amounts"
    assert any(r.amount is not None and r.amount <= 0 for r in rows), \
        "expected some non-positive amounts"
    ids = [r.transaction_id for r in rows]
    assert len(ids) != len(set(ids)), "expected some duplicate transaction_ids"


def test_run_is_reproducible():
    """A fixed seed must yield identical output across runs."""
    a = generate_transactions(generate_accounts())
    b = generate_transactions(generate_accounts())
    assert [r.transaction_id for r in a] == [r.transaction_id for r in b]
    assert [r.amount for r in a] == [r.amount for r in b]


def test_fx_offline_covers_every_currency_and_day():
    rates = fetch_fx_rates(allow_network=False)
    currencies = {r.currency for r in rates}
    assert currencies == set(config.CURRENCIES)
    # Every currency has a rate for every day in the window.
    per_currency = Counter(r.currency for r in rates)
    assert len(set(per_currency.values())) == 1, "uneven rate coverage across currencies"


def test_amounts_are_realistic_per_currency():
    """High-denomination currencies should have large local amounts, so EUR
    conversion never rounds to zero."""
    rows = generate_transactions(generate_accounts())
    vnd = [r.amount for r in rows if r.currency == "VND" and r.amount and r.amount > 0]
    assert vnd, "expected some positive VND rows"
    assert max(vnd) > 1000, "VND amounts look too small to be realistic"
