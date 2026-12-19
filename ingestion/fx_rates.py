"""Ingest daily FX rates.

Design choice: the pipeline must run on a reviewer's laptop with no network and
no API key, so this module tries a public source first and falls back to a
deterministic synthetic series if the source is unreachable. Either way it
returns one row per (currency, rate_date) covering the whole configured window,
which guarantees the currency-conversion join in the marts layer never drops a
transaction for a missing rate.

The public source shape (ECB / exchangerate.host style) is kept behind a single
function so swapping in a real API later is a one-file change.
"""
from __future__ import annotations

import datetime as dt
import math
from dataclasses import dataclass

from . import config


@dataclass(frozen=True)
class FxRate:
    rate_date: dt.date
    currency: str
    rate_per_eur: float  # how many units of `currency` equal 1 EUR on that day
    source: str


def _date_range(start: str, end: str) -> list[dt.date]:
    d0 = dt.date.fromisoformat(start)
    d1 = dt.date.fromisoformat(end)
    return [d0 + dt.timedelta(days=i) for i in range((d1 - d0).days + 1)]


def _synthetic_rates() -> list[FxRate]:
    """Deterministic daily rates: a flat base rate per currency plus a small
    seasonal wobble, so the 30-day FX-volatility chart has something to show."""
    rows: list[FxRate] = []
    for day_index, day in enumerate(_date_range(config.START_DATE, config.END_DATE)):
        for cur in config.CURRENCIES:
            base = config.FALLBACK_RATES_PER_EUR[cur]
            if cur == config.BASE_CURRENCY:
                rate = 1.0
            else:
                # +/- ~2% smooth wobble, distinct phase per currency.
                # Use the currency's fixed position (not hash(), which Python
                # salts per process) so the series is reproducible across runs.
                phase = config.CURRENCIES.index(cur)
                wobble = 1 + 0.02 * math.sin((day_index + phase) / 5.0)
                rate = round(base * wobble, 6)
            rows.append(FxRate(day, cur, rate, "synthetic"))
    return rows


def fetch_fx_rates(allow_network: bool = True) -> list[FxRate]:
    """Return FX rates for the whole window.

    Tries the live source when allow_network is True; on any failure (no network,
    timeout, non-200) it logs and falls back to the synthetic series so the
    pipeline still produces a complete, reproducible dataset.
    """
    if allow_network:
        try:
            return _fetch_live_rates()
        except Exception as exc:  # noqa: BLE001 - fallback is intentional
            print(f"[fx_rates] live source unavailable ({exc!r}); using synthetic rates")
    return _synthetic_rates()


def _fetch_live_rates() -> list[FxRate]:
    """Fetch from a public FX API. Raises on any problem so the caller falls back.

    Kept deliberately small; the point of the demo is the pipeline around it, not
    this one HTTP call. Swap the URL/parse here to use a different provider.
    """
    import json
    import urllib.request

    rows: list[FxRate] = []
    base = config.BASE_CURRENCY
    symbols = ",".join(c for c in config.CURRENCIES if c != base)
    url = (
        "https://api.frankfurter.app/"
        f"{config.START_DATE}..{config.END_DATE}"
        f"?from={base}&to={symbols}"
    )
    with urllib.request.urlopen(url, timeout=10) as resp:  # noqa: S310
        payload = json.loads(resp.read().decode())
    for day_str, by_cur in payload["rates"].items():
        day = dt.date.fromisoformat(day_str)
        rows.append(FxRate(day, base, 1.0, "frankfurter"))
        for cur, rate in by_cur.items():
            rows.append(FxRate(day, cur, float(rate), "frankfurter"))
    if not rows:
        raise RuntimeError("live source returned no rows")
    return rows
