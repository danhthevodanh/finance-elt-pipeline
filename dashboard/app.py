"""Optional interactive dashboard (Streamlit).

Run with:  streamlit run dashboard/app.py
Reads the same marts/quality views as the static report. Kept thin on purpose;
the static report in build_report.py is the version the CI and README rely on.
"""
from __future__ import annotations

import os
from pathlib import Path

import duckdb
import streamlit as st

WAREHOUSE_PATH = Path(os.environ.get("WAREHOUSE_PATH", Path(__file__).resolve().parents[1] / "data" / "warehouse.duckdb"))


@st.cache_data
def q(sql: str):
    con = duckdb.connect(str(WAREHOUSE_PATH), read_only=True)
    df = con.execute(sql).df()
    con.close()
    return df


st.title("Finance ELT — transaction dashboard")

recon = q("select * from main_quality.recon_transactions").iloc[0]
c1, c2, c3, c4 = st.columns(4)
c1.metric("Raw rows", f"{int(recon.raw_count):,}")
c2.metric("Valid", f"{int(recon.valid_count):,}")
c3.metric("Rejected", f"{int(recon.rejected_count):,}")
c4.metric("Duplicates", f"{int(recon.duplicate_count):,}")

st.subheader("Q1 — Daily transaction value (EUR)")
st.line_chart(
    q("select txn_date, sum(total_eur) as total_eur "
      "from main_marts.rpt_daily_volume group by txn_date order by txn_date"),
    x="txn_date", y="total_eur",
)

st.subheader("Q2 — FX movement vs. start (%)")
st.line_chart(
    q("select rate_date, currency, pct_change_from_start from main_marts.rpt_fx_daily"),
    x="rate_date", y="pct_change_from_start", color="currency",
)

st.subheader("Q3 — Data-quality issues per day")
st.bar_chart(
    q("select txn_date, rejected_count, duplicate_count "
      "from main_marts.rpt_data_quality_daily order by txn_date"),
    x="txn_date", y=["rejected_count", "duplicate_count"],
)

st.subheader("Anomaly shortlist — largest transactions")
st.dataframe(q("select * from main_marts.rpt_large_transactions limit 100"))
