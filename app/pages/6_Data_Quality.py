"""Pipeline data quality: latest checks, history and lap-cleaning statistics."""
import pandas as pd
import streamlit as st

from data import count_by, exists, table

st.set_page_config(page_title="Data Quality · F1 Strategy Lab", page_icon="🏁", layout="wide")
st.title("Data quality")

if not exists("ops", "dq_results"):
    st.warning("Run the quality task first.")
    st.stop()
dq = table("ops", "dq_results")
last = dq["run_ts"].max()
cur = dq[dq["run_ts"] == last].copy()
c = st.columns(3)
c[0].metric("Checks in latest run", len(cur))
c[1].metric("Failed errors", int((~cur["passed"] & (cur["severity"] == "error")).sum()))
c[2].metric("Failed warnings", int((~cur["passed"] & (cur["severity"] == "warn")).sum()))
st.caption(f"Latest run {pd.Timestamp(last):%Y-%m-%d %H:%M} UTC")
cur["status"] = cur["passed"].map({True: "✅ pass", False: "❌ fail"})
st.dataframe(cur[["status", "severity", "table_name", "check_name", "value", "op", "threshold", "detail"]].round(4),
             hide_index=True, use_container_width=True)

st.subheader("History")
hist = dq.pivot_table(index="run_ts", columns="check_name", values="value", aggfunc="first")
st.line_chart(hist[[c for c in hist.columns if hist[c].max() <= 1.0]])

st.subheader("Why race laps are excluded from modelling")
lf = count_by("gold", "lap_features", ("season", "invalid_reason"), (("session", "==", "R"),))
r = lf.assign(reason=lf["invalid_reason"].fillna("clean").str.split(",")).explode("reason")
st.bar_chart(r.groupby(["season", "reason"])["n"].sum().unstack(fill_value=0))
