"""F1 Strategy Lab: web application entry point (streamlit run app/Home.py)."""
import pandas as pd
import streamlit as st

from data import events, exists, table

st.set_page_config(page_title="F1 Strategy Lab", page_icon="🏁", layout="wide")

st.title("F1 Strategy Lab")
st.caption("Public F1 timing and telemetry (2018 – 2026) → bronze / silver / gold Delta lakehouse → tyre & lap-time "
           "models → Monte Carlo strategy simulator.")

ev = events()
if ev.empty:
    st.warning("The lakehouse is empty. Run `python -m f1lab run --profile local` first.")
    st.stop()

laps = table("gold", "driver_session_summary", columns=("season", "session", "n_laps"))
tel = table("gold", "telemetry_lap_index", columns=("season", "round"), distinct=True) if exists("gold", "telemetry_lap_index") else pd.DataFrame()
recs = table("ml", "strategy_params", columns=("season", "round")) if exists("ml", "strategy_params") else pd.DataFrame()

c = st.columns(5)
c[0].metric("Seasons", ev["season"].nunique())
c[1].metric("Events", len(ev))
c[2].metric("Laps", f"{int(laps['n_laps'].sum()):,}")
c[3].metric("Races with strategy model", len(recs))
c[4].metric("Events with telemetry", tel[["season", "round"]].drop_duplicates().shape[0] if len(tel) else 0)

st.markdown("""
### What you can do here
| Page | Question it answers |
|---|---|
| **Driver Duel** | Where on track does one driver gain or lose time against another? Track map coloured by the faster driver per mini-sector, speed / throttle / brake traces and the running time delta. |
| **Tyre Degradation** | How fast does each compound lose performance at a given circuit and season? Fuel-corrected observations with the fitted degradation curves. |
| **Strategy Simulator** | Which pit-stop strategy minimises expected race time? Monte Carlo with random safety cars; tweak pit loss, SC risk and tyre wear. |
| **Race Review** | How did the strategies teams actually used compare with the model's recommendation, in expectation and with hindsight of the real safety cars? |
| **2026 Regulations** | What did the 2026 rule change do to lap times, speeds, tyre wear and racing? Difference-in-differences against stable-rule years. |
| **Data Quality** | Are the tables complete and consistent across sources? Latest pipeline checks. |
""")

by_season = (laps.groupby(["season", "session"])["n_laps"].sum().unstack(fill_value=0)
             .reindex(columns=["FP1", "FP2", "FP3", "SQ", "S", "Q", "R"], fill_value=0))
by_season = by_season.loc[:, by_season.sum() > 0]
st.subheader("Laps in the lakehouse by season and session")
st.bar_chart(by_season)

if exists("ops", "processing_log"):
    pl = table("ops", "processing_log")
    if len(pl):
        last = pl.groupby("layer")["processed_at"].max().reset_index().sort_values("processed_at")
        st.caption("Last processed: " + " · ".join(f"{r.layer} {pd.Timestamp(r.processed_at):%Y-%m-%d %H:%M}" for r in last.itertuples()))
