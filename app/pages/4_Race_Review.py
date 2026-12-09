"""Race review: actual team strategies vs the model's recommendation."""
import json

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import COMPOUND_COLORS, fmt_time, pick_event, table

st.set_page_config(page_title="Race Review · F1 Strategy Lab", page_icon="🏁", layout="wide")
st.title("Race review")
st.caption("Each driver's executed strategy is replayed in the simulator and compared with the recommended plan: "
           "**expected** (average over simulated races with random safety cars) and **hindsight** (on the race's real "
           "safety-car / VSC laps, with the recommended plan allowed to react to them). Positive Δ = actual plan slower.")

races = table("ml", "race_review", columns=("season", "round"), distinct=True)
if races.empty:
    st.warning("Run the strategy task first.")
    st.stop()
season, rnd, ev = pick_event("review", races)
rv = table("ml", "race_review", (("season", "==", season), ("round", "==", rnd))).copy()
rec = table("ml", "strategy_recommendations", (("season", "==", season), ("round", "==", rnd)))
stints = table("gold", "stints", (("season", "==", season), ("round", "==", rnd), ("session", "==", "R")))
sc = table("gold", "lap_features", (("season", "==", season), ("round", "==", rnd), ("session", "==", "R")),
           ("lap_number", "is_sc", "is_vsc"))

best = rec[rec["is_recommended"]].iloc[0] if len(rec) else None
if best is not None:
    c = st.columns(4)
    c[0].metric("Model recommendation", best["strategy"], best["description"], delta_color="off")
    win = json.loads(best["pit_windows"]) if best["pit_windows"] else []
    c[1].metric("Pit window(s)", " · ".join(f"L{a}–{b}" for a, b in win) or "–")
    comp = rv[rv["comparable"]]
    c[2].metric("Drivers matching the compound sequence", f"{(comp['actual_strategy'] == best['strategy']).sum()} / {len(comp)}")
    c[3].metric("Median expected cost of actual plans", f"{comp['expected_delta_s'].median():+.1f} s" if len(comp) else "–")

# ---- Gantt: actual stints + recommended -------------------------------------------------------------
order = rv.sort_values("position")["driver"].tolist()
fig = go.Figure()
if best is not None:
    comps, pits = json.loads(best["compounds"]), json.loads(best["pit_laps"])
    total = int(stints["end_lap"].max()) if len(stints) else pits[-1] + 10
    bounds = [0, *pits, total]
    for j, cpd in enumerate(comps):
        fig.add_trace(go.Bar(y=["MODEL"], x=[bounds[j + 1] - bounds[j]], base=[bounds[j]], orientation="h",
                             marker=dict(color=COMPOUND_COLORS.get(cpd, "#999"), line=dict(color="#4a90d9", width=3)), showlegend=False,
                             hovertemplate=f"model {cpd}: laps {bounds[j] + 1}–{bounds[j + 1]}<extra></extra>"))
for drv in order:
    for s in stints[stints["driver"] == drv].sort_values("stint").itertuples():
        fig.add_trace(go.Bar(y=[drv], x=[s.end_lap - s.start_lap + 1], base=[s.start_lap - 1], orientation="h",
                             marker=dict(color=COMPOUND_COLORS.get(s.compound, "#555"), line=dict(color="#111", width=1)),
                             showlegend=False, hovertemplate=f"{drv} {s.compound}: laps {s.start_lap}–{s.end_lap}<extra></extra>"))
neutral = sc.groupby("lap_number")[["is_sc", "is_vsc"]].mean()
for lap, r in neutral.iterrows():
    if r["is_sc"] >= 0.5 or r["is_vsc"] >= 0.5:
        fig.add_vrect(x0=lap - 1, x1=lap, fillcolor="#f2c94c" if r["is_sc"] >= 0.5 else "#bbb", opacity=0.25, line_width=0)
fig.update_layout(barmode="stack", height=120 + 24 * (len(order) + 1), yaxis=dict(autorange="reversed", categoryorder="array",
                  categoryarray=["MODEL"] + order), xaxis_title="Lap", margin=dict(l=0, r=0, t=30, b=0),
                  title="Actual stints by finishing position (yellow = SC, grey = VSC)")
st.plotly_chart(fig, use_container_width=True)

comp = rv[rv["comparable"]].sort_values("position")
if len(comp):
    fig = go.Figure()
    fig.add_trace(go.Bar(x=comp["driver"], y=comp["expected_delta_s"], name="expected", marker_color="#4a6fa5"))
    if comp["hindsight_delta_s"].notna().any():
        fig.add_trace(go.Bar(x=comp["driver"], y=comp["hindsight_delta_s"], name="hindsight (real SC laps)", marker_color="#c8553d"))
    fig.update_layout(barmode="group", height=360, yaxis_title="actual − recommended (s)", margin=dict(l=0, r=0, t=30, b=0),
                      title="Time the executed strategy cost (or gained) vs the model")
    st.plotly_chart(fig, use_container_width=True)

show = rv.sort_values("position")[["position", "driver", "team", "actual_strategy", "actual_pit_laps", "recommended_strategy",
                                   "recommended_pit_laps", "expected_delta_s", "prob_actual_faster", "hindsight_delta_s", "note"]]
st.dataframe(show.round(2), hide_index=True, use_container_width=True)

if len(rec):
    with st.expander("All strategies the model evaluated"):
        st.dataframe(rec.sort_values("rank")[["rank", "strategy", "description", "mean_s", "delta_to_best_s", "p10_s", "p90_s",
                                              "prob_best"]].round(2), hide_index=True, use_container_width=True)
