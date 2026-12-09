"""Strategy simulator: Monte Carlo race simulation with random safety cars, run live in the app."""
import copy
import json

import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import COMPOUND_COLORS, fmt_time, pick_event, table
from f1lab.strategy.simulator import RaceParams, Strategy, deterministic_search, recommend

st.set_page_config(page_title="Strategy Simulator · F1 Strategy Lab", page_icon="🏁", layout="wide")
st.title("Strategy simulator")
st.caption("Predicts race time for every pit-stop strategy and recommends the optimal plan and pit window. "
           "Parameters are estimated from the gold tables; change them to explore what-ifs.")

params_df = table("ml", "strategy_params")
if params_df.empty:
    st.warning("Run the strategy task first.")
    st.stop()
season, rnd, ev = pick_event("sim", params_df)
base = RaceParams.from_json(params_df[(params_df["season"] == season) & (params_df["round"] == rnd)]["params_json"].iloc[0])

with st.sidebar:
    st.header("Scenario")
    p = copy.deepcopy(base)
    p.pit_loss_s = st.slider("Pit loss (s)", 12.0, 40.0, float(round(base.pit_loss_s, 1)), 0.5,
                             help=f"estimated from {base.sources.get('pit_loss')} data")
    p_sc_race = 1 - (1 - base.p_sc) ** base.total_laps
    sc_pct = st.slider("Chance of ≥1 safety car (%)", 0, 95, int(round(p_sc_race * 100)))
    p.p_sc = 1 - (1 - sc_pct / 100) ** (1 / base.total_laps) if sc_pct < 100 else 0.2
    vsc_scale = st.slider("VSC frequency ×", 0.0, 3.0, 1.0, 0.25)
    p.p_vsc = base.p_vsc * vsc_scale
    st.markdown("**Tyre wear multiplier**")
    for c in list(p.compounds):
        k = st.slider(c.title(), 0.5, 2.0, 1.0, 0.05, key=f"wear_{c}")
        p.compounds[c].b *= k
        p.compounds[c].c *= k
    available = st.multiselect("Allowed compounds", list(base.compounds), default=list(base.compounds))
    p.compounds = {c: m for c, m in p.compounds.items() if c in available}
    max_stops = st.select_slider("Max stops", [1, 2, 3], 3)
    n_sims = st.select_slider("Simulated races", [250, 500, 1000, 2000, 4000], 1000)
    react = st.slider("Pit early under SC if planned stop within (laps)", 0, 10, 6)

if len(p.compounds) < 2:
    st.error("Pick at least two compounds (sporting regulations require two different dry compounds).")
    st.stop()


@st.cache_data(show_spinner="Simulating races…")
def run(params_json: str, n_sims: int, max_stops: int, react: int):
    pr = RaceParams.from_json(params_json)
    res = recommend(pr, n_sims=n_sims, max_stops=max_stops, reaction_window=react, top_k=30)
    return res


res = run(p.to_json(), n_sims, max_stops, react)
best = res["best"]
bs: Strategy = best["strategy"]

c = st.columns(5)
c[0].metric("Recommended", bs.name, f"{len(bs.pit_laps)} stop(s)", delta_color="off")
c[1].metric("Pit laps", ", ".join(str(x) for x in bs.pit_laps))
c[2].metric("Pit window(s)", " · ".join(f"L{a}–{b}" for a, b in res["windows"]))
runner_up = next((r for r in res["mc"][1:] if r["strategy"].compounds != bs.compounds), None)
c[3].metric("Expected race time", fmt_time(best["mean_s"]),
            f"next plan {runner_up['strategy'].name} +{runner_up['mean_s'] - best['mean_s']:.1f}s" if runner_up else None, delta_color="off")
c[4].metric(f"Simulated races won by {bs.name}", f"{best['prob_best_sequence'] * 100:.0f}%",
            f"safety car in {best['sc_share'] * 100:.0f}% of races", delta_color="off")
st.caption(f"{ev['event_name']} {season} · {p.total_laps} laps · base lap {base.base_lap_s:.2f}s · tyre models: "
           f"{json.dumps(base.sources.get('tyres'))} · SC rate: {base.sources.get('sc')}")

# ---- stint chart for top plans --------------------------------------------------------------------
top = res["mc"][:8]
fig = go.Figure()
for i, r in enumerate(top):
    s: Strategy = r["strategy"]
    bounds = [0, *s.pit_laps, p.total_laps]
    for j, comp in enumerate(s.compounds):
        fig.add_trace(go.Bar(y=[f"#{i + 1} {s.name}  (+{r['mean_s'] - best['mean_s']:.1f}s)"], x=[bounds[j + 1] - bounds[j]],
                             base=[bounds[j]], orientation="h", marker=dict(color=COMPOUND_COLORS[comp], line=dict(color="#111", width=1)),
                             showlegend=False, hovertemplate=f"{comp}: laps {bounds[j] + 1}–{bounds[j + 1]}<extra></extra>"))
for a, b in res["windows"]:
    fig.add_vrect(x0=a - 0.5, x1=b + 0.5, fillcolor="#4a90d9", opacity=0.12, line_width=0)
fig.update_layout(barmode="stack", height=60 + 42 * len(top), xaxis_title="Lap", yaxis=dict(autorange="reversed"),
                  title="Top strategies by expected race time (shaded: recommended pit window)", margin=dict(l=0, r=0, t=40, b=0))
st.plotly_chart(fig, use_container_width=True)

left, right = st.columns(2)
with left:
    # deterministic time as a function of the stop lap for the best 1-stop and the recommended sequence
    det = res["deterministic"]
    fig = go.Figure()
    shown = 0
    for r in det:
        s = r["strategy"]
        if len(s.pit_laps) != 1 or shown >= 4:
            continue
        laps = np.arange(5, p.total_laps - 4)
        from f1lab.strategy.simulator import deterministic_time
        t = [deterministic_time(p, Strategy(s.compounds, (int(l),))) for l in laps]
        fig.add_trace(go.Scatter(x=laps, y=np.array(t) - det[0]["time_s"], name=s.name, mode="lines"))
        shown += 1
    fig.update_layout(title="One-stop plans: time vs pit lap (no safety car)", xaxis_title="Pit lap",
                      yaxis_title="s slower than best plan", height=380, margin=dict(l=0, r=0, t=40, b=0))
    st.plotly_chart(fig, use_container_width=True)
with right:
    tbl = pd.DataFrame([{"rank": i + 1, "strategy": r["strategy"].name, "plan": r["strategy"].describe(p.total_laps),
                         "expected": fmt_time(r["mean_s"]), "Δ to best (s)": round(r["mean_s"] - best["mean_s"], 2),
                         "Δ P10…P90 vs best (s)": f"{r['delta_p10_s']:+.1f} … {r['delta_p90_s']:+.1f}",
                         "sequence wins": f"{r['prob_best_sequence'] * 100:.0f}%"}
                        for i, r in enumerate(res["mc"][:15])])
    st.dataframe(tbl, hide_index=True, use_container_width=True, height=380)

with st.expander("Model inputs"):
    rows = [{"compound": k, "a (offset s)": m.a, "b (s/lap)": m.b, "c (s/lap²)": m.c, "observed max age": m.life_max, "fit level": m.source}
            for k, m in p.compounds.items()]
    st.dataframe(pd.DataFrame(rows).round(4), hide_index=True)
    st.write({"pit loss (s)": round(p.pit_loss_s, 2), "P(SC per lap)": round(p.p_sc, 4), "P(VSC per lap)": round(p.p_vsc, 4),
              "fuel start (kg)": p.fuel_start_kg, "fuel effect (s/kg)": p.fuel_effect, "SC lap factor": p.sc_lap_factor,
              "SC pit-loss factor": p.sc_pit_factor})
