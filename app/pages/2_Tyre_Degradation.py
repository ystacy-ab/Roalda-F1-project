"""Tyre degradation explorer: curves by compound, circuit and season."""
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from data import COMPOUND_COLORS, events, table

st.set_page_config(page_title="Tyre Degradation · F1 Strategy Lab", page_icon="🏁", layout="wide")
st.title("Tyre degradation explorer")
st.caption("Clean green-flag race laps, fuel-corrected, relative to each driver's median lap in that race. "
           "Points = observed mean per tyre age; lines = robust quadratic fit.")

fits = table("ml", "tyre_deg_fits")  # one row per fit: small
if fits.empty:
    st.warning("Run the tyre_model task first.")
    st.stop()
ev = events()
circ_names = ev.dropna(subset=["circuit_id"]).sort_values("season").groupby("circuit_id")["event_name"].last().to_dict()

mode = st.radio("View", ["One race", "Circuit across seasons", "Regulation eras"], horizontal=True)
compounds = st.multiselect("Compounds", ["SOFT", "MEDIUM", "HARD"], default=["SOFT", "MEDIUM", "HARD"])
fig = go.Figure()

if mode == "One race":
    races = fits[fits["level"] == "race"][["season", "round"]].drop_duplicates()
    sub = ev.merge(races, on=["season", "round"]).sort_values(["season", "round"])
    c1, c2 = st.columns([1, 3])
    season = c1.selectbox("Season", sorted(sub["season"].unique(), reverse=True))
    s2 = sub[sub["season"] == season]
    label = c2.selectbox("Race", list(s2["label"]), index=len(s2) - 1)
    rnd = int(s2[s2["label"] == label]["round"].iloc[0])
    points = table("ml", "tyre_deg_points", (("season", "==", season), ("round", "==", rnd)))
    curves = table("ml", "tyre_deg_curves", (("level", "==", "race"), ("season", "==", season), ("round", "==", rnd)))
    for comp in compounds:
        p = points[(points["season"] == season) & (points["round"] == rnd) & (points["compound"] == comp) & (points["n"] >= 3)]
        cv = curves[(curves["level"] == "race") & (curves["season"] == season) & (curves["round"] == rnd) & (curves["compound"] == comp)]
        col = COMPOUND_COLORS[comp]
        fig.add_trace(go.Scatter(x=p["tyre_life"], y=p["mean_delta_s"], mode="markers", marker=dict(color=col, size=5 + p["n"].clip(0, 40) / 4,
                                 opacity=0.6), name=f"{comp} observed", customdata=p["n"],
                                 hovertemplate="age %{x}: %{y:.2f}s (n=%{customdata})<extra></extra>"))
        if len(cv):
            fig.add_trace(go.Scatter(x=cv["tyre_life"], y=cv["delta_s"], mode="lines", line=dict(color=col, width=3,
                                     dash="solid"), name=f"{comp} fit"))
    shown = fits[(fits["level"] == "race") & (fits["season"] == season) & (fits["round"] == rnd)]
    stints = table("gold", "stints", (("season", "==", season), ("round", "==", rnd), ("session", "==", "R")))
elif mode == "Circuit across seasons":
    circuits = sorted(fits["circuit_id"].dropna().unique(), key=lambda c: circ_names.get(c, c))
    circuit = st.selectbox("Circuit", circuits, format_func=lambda c: f"{circ_names.get(c, c)} ({c})")
    comp = st.selectbox("Compound", compounds or ["MEDIUM"], index=0)
    race_fits = fits[(fits["level"] == "race") & (fits["compound"] == comp)]
    rounds = ev[ev["circuit_id"] == circuit][["season", "round"]]
    race_fits = race_fits.merge(rounds, on=["season", "round"])
    curves = table("ml", "tyre_deg_curves", (("level", "==", "race"), ("circuit_id", "==", circuit), ("compound", "==", comp)))
    palette = ["#4c78a8", "#f58518", "#54a24b", "#e45756", "#72b7b2", "#b279a2", "#ff9da6", "#9d755d", "#eeca3b"]
    for i, r in enumerate(race_fits.sort_values("season").itertuples()):
        cv = curves[(curves["level"] == "race") & (curves["season"] == r.season) & (curves["round"] == r.round) & (curves["compound"] == comp)]
        fig.add_trace(go.Scatter(x=cv["tyre_life"], y=cv["delta_s"] - cv["delta_s"].iloc[0], mode="lines",
                                 line=dict(color=palette[i % len(palette)], width=3), name=str(r.season)))
    fig.update_layout(title=f"{comp} degradation at {circ_names.get(circuit, circuit)}, curves anchored at age 1")
    shown = race_fits
    stints = pd.DataFrame()
else:
    curves = table("ml", "tyre_deg_curves", (("level", "==", "era"),))
    for comp in compounds:
        for era, dash in zip(sorted(curves["regulation_era"].dropna().unique()), ["dot", "dash", "solid", "longdash"]):
            cv = curves[(curves["level"] == "era") & (curves["regulation_era"] == era) & (curves["compound"] == comp) & ~curves["extrapolated"]]
            fig.add_trace(go.Scatter(x=cv["tyre_life"], y=cv["delta_s"], mode="lines", line=dict(color=COMPOUND_COLORS[comp], dash=dash, width=3),
                                     name=f"{comp} · {era}"))
    shown = fits[fits["level"] == "era"]
    stints = pd.DataFrame()

fig.update_layout(height=520, xaxis_title="Tyre age (laps)", yaxis_title="Δ lap time vs driver median (s)",
                  margin=dict(l=0, r=0, t=40, b=0))
st.plotly_chart(fig, use_container_width=True)

st.subheader("Fitted parameters")
st.caption("Δ(age) = a + b·age + c·age² · `deg_per_lap_s` = average loss per lap over the first 20 laps of a stint")
cols = [c for c in ["level", "season", "round", "circuit_id", "regulation_era", "compound", "a", "b", "c", "deg_per_lap_s",
                    "n_laps", "rmse", "r2", "life_max"] if c in shown.columns]
st.dataframe(shown[cols].sort_values(cols[:3]).round(4), hide_index=True, use_container_width=True)

if len(stints):
    st.subheader("Stints in this race")
    show = stints[["driver", "team", "stint", "compound", "start_lap", "end_lap", "n_laps", "deg_slope_s_per_lap", "median_fc_lap_s"]]
    st.dataframe(show.sort_values(["driver", "stint"]).round(3), hide_index=True, use_container_width=True)
