"""2026 regulation change as a natural experiment."""
import plotly.graph_objects as go
import streamlit as st

from data import exists, table

st.set_page_config(page_title="2026 Regulations · F1 Strategy Lab", page_icon="🏁", layout="wide")
st.title("The 2026 regulation change as a natural experiment")
st.markdown("""
2026 brought new power units (about half the power electric), active aerodynamics, smaller and lighter cars and narrower
tyres. Each circuit serves as its own control: the **2025 → 2026** change at a circuit is compared with the
year-over-year changes the same circuit showed while the rules were stable (**2022 → 2025**). The difference is a
difference-in-differences estimate; the interval is a 95 % bootstrap CI over circuits. The **2022** ground-effect change
goes through the same design for reference. Time metrics are in % change, the rest in their units.
""")

if not exists("analysis", "reg_did"):
    st.warning("Run the regulation_2026 task first.")
    st.stop()
did = table("analysis", "reg_did")
yoy = table("analysis", "reg_yoy")
year = st.radio("Treatment year", sorted(did["treatment_year"].unique(), reverse=True), horizontal=True)
d = did[did["treatment_year"] == year].sort_values("metric")

fig = go.Figure()
fig.add_trace(go.Scatter(x=d["did_estimate"], y=d["metric"] + " (" + d["unit"] + ")", mode="markers",
                         marker=dict(size=11, color=["#c8553d" if s else "#888" for s in d["significant"]]),
                         error_x=dict(type="data", symmetric=False, array=d["ci_high"] - d["did_estimate"],
                                      arrayminus=d["did_estimate"] - d["ci_low"]),
                         hovertemplate="%{y}: %{x:.2f}<extra></extra>"))
fig.add_vline(x=0, line_color="#999")
fig.update_layout(height=60 + 45 * len(d), title=f"Estimated effect of the {year} regulations (red = CI excludes 0)",
                  margin=dict(l=0, r=0, t=40, b=0), xaxis_title="DiD estimate")
st.plotly_chart(fig, use_container_width=True)
st.dataframe(d[["metric", "unit", "n_circuits", "treated_mean_change", "control_mean_change", "did_estimate", "ci_low", "ci_high",
                "significant"]].round(2), hide_index=True, use_container_width=True)

st.subheader("Event study: average year-over-year change by season")
metric = st.selectbox("Metric", sorted(yoy["metric"].unique()), index=sorted(yoy["metric"].unique()).index("pole_lap_s")
                      if "pole_lap_s" in set(yoy["metric"]) else 0)
g = yoy[yoy["metric"] == metric].groupby("season")["change"].agg(["mean", "count", "std"]).reset_index()
fig = go.Figure(go.Bar(x=g["season"].astype(str), y=g["mean"], error_y=dict(type="data", array=g["std"] / g["count"] ** 0.5),
                       marker_color=["#c8553d" if s in (2022, 2026) else "#4a6fa5" for s in g["season"]],
                       customdata=g["count"], hovertemplate="%{x}: %{y:.2f} (n=%{customdata} circuits)<extra></extra>"))
fig.update_layout(height=360, yaxis_title=f"change vs previous season ({yoy[yoy['metric'] == metric]['change_unit'].iloc[0]})",
                  margin=dict(l=0, r=0, t=20, b=0))
st.plotly_chart(fig, use_container_width=True)

if exists("analysis", "reg_speed_profile"):
    st.subheader("Where on the lap? Speed profile of the top-10 qualifying laps")
    prof = table("analysis", "reg_speed_profile")
    circuit = st.selectbox("Circuit (telemetry in both seasons)", sorted(prof["circuit_id"].unique()))
    fig = go.Figure()
    for season, g in prof[prof["circuit_id"] == circuit].groupby("season"):
        g = g.sort_values("distance_m")
        fig.add_trace(go.Scatter(x=g["distance_m"], y=g["speed"], name=str(season), mode="lines"))
    fig.update_layout(height=380, xaxis_title="Distance (m)", yaxis_title="Speed (km/h)", margin=dict(l=0, r=0, t=20, b=0))
    st.plotly_chart(fig, use_container_width=True)
    if exists("analysis", "reg_segment_delta"):
        seg = table("analysis", "reg_segment_delta")
        seg = seg[seg["circuit_id"] == circuit]
        st.dataframe(seg.groupby("segment_type")[["speed_delta_kph", "time_delta_s"]].agg(["mean", "sum"]).round(3),
                     use_container_width=True)
