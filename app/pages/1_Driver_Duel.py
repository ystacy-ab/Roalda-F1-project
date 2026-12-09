"""Driver duel: compare two laps on a common distance grid, track map coloured by the faster driver."""
import numpy as np
import pandas as pd
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from data import exists, fmt_time, pick_event, table, team_colors

st.set_page_config(page_title="Driver Duel · F1 Strategy Lab", page_icon="🏁", layout="wide")
st.title("Driver duel")
st.caption("Telemetry of both laps is aligned to the same 10 m distance grid, so the drivers are compared point by point.")

if not exists("gold", "telemetry_lap_index"):
    st.warning("No telemetry in the lakehouse yet (check `telemetry` scope in the pipeline config).")
    st.stop()
idx_all = table("gold", "telemetry_lap_index", columns=("season", "round"), distinct=True)
season, rnd, ev = pick_event("duel", idx_all)
idx = table("gold", "telemetry_lap_index", (("season", "==", season), ("round", "==", rnd)))
idx = idx[idx["coverage_ok"].fillna(False)]
sessions = [s for s in ["Q", "R", "SQ", "S", "FP3", "FP2", "FP1"] if s in set(idx["session"])]
session = st.radio("Session", sessions, horizontal=True)
idx = idx[idx["session"] == session]

best = idx[idx["lap_time_s"].notna() & ~idx["deleted"].fillna(False)].sort_values("lap_time_s")
drivers = list(dict.fromkeys(best["driver"]))  # ordered by fastest lap
colors = team_colors(season, rnd)


def lap_picker(col, label, default_idx):
    drv = col.selectbox(f"Driver {label}", drivers, index=min(default_idx, len(drivers) - 1), key=f"drv{label}")
    laps = idx[idx["driver"] == drv].sort_values("lap_number")
    fastest = best[best["driver"] == drv]
    options = list(laps["lap_number"])
    default = int(fastest["lap_number"].iloc[0]) if len(fastest) else options[0]
    fmt = {int(r.lap_number): f"Lap {int(r.lap_number)} · {fmt_time(r.lap_time_s)} · {r.compound or '?'}"
                              f"{' ★' if int(r.lap_number) == default else ''}" for r in laps.itertuples()}
    lap = col.selectbox(f"Lap {label}", options, index=options.index(default), format_func=lambda x: fmt[int(x)], key=f"lap{label}")
    return drv, int(lap)


c1, c2 = st.columns(2)
drv_a, lap_a = lap_picker(c1, "A", 0)
drv_b, lap_b = lap_picker(c2, "B", 1)

# only the two selected laps and the columns the charts use: a full event is millions of rows on the complete data
with st.spinner("Loading telemetry…"):
    tel = table("silver", "telemetry", (("season", "==", season), ("round", "==", rnd), ("session", "==", session),
                                        ("driver", "in", tuple(sorted({drv_a, drv_b}))), ("lap_number", "in", tuple(sorted({lap_a, lap_b})))),
                ("driver", "lap_number", "grid_idx", "distance_m", "time_s", "speed", "throttle", "brake"))
a = tel[(tel["driver"] == drv_a) & (tel["lap_number"] == lap_a)].sort_values("grid_idx").set_index("grid_idx")
b = tel[(tel["driver"] == drv_b) & (tel["lap_number"] == lap_b)].sort_values("grid_idx").set_index("grid_idx")
common = a.index.intersection(b.index)
a, b = a.loc[common], b.loc[common]
if len(common) < 50:
    st.error("Not enough overlapping telemetry for these laps.")
    st.stop()

col_a = colors.get(drv_a, "#1f77b4")
col_b = colors.get(drv_b, "#ff7f0e")
if col_a.lower() == col_b.lower():  # teammates share a colour
    col_b = "#ffffff" if col_a.lower() != "#ffffff" else "#888888"
name_a, name_b = f"{drv_a} L{lap_a}", f"{drv_b} L{lap_b}"

layout = table("gold", "track_layout", (("season", "==", season), ("round", "==", rnd)), ("grid_idx", "segment", "x", "y")).sort_values("grid_idx")
seg_of = layout.set_index("grid_idx")["segment"].reindex(common).ffill().bfill().astype(int)


def segment_times(lap: pd.DataFrame) -> pd.Series:
    t = lap["time_s"]
    starts = t.groupby(seg_of).first()
    ends = starts.shift(-1)
    ends.iloc[-1] = t.iloc[-1]
    return ends - starts


sa, sb = segment_times(a), segment_times(b)
faster = np.where(sa <= sb, drv_a, drv_b)
lt_a = idx[(idx["driver"] == drv_a) & (idx["lap_number"] == lap_a)]["lap_time_s"].iloc[0]
lt_b = idx[(idx["driver"] == drv_b) & (idx["lap_number"] == lap_b)]["lap_time_s"].iloc[0]

m = st.columns(4)
m[0].metric(name_a, fmt_time(lt_a))
m[1].metric(name_b, fmt_time(lt_b), f"{lt_b - lt_a:+.3f} s", delta_color="inverse")
m[2].metric(f"Mini-sectors won by {drv_a}", int((faster == drv_a).sum()), f"of {len(faster)}", delta_color="off")
m[3].metric("Top speed", f"{a['speed'].max():.0f} / {b['speed'].max():.0f} km/h")

# ---- track map --------------------------------------------------------------------------------------
corners = table("gold", "track_corners", (("season", "==", season), ("round", "==", rnd))) if exists("gold", "track_corners") else pd.DataFrame()
rot = np.deg2rad(float(corners["rotation"].iloc[0])) if len(corners) else 0.0


def rotate(x, y):
    return x * np.cos(rot) - y * np.sin(rot), x * np.sin(rot) + y * np.cos(rot)


left, right = st.columns([1, 1.4])
with left:
    fig = go.Figure()
    lay = layout.set_index("grid_idx").reindex(common)
    shown = set()
    for seg in sorted(seg_of.unique()):
        pts = lay[seg_of == seg]
        nxt = lay[seg_of == seg + 1].head(1)
        pts = pd.concat([pts, nxt])
        x, y = rotate(pts["x"].to_numpy(), pts["y"].to_numpy())
        who = faster[list(sa.index).index(seg)]
        col = col_a if who == drv_a else col_b
        fig.add_trace(go.Scatter(x=x, y=y, mode="lines", line=dict(color=col, width=7), name=who,
                                 legendgroup=who, showlegend=who not in shown,
                                 hovertemplate=f"segment {seg + 1}<br>{drv_a} {sa[seg]:.3f}s · {drv_b} {sb[seg]:.3f}s<extra></extra>"))
        shown.add(who)
    if len(corners):
        cx, cy = rotate(corners["x"].to_numpy(), corners["y"].to_numpy())
        fig.add_trace(go.Scatter(x=cx, y=cy, mode="text", text=corners["corner_number"].astype(str), textfont=dict(size=10),
                                 showlegend=False, hoverinfo="skip"))
    fig.update_layout(height=520, margin=dict(l=0, r=0, t=30, b=0), title="Faster driver per mini-sector",
                      xaxis=dict(visible=False, scaleanchor="y"), yaxis=dict(visible=False), legend=dict(orientation="h"))
    st.plotly_chart(fig, use_container_width=True)

with right:
    d = a["distance_m"]
    delta = b["time_s"] - a["time_s"]
    fig = make_subplots(rows=4, cols=1, shared_xaxes=True, row_heights=[0.4, 0.2, 0.15, 0.25], vertical_spacing=0.03)
    for lap, name, col in ((a, name_a, col_a), (b, name_b, col_b)):
        fig.add_trace(go.Scatter(x=d, y=lap["speed"], name=name, line=dict(color=col)), row=1, col=1)
        fig.add_trace(go.Scatter(x=d, y=lap["throttle"], name=name, line=dict(color=col), showlegend=False), row=2, col=1)
        fig.add_trace(go.Scatter(x=d, y=lap["brake"], name=name, line=dict(color=col), showlegend=False), row=3, col=1)
    fig.add_trace(go.Scatter(x=d, y=delta, name=f"gap {drv_b} − {drv_a}", line=dict(color="#aaa"), fill="tozeroy"), row=4, col=1)
    for r, t in enumerate(["Speed (km/h)", "Throttle %", "Brake", f"Δ time (s)"], start=1):
        fig.update_yaxes(title_text=t, row=r, col=1)
    fig.update_xaxes(title_text="Distance (m)", row=4, col=1)
    fig.update_layout(height=620, margin=dict(l=0, r=0, t=30, b=0), legend=dict(orientation="h"),
                      title=f"Positive gap = {drv_b} behind {drv_a}")
    st.plotly_chart(fig, use_container_width=True)

with st.expander("Mini-sector table"):
    st.dataframe(pd.DataFrame({"segment": sa.index + 1, drv_a: sa.round(3).values, drv_b: sb.round(3).values,
                               "gap_s": (sb - sa).round(3).values, "faster": faster}), hide_index=True, use_container_width=True)
