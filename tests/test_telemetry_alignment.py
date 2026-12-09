import numpy as np
import pandas as pd

from f1lab.silver.telemetry import align_lap, clean_gps


def _lap(n=400, length=5000.0, ref=5000.0, speed=200.0):
    t = np.linspace(0, length / (speed / 3.6), n)
    d = np.linspace(0, length, n)
    ang = d / length * 2 * np.pi
    return pd.DataFrame({"season": 2025, "round": 1, "session": "Q", "driver": "AAA", "lap_number": 3,
                         "time_s": t, "distance_m": d, "speed": speed, "throttle": 100.0, "brake": 0.0, "gear": 7.0,
                         "rpm": 11000.0, "drs": 0.0, "x": 8000 * np.cos(ang), "y": 8000 * np.sin(ang), "ref_len": ref})


def test_grid_is_regular_and_time_monotonic():
    out = align_lap(_lap(), step_m=10.0)
    assert np.allclose(np.diff(out["distance_m"]), 10.0)
    assert out["time_s"].is_monotonic_increasing
    assert out["coverage_ok"].all()
    assert out["grid_idx"].iloc[0] == 0 and len(out) == 500


def test_laps_on_different_lines_share_the_reference_grid():
    out = align_lap(_lap(length=5080.0, ref=5000.0), step_m=10.0)
    assert len(out) == 500 and out["distance_m"].max() == 4990.0


def test_gps_outlier_is_removed_and_interpolated():
    lap = _lap()
    lap.loc[200, ["x", "y"]] = [90000.0, -90000.0]     # 13 km jump
    lap.loc[100, ["x", "y"]] = [0.0, 0.0]              # missing fix
    cleaned, n_bad = clean_gps(lap)
    assert n_bad == 2 and cleaned.loc[[100, 200], "x"].isna().all()
    out = align_lap(lap, 10.0)
    assert out["x"].notna().all() and np.abs(out["x"]).max() < 8100


def test_throttle_sentinel_and_brake_normalised():
    lap = _lap()
    lap.loc[:50, "throttle"] = 104.0     # FastF1 uses 104 for 'no data'
    lap.loc[:50, "brake"] = 1.0
    out = align_lap(lap, 10.0)
    assert out["throttle"].max() <= 100 and set(out["brake"].unique()) <= {0.0, 1.0}
