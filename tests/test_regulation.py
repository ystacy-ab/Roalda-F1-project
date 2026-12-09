import numpy as np
import pandas as pd

from f1lab.analysis.regulation_2026 import did, year_over_year


def test_did_recovers_injected_effect():
    rng = np.random.default_rng(0)
    rows = []
    for c in range(15):
        base = 80 + c
        for season in range(2022, 2027):
            trend = -0.4 * (season - 2022)            # cars get ~0.5 % faster every stable year
            jump = 2.0 if season == 2026 else 0.0      # regulation effect: +2 s
            rows.append({"season": season, "round": c + 1, "circuit_id": f"c{c}", "event_name": f"E{c}",
                         "pole_lap_s": base + trend + jump + rng.normal(0, 0.05)})
    m = pd.DataFrame(rows)
    for col in ["top10_quali_median_s", "race_median_lap_s", "quali_top_speed_kph", "race_top_speed_kph", "deg_s_per_lap",
                "pit_stops_per_driver", "position_changes_per_driver", "safety_cars"]:
        m[col] = np.nan
    res = did(year_over_year(m), 2026, [2023, 2024, 2025]).set_index("metric").loc["pole_lap_s"]
    expected_pct = 100 * 2.0 / 87  # roughly +2 s on an ~87 s lap
    assert abs(res["did_estimate"] - expected_pct) < 0.4
    assert res["ci_low"] > 0 and res["significant"]
