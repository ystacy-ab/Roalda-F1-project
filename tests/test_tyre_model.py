import numpy as np

from f1lab.models.tyre_deg import deg_curve, robust_quadratic


def test_robust_fit_recovers_parameters_despite_outliers():
    rng = np.random.default_rng(0)
    x = rng.integers(1, 35, 400).astype(float)
    y = 0.3 + 0.05 * x + 0.002 * x ** 2 + rng.normal(0, 0.15, len(x))
    y[:20] += 6.0  # traffic / mistakes
    f = robust_quadratic(x, y)
    assert abs(f["b"] - 0.05) < 0.02 and abs(f["c"] - 0.002) < 0.0008 and abs(f["a"] - 0.3) < 0.15
    assert f["n_laps"] < 400


def test_extrapolation_never_gets_faster():
    vals = deg_curve(0.0, 0.2, -0.01, 15, np.arange(1, 60))   # concave fit
    assert np.all(np.diff(vals[14:]) >= -1e-9)


def test_joint_fit_separates_track_evolution_from_tyre_age():
    import pandas as pd

    from f1lab.models.tyre_deg import joint_race_fit, plausible

    rng = np.random.default_rng(1)
    rows = []
    for drv in range(20):
        pit = rng.integers(18, 35)
        for lap in range(2, 58):
            comp, age = ("MEDIUM", lap) if lap <= pit else ("HARD", lap - pit)
            true = {"MEDIUM": -0.3 + 0.06 * age, "HARD": 0.1 + 0.03 * age}[comp]
            rows.append({"compound": comp, "tyre_life": age, "lap_number": lap,
                         "delta_to_driver_ref_s": true - 0.02 * lap + rng.normal(0, 0.1)})   # track gets faster
    fits, gamma = joint_race_fit(pd.DataFrame(rows))
    assert abs(gamma + 0.02) < 0.006
    assert abs(fits["MEDIUM"]["b"] - 0.06) < 0.02 and abs(fits["HARD"]["b"] - 0.03) < 0.02
    f = fits["HARD"]
    assert plausible(f["a"], f["b"], f["c"], f["life_min"], f["life_max"], 100, "race")
    assert not plausible(0.9, -0.35, 0.02, 1, 16, 100, "race")   # tyres "getting faster": rejected
    assert not plausible(0.0, 0.05, 0.0, 1, 30, 20, "race")      # too few laps
