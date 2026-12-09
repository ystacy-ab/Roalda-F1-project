import numpy as np
import pytest

from f1lab.strategy.simulator import (SC, CompoundModel, RaceParams, Strategy, deterministic_search, deterministic_time,
                                      evaluate_actual, race_times, recommend, simulate_neutralisations)


def params(deg_scale=1.0, pit_loss=22.0, laps=56, p_sc=0.0, p_vsc=0.0):
    comps = {"SOFT": CompoundModel(-0.6, 0.08 * deg_scale, 0.002 * deg_scale, 30),
             "MEDIUM": CompoundModel(-0.2, 0.05 * deg_scale, 0.001 * deg_scale, 40),
             "HARD": CompoundModel(0.2, 0.03 * deg_scale, 0.0005 * deg_scale, 50)}
    return RaceParams(2025, 1, "Test GP", laps, 90.0, comps, pit_loss, p_sc=p_sc, p_vsc=p_vsc, lap_noise_s=0.0)


def test_two_compound_rule_and_sorted():
    det = deterministic_search(params(), max_stops=2)
    assert all(len(set(r["strategy"].compounds)) >= 2 for r in det)
    assert [r["time_s"] for r in det] == sorted(r["time_s"] for r in det)


def test_deterministic_search_matches_direct_evaluation():
    p = params()
    best = deterministic_search(p, max_stops=2)[0]
    assert deterministic_time(p, best["strategy"]) == pytest.approx(best["time_s"], abs=1e-6)


def test_more_degradation_means_more_stops_and_cheap_pits_too():
    low = deterministic_search(params(deg_scale=0.5), max_stops=3)[0]["n_stops"]
    high = deterministic_search(params(deg_scale=4.0), max_stops=3)[0]["n_stops"]
    cheap = deterministic_search(params(deg_scale=1.0, pit_loss=8.0), max_stops=3)[0]["n_stops"]
    assert high > low and cheap >= low


def test_pit_window_contains_optimum():
    det = deterministic_search(params(), max_stops=1)
    r = det[0]
    (lo, hi), = r["windows"]
    assert lo <= r["strategy"].pit_laps[0] <= hi


def test_no_safety_car_means_monte_carlo_equals_deterministic():
    p = params()
    s = Strategy(("MEDIUM", "HARD"), (20,))
    neutral = simulate_neutralisations(p, 50, np.random.default_rng(1))
    assert (neutral == 0).all()
    t, _ = race_times(p, s, neutral)
    assert np.allclose(t, deterministic_time(p, s))


def test_cars_pit_early_under_safety_car_and_it_is_cheaper():
    p = params()
    s = Strategy(("MEDIUM", "HARD"), (25,))
    neutral = np.zeros((1, p.total_laps), np.int8)
    neutral[0, 21:25] = SC   # laps 22-25 under SC
    t_react, stops = race_times(p, s, neutral, react=True)
    t_plan, _ = race_times(p, s, neutral, react=False)
    assert stops[0, 0] == 25 or 22 <= stops[0, 0] <= 25
    neutral2 = np.zeros((1, p.total_laps), np.int8)
    neutral2[0, 19:22] = SC  # laps 20-22: stop moves from 25 to 22
    t2, stops2 = race_times(p, s, neutral2, react=True)
    assert stops2[0, 0] == 22
    t2_plan, _ = race_times(p, s, neutral2, react=False)
    assert t2 < t2_plan


def test_recommend_and_review_are_reproducible():
    p = params(p_sc=0.02, p_vsc=0.01)
    r1, r2 = recommend(p, n_sims=300, max_stops=2, seed=3), recommend(p, n_sims=300, max_stops=2, seed=3)
    assert r1["best"]["mean_s"] == r2["best"]["mean_s"]
    p.actual_neutral = [0] * p.total_laps
    ev = evaluate_actual(p, Strategy(("SOFT", "HARD"), (10,)), r1["best"]["strategy"], n_sims=300)
    assert ev["expected_delta_s"] > -1.0 and "hindsight_delta_s" in ev


def test_params_json_roundtrip():
    p = params()
    q = RaceParams.from_json(p.to_json())
    assert q.compounds["SOFT"].b == p.compounds["SOFT"].b and q.total_laps == p.total_laps
