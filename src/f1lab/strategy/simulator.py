"""Race strategy simulator (pure numpy, shared by the batch job and the web app).

Lap time model for a car on compound c with tyre age `life` on lap `l`:

    t(l) = base + deg_c(life) + fuel_effect * fuel_kg(l)

with deg_c from the tyre degradation fits. A strategy is a compound sequence plus the laps on
which the car pits (end of lap). Pitting costs ``pit_loss_s`` (reduced under SC / VSC).

1. Deterministic search: every compound sequence (>= 2 different dry compounds, up to
   ``max_stops`` stops) and every feasible set of pit laps is evaluated with prefix sums.
2. Monte Carlo: the best candidates are re-evaluated on N simulated races with random safety-car
   and VSC periods (common random numbers across strategies). Cars react to a neutralisation by
   pitting early when a planned stop is within ``sc_reaction_window`` laps.
3. Recommendation = lowest expected race time; the pit window is the set of laps for each stop
   that keeps the deterministic time within ``pit_window_tolerance_s`` of the optimum.
"""
from __future__ import annotations

import itertools
import json
from dataclasses import asdict, dataclass, field

import numpy as np

DRY = ("SOFT", "MEDIUM", "HARD")
NONE, SC, VSC = 0, 1, 2


def deg_curve(a: float, b: float, c: float, life_max: int, lives) -> np.ndarray:
    lives = np.asarray(lives, float)
    lm = max(float(life_max), 1.0)
    inside = a + b * np.minimum(lives, lm) + c * np.minimum(lives, lm) ** 2
    slope = max(b + 2 * c * lm, 0.0)
    # beyond observed data: keep degrading linearly, plus a mild "cliff" penalty
    over = np.maximum(lives - lm, 0.0)
    return inside + slope * over + 0.01 * over ** 2


@dataclass
class CompoundModel:
    a: float
    b: float
    c: float
    life_max: int
    source: str = ""

    def deg(self, lives) -> np.ndarray:
        return deg_curve(self.a, self.b, self.c, self.life_max, lives)


@dataclass
class RaceParams:
    season: int
    round: int
    event_name: str
    total_laps: int
    base_lap_s: float
    compounds: dict[str, CompoundModel]
    pit_loss_s: float
    p_sc: float = 0.012
    p_vsc: float = 0.008
    fuel_start_kg: float = 110.0
    fuel_effect: float = 0.03
    sc_lap_factor: float = 1.40
    vsc_lap_factor: float = 1.30
    sc_pit_factor: float = 0.45
    vsc_pit_factor: float = 0.65
    sc_duration: tuple[int, int] = (3, 6)
    vsc_duration: tuple[int, int] = (1, 3)
    lap_noise_s: float = 0.35
    actual_neutral: list[int] = field(default_factory=list)   # per lap: 0 green, 1 SC, 2 VSC
    sources: dict = field(default_factory=dict)

    def to_json(self) -> str:
        d = asdict(self)
        return json.dumps(d)

    @staticmethod
    def from_json(s: str) -> "RaceParams":
        d = json.loads(s)
        d["compounds"] = {k: CompoundModel(**v) for k, v in d["compounds"].items()}
        d["sc_duration"] = tuple(d["sc_duration"])
        d["vsc_duration"] = tuple(d["vsc_duration"])
        return RaceParams(**d)

    def fuel_s(self) -> np.ndarray:
        laps = np.arange(1, self.total_laps + 1)
        fuel = self.fuel_start_kg * np.clip(1 - (laps - 0.5) / self.total_laps, 0, None)
        return self.fuel_effect * fuel

    def deg_table(self, order: list[str]) -> np.ndarray:
        """(n_compounds, total_laps + 1) deg by tyre life (index 0 unused)."""
        lives = np.arange(0, self.total_laps + 1)
        return np.vstack([self.compounds[c].deg(lives) for c in order])


@dataclass
class Strategy:
    compounds: tuple[str, ...]
    pit_laps: tuple[int, ...]

    @property
    def name(self) -> str:
        return "-".join(c[0] for c in self.compounds)

    def describe(self, total_laps: int) -> str:
        bounds = [0, *self.pit_laps, total_laps]
        return "  ".join(f"{c[0]} {bounds[i] + 1}-{bounds[i + 1]}" for i, c in enumerate(self.compounds))

    def to_dict(self) -> dict:
        return {"compounds": list(self.compounds), "pit_laps": [int(p) for p in self.pit_laps], "name": self.name}


# --------------------------------------------------------------------------------------
# deterministic enumeration
# --------------------------------------------------------------------------------------
def _sequences(available: list[str], max_stops: int, wet: bool = False):
    for n in range(1, max_stops + 1):
        for seq in itertools.product(available, repeat=n + 1):
            if wet or len(set(seq)) >= 2:  # sporting regulations: two different dry compounds
                yield seq


def _pit_combos(total_laps: int, n_stops: int, min_stint: int, step: int) -> np.ndarray:
    cand = list(range(min_stint, total_laps - min_stint + 1, step))
    combos = np.array([c for c in itertools.combinations(cand, n_stops)
                       if all(b - a >= min_stint for a, b in zip(c, c[1:]))], dtype=np.int32)
    return combos.reshape(-1, n_stops)


def deterministic_search(p: RaceParams, max_stops: int = 3, min_stint: int = 5, step: int = 1,
                         tolerance_s: float = 3.0) -> list[dict]:
    """Best pit laps for every compound sequence. Returns one dict per sequence, sorted by time."""
    order = [c for c in DRY if c in p.compounds]
    table = p.deg_table(order)
    prefix = np.cumsum(table, axis=1)            # prefix[c, L] = sum_{life<=L} deg (life 0 term is 0-ish)
    prefix = prefix - table[:, :1]                # remove life-0 term
    const = p.total_laps * p.base_lap_s + p.fuel_s().sum()
    out = []
    combos_cache: dict[int, np.ndarray] = {}
    for seq in _sequences(order, max_stops):
        n = len(seq) - 1
        st = step if n < 3 else max(step, 2)
        if n not in combos_cache:
            combos_cache[n] = _pit_combos(p.total_laps, n, min_stint, st)
        combos = combos_cache[n]
        if len(combos) == 0:
            continue
        bounds = np.hstack([np.zeros((len(combos), 1), np.int32), combos, np.full((len(combos), 1), p.total_laps, np.int32)])
        lengths = np.diff(bounds, axis=1)
        if (lengths < min_stint).any(axis=1).all():
            continue
        t = np.full(len(combos), const + n * p.pit_loss_s)
        for i, c in enumerate(seq):
            t += prefix[order.index(c), lengths[:, i]]
        best = int(np.argmin(t))
        within = t <= t[best] + tolerance_s
        windows = [(int(combos[within, j].min()), int(combos[within, j].max())) for j in range(n)]
        out.append({"strategy": Strategy(tuple(seq), tuple(int(x) for x in combos[best])), "time_s": float(t[best]),
                    "windows": windows, "n_stops": n})
    out.sort(key=lambda r: r["time_s"])
    return out


def deterministic_time(p: RaceParams, s: Strategy) -> float:
    order = [c for c in DRY if c in p.compounds]
    for c in s.compounds:
        if c not in order:
            order.append(c)
    table = np.vstack([p.compounds[c].deg(np.arange(0, p.total_laps + 1)) if c in p.compounds
                       else np.full(p.total_laps + 1, np.nan) for c in order])
    bounds = [0, *s.pit_laps, p.total_laps]
    t = p.total_laps * p.base_lap_s + p.fuel_s().sum() + len(s.pit_laps) * p.pit_loss_s
    for i, c in enumerate(s.compounds):
        t += table[order.index(c), 1:bounds[i + 1] - bounds[i] + 1].sum()
    return float(t)


# --------------------------------------------------------------------------------------
# Monte Carlo
# --------------------------------------------------------------------------------------
def simulate_neutralisations(p: RaceParams, n_sims: int, rng: np.random.Generator) -> np.ndarray:
    """(n_sims, total_laps) array of NONE / SC / VSC."""
    out = np.zeros((n_sims, p.total_laps), np.int8)
    remaining = np.zeros(n_sims, np.int32)
    kind = np.zeros(n_sims, np.int8)
    for lap in range(p.total_laps):
        active = remaining > 0
        out[active, lap] = kind[active]
        remaining[active] -= 1
        u = rng.random(n_sims)
        start_sc = ~active & (u < p.p_sc) & (lap < p.total_laps - 1)
        start_vsc = ~active & ~start_sc & (u < p.p_sc + p.p_vsc) & (lap < p.total_laps - 1)
        kind[start_sc], kind[start_vsc] = SC, VSC
        remaining[start_sc] = rng.integers(p.sc_duration[0], p.sc_duration[1] + 1, start_sc.sum())
        remaining[start_vsc] = rng.integers(p.vsc_duration[0], p.vsc_duration[1] + 1, start_vsc.sum())
        out[start_sc | start_vsc, lap] = kind[start_sc | start_vsc]
        remaining[start_sc | start_vsc] -= 1
    return out


def race_times(p: RaceParams, s: Strategy, neutral: np.ndarray, react: bool = True, reaction_window: int = 6,
               min_stint: int = 5, noise: np.ndarray | None = None) -> tuple[np.ndarray, np.ndarray]:
    """Race time for each simulated race (rows of `neutral`). Returns (times, actual stop laps)."""
    m, n_laps = neutral.shape
    planned = np.array(s.pit_laps, np.int32)
    stops = np.tile(planned, (m, 1)) if len(planned) else np.zeros((m, 0), np.int32)
    if react and len(planned):
        lower = np.full(m, min_stint, np.int32)
        offsets = sorted(range(-reaction_window, 2), key=lambda o: (abs(o), o))
        for i, pl in enumerate(planned):
            moved = np.zeros(m, bool)
            upper = n_laps - min_stint
            for o in offsets:
                lap = pl + o
                if lap < 1 or lap > upper:
                    continue
                ok = ~moved & (neutral[:, lap - 1] > 0) & (lap >= lower)
                stops[ok, i] = lap
                moved |= ok
            # keep later stops feasible
            lower = stops[:, i] + min_stint
            if i + 1 < len(planned):
                stops[:, i + 1] = np.maximum(stops[:, i + 1], lower)

    laps = np.arange(1, n_laps + 1)
    order = list(dict.fromkeys(s.compounds))
    table = np.vstack([p.compounds[c].deg(np.arange(0, n_laps + 1)) for c in order])
    seq_idx = np.array([order.index(c) for c in s.compounds])
    stint = (stops[:, :, None] < laps[None, None, :]).sum(axis=1) if stops.shape[1] else np.zeros((m, n_laps), int)
    last_stop = np.take_along_axis(np.hstack([np.zeros((m, 1), np.int32), stops]), stint, axis=1)
    life = np.clip(laps[None, :] - last_stop, 1, n_laps)
    deg = table[seq_idx[stint], life]
    normal = p.base_lap_s + deg + p.fuel_s()[None, :]
    lap_t = np.where(neutral == SC, np.maximum(normal, p.base_lap_s * p.sc_lap_factor),
                     np.where(neutral == VSC, np.maximum(normal, p.base_lap_s * p.vsc_lap_factor), normal))
    total = lap_t.sum(axis=1)
    if stops.shape[1]:
        at_stop = np.take_along_axis(neutral, np.clip(stops - 1, 0, n_laps - 1), axis=1)
        factor = np.where(at_stop == SC, p.sc_pit_factor, np.where(at_stop == VSC, p.vsc_pit_factor, 1.0))
        total += (p.pit_loss_s * factor).sum(axis=1)
    if noise is not None:
        total += noise
    return total, stops


def monte_carlo(p: RaceParams, candidates: list[Strategy], n_sims: int = 2000, seed: int = 42,
                reaction_window: int = 6, min_stint: int = 5) -> list[dict]:
    rng = np.random.default_rng(seed)
    neutral = simulate_neutralisations(p, n_sims, rng)
    noise = rng.normal(0, p.lap_noise_s * np.sqrt(p.total_laps), n_sims)
    times = np.vstack([race_times(p, s, neutral, True, reaction_window, min_stint, noise)[0] for s in candidates])
    best_idx = times.argmin(axis=0)
    ref = int(times.mean(axis=1).argmin())
    # safety-car laps slow every plan equally; the decision-relevant spread is relative to the best plan
    delta = times - times[ref]
    seq = [s.compounds for s in candidates]
    winner_seq = [seq[i] for i in best_idx]
    res = []
    for k, s in enumerate(candidates):
        t = times[k]
        res.append({"strategy": s, "mean_s": float(t.mean()), "std_s": float(t.std()), "p10_s": float(np.percentile(t, 10)),
                    "p50_s": float(np.median(t)), "p90_s": float(np.percentile(t, 90)),
                    "delta_p10_s": float(np.percentile(delta[k], 10)), "delta_p90_s": float(np.percentile(delta[k], 90)),
                    "prob_best": float((best_idx == k).mean()),
                    # share of simulated races won by this compound sequence (any pit laps)
                    "prob_best_sequence": float(np.mean([w == s.compounds for w in winner_seq])),
                    "sc_share": float((neutral == SC).any(axis=1).mean())})
    res.sort(key=lambda r: r["mean_s"])
    return res


def candidates_from_search(det: list[dict], top_k: int = 40, total_laps: int = 60, min_stint: int = 5) -> list[Strategy]:
    """Best plan of the best sequences, plus earlier/later variants of the top plans (robustness to SC)."""
    cands: list[Strategy] = []
    for r in det[:top_k]:
        cands.append(r["strategy"])
    for r in det[:3]:
        s = r["strategy"]
        for shift in (-4, -2, 2, 4):
            laps = tuple(int(x + shift) for x in s.pit_laps)
            bounds = [0, *laps, total_laps]
            if all(b - a >= min_stint for a, b in zip(bounds, bounds[1:])):
                cands.append(Strategy(s.compounds, laps))
    seen, out = set(), []
    for c in cands:
        key = (c.compounds, c.pit_laps)
        if key not in seen:
            seen.add(key)
            out.append(c)
    return out


def recommend(p: RaceParams, n_sims: int = 2000, max_stops: int = 3, min_stint: int = 5, step: int = 1,
              top_k: int = 40, tolerance_s: float = 3.0, reaction_window: int = 6, seed: int = 42) -> dict:
    det = deterministic_search(p, max_stops, min_stint, step, tolerance_s)
    if not det:
        raise ValueError("no feasible strategy")
    cands = candidates_from_search(det, top_k, p.total_laps, min_stint)
    mc = monte_carlo(p, cands, n_sims, seed, reaction_window, min_stint)
    best = mc[0]
    det_by_seq = {r["strategy"].compounds: r for r in det}
    windows = det_by_seq[best["strategy"].compounds]["windows"]
    return {"best": best, "windows": windows, "mc": mc, "deterministic": det}


def evaluate_actual(p: RaceParams, actual: Strategy, rec: Strategy, n_sims: int = 2000, seed: int = 42,
                    reaction_window: int = 6, min_stint: int = 5) -> dict:
    """Compare an executed strategy with the recommendation (expected and with the real SC timeline)."""
    rng = np.random.default_rng(seed)
    neutral = simulate_neutralisations(p, n_sims, rng)
    t_act = race_times(p, actual, neutral, True, reaction_window, min_stint)[0]
    t_rec = race_times(p, rec, neutral, True, reaction_window, min_stint)[0]
    out = {"actual_expected_s": float(t_act.mean()), "recommended_expected_s": float(t_rec.mean()),
           "expected_delta_s": float(t_act.mean() - t_rec.mean()),
           "prob_actual_faster": float((t_act < t_rec).mean())}
    if p.actual_neutral and len(p.actual_neutral) == p.total_laps:
        real = np.array([p.actual_neutral], np.int8)
        a = race_times(p, actual, real, False, reaction_window, min_stint)[0][0]   # executed as it happened
        r = race_times(p, rec, real, True, reaction_window, min_stint)[0][0]       # recommendation reacts to SC
        out.update({"actual_hindsight_s": float(a), "recommended_hindsight_s": float(r), "hindsight_delta_s": float(a - r)})
    return out
