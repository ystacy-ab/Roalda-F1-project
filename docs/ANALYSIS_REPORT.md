# F1 Strategy Lab: Analysis Report

All numbers come from [`reports/REPORT.md`](../reports/REPORT.md), which the pipeline's `report` task regenerates on
every run together with the figures in [`reports/figures/`](../reports/figures/). This document explains what the
numbers mean.

## 1. Data

| | |
|---|---|
| Seasons | 2018–2026, 196 race weekends |
| Sessions | race, qualifying, sprint, sprint qualifying: 446 |
| Laps | 295,223 (bronze, silver and gold row counts are equal) |
| Telemetry | 4,618,750 samples (qualifying and race of selected 2025–2026 weekends); 3,124,809 points after cleaning and alignment to a 10 m grid |
| Pit stops | 8,549 detected from timing; 6,878 official pit-stop records from Jolpica |
| Official results | 3,964 (Jolpica) |
| Stints | 18,999 (OpenF1, 2023+) |

Sessions per season: 2018 – 42, 2019 – 42, 2020 – 34, 2021 – 47, 2022 – 47, 2023 – 56, 2024 – 60, 2025 – 60,
2026 – 58. The lower 2020 count reflects the shortened COVID season (17 events); later seasons add sprint sessions.

## 2. Data quality

### Lap cleaning

Invalid laps are flagged with a reason rather than deleted, so every exclusion is visible and can be undone. Only
`clean` laps feed the models. A lap can have more than one reason.

| reason | race laps |
|---|---|
| clean | 179,817 (83.1 %) |
| inaccurate (flagged by the timing source) | 31,172 |
| outlier (slower than 107 % of the driver's median clean lap) | 26,987 |
| safety car | 12,014 |
| in-lap / out-lap | 7,159 / 7,041 |
| virtual safety car | 4,674 |
| first lap | 3,949 |
| deleted (track limits) | 2,179 |
| no time | 526 |
| red flag | 509 |

Lap times are also corrected for fuel: the car starts with 105 kg (2018), 110 kg (2019–2025) or about 70 kg (2026)
and burns it linearly, at an assumed 0.03 s per kg. 2018's named compounds (hypersoft … superhard) are mapped to
SOFT / MEDIUM / HARD by relative softness within each event, as used from 2019 on.

### Quality checks

All 15 checks pass in the latest run. The most informative ones reconcile independent sources:

| check | value | threshold |
|---|---|---|
| Laps completed agree with Jolpica results (within one lap) | 97.9 % | ≥ 95 % |
| Pit-stop count agrees with Jolpica | 89.0 % | ≥ 85 % |
| Stint compound agrees with OpenF1 | 99.3 % | ≥ 90 % |
| Race laps with a known compound | 99.4 % | ≥ 95 % |
| Telemetry laps with distance coverage within ±3 % | 92.9 % | ≥ 85 % |
| Duplicate lap keys / out-of-range lap times / out-of-range speeds | 0 / 0 / 0 | 0 |

The pit-stop agreement is the lowest: timing data occasionally misses or double-counts a stop around red flags and
drive-throughs, which Jolpica records differently.

## 3. Exploratory analysis: compounds and eras

| era | compound | median pace vs HARD-era reference (s) | average tyre age (laps) |
|---|---|---|---|
| 2018 | SOFT / MEDIUM / HARD | −0.008 / +0.020 / 0.000 | 14.9 / 17.8 / 21.0 |
| 2019–2021 | SOFT / MEDIUM / HARD | −0.013 / 0.000 / 0.000 | 14.1 / 15.7 / 18.5 |
| 2022–2025 | SOFT / MEDIUM / HARD | −0.054 / −0.019 / +0.028 | 12.1 / 13.7 / 17.6 |
| 2026 | SOFT / MEDIUM / HARD | −0.019 / +0.077 / −0.019 | 14.2 / 13.8 / 16.3 |

(Median lap time relative to the driver's median clean lap in the race.) In the ground-effect era (2022–2025) the
pace gap between compounds is largest and soft stints are shortest, which already suggests faster soft-tyre wear.
How often top-10 finishers stopped once fell from 83 % in 2018 to 37–40 % in 2022–2023 and recovered to 57 % in
2025; 2026 sits at 50 %.

## 4. Tyre degradation

![Tyre degradation by era](../reports/figures/tyre_degradation_by_era.png)

**Method.** For clean green-flag race laps, the fuel-corrected lap time relative to the driver's median lap is
modelled as `a + b·age + c·age²` per compound. Per race, all compounds are fitted jointly with a shared linear
term for track evolution (the track gets faster as rubber goes down), using a robust, trimmed least-squares fit.
Implausible curves (for example, tyres getting faster with age) are rejected. Fits exist per race, per circuit and
era, and per era: 806 in total. The simulator falls back through these levels in that order.

Average degradation per lap of tyre age (s/lap):

| era | SOFT | MEDIUM | HARD |
|---|---|---|---|
| 2018 | 0.027 | 0.019 | 0.025 |
| 2019–2021 | 0.024 | 0.029 | 0.033 |
| 2022–2025 | **0.064** | 0.047 | 0.044 |
| 2026 | 0.025 | 0.040 | 0.053 |

**Findings.** In 2022–2025 the soft tyre degrades more than twice as fast as in 2018, and all compounds degrade
faster than in earlier eras. In 2018, 2019–2021 and 2026 the order of compounds is not the expected
soft > medium > hard. These era-level fits pool every circuit, and teams use soft tyres mostly where they last, so
the comparison is confounded by circuit; the per-race and per-circuit fits used by the simulator do not have this
problem.

## 5. Pit loss and safety-car risk

![Pit loss and safety-car rates](../reports/figures/pit_loss_and_sc.png)

Pit loss per circuit is the median time lost by a stop relative to a racing lap. Safety-car and VSC rates per
circuit are shrunk towards the global rate (empirical Bayes), so circuits with few races do not get extreme
values.

Over 33 circuits, pit loss ranges from 19.6 s to 30.0 s (median 23.5 s); the most expensive stops are at Imola
(30.0 s), Portimão (28.2 s), Losail (27.6 s) and Marina Bay (27.4 s). The chance of at least one safety car in a race
is highest at Hockenheim (74 %), Mugello (68 %), Interlagos (65 %) and Albert Park (63 %). The two quantities are
practically uncorrelated (r = 0.05), so both must be estimated per circuit: a stop under a safety car saves the
most where pit loss is high, and is most likely where safety cars are frequent.

## 6. Lap-time model

**Setup.** Spark ML gradient-boosted trees (60 iterations, depth 6) predict lap time relative to the race's
median fuel-corrected clean lap. Features: compound, tyre age, stint lap, fresh/used tyre, fuel load, race
progress, air and track temperature, humidity, qualifying gap, circuit and era. The split is by time: train on
2018–2024, test on 2025, and measure transfer to the 2026 rules separately.

| split | GBT MAE (s) | best baseline MAE (s) | GBT R² |
|---|---|---|---|
| train (2018–2024) | 0.547 | 1.101 | 0.722 |
| test (2025) | **0.728** | 1.006 | 0.375 |
| new regulations (2026) | **1.064** | 1.336 | 0.201 |

The baseline is a per-compound tyre-age curve; a second baseline (race median) is worse on every split.

**Findings.**
* The model cuts the error by 28 % on 2025 and by 20 % on 2026. The drop in R² from train to test shows
  overfitting to known seasons, and the 2026 result shows that a regulation change partly invalidates what the
  model learned.
* Feature importance: circuit 0.247, qualifying gap 0.182, fuel load 0.164, then air temperature 0.072, track
  temperature 0.068 and humidity 0.067. Tyre age (0.048) matters less than expected because the target is already
  relative to the race median.
* The fuel effect the model learned (partial-dependence slope) is **0.0193 s/kg**, lower than the 0.03 s/kg we
  assumed in the fuel correction. This is a useful check on our own assumption: the correction is probably slightly
  too strong.

## 7. Strategy simulator and race review

**Method.** For every dry race the simulator enumerates compound sequences (at least two different dry compounds,
up to three stops) and pit laps, scores them deterministically, and runs Monte Carlo on the 40 best candidates with
2,000 simulated races each. Simulated races include random safety cars and VSCs with circuit-specific rates,
slower laps and cheaper pit stops under neutralisation, and cars that pit early when a planned stop is within six
laps of a safety car. The output is the plan with the lowest expected race time and a pit window: the laps that
keep the plan within 3 s of the optimum.

**Results.**
* Recommended number of stops over 178 dry races: one stop in 148, two in 28, three in 2.
* **Race review** replays every driver's actual strategy in the same simulator. Across 2,978 comparable
  driver-races, the actual number of stops matched the recommendation in 53 % of cases and the exact compound
  sequence in 8 %. The median expected cost of the actual plan is 10.6 s.
* Teams stop more often than the model suggests. This is a known limitation rather than evidence that teams are
  wrong: the simulator optimises one car in clean air and ignores traffic, undercuts, overcuts and track position.

## 8. The 2026 regulations as a natural experiment

**Design.** 2026 brought new power units (about half the power electric), active aerodynamics, smaller and lighter
cars and narrower tyres. Every circuit is its own control: the 2025 → 2026 change at a circuit is compared with the
average year-over-year change the same circuit showed while the rules were stable (into 2023, 2024 and 2025). The
effect is the mean of these differences over circuits (21 circuits for most metrics), with a 95 % bootstrap confidence interval (2,000 resamples
over circuits). The 2022 ground-effect change goes through the same design (control years 2019–2021) as a reference.

![2026 difference-in-differences](../reports/figures/regulation_2026_did.png)

| metric (2026) | DiD estimate | 95 % CI | significant |
|---|---|---|---|
| pole lap time | +4.30 % | 0.61 … 7.38 % | yes |
| top-10 qualifying median | +4.42 % | 0.99 … 7.59 % | yes |
| race median lap | +3.04 % | 0.81 … 4.80 % | yes |
| pit stops per driver | +0.28 | −0.45 … 0.90 | no |
| position changes per driver | +0.35 | −1.77 … 2.61 | no |
| tyre degradation (13 circuits) | +0.02 s/lap | −0.00 … 0.04 | no |
| qualifying top speed | −9.29 km/h | −22.10 … 5.70 | no |
| race top speed | −4.35 km/h | −11.35 … 1.92 | no |
| safety cars | +0.19 | −0.59 … 0.97 | no |

**Findings.**
* Laps became about 3–4 % slower under the 2026 rules, in qualifying and in the race. Pit stops, overtaking, tyre
  wear, top speed and safety cars did not change significantly.
* For comparison, the 2022 change made the race median lap 2.32 % slower (1.26 … 3.54 %) and significantly
  increased position changes per driver (+2.44, CI 0.01 … 5.13), the stated goal of that rule set. The 2026 rules
  show no such effect on overtaking.

![Speed profiles 2025 vs 2026](../reports/figures/regulation_speed_profiles.png)

**Where the time is lost** (top-10 qualifying laps, 2026 vs 2025, by segment type):

| circuit | fast corners | slow corners | straights |
|---|---|---|---|
| Monza | +1.39 s (−11.6 km/h) | +0.17 s | +1.38 s (−9.2 km/h) |
| Suzuka | +1.80 s (−10.6 km/h) | +0.38 s | −0.03 s (+0.9 km/h) |

Most of the loss comes from fast corners, consistent with less downforce. At Monza the straights lose as much
time again, while at Suzuka they do not; how the new power units deploy electric energy differs by circuit.

## 9. Limitations

* **Simulator scope:** one car, clean air; no traffic, undercuts or track position. It therefore under-recommends
  stops.
* **Tyre wear** is inferred from lap times; tyre pressures and temperatures are not public.
* **2026** is one season and 21 circuits, so several effects have wide intervals and are not significant. Layout
  changes between seasons are not modelled; a circuit id is treated as the same track.
* **Assumptions:** fuel effect 0.03 s/kg (the model suggests 0.019) and 2026 start fuel of about 70 kg; stints are
  assumed to start on fresh tyres; wet races (more than 15 % of laps on intermediates or wets) get no recommendation.
* **Telemetry coverage:** only selected 2025–2026 weekends because of Databricks Free Edition quotas; the
  speed-profile analysis therefore covers Monza and Suzuka only.
