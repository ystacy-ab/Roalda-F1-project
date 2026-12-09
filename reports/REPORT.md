# F1 Strategy Lab: pipeline report

_generated 2026-12-09 14:45 UTC, profile `local.yml`_

## Data volume

| table | rows |
|---|---|
| bronze.laps | 295223 |
| bronze.telemetry | 4618750 |
| bronze.weather | 50213 |
| bronze.race_control | 29277 |
| bronze.jolpica_results | 3964 |
| bronze.jolpica_pitstops | 6878 |
| bronze.openf1_stints | 18999 |
| silver.laps | 295223 |
| silver.telemetry | 3124809 |
| silver.pit_events | 8549 |
| gold.lap_features | 295223 |
| gold.stints | 11554 |
| gold.lap_segments | 126200 |
| ml.tyre_deg_fits | 806 |
| ml.strategy_recommendations | 2670 |
| ml.race_review | 3587 |


Sessions ingested per season:


| season | sessions | events |
|---|---|---|
| 2018 | 42 | 21 |
| 2019 | 42 | 21 |
| 2020 | 34 | 17 |
| 2021 | 47 | 22 |
| 2022 | 47 | 22 |
| 2023 | 56 | 22 |
| 2024 | 60 | 24 |
| 2025 | 60 | 24 |
| 2026 | 58 | 23 |


## Data quality (latest run)

| table_name | check_name | severity | value | threshold | passed |
|---|---|---|---|---|---|
| cross.pit_stops_vs_jolpica | pit_count_agreement | warn | 0.8900 | 0.8500 | True |
| cross.stints_vs_openf1 | compound_agreement | warn | 0.9927 | 0.9000 | True |
| silver.laps | race_compound_completeness | error | 0.9935 | 0.9500 | True |
| silver.laps | clean_lap_time_out_of_range | error | 0.0000 | 0.0000 | True |
| silver.laps | fuel_correction_increases_time | error | 0.0000 | 0.0000 | True |
| silver.laps | races_with_laps_share | error | 1.0000 | 0.9800 | True |
| silver.telemetry | speed_out_of_range | error | 0.0000 | 0.0000 | True |
| cross.timing_vs_jolpica | laps_completed_agreement | warn | 0.9785 | 0.9500 | True |
| silver.telemetry | lap_coverage_ok_share | warn | 0.9291 | 0.8500 | True |
| silver.telemetry | gps_null_share | warn | 0.0000 | 0.0200 | True |
| bronze.laps | duplicate_key_share | error | 0.0000 | 0.0010 | True |
| silver.laps | race_clean_lap_share | warn | 0.8309 | 0.6000 | True |
| gold.lap_features | row_count_matches_silver | error | 0.0000 | 0.0000 | True |
| gold.stints | stint_compound_null_share | warn | 0.0038 | 0.0200 | True |
| bronze.laps | row_count | error | 295223.0000 | 1.0000 | True |


## Lap cleaning (race laps)

Laps can have several reasons; `clean` laps are used for modelling.


| reason | count |
|---|---|
| clean | 179817 |
| inaccurate | 31172 |
| outlier | 26987 |
| safety_car | 12014 |
| in_lap | 7159 |
| out_lap | 7041 |
| vsc | 4674 |
| first_lap | 3949 |
| deleted | 2179 |
| no_time | 526 |
| red_flag | 509 |


## Pace and usage by compound and era

| regulation_era | compound | median_delta_s | avg_tyre_life | laps |
|---|---|---|---|---|
| 2018 | HARD | 0.000 | 21.042 | 8163 |
| 2018 | MEDIUM | 0.020 | 17.843 | 5856 |
| 2018 | SOFT | -0.008 | 14.894 | 4083 |
| 2019-2021 | HARD | 0.000 | 18.549 | 21684 |
| 2019-2021 | MEDIUM | 0.000 | 15.704 | 20997 |
| 2019-2021 | SOFT | -0.013 | 14.110 | 10611 |
| 2022-2025 | HARD | 0.028 | 17.551 | 39046 |
| 2022-2025 | MEDIUM | -0.019 | 13.678 | 31322 |
| 2022-2025 | SOFT | -0.054 | 12.052 | 10220 |
| 2026 | HARD | -0.019 | 16.290 | 8225 |
| 2026 | MEDIUM | 0.077 | 13.813 | 7164 |
| 2026 | SOFT | -0.019 | 14.216 | 6191 |


## Tyre degradation

![tyre degradation](figures/tyre_degradation_by_era.png)

| regulation_era | compound | a | b | c | n_laps | rmse | deg_per_lap_s |
|---|---|---|---|---|---|---|---|
| 2018 | HARD | -0.444 | 0.036 | -0.001 | 7442 | 0.565 | 0.025 |
| 2018 | MEDIUM | -0.292 | 0.029 | -0.000 | 5385 | 0.568 | 0.019 |
| 2018 | SOFT | -0.478 | 0.036 | -0.000 | 3636 | 0.519 | 0.027 |
| 2019-2021 | HARD | -0.556 | 0.043 | -0.000 | 19834 | 0.520 | 0.033 |
| 2019-2021 | MEDIUM | -0.443 | 0.038 | -0.000 | 19441 | 0.542 | 0.029 |
| 2019-2021 | SOFT | -0.400 | 0.033 | -0.000 | 9450 | 0.524 | 0.024 |
| 2022-2025 | HARD | -0.676 | 0.061 | -0.001 | 36192 | 0.483 | 0.044 |
| 2022-2025 | MEDIUM | -0.709 | 0.062 | -0.001 | 28854 | 0.489 | 0.047 |
| 2022-2025 | SOFT | -0.973 | 0.093 | -0.001 | 9668 | 0.567 | 0.064 |
| 2026 | HARD | -0.807 | 0.075 | -0.001 | 7549 | 0.525 | 0.053 |
| 2026 | MEDIUM | -0.602 | 0.055 | -0.001 | 6687 | 0.524 | 0.040 |
| 2026 | SOFT | -0.423 | 0.017 | 0.000 | 5558 | 0.575 | 0.025 |


## Pit loss and safety-car risk by circuit

![pit loss](figures/pit_loss_and_sc.png)


## Lap-time model (Spark ML GBT)

Time-based split, test season 2025; target = lap time minus the race's median fuel-corrected clean lap.


| split | model | mae | r2 | rmse |
|---|---|---|---|---|
| new_regulations | baseline_compound_age | 1.336 | -0.060 | 1.661 |
| new_regulations | baseline_race_median | 1.555 | -0.563 | 2.017 |
| new_regulations | gbt | 1.064 | 0.201 | 1.441 |
| test | baseline_compound_age | 1.006 | -0.001 | 1.275 |
| test | baseline_race_median | 1.733 | -1.623 | 2.065 |
| test | gbt | 0.728 | 0.375 | 1.008 |
| train | baseline_compound_age | 1.101 | 0.034 | 1.427 |
| train | baseline_race_median | 1.821 | -1.310 | 2.207 |
| train | gbt | 0.547 | 0.722 | 0.766 |


Feature importance:


| feature | importance |
|---|---|
| circuit_id | 0.247 |
| quali_gap_pct | 0.182 |
| fuel_kg | 0.164 |
| air_temp_c | 0.072 |
| track_temp_c | 0.068 |
| humidity | 0.067 |
| regulation_era | 0.053 |
| tyre_life | 0.048 |
| race_progress | 0.046 |
| stint_lap | 0.035 |
| compound | 0.014 |
| fresh | 0.004 |


Learned fuel effect (partial dependence slope): **0.0193 s/kg** (assumed in fuel correction: 0.03 s/kg).


## Strategy simulator

Recommended number of stops across races:


| n_stops | count |
|---|---|
| 1 | 148 |
| 2 | 28 |
| 3 | 2 |


Across 2978 comparable driver-races, the actual compound sequence matched the recommendation in **8%** of cases and the number of stops in **53%**; median expected cost of the actual plan vs the recommendation: **10.6 s**.

Stops actually made by top-10 finishers (comparable dry races):


| season | 1 | 2 | 3 |
|---|---|---|---|
| 2018 | 172 | 33 | 1 |
| 2019 | 123 | 71 | 6 |
| 2020 | 66 | 58 | 14 |
| 2021 | 70 | 61 | 28 |
| 2022 | 67 | 59 | 43 |
| 2023 | 67 | 87 | 29 |
| 2024 | 99 | 87 | 22 |
| 2025 | 113 | 76 | 10 |
| 2026 | 98 | 76 | 23 |


The simulator optimises one car in clean air. It does not model traffic, undercuts or track position, which push teams towards extra stops, so it recommends fewer stops than teams make.

Race winners (latest 25):


| season | event_name | driver | actual_strategy | actual_pit_laps | recommended_strategy | recommended_pit_laps | expected_delta_s |
|---|---|---|---|---|---|---|---|
| 2026 | Abu Dhabi Grand Prix | VER | S-M-S | [14, 34] | S-H | [21] | 12.5 |
| 2026 | Australian Grand Prix | RUS | M-H | [12] | H-S | [31] | 5.8 |
| 2026 | Austrian Grand Prix | RUS | M-H-H | [19, 43] | H-H-M | [24, 48] | 2.3 |
| 2026 | Azerbaijan Grand Prix | RUS | M-S-S | [31, 36] | S-H | [30] | 20.0 |
| 2026 | Barcelona Grand Prix | HAM | S-H-M-H | [11, 27, 41] | S-H-H-H | [13, 31, 49] | 5.6 |
| 2026 | Belgian Grand Prix | ANT | M-S | [18] | H-S | [18] | 2.1 |
| 2026 | British Grand Prix | LEC | M-H-S | [25, 48] | M-S | [25] | 18.3 |
| 2026 | Canadian Grand Prix | ANT | S-M | [31] | S-H | [30] | 0.9 |
| 2026 | Chinese Grand Prix | ANT | M-H | [10] | S-H | [26] | 8.7 |
| 2026 | Dutch Grand Prix | NOR | M-S-H-H | [2, 21, 47] | H-H-S | [24, 49] | 17.4 |
| 2026 | Hungarian Grand Prix | NOR | M-H-H-S | [17, 39, 56] | M-S-M | [23, 47] | 16.7 |
| 2026 | Italian Grand Prix | ANT | H-M-M | [3, 28] | S-M | [21] | 25.0 |
| 2026 | Japanese Grand Prix | ANT | M-H | [22] | H-S | [26] | 2.1 |
| 2026 | Las Vegas Grand Prix | VER | S-M | [19] | S-H | [28] | 1.9 |
| 2026 | Mexico City Grand Prix | VER | M-S-S | [27, 45] | S-H | [33] | 10.8 |
| 2026 | Miami Grand Prix | ANT | M-H | [26] | H-S | [30] | 2.0 |
| 2026 | Monaco Grand Prix | ANT | M-H-S-S-S | [37, 61, 66, 68] | M-S | [42] | 54.6 |
| 2026 | Qatar Grand Prix | ANT | M-H-H | [11, 35] | H-S | [27] | 19.3 |
| 2026 | Singapore Grand Prix | VER | S-M | [32] | M-S | [34] | 0.8 |
| 2026 | Spanish Grand Prix | ANT | M-H | [14] | H-S | [27] | 13.9 |
| 2026 | United States Grand Prix | ANT | M-H | [24] | S-H | [32] | 8.4 |
| 2025 | Abu Dhabi Grand Prix | VER | M-H | [23] | S-H | [26] | 1.3 |
| 2025 | Austrian Grand Prix | NOR | M-H-M | [20, 52] | S-H-H | [21, 45] | 3.8 |
| 2025 | Azerbaijan Grand Prix | VER | H-M | [40] | S-M | [17] | 3.9 |
| 2025 | Bahrain Grand Prix | PIA | S-M-M | [14, 32] | S-M-S | [18, 38] | 3.6 |


## Regulation changes as natural experiments (difference-in-differences)

Change at each circuit in the treatment year minus that circuit's average year-over-year change under stable rules; 95 % bootstrap CI over circuits.


| metric | treatment_year | n_circuits | treated_mean_change | control_mean_change | did_estimate | ci_low | ci_high | unit | significant |
|---|---|---|---|---|---|---|---|---|---|
| deg_s_per_lap | 2022 | 11 | 0.02 | 0.01 | 0.01 | -0.02 | 0.03 | s/lap | False |
| pit_stops_per_driver | 2022 | 15 | -0.01 | 0.17 | -0.18 | -0.96 | 0.51 | stops | False |
| pole_lap_s | 2022 | 15 | 2.20 | 0.04 | 2.16 | -1.05 | 5.10 | % | False |
| position_changes_per_driver | 2022 | 15 | 2.98 | 0.54 | 2.44 | 0.01 | 5.13 | changes | True |
| quali_top_speed_kph | 2022 | 15 | 0.17 | 0.52 | -0.36 | -5.49 | 3.60 | km/h | False |
| race_median_lap_s | 2022 | 14 | 1.89 | -0.43 | 2.32 | 1.26 | 3.54 | % | True |
| race_top_speed_kph | 2022 | 15 | 7.53 | -3.04 | 10.58 | -3.85 | 36.91 | km/h | False |
| safety_cars | 2022 | 15 | -0.03 | 0.08 | -0.11 | -0.71 | 0.49 | count | False |
| top10_quali_median_s | 2022 | 15 | 2.33 | -0.03 | 2.36 | -0.55 | 5.19 | % | False |
| deg_s_per_lap | 2026 | 13 | 0.01 | -0.01 | 0.02 | -0.00 | 0.04 | s/lap | False |
| pit_stops_per_driver | 2026 | 21 | 0.17 | -0.12 | 0.28 | -0.45 | 0.90 | stops | False |
| pole_lap_s | 2026 | 21 | 3.09 | -1.22 | 4.30 | 0.61 | 7.38 | % | True |
| position_changes_per_driver | 2026 | 21 | -0.45 | -0.80 | 0.35 | -1.77 | 2.61 | changes | False |
| quali_top_speed_kph | 2026 | 21 | -8.71 | 0.58 | -9.29 | -22.10 | 5.70 | km/h | False |
| race_median_lap_s | 2026 | 21 | 1.89 | -1.14 | 3.04 | 0.81 | 4.80 | % | True |
| race_top_speed_kph | 2026 | 21 | -2.43 | 1.92 | -4.35 | -11.35 | 1.92 | km/h | False |
| safety_cars | 2026 | 21 | 0.00 | -0.19 | 0.19 | -0.59 | 0.97 | count | False |
| top10_quali_median_s | 2026 | 21 | 3.10 | -1.32 | 4.42 | 0.99 | 7.59 | % | True |


![2026 DiD](figures/regulation_2026_did.png)


![speed profiles](figures/regulation_speed_profiles.png)


Where the lap time changed (2026 vs 2025, top-10 qualifying laps, by segment type):


| circuit_id | segment_type | avg_speed_delta_kph | time_delta_s | segments |
|---|---|---|---|---|
| monza | fast corner | -11.58 | 1.39 | 8 |
| monza | slow corner | -2.91 | 0.17 | 3 |
| monza | straight | -9.19 | 1.38 | 14 |
| suzuka | fast corner | -10.58 | 1.80 | 11 |
| suzuka | slow corner | -2.79 | 0.38 | 3 |
| suzuka | straight | 0.89 | -0.03 | 11 |
