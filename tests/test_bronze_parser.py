import json

from f1lab.bronze import LAP_FIELDS, TEL_FIELDS, parse_columnar_file


def test_lap_file_types_and_partition_keys(tmp_path):
    d = tmp_path / "timing" / "season=2024" / "round=01" / "session=R"
    d.mkdir(parents=True)
    doc = {"time": [95.1, "None"], "lap": [1, 2], "drv": ["VER", "VER"], "compound": ["SOFT", "None"],
           "pin": ["None", 3700.5], "del": [False, True], "lSD": ["2024-03-02T15:03:42.342000000", "None"]}
    (d / "laps.json").write_text(json.dumps(doc))
    df = parse_columnar_file(str(d / "laps.json"), LAP_FIELDS)
    assert list(df[["season", "round", "session"]].iloc[0]) == [2024, 1, "R"]
    assert df["lap_time_s"].iloc[0] == 95.1 and df["lap_time_s"].isna().iloc[1]
    assert df["compound_raw"].isna().iloc[1] and df["deleted"].iloc[1]
    assert df["pit_in_time_s"].iloc[1] == 3700.5 and str(df["lap_start_date"].iloc[0]).startswith("2024-03-02 15:03:42")
    assert df["speed_st"].isna().all()   # fields missing from the file become nulls


def test_telemetry_file_unwraps_and_numbers_samples(tmp_path):
    d = tmp_path / "telemetry" / "season=2025" / "round=16" / "session=Q" / "driver=LEC"
    d.mkdir(parents=True)
    (d / "lap=7.json").write_text(json.dumps({"tel": {"time": [0, 0.2, 0.4], "speed": [300, 301, 302], "distance": [0, 16, 33]}}))
    df = parse_columnar_file(str(d / "lap=7.json"), TEL_FIELDS, "tel")
    assert list(df["sample_idx"]) == [0, 1, 2] and (df["driver"] == "LEC").all() and (df["lap_number"] == 7).all()
    assert df["speed"].tolist() == [300, 301, 302] and df["x"].isna().all()
