import pandas as pd

from f1lab.silver.laps import compound_mapping


def test_named_2018_compounds_are_mapped_by_softness():
    obs = pd.DataFrame({"season": 2018, "round": 1, "compound_raw": ["ULTRASOFT", "SUPERSOFT", "SOFT", "INTERMEDIATE"],
                        "n": [100, 300, 200, 10]})
    m = compound_mapping(obs).set_index("compound_raw")["compound"].to_dict()
    assert m == {"ULTRASOFT": "SOFT", "SUPERSOFT": "MEDIUM", "SOFT": "HARD", "INTERMEDIATE": "INTERMEDIATE"}


def test_modern_compounds_unchanged():
    obs = pd.DataFrame({"season": 2024, "round": 3, "compound_raw": ["SOFT", "MEDIUM", "HARD", "WET"], "n": 1})
    m = compound_mapping(obs).set_index("compound_raw")["compound"].to_dict()
    assert m == {"SOFT": "SOFT", "MEDIUM": "MEDIUM", "HARD": "HARD", "WET": "WET"}
