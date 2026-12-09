from f1lab.config import load_config


def test_profile_inheritance_and_overrides():
    cfg = load_config("local")
    assert cfg.get("scope.sessions") == ["SQ", "S", "Q", "R"]          # overridden
    assert cfg.get("jolpica.base_url").startswith("https://")          # inherited
    assert load_config("local", seasons=[2024]).seasons == [2024]


def test_domain_helpers():
    cfg = load_config("pipeline")
    assert cfg.start_fuel_kg(2018) == 105 and cfg.start_fuel_kg(2024) == 110 and cfg.start_fuel_kg(2026) == 70
    assert cfg.era_of(2023) == "2022-2025" and cfg.era_of(2026) == "2026"
