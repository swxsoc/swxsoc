"""
Tests for the config module
"""

import json
import os

import astropy.units as u
import pytest
import yaml
from astropy.time import Time

import swxsoc
from swxsoc.util.config import (
    TSD_REGION,
    _is_writable_dir,
    copy_default_config,
    get_all_instrument_buckets,
    get_incoming_bucket,
    get_instrument_bucket,
    get_instrument_package,
    load_config,
)
from swxsoc.util.exceptions import SWXUserWarning

USER = os.path.expanduser("~")


def test_load_config_defaults(monkeypatch):
    """
    Test loading configuration with defaults (no env var override).
    """
    # Ensure no environment override affects this test
    monkeypatch.delenv("SWXSOC_MISSION", raising=False)
    monkeypatch.delenv("LAMBDA_ENVIRONMENT", raising=False)

    config = load_config()

    # Check top level keys
    assert "general" in config
    assert "selected_mission" in config
    assert "missions_data" in config
    assert "logger" in config

    # Check processed mission data structure
    assert "mission" in config
    mission_config = config["mission"]

    # Check derived fields exist
    assert "mission_name" in mission_config
    assert "file_extension" in mission_config
    assert "valid_data_levels" in mission_config
    assert "min_valid_time" in mission_config
    assert "max_valid_time" in mission_config
    # Check instrument lists
    assert "inst_names" in mission_config
    assert "inst_shortnames" in mission_config
    assert "inst_fullnames" in mission_config
    assert "inst_targetnames" in mission_config
    assert "extra_inst_names" in mission_config
    # Check Instrument Packages
    assert "inst_packages" in mission_config
    # Check file rules
    assert "inst_file_rules" in mission_config
    # Check mapping dictionaries
    assert "inst_to_shortname" in mission_config
    assert "inst_to_fullname" in mission_config
    assert "inst_to_targetname" in mission_config
    assert "inst_to_extra_inst_names" in mission_config

    # By default, it should pick up the selected_mission from yaml (likely 'swxsoc')
    default_mission = config["selected_mission"]
    assert mission_config["mission_name"] == default_mission
    # Ensure we have instruments loaded for the default mission
    assert len(mission_config["inst_names"]) > 0


def test_load_config_mission_override():
    """
    Test overriding the selected mission via environment variable.
    """
    # HERMES mission is set by default via autouse fixture in conftest.py
    config = load_config()

    mission_config = config["mission"]
    assert mission_config["mission_name"] == "hermes"
    # Check that it actually loaded hermes-specific data (e.g. instruments)
    assert "eea" in mission_config["inst_names"]
    # check instrument packages
    assert "inst_packages" in mission_config
    # Check that file_rules exists
    assert "inst_file_rules" in mission_config
    assert isinstance(mission_config["inst_file_rules"], dict)
    # Check that valid_time fields are loaded for hermes
    assert isinstance(mission_config["min_valid_time"], Time)
    assert mission_config["min_valid_time"] == Time("2020-01-01T00:00:00")
    assert isinstance(mission_config["max_valid_time"], Time)
    # Check that max_valid_time is close to now (within 1 second)
    assert mission_config["max_valid_time"].isclose(Time.now(), atol=1.0 * u.s)


@pytest.mark.parametrize("use_mission", ["demo"], indirect=True)
def test_load_config_missing_valid_time_fields(use_mission):
    """
    Test that missions without min_valid_time and max_valid_time have None values.
    """
    config = load_config()
    mission_config = config["mission"]

    assert "min_valid_time" in mission_config
    assert "max_valid_time" in mission_config
    assert mission_config["min_valid_time"] == Time("2020-01-01T00:00:00")
    assert mission_config["max_valid_time"].isclose(Time.now(), atol=1.0 * u.min)


def test_load_config_lambda_env(monkeypatch):
    """
    Test that LAMBDA_ENVIRONMENT variable disables log_to_file.
    """
    monkeypatch.setenv("LAMBDA_ENVIRONMENT", "true")

    config = load_config()

    # The code sets config["logger"]["log_to_file"] = False if env var is set
    assert config["logger"]["log_to_file"] is False


def test_load_config_unknown_mission(monkeypatch):
    """
    Test behavior when an unknown mission is selected.
    It should produce empty lists/dicts but not crash.
    """
    monkeypatch.setenv("SWXSOC_MISSION", "non_existent_mission")

    with pytest.warns(SWXUserWarning, match="non_existent_mission"):
        config = load_config()

    mission_config = config["mission"]
    assert mission_config["mission_name"] == "non_existent_mission"

    # Should have empty lists for instruments
    assert mission_config["inst_names"] == []
    assert mission_config["inst_shortnames"] == []
    assert mission_config["inst_fullnames"] == []
    assert mission_config["inst_targetnames"] == []
    assert mission_config["extra_inst_names"] == []
    # Should have empty dicts for mappings and file rules
    assert mission_config["inst_packages"] == {}
    assert mission_config["inst_file_rules"] == {}
    assert mission_config["inst_to_shortname"] == {}
    assert mission_config["inst_to_fullname"] == {}
    assert mission_config["inst_to_targetname"] == {}
    assert mission_config["inst_to_extra_inst_names"] == {}


def test_is_writable_dir(tmpdir, tmp_path):
    """
    Test the _is_writable_dir function.
    """
    assert _is_writable_dir(tmpdir)
    tmp_file = tmpdir.join("hello.txt")
    # Have to write to the file otherwise its seen as a directory(?!)
    tmp_file.write("content")
    # Checks directory with a file
    assert _is_writable_dir(tmpdir)
    # Checks a filepath instead of directory
    assert not _is_writable_dir(tmp_file)


def test_print_config(capsys):
    """
    Test the print_config function.
    """
    # Run the functio to print the config
    swxsoc.print_config(swxsoc.config)
    # Capture the output
    captured = capsys.readouterr()
    assert isinstance(captured.out, str)
    # assert general section
    assert "[general]" in captured.out
    # assert mission data
    assert "[missions_data]" in captured.out
    # assert logger
    assert "[logger]" in captured.out
    # assert mission
    assert "[mission]" in captured.out


def test_copy_default_config_overwriting(tmpdir, monkeypatch):
    """Tests the overwrite=False keyword with copy_default_config()"""
    monkeypatch.setenv("SWXSOC_CONFIGDIR", str(tmpdir))
    copy_default_config()

    # Test overwrite=False issues warning
    with pytest.warns(UserWarning):
        copy_default_config(overwrite=False)

    # Test overwrite=True issues warning and makes backup
    with pytest.warns(UserWarning):
        copy_default_config(overwrite=True)

    bak_file = os.path.join(tmpdir, "config.yml.bak")
    assert os.path.exists(bak_file)

    # Test loading config
    config = load_config()

    assert isinstance(config, dict)
    assert "general" in config
    assert "logger" in config


def test_tsd_region_default():
    """
    Test that TSD_REGION is derived from AWS_REGION (or defaults to us-east-1).
    """
    assert TSD_REGION == os.getenv("AWS_REGION", "us-east-1")


def test_load_config_bucket_fields():
    """
    Test that load_config() derives bucket_mission_name/incoming_bucket and the instrument bucket names.
    """
    config = load_config()
    mission_config = config["mission"]

    assert mission_config["bucket_mission_name"] == "hermes"
    assert mission_config["incoming_bucket"] == "hermes-incoming"
    assert mission_config["instr_to_production_bucket_name"]["eea"] == "hermes-eea"
    assert mission_config["instr_to_dev_bucket_name"]["eea"] == "dev-hermes-eea"


def test_load_config_incoming_bucket_override(monkeypatch):
    """
    Test that SWXSOC_INCOMING_BUCKET overrides the derived incoming bucket name.
    """
    monkeypatch.setenv("SWXSOC_INCOMING_BUCKET", "custom-incoming")

    config = load_config()

    assert config["mission"]["incoming_bucket"] == "custom-incoming"


def test_get_incoming_bucket_development(monkeypatch):
    monkeypatch.delenv("LAMBDA_ENVIRONMENT", raising=False)
    assert get_incoming_bucket() == "dev-hermes-incoming"


def test_get_incoming_bucket_production(monkeypatch):
    monkeypatch.setenv("LAMBDA_ENVIRONMENT", "PRODUCTION")
    assert get_incoming_bucket() == "hermes-incoming"


def test_get_instrument_bucket_development(monkeypatch):
    monkeypatch.delenv("LAMBDA_ENVIRONMENT", raising=False)
    assert get_instrument_bucket("eea") == "dev-hermes-eea"


def test_get_instrument_bucket_production(monkeypatch):
    monkeypatch.setenv("LAMBDA_ENVIRONMENT", "PRODUCTION")
    assert get_instrument_bucket("eea") == "hermes-eea"


def test_get_all_instrument_buckets_development(monkeypatch):
    monkeypatch.delenv("LAMBDA_ENVIRONMENT", raising=False)
    buckets = get_all_instrument_buckets()
    assert len(buckets) == len(swxsoc.config["mission"]["inst_names"])
    assert all(bucket.startswith("dev-hermes-") for bucket in buckets)


def test_get_all_instrument_buckets_production(monkeypatch):
    monkeypatch.setenv("LAMBDA_ENVIRONMENT", "PRODUCTION")
    buckets = get_all_instrument_buckets()
    assert len(buckets) == len(swxsoc.config["mission"]["inst_names"])
    assert all(
        bucket.startswith("hermes-") and not bucket.startswith("dev-")
        for bucket in buckets
    )


@pytest.mark.parametrize("raw_overrides", [None, "", "{}"])
def test_load_config_production_bucket_defaults(raw_overrides, monkeypatch):
    """
    Test that production bucket names default to {mission}-{instrument} without overrides.
    """
    if raw_overrides is None:
        monkeypatch.delenv("SWXSOC_INSTRUMENT_BUCKETS", raising=False)
    else:
        monkeypatch.setenv("SWXSOC_INSTRUMENT_BUCKETS", raw_overrides)

    mission_config = load_config()["mission"]

    assert mission_config["instr_to_production_bucket_name"] == {
        inst: f"hermes-{inst}" for inst in mission_config["inst_names"]
    }


def test_load_config_instrument_buckets_env_override(monkeypatch):
    """
    Test that SWXSOC_INSTRUMENT_BUCKETS overrides only the named production buckets.
    """
    monkeypatch.setenv("SWXSOC_INSTRUMENT_BUCKETS", json.dumps({"eea": "custom-eea"}))

    mission_config = load_config()["mission"]

    assert mission_config["instr_to_production_bucket_name"]["eea"] == "custom-eea"
    assert (
        mission_config["instr_to_production_bucket_name"]["nemisis"] == "hermes-nemisis"
    )
    # Development bucket names are unchanged
    assert mission_config["instr_to_dev_bucket_name"]["eea"] == "dev-hermes-eea"


@pytest.fixture
def production_bucket_config(tmpdir, monkeypatch):
    """
    Use a config.yml that sets production_bucket_name for the HERMES eea instrument.
    """
    monkeypatch.setenv("SWXSOC_CONFIGDIR", str(tmpdir))
    copy_default_config()

    config_file = os.path.join(tmpdir, "config.yml")
    with open(config_file) as f:
        config = yaml.safe_load(f)
    for inst in config["missions_data"]["hermes"]["instruments"]:
        if inst["name"] == "eea":
            inst["production_bucket_name"] = "config-eea"
    with open(config_file, "w") as f:
        yaml.safe_dump(config, f)

    return config_file


def test_load_config_production_bucket_from_config(production_bucket_config):
    """
    Test that production_bucket_name in config.yml overrides the production bucket.
    """
    mission_config = load_config()["mission"]

    assert mission_config["instr_to_production_bucket_name"]["eea"] == "config-eea"
    assert (
        mission_config["instr_to_production_bucket_name"]["nemisis"] == "hermes-nemisis"
    )
    assert mission_config["instr_to_dev_bucket_name"]["eea"] == "dev-hermes-eea"


def test_load_config_instrument_buckets_env_precedence(
    production_bucket_config, monkeypatch
):
    """
    Test that SWXSOC_INSTRUMENT_BUCKETS takes precedence over production_bucket_name.
    """
    monkeypatch.setenv("SWXSOC_INSTRUMENT_BUCKETS", json.dumps({"eea": "env-eea"}))

    mission_config = load_config()["mission"]

    assert mission_config["instr_to_production_bucket_name"]["eea"] == "env-eea"


@pytest.mark.parametrize(
    "raw_overrides, error_match",
    [
        ("not json", "is not valid JSON"),
        ('["custom-eea"]', "must be a JSON object"),
        ('{"eea": 5}', "must be a JSON object"),
        ('{"eea": null}', "must be a JSON object"),
        ('{"eea": ""}', "must be a JSON object"),
        ('{"eea": " "}', "must be a JSON object"),
    ],
)
def test_load_config_instrument_buckets_invalid(
    raw_overrides, error_match, monkeypatch
):
    """
    Test that an invalid SWXSOC_INSTRUMENT_BUCKETS value raises a ValueError.
    """
    monkeypatch.setenv("SWXSOC_INSTRUMENT_BUCKETS", raw_overrides)

    with pytest.raises(ValueError, match=f"SWXSOC_INSTRUMENT_BUCKETS {error_match}"):
        load_config()


def test_load_config_instrument_buckets_unknown_instrument(monkeypatch):
    """
    Test that overrides for instruments not in the mission warn and are ignored,
    while overrides for known instruments still apply.
    """
    monkeypatch.setenv(
        "SWXSOC_INSTRUMENT_BUCKETS",
        json.dumps({"not_an_inst": "custom-bucket", "eea": "custom-eea"}),
    )

    with pytest.warns(SWXUserWarning, match="not_an_inst"):
        mission_config = load_config()["mission"]

    assert "not_an_inst" not in mission_config["instr_to_production_bucket_name"]
    assert (
        "custom-bucket"
        not in mission_config["instr_to_production_bucket_name"].values()
    )
    assert mission_config["instr_to_production_bucket_name"]["eea"] == "custom-eea"


@pytest.mark.parametrize(
    "instrument_bucket_overrides", [{"eea": "custom-eea"}], indirect=True
)
@pytest.mark.parametrize(
    "lambda_environment, expected",
    [("PRODUCTION", "custom-eea"), (None, "dev-hermes-eea")],
)
def test_get_instrument_bucket_override_is_production_only(
    instrument_bucket_overrides, lambda_environment, expected, monkeypatch
):
    """
    Test that overrides apply in production only; development keeps dev-{mission}-{instrument}.
    """
    if lambda_environment is None:
        monkeypatch.delenv("LAMBDA_ENVIRONMENT", raising=False)
    else:
        monkeypatch.setenv("LAMBDA_ENVIRONMENT", lambda_environment)

    assert get_instrument_bucket("eea") == expected


@pytest.mark.parametrize(
    "instrument_bucket_overrides", [{"eea": "custom-eea"}], indirect=True
)
@pytest.mark.parametrize("lambda_environment", ["PRODUCTION", None])
def test_get_instrument_bucket_explicit_production(
    instrument_bucket_overrides, lambda_environment, monkeypatch
):
    """
    Test that an explicit production argument ignores LAMBDA_ENVIRONMENT.
    """
    if lambda_environment is None:
        monkeypatch.delenv("LAMBDA_ENVIRONMENT", raising=False)
    else:
        monkeypatch.setenv("LAMBDA_ENVIRONMENT", lambda_environment)

    assert get_instrument_bucket("eea", production=True) == "custom-eea"
    assert get_instrument_bucket("eea", production=False) == "dev-hermes-eea"
    assert get_instrument_bucket("nemisis", production=True) == "hermes-nemisis"


@pytest.mark.parametrize(
    "instrument_bucket_overrides", [{"eea": "custom-eea"}], indirect=True
)
def test_get_all_instrument_buckets_with_override(
    instrument_bucket_overrides, monkeypatch
):
    """
    Test that only overridden instruments change in production, and none in development.
    """
    inst_names = swxsoc.config["mission"]["inst_names"]

    monkeypatch.setenv("LAMBDA_ENVIRONMENT", "PRODUCTION")
    assert get_all_instrument_buckets() == [
        "custom-eea" if inst == "eea" else f"hermes-{inst}" for inst in inst_names
    ]

    monkeypatch.delenv("LAMBDA_ENVIRONMENT")
    assert get_all_instrument_buckets() == [f"dev-hermes-{inst}" for inst in inst_names]


def test_get_instrument_package_hermes(use_mission):
    # Mission: hermes
    assert get_instrument_package("eea") == "hermes_eea"
    assert get_instrument_package("EEA") == "hermes_eea"
    assert get_instrument_package("nemisis") == "hermes_nemisis"
    assert get_instrument_package("Nemisis") == "hermes_nemisis"
    with pytest.raises(ValueError):
        get_instrument_package("not_an_inst")


@pytest.mark.parametrize("use_mission", ["demo"], indirect=True)
def test_demo_mission_is_craft_only(use_mission, monkeypatch):
    """
    The demo mission is an example of a stock mission: one craft instrument, processed by
    the demo_craft package, in a bucket named after the instrument.
    """
    monkeypatch.delenv("LAMBDA_ENVIRONMENT", raising=False)
    mission_config = swxsoc.config["mission"]

    assert mission_config["inst_names"] == ["craft"]
    assert mission_config["file_extension"] == ".csv"
    assert "raw" in mission_config["valid_data_levels"]
    assert get_instrument_package("craft") == "demo_craft"
    assert get_instrument_bucket("craft") == "dev-demo-craft"
    assert get_all_instrument_buckets() == ["dev-demo-craft"]


@pytest.mark.parametrize("use_mission", ["padre"], indirect=True)
def test_get_instrument_package_padre(use_mission):
    # Mission: padre
    assert get_instrument_package("meddea") == "padre_meddea"
    assert get_instrument_package("MEDDEA") == "padre_meddea"
    assert get_instrument_package("sharp") == "padre_sharp"
    assert get_instrument_package("SHARP") == "padre_sharp"
    with pytest.raises(ValueError):
        get_instrument_package("fake")


@pytest.mark.parametrize("use_mission", ["swxsoc_pipeline"], indirect=True)
def test_get_instrument_package_swxsoc_pipeline(use_mission):
    # Mission: swxsoc_pipeline
    assert get_instrument_package("reach") == "swxsoc_reach"
    assert get_instrument_package("REACH") == "swxsoc_reach"
    with pytest.raises(ValueError):
        get_instrument_package("unknown")


@pytest.mark.parametrize("use_mission", ["impax"], indirect=True)
def test_get_instrument_package_impax(use_mission):
    # Mission: impax
    assert get_instrument_package("iaxis") == "impax_iaxis"
    assert get_instrument_package("IAXIS") == "impax_iaxis"
    assert get_instrument_package("ifire") == "impax_ifire"
    assert get_instrument_package("IFIRE") == "impax_ifire"
    assert get_instrument_package("craft") == "impax_craft"
    assert get_instrument_package("CRAFT") == "impax_craft"
    with pytest.raises(ValueError):
        get_instrument_package("unknown")


@pytest.mark.parametrize("use_mission", ["gdctb"], indirect=True)
def test_get_instrument_package_gdctb(use_mission):
    # Mission: gdctb
    assert get_instrument_package("cape-eea") == "gdctb_cape_eea"
    assert get_instrument_package("CAPE-EEA") == "gdctb_cape_eea"
    assert get_instrument_package("craft") == "gdctb_craft"
    assert get_instrument_package("CRAFT") == "gdctb_craft"
    with pytest.raises(ValueError):
        get_instrument_package("unknown")
