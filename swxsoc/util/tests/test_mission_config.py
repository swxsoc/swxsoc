"""
Tests for the mission configuration of config.yml: the catalogs, the shared
mission builder and the validation rules.
"""

import json
import os
from pathlib import Path

import pytest
import yaml
from astropy.time import Time

import swxsoc
from swxsoc.util.config import (
    _find_catalog_problems,
    _find_mission_problems,
    build_mission_config,
    copy_default_config,
    load_config,
)
from swxsoc.util.exceptions import MissionConfigError

GOLDEN_FILE = Path(__file__).parent / "data" / "golden_missions.json"
PACKAGED_CONFIG = Path(swxsoc.__file__).parent / "data" / "config.yml"
PACKAGED_MISSIONS = ["demo", "hermes", "padre", "swxsoc_pipeline", "impax", "gdctb"]


def _load_packaged_config():
    with open(PACKAGED_CONFIG) as file:
        return yaml.safe_load(file)


def _normalize_time(value):
    """Make a valid time comparable between runs: "now" varies, so it is replaced."""
    if value is None:
        return None
    if abs((value - Time.now()).to_value("s")) < 120:
        return "now"
    return value.isot


@pytest.fixture
def packaged_config_only(tmp_path, monkeypatch):
    """Ignore any user config.yml, so the packaged one is used."""
    monkeypatch.setenv("SWXSOC_CONFIGDIR", str(tmp_path))


@pytest.fixture
def user_config(tmp_path, monkeypatch):
    """
    A user config.yml, copied from the packaged one, that a test can edit.

    Yields a function that applies an edit to the loaded YAML and writes it back.
    """
    monkeypatch.setenv("SWXSOC_CONFIGDIR", str(tmp_path))
    copy_default_config()
    config_file = tmp_path / "config.yml"

    def edit(function):
        with open(config_file) as file:
            data = yaml.safe_load(file)
        function(data)
        with open(config_file, "w") as file:
            yaml.safe_dump(data, file, sort_keys=False)

    return edit


# A1: the mission derived from every packaged mission has not changed
@pytest.mark.parametrize("mission", PACKAGED_MISSIONS)
def test_golden_mission_config(mission, packaged_config_only, monkeypatch):
    monkeypatch.setenv("SWXSOC_MISSION", mission)
    with open(GOLDEN_FILE) as file:
        golden = json.load(file)[mission]

    mission_config = load_config()["mission"]
    mission_config["min_valid_time"] = _normalize_time(mission_config["min_valid_time"])
    mission_config["max_valid_time"] = _normalize_time(mission_config["max_valid_time"])

    assert mission_config == golden


# A2: catalogs live in YAML only
def test_default_file_types_removed():
    import swxsoc.util.config as config_module

    assert not hasattr(config_module, "DEFAULT_FILE_TYPES")


def test_packaged_catalogs_are_valid():
    assert _find_catalog_problems(_load_packaged_config()) == []


def test_packaged_data_level_catalog_contents():
    short_names = [
        level["short_name"] for level in _load_packaged_config()["data_levels"]
    ]
    assert short_names == [
        "raw",
        "l0",
        "l1",
        "l1c",
        "l1g",
        "l1r",
        "ql",
        "l2",
        "l2a",
        "l2b",
        "l2g",
        "l2r",
        "l3",
        "l3a",
        "l3b",
    ]


@pytest.mark.parametrize("catalog", ["file_types", "data_levels"])
def test_missing_catalog_raises(catalog, user_config):
    user_config(lambda data: data.pop(catalog))

    with pytest.raises(MissionConfigError) as error:
        load_config()

    assert (
        f"config.yml is missing the top-level {catalog} catalog. "
        "Copy it from the config.yml packaged with swxsoc."
    ) in error.value.problems


def test_file_types_come_from_yaml(user_config):
    user_config(
        lambda data: data.update(
            file_types=[
                {
                    "short_name": "txt",
                    "full_name": "Text",
                    "description": "Text File",
                    "extension": ".txt",
                }
            ]
        )
    )

    assert [file_type["short_name"] for file_type in load_config()["file_types"]] == [
        "txt"
    ]


def test_catalog_problems_are_collected():
    config = _load_packaged_config()
    config["data_levels"] = [
        {"short_name": "l_1", "full_name": "Level 1", "description": "Level 1 File"},
        {"short_name": "l1test", "full_name": "Level 1", "description": "Level 1 File"},
        {"short_name": "l2", "full_name": "Level 2", "description": "Level 2 File"},
        {"short_name": "l2", "full_name": "Level 2", "description": "Level 2 File"},
        {"short_name": "l3", "full_name": "", "description": "Level 3 File"},
    ]
    config["file_types"][0]["extension"] = ""

    assert _find_catalog_problems(config) == [
        "Entry 1 of the file_types catalog must have a non-empty extension.",
        "Data level short name, l_1, cannot contain underscores. File names are split on underscores.",
        "Data level short name, l1test, cannot contain 'test'. File name parsing removes 'test'.",
        "Short name, l2, is used more than once in the data_levels catalog.",
        "Entry 5 of the data_levels catalog must have a non-empty full_name.",
    ]


# A3: the data_levels of a mission are catalog short names
@pytest.mark.parametrize("mission", PACKAGED_MISSIONS)
def test_packaged_missions_use_short_names(mission):
    levels = _load_packaged_config()["missions_data"][mission]["data_levels"]
    assert all(isinstance(level, str) for level in levels)


def test_old_data_levels_form_is_reported(user_config):
    def use_old_form(data):
        data["missions_data"]["hermes"]["data_levels"] = [
            {"short_name": "l1", "full_name": "Level 1", "description": "Level 1 File"}
        ]

    user_config(use_old_form)

    with pytest.raises(MissionConfigError) as error:
        load_config()

    assert error.value.problems == [
        "Data levels for mission, hermes, must be a list of short names such as [l1, l2]. "
        "Level definitions now live in the top-level data_levels catalog of config.yml."
    ]


# A5: the selected mission is checked when the config is loaded
def test_load_config_unknown_mission(monkeypatch):
    monkeypatch.setenv("SWXSOC_MISSION", "non_existent_mission")

    with pytest.raises(MissionConfigError) as error:
        load_config()

    assert len(error.value.problems) == 1
    assert error.value.problems[0].startswith(
        "Selected mission, non_existent_mission, is not defined in missions_data of config.yml. "
        "Must be one of ['demo', 'hermes', 'padre', 'swxsoc_pipeline', 'impax', 'gdctb']."
    )


def test_load_config_checks_selected_mission(user_config):
    user_config(
        lambda data: data["missions_data"]["hermes"]["instruments"][0].update(
            name="eea_1"
        )
    )

    with pytest.raises(MissionConfigError, match="cannot contain underscores"):
        load_config()


def test_load_config_does_not_check_other_missions(user_config):
    user_config(
        lambda data: data["missions_data"]["padre"]["instruments"][0].update(
            name="bad_name"
        )
    )

    assert load_config()["mission"]["mission_name"] == "hermes"


@pytest.mark.parametrize("mission", PACKAGED_MISSIONS)
def test_packaged_missions_pass_the_rules(mission):
    config = _load_packaged_config()
    assert (
        _find_mission_problems(
            mission, config["missions_data"][mission], config["data_levels"]
        )
        == []
    )


@pytest.mark.parametrize("mission", PACKAGED_MISSIONS)
def test_import_swxsoc_for_every_packaged_mission(mission, monkeypatch):
    monkeypatch.setenv("SWXSOC_MISSION", mission)
    monkeypatch.setenv("LAMBDA_ENVIRONMENT", "DEVELOPMENT")

    assert load_config()["mission"]["mission_name"] == mission


# A5: valid times in missions
def _mission(**changes):
    mission = {
        "file_extension": "cdf",
        "data_levels": ["l1"],
        "instruments": [
            {
                "name": "vefi",
                "shortname": "vefi",
                "fullname": "Vector Electric Field Instrument",
                "targetname": "CNOFS",
            }
        ],
    }
    mission.update(changes)
    return mission


CATALOG = _load_packaged_config()["data_levels"]


def _problems(mission_name="cnofs", **changes):
    return _find_mission_problems(mission_name, _mission(**changes), CATALOG)


def test_yaml_mission_without_valid_times():
    mission_config = build_mission_config("cnofs", _mission(), CATALOG)

    assert mission_config["min_valid_time"] is None
    assert mission_config["max_valid_time"] is None


def test_yaml_mission_with_one_bound():
    mission_config = build_mission_config(
        "cnofs", _mission(min_valid_time="2008-04-16"), CATALOG
    )

    assert mission_config["min_valid_time"] == Time("2008-04-16")
    assert mission_config["max_valid_time"] is None


def test_yaml_mission_with_now():
    mission_config = build_mission_config(
        "cnofs", _mission(max_valid_time="now"), CATALOG
    )

    assert mission_config["min_valid_time"] is None
    assert abs((mission_config["max_valid_time"] - Time.now()).to_value("s")) < 60


# A4: build_mission_config
def test_build_mission_config_shape():
    mission_config = build_mission_config("cnofs", _mission(), CATALOG)

    assert mission_config["mission_name"] == "cnofs"
    assert mission_config["file_extension"] == ".cdf"
    assert mission_config["valid_data_levels"] == ["l1"]
    assert mission_config["data_levels"] == [
        {"short_name": "l1", "full_name": "Level 1", "description": "Level 1 File"}
    ]
    assert mission_config["inst_names"] == ["vefi"]
    assert mission_config["inst_to_targetname"] == {"vefi": "CNOFS"}
    assert mission_config["incoming_bucket"] == "cnofs-incoming"
    assert mission_config["instr_to_dev_bucket_name"] == {"vefi": "dev-cnofs-vefi"}
    assert mission_config["instr_to_production_bucket_name"] == {"vefi": "cnofs-vefi"}


def test_build_mission_config_underscore_mission_name():
    mission_config = build_mission_config("my_mission", _mission(), CATALOG)

    assert mission_config["bucket_mission_name"] == "my-mission"
    assert mission_config["incoming_bucket"] == "my-mission-incoming"


def test_build_mission_config_bucket_overrides(monkeypatch):
    monkeypatch.setenv("SWXSOC_INCOMING_BUCKET", "custom-incoming")
    monkeypatch.setenv("SWXSOC_INSTRUMENT_BUCKETS", json.dumps({"vefi": "custom-vefi"}))

    mission_config = build_mission_config("cnofs", _mission(), CATALOG)

    assert mission_config["incoming_bucket"] == "custom-incoming"
    assert mission_config["instr_to_production_bucket_name"] == {"vefi": "custom-vefi"}
    assert mission_config["instr_to_dev_bucket_name"] == {"vefi": "dev-cnofs-vefi"}


def test_build_mission_config_accepts_time_objects():
    mission_config = build_mission_config(
        "cnofs",
        _mission(min_valid_time=Time("2008-04-16"), max_valid_time="now"),
        CATALOG,
    )

    assert mission_config["min_valid_time"] == Time("2008-04-16")
    assert mission_config["max_valid_time"] is not None


def test_build_mission_config_default_catalog_is_the_active_one():
    mission_config = build_mission_config("cnofs", _mission())

    assert mission_config["valid_data_levels"] == ["l1"]


def test_build_mission_config_raises_for_problems():
    with pytest.raises(MissionConfigError):
        build_mission_config("cnofs", _mission(data_levels=["l9"]), CATALOG)


# A5: one test per rule, asserting the exact message
@pytest.mark.parametrize("name", ["CNOFS", "1cnofs", "c-nofs", ""])
def test_rule_mission_name(name):
    assert _problems(mission_name=name) == [
        f"Mission name, {name}, is not valid. Must contain only lowercase letters, "
        "numbers, and underscores, and start with a letter."
    ]


def _instrument(**changes):
    instrument = dict(_mission()["instruments"][0])
    instrument.update(changes)
    return [instrument]


def test_rule_instrument_name_underscore():
    assert _problems(instruments=_instrument(name="vefi_e")) == [
        "Instrument name, vefi_e, cannot contain underscores. If needed, replace underscores with hyphens."
    ]


def test_rule_instrument_name_characters():
    assert _problems(instruments=_instrument(name="VEFI")) == [
        "Instrument name, VEFI, is not valid. Must contain only lowercase letters, numbers, and hyphens."
    ]


def test_rule_instrument_shortname_underscore():
    assert _problems(instruments=_instrument(shortname="vefi_e")) == [
        "Instrument shortname, vefi_e, cannot contain underscores. If needed, replace underscores with hyphens."
    ]


def test_rule_instrument_shortname_characters():
    assert _problems(instruments=_instrument(shortname="Vefi")) == [
        "Instrument shortname, Vefi, is not valid. Must contain only lowercase letters, numbers, and hyphens."
    ]


def test_rule_instrument_name_unique():
    instruments = _instrument() + _instrument(shortname="vefi2")
    assert _problems(instruments=instruments) == [
        "Instrument name, vefi, is used more than once. Each instrument must have a unique name."
    ]


def test_rule_instrument_shortname_unique():
    instruments = _instrument() + _instrument(name="vefi2")
    assert _problems(instruments=instruments) == [
        "Instrument shortname, vefi, is used more than once. Each instrument must have a unique shortname."
    ]


def test_rule_instrument_required_keys():
    instrument = _instrument()
    del instrument[0]["fullname"]
    assert _problems(instruments=instrument) == [
        "Instrument 1 is missing required key, fullname. "
        "Required keys are ['name', 'shortname', 'fullname', 'targetname']."
    ]


def test_rule_data_levels_form():
    assert _problems(data_levels="l1") == [
        "Data levels for mission, cnofs, must be a list of short names such as [l1, l2]. "
        "Level definitions now live in the top-level data_levels catalog of config.yml."
    ]


def test_rule_data_level_in_catalog():
    problems = _problems(data_levels=["level1"])

    assert len(problems) == 1
    assert problems[0].startswith(
        "Data level, level1, is not a recognized data level. Must be one of ['raw', 'l0', 'l1',"
    )


def test_rule_data_level_unique():
    assert _problems(data_levels=["l1", "l1"]) == [
        "Data level, l1, is listed more than once."
    ]


@pytest.mark.parametrize("extension", ["", ".", None])
def test_rule_file_extension_not_empty(extension):
    assert _problems(file_extension=extension) == ["File extension cannot be empty."]


@pytest.mark.parametrize("extension", ["cdf", ".cdf", "anything"])
def test_rule_file_extension_is_not_checked_against_file_types(extension):
    assert _problems(file_extension=extension) == []


def test_rule_valid_time_format():
    assert _problems(min_valid_time="yesterday") == [
        "Minimum valid time, yesterday, is not a recognizable time format. "
        "Must be \"now\" or an ISO 8601 time such as '2008-04-16' or '2008-04-16T00:00:00'."
    ]
    assert _problems(max_valid_time="Now") == [
        "Maximum valid time, Now, is not a recognizable time format. "
        "Must be \"now\" or an ISO 8601 time such as '2008-04-16' or '2008-04-16T00:00:00'."
    ]


def test_rule_valid_time_order():
    assert _problems(min_valid_time="2015-11-28", max_valid_time="2008-04-16") == [
        "Minimum valid time 2015-11-28T00:00:00.000 is after maximum valid time 2008-04-16T00:00:00.000."
    ]


@pytest.mark.filterwarnings("ignore:ERFA function")
def test_rule_valid_time_order_only_when_both_are_set():
    assert _problems(min_valid_time="2090-01-01") == []
    assert _problems(max_valid_time="1990-01-01") == []


@pytest.mark.filterwarnings("ignore:ERFA function")
def test_rule_valid_time_order_after_now_is_resolved():
    problems = _problems(min_valid_time="2090-01-01", max_valid_time="now")

    assert len(problems) == 1
    assert problems[0].startswith("Minimum valid time 2090-01-01T00:00:00.000 is after")


def test_rule_valid_times_accept_yaml_dates():
    mission = yaml.safe_load(
        "min_valid_time: 2008-04-16\nmax_valid_time: 2015-11-28T00:00:00\n"
    )

    assert _problems(**mission) == []


def test_problems_are_collected():
    instruments = _instrument(name="vefi_e")
    with pytest.raises(MissionConfigError) as error:
        build_mission_config(
            "cnofs",
            _mission(
                instruments=instruments,
                data_levels=["level1"],
                min_valid_time="2015-11-28",
                max_valid_time="2008-04-16",
            ),
            CATALOG,
        )

    assert len(error.value.problems) == 3
    assert str(error.value).startswith(
        "Found 3 problems in the mission configuration for 'cnofs':\n  - Instrument name, vefi_e"
    )


def test_mission_config_error_is_a_value_error():
    assert issubclass(MissionConfigError, ValueError)
    assert "Found 1 problem in" in str(MissionConfigError(["a problem"]))


def test_copy_default_config_loads(tmp_path, monkeypatch):
    monkeypatch.setenv("SWXSOC_CONFIGDIR", str(tmp_path))
    copy_default_config()

    assert os.path.exists(tmp_path / "config.yml")
    assert load_config()["mission"]["mission_name"] == "hermes"
