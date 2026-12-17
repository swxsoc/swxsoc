"""
Tests for configure_mission(), configure_mission_from_file() and write_mission_config().
"""

import os

import pytest
import yaml
from astropy.time import Time

import swxsoc
import swxsoc.db
from swxsoc.util.config import build_mission_config
from swxsoc.util.exceptions import MissionConfigError, SWXUserWarning
from swxsoc.util.util import create_science_filename, parse_science_filename

VEFI = {
    "name": "vefi",
    "shortname": "vefi",
    "fullname": "Vector Electric Field Instrument",
    "targetname": "CNOFS",
}
MIN_TIME = Time("2008-04-16")
MAX_TIME = Time("2015-11-28")


@pytest.fixture(autouse=True)
def restore_mission(monkeypatch):
    """Restore the YAML mission after every test, since these tests change the active mission."""
    monkeypatch.setenv("SWXSOC_MISSION", "hermes")
    yield
    swxsoc.reconfigure()
    if swxsoc.db.HAS_SQLALCHEMY:
        swxsoc.db.reconfigure()


@pytest.fixture
def no_environment_mission(monkeypatch):
    """Remove SWXSOC_MISSION so that no conflict warning is raised."""
    monkeypatch.delenv("SWXSOC_MISSION", raising=False)


def _configure(**changes):
    arguments = {
        "mission_name": "cnofs",
        "instruments": [dict(VEFI)],
        "data_levels": ["l1"],
        "min_valid_time": MIN_TIME,
        "max_valid_time": MAX_TIME,
    }
    arguments.update(changes)
    swxsoc.configure_mission(**arguments)


def _problems(**changes):
    with pytest.raises(MissionConfigError) as error:
        _configure(**changes)
    return error.value.problems


# B1: success
def test_exported():
    for name in (
        "configure_mission",
        "configure_mission_from_file",
        "write_mission_config",
    ):
        assert name in swxsoc.__all__
        assert callable(getattr(swxsoc, name))


def test_configure_mission_success(no_environment_mission):
    config_before = swxsoc.config

    _configure()

    assert swxsoc.config is config_before
    assert swxsoc.config["selected_mission"] == "cnofs"
    assert swxsoc.config["mission"] == build_mission_config(
        "cnofs",
        {
            "file_extension": "cdf",
            "data_levels": ["l1"],
            "instruments": [dict(VEFI)],
            "min_valid_time": MIN_TIME,
            "max_valid_time": MAX_TIME,
        },
    )
    assert swxsoc.config["mission"]["mission_name"] == "cnofs"
    assert swxsoc.config["mission"]["inst_names"] == ["vefi"]


def test_configure_mission_stores_times_as_time_objects(no_environment_mission):
    _configure()

    mission_data = swxsoc.config["missions_data"]["cnofs"]
    assert mission_data["min_valid_time"] == MIN_TIME
    assert isinstance(mission_data["max_valid_time"], Time)


def test_configure_mission_defaults(no_environment_mission):
    _configure(min_valid_time=None, max_valid_time=None)

    mission = swxsoc.config["mission"]
    assert mission["file_extension"] == ".cdf"
    assert mission["min_valid_time"] is None
    assert mission["max_valid_time"] is None
    mission_data = swxsoc.config["missions_data"]["cnofs"]
    assert "min_valid_time" not in mission_data
    assert "max_valid_time" not in mission_data
    # No valid times means no time check when parsing file names
    parsed = parse_science_filename("cnofs_vefi_l1_19950101T000000_v1.0.0.cdf")
    assert parsed["time"].isot.startswith("1995-01-01")


@pytest.mark.parametrize("extension", ["fits", ".fits"])
def test_file_extension_with_and_without_dot(extension, no_environment_mission):
    _configure(file_extension=extension)

    assert swxsoc.config["mission"]["file_extension"] == ".fits"


def test_now_is_accepted_for_either_bound(no_environment_mission):
    _configure(min_valid_time="now", max_valid_time=None)
    assert swxsoc.config["missions_data"]["cnofs"]["min_valid_time"] == "now"
    assert swxsoc.config["mission"]["min_valid_time"] is not None

    _configure(min_valid_time=None, max_valid_time="now")
    assert swxsoc.config["missions_data"]["cnofs"]["max_valid_time"] == "now"
    assert swxsoc.config["mission"]["max_valid_time"] is not None


def test_only_one_bound(no_environment_mission):
    _configure(max_valid_time=None)

    assert swxsoc.config["mission"]["min_valid_time"] == MIN_TIME
    assert swxsoc.config["mission"]["max_valid_time"] is None


def test_filenames_use_the_configured_mission(no_environment_mission):
    _configure()

    filename = create_science_filename("vefi", MIN_TIME, "l1", "1.0.0")
    assert filename == "cnofs_vefi_l1_20080416T000000_v1.0.0.cdf"
    assert parse_science_filename(filename)["instrument"] == "vefi"
    with pytest.raises(ValueError, match="swxsoc.configure_mission"):
        create_science_filename("eea", MIN_TIME, "l1", "1.0.0")


def test_reconfigure_restores_the_yaml_mission(monkeypatch):
    _configure()
    assert swxsoc.config["mission"]["mission_name"] == "cnofs"

    monkeypatch.setenv("SWXSOC_MISSION", "hermes")
    swxsoc.reconfigure()

    assert swxsoc.config["mission"]["mission_name"] == "hermes"
    assert "cnofs" not in swxsoc.config["missions_data"]


def test_swxdata_global_attribute_template(no_environment_mission):
    pytest.importorskip("spacepy.pycdf")
    from swxsoc.swxdata import SWXData

    _configure()

    template = SWXData.global_attribute_template("vefi", "l1", "1.0.0")
    assert template["Descriptor"] == "VEFI>Vector Electric Field Instrument"
    assert template["Data_level"] == "L1>Level 1"

    with pytest.raises(ValueError, match="swxsoc.configure_mission"):
        SWXData.global_attribute_template("eea", "l1", "1.0.0")


# B1: warnings
def test_warns_when_replacing_a_yaml_mission(no_environment_mission):
    with pytest.warns(
        SWXUserWarning,
        match="Mission, hermes, is already defined in config.yml. "
        "It will be replaced by this configuration for the rest of this Python session.",
    ):
        _configure(mission_name="hermes")

    assert swxsoc.config["missions_data"]["hermes"]["instruments"] == [VEFI]


def test_warns_when_environment_mission_differs():
    with pytest.warns(
        SWXUserWarning,
        match="SWXSOC_MISSION is set to 'hermes', but the active mission is now 'cnofs'. "
        r"Calling swxsoc.reconfigure\(\) will switch back to 'hermes'.",
    ):
        _configure()


def test_no_warning_when_environment_mission_matches(recwarn):
    _configure(mission_name="hermes")

    messages = [str(warning.message) for warning in recwarn]
    assert not any("SWXSOC_MISSION" in message for message in messages)


def test_both_warnings_point_at_the_caller():
    with pytest.warns(SWXUserWarning) as records:
        _configure(mission_name="hermes")

    assert all(record.filename == __file__ for record in records)


# B1: verbose
def test_verbose_output(capsys, no_environment_mission):
    _configure(verbose=True)

    assert capsys.readouterr().out == (
        "Mission 'cnofs' is now active.\n"
        "  File extension : cdf\n"
        "  Valid times    : 2008-04-16T00:00:00.000 to 2015-11-28T00:00:00.000\n"
        "  Data levels    : l1 (Level 1)\n"
        "  Instruments    : vefi (Vector Electric Field Instrument, target CNOFS)\n"
        "  Example file   : cnofs_vefi_l1_20080416T000000_v1.0.0.cdf\n"
    )


def test_verbose_output_for_missing_and_now_bounds(capsys, no_environment_mission):
    _configure(min_valid_time=None, max_valid_time="now", verbose=True)

    lines = capsys.readouterr().out.splitlines()
    assert lines[2] == "  Valid times    : no limit to now (re-evaluated on each load)"


def test_not_verbose_prints_nothing(capsys, no_environment_mission):
    _configure()

    assert capsys.readouterr().out == ""


# B1: strict type checks, exact text
@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"mission_name": 3}, "mission_name must be a str, got int."),
        ({"instruments": "vefi"}, "instruments must be a list, got str."),
        ({"data_levels": "l1"}, "data_levels must be a list, got str."),
        ({"data_levels": ["l1", 2]}, "data_levels item 2 must be a str, got int."),
        ({"file_extension": 5}, "file_extension must be a str, got int."),
        ({"verbose": "yes"}, "verbose must be a bool, got str."),
        (
            {"min_valid_time": "2008-04-16"},
            'min_valid_time must be an astropy.time.Time, "now", or None, '
            "got str '2008-04-16'. For example: Time(\"2008-04-16\").",
        ),
        (
            {"max_valid_time": "Now"},
            'max_valid_time must be an astropy.time.Time, "now", or None, '
            "got str 'Now'. For example: Time(\"Now\").",
        ),
        (
            {"min_valid_time": " now"},
            'min_valid_time must be an astropy.time.Time, "now", or None, '
            "got str ' now'. For example: Time(\" now\").",
        ),
        (
            {"max_valid_time": 2015},
            'max_valid_time must be an astropy.time.Time, "now", or None, '
            'got int 2015. For example: Time("2008-04-16").',
        ),
        (
            {"min_valid_time": Time(["2008-04-16", "2008-04-17", "2008-04-18"])},
            "min_valid_time must be a single time, got an array of 3 times.",
        ),
    ],
)
def test_type_check_messages(changes, message):
    assert message in _problems(**changes)


def test_wrong_type_does_not_change_the_active_mission(no_environment_mission):
    with pytest.raises(MissionConfigError):
        _configure(data_levels="l1")

    assert swxsoc.config["mission"]["mission_name"] == "hermes"
    assert "cnofs" not in swxsoc.config["missions_data"]


def test_instrument_key_messages():
    missing = {key: value for key, value in VEFI.items() if key != "fullname"}
    assert _problems(instruments=[missing]) == [
        "Instrument 1 is missing required key, fullname. "
        "Required keys are ['name', 'shortname', 'fullname', 'targetname']."
    ]

    renamed = {**missing, "full_name": "Vector Electric Field Instrument"}
    assert _problems(instruments=[renamed]) == [
        "Instrument 1 is missing required key, fullname. "
        "Required keys are ['name', 'shortname', 'fullname', 'targetname'].",
        "Instrument 1 has unrecognized key, full_name. "
        "Allowed keys are ['name', 'shortname', 'fullname', 'targetname'].",
    ]


@pytest.mark.parametrize(
    "key",
    ["instrument_package", "extra_inst_names", "file_rules", "production_bucket_name"],
)
def test_pipeline_only_instrument_keys_are_rejected(key):
    assert _problems(instruments=[{**VEFI, key: "x"}]) == [
        f"Instrument 1 has unrecognized key, {key}. "
        "Allowed keys are ['name', 'shortname', 'fullname', 'targetname']."
    ]


def test_instrument_values_must_be_non_empty_strings():
    assert _problems(instruments=[{**VEFI, "targetname": ""}]) == [
        "Instrument 1 has an invalid targetname, ''. Must be a non-empty string."
    ]
    assert _problems(instruments=[{**VEFI, "fullname": 3}]) == [
        "Instrument 1 has an invalid fullname, 3. Must be a non-empty string."
    ]


def test_instrument_must_be_a_dict():
    assert _problems(instruments=["vefi"]) == ["Instrument 1 must be a dict, got str."]


def test_instruments_must_not_be_empty():
    assert _problems(instruments=[]) == [
        "Mission, cnofs, must have at least one instrument."
    ]


def test_data_levels_must_not_be_empty():
    assert _problems(data_levels=[]) == [
        "Mission, cnofs, must have at least one data level."
    ]


def test_valid_time_order_after_now_is_resolved():
    problems = _problems(min_valid_time=Time("2015-11-28"), max_valid_time=MIN_TIME)

    assert problems == [
        "Minimum valid time 2015-11-28T00:00:00.000 is after maximum valid time 2008-04-16T00:00:00.000."
    ]


def test_type_and_rule_problems_are_collected_together():
    problems = _problems(
        mission_name="CNOFS",
        instruments=[{**VEFI, "name": "vefi_1"}],
        data_levels="l1",
        min_valid_time="2008-04-16",
    )

    assert len(problems) == 4
    assert problems[0] == "data_levels must be a list, got str."
    assert any("min_valid_time must be an astropy.time.Time" in p for p in problems)
    assert any("Mission name, CNOFS, is not valid" in p for p in problems)
    assert any("cannot contain underscores" in p for p in problems)


def test_error_message_lists_every_problem():
    with pytest.raises(MissionConfigError) as error:
        _configure(mission_name="CNOFS", data_levels=["l9"])

    text = str(error.value)
    assert text.startswith("Found 2 problems in the mission configuration for 'CNOFS':")
    assert text.count("\n  - ") == 2


def test_keyword_only_arguments():
    with pytest.raises(TypeError):
        swxsoc.configure_mission("cnofs", [VEFI], ["l1"])  # type: ignore[misc]


# B2: configure_mission_from_file
MISSION_FILE = """\
mission_name: cnofs
file_extension: cdf
min_valid_time: "2008-04-16"
max_valid_time: "2015-11-28"
data_levels: [l1]
instruments:
  - name: vefi
    shortname: vefi
    fullname: Vector Electric Field Instrument
    targetname: CNOFS
"""


def _write(tmp_path, text, name="cnofs.yml"):
    path = tmp_path / name
    path.write_text(text)
    return path


@pytest.mark.parametrize("path_type", [str, lambda path: path])
def test_from_file_str_and_path(tmp_path, path_type, no_environment_mission):
    path = _write(tmp_path, MISSION_FILE)

    swxsoc.configure_mission_from_file(path_type(path))

    mission = swxsoc.config["mission"]
    assert mission["mission_name"] == "cnofs"
    assert mission["min_valid_time"] == MIN_TIME
    assert mission["max_valid_time"] == MAX_TIME
    assert mission["file_extension"] == ".cdf"


def test_from_file_equals_configure_mission(tmp_path, no_environment_mission):
    swxsoc.configure_mission_from_file(_write(tmp_path, MISSION_FILE))
    from_file = swxsoc.config["mission"]

    _configure()

    assert swxsoc.config["mission"] == from_file


def test_from_file_optional_keys_left_out(tmp_path, no_environment_mission):
    text = "\n".join(
        line
        for line in MISSION_FILE.splitlines()
        if not line.startswith(("file_extension", "min_valid", "max_valid"))
    )

    swxsoc.configure_mission_from_file(_write(tmp_path, text))

    mission = swxsoc.config["mission"]
    assert mission["file_extension"] == ".cdf"
    assert mission["min_valid_time"] is None
    assert mission["max_valid_time"] is None


def test_from_file_unquoted_yaml_dates(tmp_path, no_environment_mission):
    text = MISSION_FILE.replace('"2008-04-16"', "2008-04-16").replace(
        '"2015-11-28"', "2015-11-28T00:00:00"
    )

    swxsoc.configure_mission_from_file(_write(tmp_path, text))

    assert swxsoc.config["mission"]["min_valid_time"] == MIN_TIME
    assert swxsoc.config["mission"]["max_valid_time"] == MAX_TIME


def test_from_file_now_for_both_bounds(tmp_path, no_environment_mission):
    text = MISSION_FILE.replace('"2008-04-16"', "now").replace('"2015-11-28"', "now")

    swxsoc.configure_mission_from_file(_write(tmp_path, text))

    mission_data = swxsoc.config["missions_data"]["cnofs"]
    assert mission_data["min_valid_time"] == "now"
    assert mission_data["max_valid_time"] == "now"


def test_from_file_null_time_means_no_limit(tmp_path, no_environment_mission):
    text = MISSION_FILE.replace('"2008-04-16"', "null")

    swxsoc.configure_mission_from_file(_write(tmp_path, text))

    assert swxsoc.config["mission"]["min_valid_time"] is None


def test_from_file_missing_file(tmp_path):
    path = tmp_path / "missing.yml"

    with pytest.raises(
        FileNotFoundError, match=f"Mission config file, {path}, does not exist."
    ):
        swxsoc.configure_mission_from_file(path)


def test_from_file_missing_and_unknown_keys_are_collected(tmp_path):
    path = _write(
        tmp_path,
        "mission_name: cnofs\nfile_ext: cdf\ndata_levels: [l1]\n",
    )

    with pytest.raises(MissionConfigError) as error:
        swxsoc.configure_mission_from_file(path)

    assert error.value.problems == [
        "Mission config file is missing required key, instruments. "
        "Required keys are ['mission_name', 'instruments', 'data_levels'].",
        "Mission config file has unrecognized key, file_ext. Allowed keys are "
        "['mission_name', 'instruments', 'data_levels', 'file_extension', "
        "'min_valid_time', 'max_valid_time'].",
    ]


def test_from_file_bad_time_and_shared_rules_are_collected(tmp_path):
    text = MISSION_FILE.replace('"2008-04-16"', "yesterday").replace("[l1]", "[l9]")

    with pytest.raises(MissionConfigError) as error:
        swxsoc.configure_mission_from_file(_write(tmp_path, text))

    assert len(error.value.problems) == 2
    assert error.value.problems[0].startswith(
        "Minimum valid time, yesterday, is not a recognizable time format."
    )
    assert "Data level, l9, is not a recognized data level" in error.value.problems[1]


def test_from_file_pipeline_keys_are_rejected(tmp_path):
    text = MISSION_FILE.replace(
        "    targetname: CNOFS\n", "    targetname: CNOFS\n    file_rules: [x]\n"
    )

    with pytest.raises(MissionConfigError, match="unrecognized key, file_rules"):
        swxsoc.configure_mission_from_file(_write(tmp_path, text))


def test_from_file_not_a_mapping(tmp_path):
    with pytest.raises(MissionConfigError, match="must contain a mapping"):
        swxsoc.configure_mission_from_file(_write(tmp_path, "- a\n- b\n"))


def test_from_file_verbose(tmp_path, capsys, no_environment_mission):
    swxsoc.configure_mission_from_file(_write(tmp_path, MISSION_FILE), verbose=True)

    assert capsys.readouterr().out.startswith("Mission 'cnofs' is now active.")


# B3: write_mission_config
def test_write_round_trip(tmp_path, no_environment_mission):
    _configure(file_extension="fits")
    expected = swxsoc.config["mission"]

    path = swxsoc.write_mission_config(tmp_path / "out.yml")
    swxsoc.reconfigure()
    swxsoc.configure_mission_from_file(path)

    assert swxsoc.config["mission"] == expected


def test_write_round_trip_with_now_and_missing_bound(tmp_path, no_environment_mission):
    _configure(min_valid_time=None, max_valid_time="now")
    path = swxsoc.write_mission_config(tmp_path / "out.yml")

    data = yaml.safe_load(path.read_text())
    assert "min_valid_time" not in data
    assert data["max_valid_time"] == "now"

    swxsoc.reconfigure()
    swxsoc.configure_mission_from_file(path)

    assert swxsoc.config["mission"]["min_valid_time"] is None
    assert swxsoc.config["missions_data"]["cnofs"]["max_valid_time"] == "now"


def test_write_content_and_order(tmp_path, no_environment_mission):
    _configure()

    path = swxsoc.write_mission_config(tmp_path / "out.yml")

    data = yaml.safe_load(path.read_text())
    assert list(data) == [
        "mission_name",
        "instruments",
        "data_levels",
        "file_extension",
        "min_valid_time",
        "max_valid_time",
    ]
    assert data["file_extension"] == "cdf"
    assert data["min_valid_time"] == "2008-04-16T00:00:00.000"
    assert data["instruments"] == [VEFI]


def test_write_returns_the_path_for_str_and_path(tmp_path, no_environment_mission):
    _configure()

    from_str = swxsoc.write_mission_config(str(tmp_path / "a.yml"))
    from_path = swxsoc.write_mission_config(tmp_path / "b.yml")

    assert from_str == tmp_path / "a.yml"
    assert from_path == tmp_path / "b.yml"
    assert from_str.exists()
    assert from_path.exists()


def test_write_overwrite(tmp_path, no_environment_mission):
    _configure()
    path = swxsoc.write_mission_config(tmp_path / "out.yml")

    with pytest.raises(
        FileExistsError,
        match=f"Mission config file, {path}, already exists. Use overwrite=True to replace it.",
    ):
        swxsoc.write_mission_config(path)

    path.write_text("old")
    swxsoc.write_mission_config(path, overwrite=True)
    assert path.read_text() != "old"


def test_write_warns_about_left_out_pipeline_keys(tmp_path, monkeypatch):
    monkeypatch.setenv("SWXSOC_MISSION", "padre")
    swxsoc.reconfigure()

    with pytest.warns(SWXUserWarning) as records:
        swxsoc.write_mission_config(tmp_path / "padre.yml")

    message = str(records[0].message)
    assert message.startswith(
        "Mission, padre, has settings that cannot be saved to a mission file and were left out: "
        "extra_inst_names (meddea, sharp, craft), file_rules (meddea, craft)."
    )
    assert message.endswith("Pipelines should keep using config.yml for this mission.")
    assert records[0].filename == __file__
    data = yaml.safe_load((tmp_path / "padre.yml").read_text())
    assert "extra_inst_names" not in data["instruments"][0]


def test_write_does_not_warn_without_pipeline_keys(tmp_path, recwarn):
    _configure(mission_name="hermes")
    recwarn.clear()

    swxsoc.write_mission_config(tmp_path / "out.yml")

    assert len(recwarn) == 0


def test_write_yaml_mission_loads_back(tmp_path, monkeypatch):
    monkeypatch.setenv("SWXSOC_MISSION", "demo")
    swxsoc.reconfigure()
    expected = swxsoc.config["mission"]
    path = tmp_path / "demo.yml"

    swxsoc.write_mission_config(path)
    monkeypatch.delenv("SWXSOC_MISSION")
    swxsoc.configure_mission_from_file(path)

    assert os.path.exists(path)
    assert swxsoc.config["mission"]["mission_name"] == "demo"
    assert swxsoc.config["mission"]["inst_names"] == expected["inst_names"]


def test_write_type_check(tmp_path):
    with pytest.raises(TypeError, match="path must be a str or pathlib.Path"):
        swxsoc.write_mission_config(3)  # type: ignore[arg-type]
