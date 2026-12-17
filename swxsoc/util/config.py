"""
This module provides configuration file functionality.

This code is based on that provided by SunPy see
    licenses/SUNPY.rst
"""

import json
import os
import re
import shutil
from datetime import date, datetime
from itertools import combinations
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, TypedDict, Union

import yaml
from astropy.time import Time

import swxsoc
from swxsoc.util.exceptions import MissionConfigError, warn_user

# This is to fix issue with AppDirs not writing to /tmp/ in AWS Lambda
if not os.getenv("LAMBDA_ENVIRONMENT"):
    from sunpy.extern.appdirs import AppDirs

__all__ = [
    "load_config",
    "build_mission_config",
    "configure_mission",
    "configure_mission_from_file",
    "write_mission_config",
    "InstrumentSpec",
    "copy_default_config",
    "print_config",
    "CONFIG_DIR",
    "TSD_REGION",
    "get_incoming_bucket",
    "get_instrument_bucket",
    "get_all_instrument_buckets",
    "get_instrument_package",
    "compute_instrument_metadata",
    "compute_instrument_configurations",
]

# Default directories for Lambda Environment
CONFIG_DIR = "/tmp/.config"
CACHE_DIR = "/tmp/.cache"

# AWS region used for the Timestream client session.
TSD_REGION = os.getenv("AWS_REGION", "us-east-1")

# This is to fix issue with AppDirs not writing to /tmp/ in AWS Lambda
if not os.getenv("LAMBDA_ENVIRONMENT"):
    # This is to avoid creating a new config dir for each new dev version.
    # We use AppDirs to locate and create the config directory.
    dirs = AppDirs("swxsoc", "swxsoc")
    # Default one set by AppDirs
    CONFIG_DIR = dirs.user_config_dir
    CACHE_DIR = dirs.user_cache_dir


def load_config():
    """
    Load and read the configuration file.

    If a configuration file does not exist in the user's home directory,
    it will read in the defaults from the package's data directory.

    The selected mission can be overridden by setting the `SWXSOC_MISSION`
    environment variable. This environment variable will take precedence
    over the mission specified in the configuration file.

    Production instrument bucket names can be overridden per instrument with
    ``production_bucket_name`` in the mission configuration, or with the
    `SWXSOC_INSTRUMENT_BUCKETS` environment variable (a JSON object mapping
    instrument names to bucket names), which takes precedence. See
    :func:`get_instrument_bucket`.

    The ``file_types`` and ``data_levels`` catalogs must be defined in the
    configuration file, and the selected mission must be valid.

    Returns:
        dict: The loaded configuration data.

    Raises:
        MissionConfigError: If a catalog is missing or invalid, or the selected
            mission is not defined in ``missions_data`` or has any problems.
    """
    config_path = Path(_get_user_configdir()) / "config.yml"
    if not config_path.exists():
        config_path = Path(swxsoc.__file__).parent / "data" / "config.yml"

    with open(config_path, "r") as file:
        config = yaml.safe_load(file)

    catalog_problems = _find_catalog_problems(config)
    if catalog_problems:
        raise MissionConfigError(catalog_problems, "the catalogs of config.yml")

    # The database host used by the MetaTracker file-metadata database
    config["db_host"] = config.get("db_host", "sqlite:///")

    # Loaded either from env var or from config file
    selected_mission = os.getenv("SWXSOC_MISSION", config["selected_mission"])
    missions_data = config.get("missions_data") or {}
    if selected_mission not in missions_data:
        raise MissionConfigError(
            [
                f"Selected mission, {selected_mission}, is not defined in missions_data of config.yml. "
                f"Must be one of {list(missions_data)}."
            ],
            f"the mission configuration for '{selected_mission}'",
        )

    config["mission"] = build_mission_config(
        selected_mission,
        missions_data[selected_mission],
        data_level_catalog=config["data_levels"],
    )

    if os.getenv("LAMBDA_ENVIRONMENT"):
        config["logger"]["log_to_file"] = False

    return config


def build_mission_config(
    mission_name: str,
    mission_data: dict,
    data_level_catalog: Optional[List[Dict[str, str]]] = None,
) -> dict:
    """
    Build the derived ``config["mission"]`` dictionary from a ``missions_data`` entry.

    This is the single place where mission settings are derived, so a mission
    read from ``config.yml`` and a mission set with :func:`configure_mission`
    produce the same result.

    Parameters
    ----------
    mission_name : str
        The name of the mission.
    mission_data : dict
        The raw ``missions_data`` entry for the mission.
        Valid times may be ``astropy.time.Time`` objects, ISO 8601 strings,
        ``datetime`` objects, ``"now"`` or missing.
        Data levels are short names from the data level catalog.
    data_level_catalog : list of dict, optional
        The catalog of data levels (``short_name``, ``full_name`` and ``description``).
        Defaults to the ``data_levels`` catalog of ``swxsoc.config``.

    Returns
    -------
    dict
        The derived mission configuration.

    Raises
    ------
    MissionConfigError
        If the mission has any problems, see :func:`_find_mission_problems`.
    """
    catalog = _resolve_data_level_catalog(data_level_catalog)
    problems = _find_mission_problems(mission_name, mission_data, catalog)
    if problems:
        raise MissionConfigError(
            problems, f"the mission configuration for '{mission_name}'"
        )

    # The File Extension Used for Archive Files and Science File Formats
    file_extension = mission_data["file_extension"]

    # Convert time values to Time objects, handling special "now" value.
    # A missing value means no limit.
    min_valid_time = _to_time(mission_data.get("min_valid_time"))
    max_valid_time = _to_time(mission_data.get("max_valid_time"))

    # Resolve the data level short names with the catalog
    catalog_by_short_name = {level["short_name"]: level for level in catalog}
    data_levels = [
        dict(catalog_by_short_name[name]) for name in mission_data["data_levels"]
    ]

    instruments = mission_data["instruments"]

    # S3 bucket names cannot contain underscores; convert to dashes to match
    # the Terraform naming convention.
    bucket_mission_name = mission_name.replace("_", "-")

    # Incomving Bucket Name can be overridden by the environment variable SWXSOC_INCOMING_BUCKET
    incoming_bucket_override = os.getenv("SWXSOC_INCOMING_BUCKET")

    # Production instrument bucket names can be overridden by the environment
    # variable SWXSOC_INSTRUMENT_BUCKETS (takes precedence over the config file)
    instrument_bucket_overrides = _load_instrument_bucket_overrides(
        [inst["name"] for inst in instruments]
    )

    mission_config = {
        "file_extension": (
            f".{file_extension}"
            if not file_extension.startswith(".")
            else file_extension
        ),
        "mission_name": mission_name,
        "bucket_mission_name": bucket_mission_name,
        "min_valid_time": min_valid_time,
        "max_valid_time": max_valid_time,
        "data_levels": data_levels,
        "valid_data_levels": [data_level["short_name"] for data_level in data_levels],
        "inst_names": [inst["name"] for inst in instruments],
        "inst_shortnames": [inst["shortname"] for inst in instruments],
        "inst_fullnames": [inst["fullname"] for inst in instruments],
        "inst_targetnames": [inst["targetname"] for inst in instruments],
        "extra_inst_names": [
            inst["extra_inst_names"]
            for inst in instruments
            if "extra_inst_names" in inst
        ],
        "inst_packages": {
            inst["name"]: inst.get("instrument_package", None) for inst in instruments
        },
        "inst_file_rules": {
            inst["name"]: inst.get("file_rules", []) for inst in instruments
        },
        # AWS S3 bucket name for incoming files, can be overridden by the environment variable SWXSOC_INCOMING_BUCKET
        "incoming_bucket": (
            incoming_bucket_override
            if incoming_bucket_override is not None
            else f"{bucket_mission_name}-incoming"
        ),
        # Development bucket names: always dev-{mission}-{instrument}, no overrides
        "instr_to_dev_bucket_name": {
            inst["name"]: f"dev-{bucket_mission_name}-{inst['name']}"
            for inst in instruments
        },
        # Production bucket names: SWXSOC_INSTRUMENT_BUCKETS, then the
        # instrument's production_bucket_name, then {mission}-{instrument}
        "instr_to_production_bucket_name": {
            inst["name"]: (
                instrument_bucket_overrides.get(inst["name"])
                or inst.get("production_bucket_name")
                or f"{bucket_mission_name}-{inst['name']}"
            )
            for inst in instruments
        },
    }

    mission_config.update(
        {
            "inst_to_shortname": dict(
                zip(mission_config["inst_names"], mission_config["inst_shortnames"])
            ),
            "inst_to_fullname": dict(
                zip(mission_config["inst_names"], mission_config["inst_fullnames"])
            ),
            "inst_to_targetname": dict(
                zip(mission_config["inst_names"], mission_config["inst_targetnames"])
            ),
            "inst_to_extra_inst_names": dict(
                zip(mission_config["inst_names"], mission_config["extra_inst_names"])
            ),
        }
    )

    return mission_config


# Required keys of an instrument, and the keys only pipelines (config.yml) can set
_INSTRUMENT_REQUIRED_KEYS = ["name", "shortname", "fullname", "targetname"]
_INSTRUMENT_PIPELINE_KEYS = [
    "instrument_package",
    "extra_inst_names",
    "file_rules",
    "production_bucket_name",
]

# The keys of a mission file, which are the arguments of configure_mission()
_MISSION_FILE_KEYS = [
    "mission_name",
    "instruments",
    "data_levels",
    "file_extension",
    "min_valid_time",
    "max_valid_time",
]
_MISSION_FILE_REQUIRED_KEYS = ["mission_name", "instruments", "data_levels"]

# The keys of every catalog entry in config.yml
_CATALOG_KEYS = {
    "file_types": ["short_name", "full_name", "description", "extension"],
    "data_levels": ["short_name", "full_name", "description"],
}


class InstrumentSpec(TypedDict):
    """
    The settings of one instrument for :func:`configure_mission`.

    All four keys are required, and every value is a non-empty string.
    """

    name: str
    shortname: str
    fullname: str
    targetname: str


def _resolve_data_level_catalog(
    data_level_catalog: Optional[List[Dict[str, str]]],
) -> List[Dict[str, str]]:
    """Return the given data level catalog, or the one of the active configuration."""
    if data_level_catalog is not None:
        return data_level_catalog
    return swxsoc.config["data_levels"]


def _find_catalog_problems(config: dict) -> List[str]:
    """
    Find every problem in the ``file_types`` and ``data_levels`` catalogs of a loaded config.yml.

    Parameters
    ----------
    config : dict
        The configuration as read from config.yml.

    Returns
    -------
    list of str
        One message per problem. Empty if the catalogs are valid.
    """
    problems: List[str] = []
    for catalog_name, keys in _CATALOG_KEYS.items():
        entries = config.get(catalog_name)
        if entries is None:
            problems.append(
                f"config.yml is missing the top-level {catalog_name} catalog. "
                "Copy it from the config.yml packaged with swxsoc."
            )
            continue
        if not isinstance(entries, list):
            problems.append(
                f"The {catalog_name} catalog of config.yml must be a list, got {type(entries).__name__}."
            )
            continue

        seen = set()
        for index, entry in enumerate(entries, start=1):
            if not isinstance(entry, dict):
                problems.append(
                    f"Entry {index} of the {catalog_name} catalog must be a mapping with the keys {keys}, "
                    f"got {type(entry).__name__}."
                )
                continue
            for key in keys:
                value = entry.get(key)
                if not isinstance(value, str) or not value.strip():
                    problems.append(
                        f"Entry {index} of the {catalog_name} catalog must have a non-empty {key}."
                    )

            short_name = entry.get("short_name")
            if not isinstance(short_name, str) or not short_name.strip():
                continue
            if short_name in seen:
                problems.append(
                    f"Short name, {short_name}, is used more than once in the {catalog_name} catalog."
                )
            seen.add(short_name)
            if catalog_name == "data_levels":
                if "_" in short_name:
                    problems.append(
                        f"Data level short name, {short_name}, cannot contain underscores. "
                        "File names are split on underscores."
                    )
                if "test" in short_name:
                    problems.append(
                        f"Data level short name, {short_name}, cannot contain 'test'. "
                        "File name parsing removes 'test'."
                    )
    return problems


def _to_time(value: Any, now: Optional[Time] = None) -> Optional[Time]:
    """
    Convert a valid time setting to a `~astropy.time.Time`.

    Parameters
    ----------
    value : None, "now", `~astropy.time.Time`, str, `~datetime.datetime` or `~datetime.date`
        The setting. ``None`` means no limit, and ``"now"`` the current time.
    now : `~astropy.time.Time`, optional
        The time to use for ``"now"``. Defaults to the current time.

    Returns
    -------
    `~astropy.time.Time` or None
        The time, or ``None`` if there is no limit.

    Raises
    ------
    ValueError
        If the value cannot be converted to a scalar time.
    """
    if value is None:
        return None
    if isinstance(value, str) and value == "now":
        return Time.now() if now is None else now
    try:
        if isinstance(value, Time):
            if not value.isscalar:
                raise ValueError("Time must be a scalar.")
            return value.copy()
        if isinstance(value, datetime):
            return Time(value)
        if isinstance(value, date):
            return Time(value.isoformat())
        if isinstance(value, str):
            return Time(value)
    except TypeError as error:
        raise ValueError(str(error)) from error
    raise ValueError(f"Cannot convert {type(value).__name__} to a time.")


def _time_format_problem(label: str, value: Any) -> str:
    return (
        f"{label} valid time, {value}, is not a recognizable time format. "
        "Must be \"now\" or an ISO 8601 time such as '2008-04-16' or '2008-04-16T00:00:00'."
    )


def _find_mission_name_problems(mission_name: Any) -> List[str]:
    if not isinstance(mission_name, str) or not re.fullmatch(
        r"[a-z][a-z0-9_]*", mission_name
    ):
        return [
            f"Mission name, {mission_name}, is not valid. Must contain only lowercase letters, "
            "numbers, and underscores, and start with a letter."
        ]
    return []


def _find_instrument_problems(
    mission_name: Any, instruments: Any, strict: bool
) -> List[str]:
    problems: List[str] = []
    if not isinstance(instruments, list):
        return [
            f"Instruments for mission, {mission_name}, must be a list of instruments, "
            f"got {type(instruments).__name__}."
        ]
    if not instruments:
        return [f"Mission, {mission_name}, must have at least one instrument."]

    names: List[str] = []
    shortnames: List[str] = []
    for index, instrument in enumerate(instruments, start=1):
        if not isinstance(instrument, dict):
            problems.append(
                f"Instrument {index} must be a dict, got {type(instrument).__name__}."
            )
            continue
        for key in _INSTRUMENT_REQUIRED_KEYS:
            if key not in instrument:
                problems.append(
                    f"Instrument {index} is missing required key, {key}. "
                    f"Required keys are {_INSTRUMENT_REQUIRED_KEYS}."
                )
        if strict:
            for key in instrument:
                if key not in _INSTRUMENT_REQUIRED_KEYS:
                    problems.append(
                        f"Instrument {index} has unrecognized key, {key}. "
                        f"Allowed keys are {_INSTRUMENT_REQUIRED_KEYS}."
                    )
        for key in _INSTRUMENT_REQUIRED_KEYS:
            if key not in instrument:
                continue
            value = instrument[key]
            if not isinstance(value, str) or not value.strip():
                problems.append(
                    f"Instrument {index} has an invalid {key}, {value!r}. Must be a non-empty string."
                )
                continue
            if key in ("name", "shortname"):
                label = "name" if key == "name" else "shortname"
                (names if key == "name" else shortnames).append(value)
                if "_" in value:
                    problems.append(
                        f"Instrument {label}, {value}, cannot contain underscores. "
                        "If needed, replace underscores with hyphens."
                    )
                elif not re.fullmatch(r"[a-z0-9-]+", value):
                    problems.append(
                        f"Instrument {label}, {value}, is not valid. "
                        "Must contain only lowercase letters, numbers, and hyphens."
                    )

    for label, values in (("name", names), ("shortname", shortnames)):
        for value in dict.fromkeys(values):
            if values.count(value) > 1:
                problems.append(
                    f"Instrument {label}, {value}, is used more than once. "
                    f"Each instrument must have a unique {label}."
                )
    return problems


def _find_data_level_problems(
    mission_name: Any, data_levels: Any, catalog: List[Dict[str, str]]
) -> List[str]:
    if not isinstance(data_levels, list) or not all(
        isinstance(level, str) for level in data_levels
    ):
        return [
            f"Data levels for mission, {mission_name}, must be a list of short names such as [l1, l2]. "
            "Level definitions now live in the top-level data_levels catalog of config.yml."
        ]
    if not data_levels:
        return [f"Mission, {mission_name}, must have at least one data level."]

    problems: List[str] = []
    recognized = [level["short_name"] for level in catalog]
    for level in dict.fromkeys(data_levels):
        if level not in recognized:
            problems.append(
                f"Data level, {level}, is not a recognized data level. Must be one of {recognized}."
            )
        if data_levels.count(level) > 1:
            problems.append(f"Data level, {level}, is listed more than once.")
    return problems


def _find_file_extension_problems(file_extension: Any) -> List[str]:
    if not isinstance(file_extension, str):
        if file_extension is None:
            return ["File extension cannot be empty."]
        return [f"File extension, {file_extension!r}, must be a string."]
    body = file_extension[1:] if file_extension.startswith(".") else file_extension
    if not body.strip():
        return ["File extension cannot be empty."]
    return []


def _find_valid_time_problems(min_valid_time: Any, max_valid_time: Any) -> List[str]:
    problems: List[str] = []
    now = Time.now()
    resolved: Dict[str, Optional[Time]] = {}
    for label, value in (("Minimum", min_valid_time), ("Maximum", max_valid_time)):
        try:
            resolved[label] = _to_time(value, now)
        except ValueError:
            problems.append(_time_format_problem(label, value))
    minimum, maximum = resolved.get("Minimum"), resolved.get("Maximum")
    if minimum is not None and maximum is not None and minimum > maximum:
        problems.append(
            f"Minimum valid time {minimum.isot} is after maximum valid time {maximum.isot}."
        )
    return problems


def _find_mission_problems(
    mission_name: Any,
    mission_data: Any,
    data_level_catalog: Optional[List[Dict[str, str]]] = None,
    *,
    strict: bool = False,
    skip: frozenset = frozenset(),
) -> List[str]:
    """
    Find every problem in a mission, using the rules shared by ``config.yml`` missions and `configure_mission`.

    Parameters
    ----------
    mission_name : str
        The name of the mission.
    mission_data : dict
        The raw ``missions_data`` entry for the mission.
    data_level_catalog : list of dict, optional
        The catalog of data levels. Defaults to the one of ``swxsoc.config``.
    strict : bool
        If True, instruments may only have the keys of `InstrumentSpec`.
        If False, the pipeline-only keys are accepted, as in ``config.yml``.
    skip : frozenset of str
        Groups of rules to skip because the input was already reported as
        having the wrong type: ``mission_name``, ``instruments``,
        ``data_levels``, ``file_extension`` and ``valid_times``.

    Returns
    -------
    list of str
        One message per problem. Empty if the mission is valid.
    """
    if not isinstance(mission_data, dict):
        return [
            f"Mission, {mission_name}, must be a mapping of settings, got {type(mission_data).__name__}."
        ]

    problems: List[str] = []
    if "mission_name" not in skip:
        problems.extend(_find_mission_name_problems(mission_name))
    if "instruments" not in skip:
        problems.extend(
            _find_instrument_problems(
                mission_name, mission_data.get("instruments"), strict
            )
        )
    if "data_levels" not in skip:
        problems.extend(
            _find_data_level_problems(
                mission_name,
                mission_data.get("data_levels"),
                _resolve_data_level_catalog(data_level_catalog),
            )
        )
    if "file_extension" not in skip:
        problems.extend(
            _find_file_extension_problems(mission_data.get("file_extension"))
        )
    if "valid_times" not in skip:
        problems.extend(
            _find_valid_time_problems(
                mission_data.get("min_valid_time"), mission_data.get("max_valid_time")
            )
        )
    return problems


def _find_argument_type_problems(arguments: Dict[str, Any], skip: set) -> List[str]:
    """
    Check that each `configure_mission` argument has its single declared type.

    Names of arguments that have the wrong type are added to *skip*, using the
    names of the shared rule groups, so the shared rules do not report them again.
    """
    problems: List[str] = []

    for name, expected_type in (
        ("mission_name", str),
        ("instruments", list),
        ("file_extension", str),
    ):
        if name in skip or name not in arguments:
            continue
        value = arguments[name]
        if not isinstance(value, expected_type):
            problems.append(
                f"{name} must be a {expected_type.__name__}, got {type(value).__name__}."
            )
            skip.add(name)

    if "data_levels" not in skip and "data_levels" in arguments:
        value = arguments["data_levels"]
        if not isinstance(value, list):
            problems.append(f"data_levels must be a list, got {type(value).__name__}.")
            skip.add("data_levels")
        else:
            for index, level in enumerate(value, start=1):
                if not isinstance(level, str):
                    problems.append(
                        f"data_levels item {index} must be a str, got {type(level).__name__}."
                    )
                    skip.add("data_levels")

    for name in ("min_valid_time", "max_valid_time"):
        if "valid_times" in skip or name not in arguments:
            continue
        value = arguments[name]
        if value is None or (isinstance(value, str) and value == "now"):
            continue
        if isinstance(value, Time):
            if not value.isscalar:
                problems.append(
                    f"{name} must be a single time, got an array of {value.size} times."
                )
                skip.add("valid_times")
            continue
        example = f'Time("{value}")' if isinstance(value, str) else 'Time("2008-04-16")'
        problems.append(
            f'{name} must be an astropy.time.Time, "now", or None, '
            f"got {type(value).__name__} {value!r}. For example: {example}."
        )
        skip.add("valid_times")

    return problems


def _print_mission_summary(mission_entry: dict) -> None:
    """Print a summary of the active mission, as used by ``verbose=True``."""
    from swxsoc.util.util import create_science_filename

    mission_config = swxsoc.config["mission"]

    def describe_limit(value: Any) -> str:
        if value is None:
            return "no limit"
        if isinstance(value, str) and value == "now":
            return "now (re-evaluated on each load)"
        return value.isot

    file_extension = mission_entry["file_extension"]
    if file_extension.startswith("."):
        file_extension = file_extension[1:]

    min_valid_time = mission_entry.get("min_valid_time")
    example_time = min_valid_time if isinstance(min_valid_time, Time) else Time.now()
    example = create_science_filename(
        mission_config["inst_names"][0],
        example_time,
        mission_config["valid_data_levels"][0],
        "1.0.0",
    )

    print(f"Mission '{mission_config['mission_name']}' is now active.")
    print(f"  File extension : {file_extension}")
    print(
        f"  Valid times    : {describe_limit(min_valid_time)} to "
        f"{describe_limit(mission_entry.get('max_valid_time'))}"
    )
    print(
        "  Data levels    : "
        + ", ".join(
            f"{level['short_name']} ({level['full_name']})"
            for level in mission_config["data_levels"]
        )
    )
    print(
        "  Instruments    : "
        + "; ".join(
            f"{name} ({fullname}, target {targetname})"
            for name, fullname, targetname in zip(
                mission_config["inst_names"],
                mission_config["inst_fullnames"],
                mission_config["inst_targetnames"],
            )
        )
    )
    print(f"  Example file   : {example}")


def _apply_mission_configuration(
    arguments: Dict[str, Any],
    *,
    verbose: bool,
    problems: Optional[List[str]] = None,
    skip: frozenset = frozenset(),
) -> None:
    """
    Validate the arguments of `configure_mission` and make the mission active.

    Shared by `configure_mission` and `configure_mission_from_file`, so that all
    problems are reported in a single `MissionConfigError`.

    Parameters
    ----------
    arguments : dict
        The `configure_mission` arguments, other than ``verbose``.
        Arguments that were already reported as missing or invalid are left out.
    verbose : bool
        Whether to print a summary on success.
    problems : list of str, optional
        Problems already found, which are reported together with the new ones.
    skip : frozenset of str
        Groups of rules to skip, see `_find_mission_problems`.
    """
    problems = list(problems or [])
    skip_rules = set(skip)

    problems.extend(_find_argument_type_problems(arguments, skip_rules))
    if not isinstance(verbose, bool):
        problems.append(f"verbose must be a bool, got {type(verbose).__name__}.")

    mission_name = arguments.get("mission_name")
    mission_data = {
        key: arguments[key]
        for key in (
            "instruments",
            "data_levels",
            "file_extension",
            "min_valid_time",
            "max_valid_time",
        )
        if key in arguments and arguments[key] is not None
    }
    # Missing required arguments were already reported, so they are not checked again
    skip_rules.update(
        key for key in _MISSION_FILE_REQUIRED_KEYS if key not in arguments
    )

    problems.extend(
        _find_mission_problems(
            mission_name,
            mission_data,
            strict=True,
            skip=frozenset(skip_rules),
        )
    )

    context = (
        f"the mission configuration for '{mission_name}'"
        if isinstance(mission_name, str)
        else "the mission configuration"
    )
    if problems:
        raise MissionConfigError(problems, context)

    mission_entry: Dict[str, Any] = {"file_extension": arguments["file_extension"]}
    for key in ("min_valid_time", "max_valid_time"):
        if arguments.get(key) is not None:
            mission_entry[key] = arguments[key]
    mission_entry["data_levels"] = list(arguments["data_levels"])
    mission_entry["instruments"] = [dict(inst) for inst in arguments["instruments"]]

    # Build first, so a failure leaves the active configuration untouched
    mission_config = build_mission_config(mission_name, mission_entry)

    config = swxsoc.config
    missions_data = config.get("missions_data")
    if missions_data is None:
        missions_data = config["missions_data"] = {}
    if mission_name in missions_data:
        warn_user(
            f"Mission, {mission_name}, is already defined in config.yml. "
            "It will be replaced by this configuration for the rest of this Python session.",
            stacklevel=3,
        )
    environment_mission = os.getenv("SWXSOC_MISSION")
    if environment_mission and environment_mission != mission_name:
        warn_user(
            f"SWXSOC_MISSION is set to '{environment_mission}', but the active mission is now "
            f"'{mission_name}'. Calling swxsoc.reconfigure() will switch back to "
            f"'{environment_mission}'.",
            stacklevel=3,
        )

    # Update the existing config in place, so every reference to it sees the change
    missions_data[mission_name] = mission_entry
    config["selected_mission"] = mission_name
    config["mission"] = mission_config

    if verbose:
        _print_mission_summary(mission_entry)


def configure_mission(
    *,
    mission_name: str,
    instruments: List[InstrumentSpec],
    data_levels: List[str],
    file_extension: str = "cdf",
    min_valid_time: Union[Time, Literal["now"], None] = None,
    max_valid_time: Union[Time, Literal["now"], None] = None,
    verbose: bool = False,
) -> None:
    """
    Configure and activate a mission without editing a ``config.yml``.

    The mission replaces the active mission of ``swxsoc.config`` for the rest of
    the Python session.
    Call `swxsoc.reconfigure` to go back to the mission of ``config.yml``.
    The tracker tables of `swxsoc.db` are not rebuilt, so call
    ``swxsoc.db.reconfigure()`` afterwards if you use the tracker.

    Every argument accepts exactly one type, and nothing is silently corrected.
    All problems found are reported together in one `MissionConfigError`.

    Parameters
    ----------
    mission_name : str
        The mission name. Lowercase letters, numbers and underscores, starting with a letter.
    instruments : list of InstrumentSpec
        At least one instrument.
        Each is a dict with exactly the keys ``name``, ``shortname``, ``fullname`` and ``targetname``.
        ``name`` and ``shortname`` may only contain lowercase letters, numbers and hyphens.
    data_levels : list of str
        At least one data level, by short name from the ``data_levels`` catalog of ``config.yml``.
    file_extension : str
        The extension of archive files, with or without a leading ``.``.
        Defaults to ``"cdf"``.
    min_valid_time : `~astropy.time.Time`, ``"now"`` or None
        The earliest valid time of a file. ``None`` means no limit.
    max_valid_time : `~astropy.time.Time`, ``"now"`` or None
        The latest valid time of a file. ``None`` means no limit.
    verbose : bool
        Print a summary of the active mission.

    Raises
    ------
    MissionConfigError
        If any argument has the wrong type or an invalid value.

    Warns
    -----
    SWXUserWarning
        If the mission replaces one defined in ``config.yml``, or if
        ``SWXSOC_MISSION`` is set to a different mission.

    Notes
    -----
    `SWXData.save() <swxsoc.swxdata.SWXData.save>` always writes a CDF file, whatever ``file_extension`` is.
    """
    _apply_mission_configuration(
        {
            "mission_name": mission_name,
            "instruments": instruments,
            "data_levels": data_levels,
            "file_extension": file_extension,
            "min_valid_time": min_valid_time,
            "max_valid_time": max_valid_time,
        },
        verbose=verbose,
    )


def configure_mission_from_file(
    path: Union[str, Path], *, verbose: bool = False
) -> None:
    """
    Configure and activate a mission from a YAML mission file.

    The file has the same keys as the arguments of `configure_mission`.
    ``mission_name``, ``instruments`` and ``data_levels`` are required, and
    ``file_extension``, ``min_valid_time`` and ``max_valid_time`` are optional.
    Times are ISO 8601 strings (quoted or not) or ``now``.
    All validation is shared with `configure_mission`.

    Parameters
    ----------
    path : str or pathlib.Path
        The path of the mission file, for example one written by `write_mission_config`.
    verbose : bool
        Print a summary of the active mission.

    Raises
    ------
    FileNotFoundError
        If the file does not exist.
    MissionConfigError
        If the file has missing or unrecognized keys, or any value is invalid.
    """
    if not isinstance(path, (str, Path)):
        raise TypeError(
            f"path must be a str or pathlib.Path, got {type(path).__name__}."
        )
    path = Path(path)
    if not path.is_file():
        raise FileNotFoundError(f"Mission config file, {path}, does not exist.")

    with open(path, "r") as file:
        data = yaml.safe_load(file)
    if not isinstance(data, dict):
        raise MissionConfigError(
            [f"Mission config file, {path}, must contain a mapping of settings."],
            "the mission config file",
        )

    problems: List[str] = []
    skip = set()
    for key in _MISSION_FILE_REQUIRED_KEYS:
        if key not in data:
            problems.append(
                f"Mission config file is missing required key, {key}. "
                f"Required keys are {_MISSION_FILE_REQUIRED_KEYS}."
            )
    for key in data:
        if key not in _MISSION_FILE_KEYS:
            problems.append(
                f"Mission config file has unrecognized key, {key}. "
                f"Allowed keys are {_MISSION_FILE_KEYS}."
            )

    arguments = {key: data[key] for key in _MISSION_FILE_KEYS if key in data}
    arguments.setdefault("file_extension", "cdf")

    # YAML loads unquoted dates and timestamps as date and datetime objects
    for label, key in (("Minimum", "min_valid_time"), ("Maximum", "max_valid_time")):
        value = arguments.get(key)
        if value is None or (isinstance(value, str) and value == "now"):
            continue
        try:
            arguments[key] = _to_time(value)
        except ValueError:
            problems.append(_time_format_problem(label, value))
            del arguments[key]
            skip.add("valid_times")

    _apply_mission_configuration(
        arguments, verbose=verbose, problems=problems, skip=frozenset(skip)
    )


def write_mission_config(path: Union[str, Path], *, overwrite: bool = False) -> Path:
    """
    Write the active mission to a file that `configure_mission_from_file` can read.

    The file holds the arguments of `configure_mission`.
    Settings that a mission file cannot hold are left out with a warning:
    the pipeline-only instrument keys (``instrument_package``,
    ``extra_inst_names``, ``file_rules`` and ``production_bucket_name``) and
    any other mission-level settings.
    Pipelines should keep using ``config.yml`` for such missions.

    Parameters
    ----------
    path : str or pathlib.Path
        The path of the file to write.
    overwrite : bool
        Replace the file if it exists.

    Returns
    -------
    pathlib.Path
        The path that was written.

    Raises
    ------
    FileExistsError
        If the file exists and ``overwrite`` is False.

    Warns
    -----
    SWXUserWarning
        If settings were left out of the file.
    """
    if not isinstance(path, (str, Path)):
        raise TypeError(
            f"path must be a str or pathlib.Path, got {type(path).__name__}."
        )
    path = Path(path)
    if path.exists() and not overwrite:
        raise FileExistsError(
            f"Mission config file, {path}, already exists. Use overwrite=True to replace it."
        )

    mission_name = swxsoc.config["mission"]["mission_name"]
    mission_data = swxsoc.config["missions_data"][mission_name]

    instruments = []
    left_out: Dict[str, List[str]] = {}
    for instrument in mission_data["instruments"]:
        instruments.append({key: instrument[key] for key in _INSTRUMENT_REQUIRED_KEYS})
        for key in instrument:
            if key not in _INSTRUMENT_REQUIRED_KEYS:
                left_out.setdefault(key, []).append(instrument["name"])
    mission_level_keys = {
        "file_extension",
        "min_valid_time",
        "max_valid_time",
        "data_levels",
        "instruments",
    }
    for key in mission_data:
        if key not in mission_level_keys:
            left_out.setdefault(key, [])

    data: Dict[str, Any] = {
        "mission_name": mission_name,
        "instruments": instruments,
        "data_levels": list(mission_data["data_levels"]),
        "file_extension": mission_data["file_extension"],
    }
    for key in ("min_valid_time", "max_valid_time"):
        value = mission_data.get(key)
        if value is None:
            continue
        data[key] = (
            "now"
            if isinstance(value, str) and value == "now"
            else _to_time(value).utc.isot
        )

    with open(path, "w") as file:
        yaml.safe_dump(data, file, sort_keys=False)

    if left_out:
        ordered = [key for key in _INSTRUMENT_PIPELINE_KEYS if key in left_out] + [
            key for key in left_out if key not in _INSTRUMENT_PIPELINE_KEYS
        ]
        descriptions = [
            f"{key} ({', '.join(left_out[key])})" if left_out[key] else key
            for key in ordered
        ]
        warn_user(
            f"Mission, {mission_name}, has settings that cannot be saved to a mission file "
            f"and were left out: {', '.join(descriptions)}. "
            "Pipelines should keep using config.yml for this mission.",
            stacklevel=2,
        )

    return path


def get_incoming_bucket() -> str:
    """
    Get the name of the incoming S3 bucket for the currently configured mission.

    The bucket name is read from ``swxsoc.config["mission"]["incoming_bucket"]``
    and prefixed with ``dev-`` unless the pipeline is running in production
    (see :func:`swxsoc.util.util.is_production_environment`).

    Returns
    -------
    str
        The incoming bucket name, `dev-` prefixed in non-production environments.
    """
    from swxsoc.util.util import is_production_environment

    bucket = swxsoc.config["mission"]["incoming_bucket"]
    return bucket if is_production_environment() else f"dev-{bucket}"


def get_instrument_bucket(instrument: str, production: Optional[bool] = None) -> str:
    """
    Get the name of the S3 bucket for the given instrument.

    The bucket name depends on the environment, and the first match wins:

    * Production:

      1. ``SWXSOC_INSTRUMENT_BUCKETS[instrument]``, from the JSON
         environment variable
      2. ``production_bucket_name`` of the instrument in the mission
         configuration
      3. ``{mission}-{instrument}``

    * Development: always ``dev-{mission}-{instrument}``. Both overrides are
      ignored, so development never reads or writes a production bucket.

    Parameters
    ----------
    instrument : str
        The instrument name (as configured in ``inst_names`` for the mission).
    production : bool, optional
        Whether to return the production bucket name. Defaults to
        :func:`swxsoc.util.util.is_production_environment`.

    Returns
    -------
    str
        The instrument bucket name for the selected environment.
    """
    from swxsoc.util.util import is_production_environment

    if production is None:
        production = is_production_environment()

    mission_config = swxsoc.config["mission"]
    if production:
        return mission_config["instr_to_production_bucket_name"][instrument]
    return mission_config["instr_to_dev_bucket_name"][instrument]


def get_all_instrument_buckets() -> list:
    """
    Get the S3 bucket names for all instruments of the currently configured mission.

    See :func:`get_instrument_bucket` for how each bucket name is chosen.

    Returns
    -------
    list
        The instrument bucket names for the current environment.
    """
    return [
        get_instrument_bucket(instrument)
        for instrument in swxsoc.config["mission"]["inst_names"]
    ]


def get_instrument_package(instrument_name: str) -> str:
    """
    Determines the package name of the correct instrument package to use for processing a file based on the instrument name.
    This is determined through two possibilities:
    1. The instrument name is directly mapped to a package in the instrument configuration under "instrument_package".
    2. The package is default determined by "{mission__name}_{instrument_name}"

    Parameters
    ----------
    instrument_name : str
        The name of the instrument to find the package for.

    Returns
    -------
    str
        The name of the package to use for processing files from the specified instrument.

    Raises
    ------
    ValueError
        If the instrument name is not recognized as one of the mission's instruments.
    """
    mission_config = swxsoc.config["mission"]

    # sanitize instrument name for matching (e.g. case insensitive)
    instrument_name = instrument_name.lower()

    # check if the instrument is available for the mission
    if instrument_name not in mission_config["inst_names"]:
        raise ValueError(
            f"Instrument, {instrument_name}, is not recognized. Must be one of {list(mission_config['inst_names'])}."
        )

    # get the instrument configuration
    inst_package = mission_config["inst_packages"].get(instrument_name)
    if inst_package:
        # if a package is explicitly defined for the instrument, use it
        return inst_package
    else:
        # otherwise, default to the convention of {mission_name}_{instrument_name}
        return f"{mission_config['mission_name'].lower()}_{instrument_name.lower()}"


def compute_instrument_metadata() -> List[Dict[str, Any]]:
    """
    Compute instrument metadata for the MetaTracker database from the active
    SWxSOC mission configuration.
    Used to populate the ``instrument`` table in the MetaTracker database.

    Returns
    -------
    list[dict[str, Any]]
        A list of instrument metadata dictionaries, each containing
        ``instrument_id``, ``description``, ``full_name``, and ``short_name``.
    """
    mission_config = swxsoc.config["mission"]
    inst_names = mission_config["inst_names"]

    return [
        {
            "instrument_id": idx + 1,
            "description": f"{mission_config['inst_fullnames'][idx]} ({mission_config['inst_targetnames'][idx]})",
            "full_name": mission_config["inst_fullnames"][idx],
            "short_name": mission_config["inst_shortnames"][idx],
        }
        for idx in range(len(inst_names))
    ]


def compute_instrument_configurations() -> List[Dict[str, Any]]:
    """
    Compute all possible instrument configurations (combinations of
    instruments) for the MetaTracker database from the active SWxSOC mission
    configuration.
    Used to populate the ``instrument_configuration`` table in the MetaTracker
    database.

    Returns
    -------
    list[dict[str, Any]]
        A list of instrument configuration dictionaries, each containing an
        ``instrument_configuration_id`` and one ``instrument_{i}_id`` key per
        instrument slot (``None`` if unused in that combination).
    """
    num_instruments = len(swxsoc.config["mission"]["inst_names"])

    instrument_configurations = []
    config_id = 1
    for r in range(1, num_instruments + 1):
        for combo in combinations(range(1, num_instruments + 1), r):
            config: Dict[str, Any] = {"instrument_configuration_id": config_id}
            config.update(
                {
                    f"instrument_{i + 1}_id": combo[i] if i < len(combo) else None
                    for i in range(num_instruments)
                }
            )
            instrument_configurations.append(config)
            config_id += 1

    return instrument_configurations


def _load_instrument_bucket_overrides(inst_names: List[str]) -> Dict[str, str]:
    """
    Read production instrument bucket overrides from ``SWXSOC_INSTRUMENT_BUCKETS``.

    Parameters
    ----------
    inst_names : list[str]
        The instrument names of the selected mission.

    Returns
    -------
    dict[str, str]
        Mapping of instrument name to production bucket name. Empty if the
        environment variable is unset or empty.

    Raises
    ------
    ValueError
        If the value is not a JSON object mapping instrument names to
        non-empty bucket names.
    """
    raw_overrides = os.getenv("SWXSOC_INSTRUMENT_BUCKETS")
    if not raw_overrides:
        return {}

    try:
        overrides = json.loads(raw_overrides)
    except json.JSONDecodeError as e:
        raise ValueError(f"SWXSOC_INSTRUMENT_BUCKETS is not valid JSON: {e}") from e

    if not isinstance(overrides, dict) or not all(
        isinstance(bucket, str) and bucket.strip() for bucket in overrides.values()
    ):
        raise ValueError(
            "SWXSOC_INSTRUMENT_BUCKETS must be a JSON object mapping instrument "
            f"names to non-empty bucket names, got: {raw_overrides}"
        )

    unknown_instruments = sorted(set(overrides) - set(inst_names))
    if unknown_instruments:
        warn_user(
            f"SWXSOC_INSTRUMENT_BUCKETS names instruments {unknown_instruments} that "
            f"are not defined for the selected mission {inst_names}. They are ignored."
        )

    return overrides


def _get_user_configdir():
    """
    Return the configuration directory path.

    The configuration directory is determined by the "SWXSOC_CONFIGDIR"
    environment variable or a default directory set by the application.

    Returns:
        str: The path to the configuration directory.

    Raises:
        RuntimeError: If the configuration directory is not writable.
    """
    configdir = os.environ.get("SWXSOC_CONFIGDIR", CONFIG_DIR)

    if not _is_writable_dir(configdir):
        raise RuntimeError(f'Could not write to SWXSOC_CONFIGDIR="{configdir}"')
    return configdir


def _is_writable_dir(path):
    """
    Check if the specified path is a writable directory.

    Args:
        path (str or Path): The path to check.

    Returns:
        bool: True if the path is a writable directory, False otherwise.

    Raises:
        FileExistsError: If a file exists at the path instead of a directory.
    """
    # Worried about multiple threads creating the directory at the same time.
    try:
        Path(path).mkdir(parents=True, exist_ok=True)
    except FileExistsError:  # raised if there's an existing file instead of a directory
        return False
    else:
        return Path(path).is_dir() and os.access(path, os.W_OK)


def copy_default_config(overwrite=False):
    """
    Copy the default configuration file to the user's configuration directory.

    If the configuration file already exists, it will be overwritten if the
    `overwrite` parameter is set to True.

    Args:
        overwrite (bool): Whether to overwrite an existing configuration file.

    Raises:
        RuntimeError: If the configuration directory is not writable.
    """
    config_filename = "config.yml"
    config_file = Path(swxsoc.__file__).parent / "data" / config_filename
    user_config_dir = Path(_get_user_configdir())
    user_config_file = user_config_dir / config_filename

    if not _is_writable_dir(user_config_dir):
        raise RuntimeError(f"Could not write to config directory {user_config_dir}")

    if user_config_file.exists():
        if overwrite:
            message = (
                "User config file already exists. "
                "This will be overwritten with a backup written in the same location."
            )
            warn_user(message)
            os.rename(str(user_config_file), str(user_config_file) + ".bak")
            shutil.copyfile(config_file, user_config_file)
        else:
            message = (
                "User config file already exists. "
                "To overwrite it use `copy_default_config(overwrite=True)`"
            )
            warn_user(message)
    else:
        shutil.copyfile(config_file, user_config_file)


def print_config(config):
    """
    Print the current configuration options.

    Args:
        config (dict): The configuration data to print.
    """
    print("FILES USED:")
    for file_ in _find_config_files():
        print("  " + file_)

    print("\nCONFIGURATION:")
    for section, settings in config.items():
        if isinstance(settings, dict):  # Nested configuration
            print(f"  [{section}]")
            for option, value in settings.items():
                print(f"  {option} = {value}")
            print("")
        else:  # Not a nested configuration
            print(f"  {section} = {settings}")


def _find_config_files():
    """
    Find the locations of configuration files.

    Returns:
        list: A list of paths to the configuration files.
    """
    config_files = []
    config_filename = "config.yml"

    # find default configuration file
    module_dir = Path(swxsoc.__file__).parent
    config_files.append(str(module_dir / "data" / config_filename))

    # if a user configuration file exists, add that to list of files to read
    # so that any values set there will override ones specified in the default
    # config file
    config_path = Path(_get_user_configdir())
    if config_path.joinpath(config_filename).exists():
        config_files.append(str(config_path.joinpath(config_filename)))

    return config_files
