"""
Shared pytest fixtures for all swxsoc tests.

These fixtures are automatically available to all test modules in the package.
"""

import json
import os

import pytest

import swxsoc
import swxsoc.db

HAS_DB = swxsoc.db.HAS_SQLALCHEMY

# When the package root is passed explicitly (for example, ``pytest swxsoc``),
# pytest-doctestplus recursively imports package modules.  Tracker modules are
# intentionally not importable without the optional tracker dependencies, so
# exclude them from doctest collection in a core-only environment.  Their
# tests use importorskip guards and remain collectable through testpaths.
if not HAS_DB:
    collect_ignore_glob = ["db/tables/*.py", "db/tracker.py"]


@pytest.fixture(autouse=True, scope="function")
def default_test_mission(monkeypatch, request):
    """
    Automatically set HERMES as the default mission for all tests.

    This fixture runs automatically before each test function and ensures
    that tests have a consistent mission configuration (HERMES) unless
    explicitly overridden by the test itself or the use_mission fixture.

    The autouse=True makes this fixture apply to all tests without explicit declaration.
    The monkeypatch ensures environment changes are cleaned up after each test.

    Note: This does NOT affect doctests. Doctests must explicitly set the
    mission in their example code if they need a specific mission configuration.
    """
    # Only set if not already set (allows tests to override)
    if "SWXSOC_MISSION" not in os.environ:
        monkeypatch.setenv("SWXSOC_MISSION", "hermes")
        swxsoc.reconfigure()
        if HAS_DB:
            swxsoc.db.reconfigure()


@pytest.fixture(scope="function")
def use_mission(request, monkeypatch):
    """
    Fixture to explicitly set a mission for a test function.

    This fixture allows tests to specify which mission configuration to use
    via indirect parametrization. It overrides the default_test_mission fixture.

    Parameters
    ----------
    request : pytest.Request
        The pytest request object containing the parameter for the mission.
    monkeypatch : pytest.MonkeyPatch
        The pytest monkeypatch fixture for environment modification.

    Yields
    ------
    str
        The name of the mission that was configured for the test.

    Examples
    --------
    Single mission test::

        @pytest.mark.parametrize('use_mission', ['padre'], indirect=True)
        def test_with_padre(use_mission):
            # Test runs with PADRE mission config
            assert swxsoc.config['mission']['mission_name'] == 'padre'

    Multiple missions::

        @pytest.mark.parametrize('use_mission', ['hermes', 'padre', 'swxsoc'], indirect=True)
        def test_all_missions(use_mission):
            # Test runs three times, once for each mission
            assert swxsoc.config['mission']['mission_name'] == use_mission
    """
    mission = request.param if hasattr(request, "param") else "hermes"
    monkeypatch.setenv("SWXSOC_MISSION", mission)
    swxsoc.reconfigure()
    if HAS_DB:
        swxsoc.db.reconfigure()
    yield mission
    # Explicitly reconfigure back to default after test completes
    # This is necessary because swxsoc.config is module-level state
    # that persists across tests in the same process
    # This ensures the config is reset even if monkeypatch cleanup hasn't run yet
    monkeypatch.setenv("SWXSOC_MISSION", "hermes")
    swxsoc.reconfigure()
    if HAS_DB:
        swxsoc.db.reconfigure()


@pytest.fixture(scope="function")
def instrument_bucket_overrides(request, monkeypatch):
    """
    Fixture to set production instrument bucket overrides for a test function.

    Sets the ``SWXSOC_INSTRUMENT_BUCKETS`` environment variable to the
    JSON-encoded parameter and reloads the configuration, then restores the
    configuration after the test completes.

    Parameters
    ----------
    request : pytest.Request
        The pytest request object containing the mapping of instrument names
        to production bucket names.
    monkeypatch : pytest.MonkeyPatch
        The pytest monkeypatch fixture for environment modification.

    Yields
    ------
    dict
        The mapping of instrument names to production bucket names.

    Examples
    --------
    ::

        @pytest.mark.parametrize(
            "instrument_bucket_overrides", [{"eea": "custom-eea"}], indirect=True
        )
        def test_with_override(instrument_bucket_overrides):
            assert get_instrument_bucket("eea", production=True) == "custom-eea"
    """
    overrides = request.param if hasattr(request, "param") else {}
    monkeypatch.setenv("SWXSOC_INSTRUMENT_BUCKETS", json.dumps(overrides))
    swxsoc.reconfigure()
    yield overrides
    # swxsoc.config is module-level state, so reload it without the override
    monkeypatch.delenv("SWXSOC_INSTRUMENT_BUCKETS")
    swxsoc.reconfigure()
