.. _customization:

*************************************************
SWxSOC Environment and Mission Configuration
*************************************************

``swxsoc`` reads its settings, including the selected mission, from a :file:`config.yml` file and from environment variables.
This page explains where the configuration file lives, how to select a mission, and which environment variables change the behavior of ``swxsoc``.

The :file:`config.yml` file
===========================

This package uses a :file:`config.yml` configuration file to customize
certain properties. You can control a number of key features such as
where your data will download to. SWxSOC packages look for this configuration file
in a platform-specific directory, which you can see the path for by running::

  >>> import swxsoc
  >>> swxsoc.print_config(swxsoc.config)  # doctest: +ELLIPSIS
  FILES USED:
  ...

Using your own :file:`config.yml` file
======================================
To maintain your own customizations, you must place your customized :file:`config.yml` inside the appropriate configuration folder (which is based on the operating system you are working on). The `AppDirs module <https://github.com/sunpy/sunpy/blob/main/sunpy/extern/appdirs.py>`_ provided by the `sunpy` package is used to determine where to look for your configuration file.

.. warning::
    Do not edit the config.yml file directly in the Python package as it will get overwritten every time you re-install or update the package.

You can copy the file below, customize it, and then place your customized :file:`config.yml` file inside your config folder.

If you work in our developer environment you can place your configuration file in this directory:

.. code-block:: bash

  /home/vscode/.config/swxsoc/

You can also specify the configuration directory by setting the environment variable `SWXSOC_CONFIGDIR` to the path of your configuration directory. For example, you can set the environment variable in your terminal by running:

.. code-block:: bash

  export SWXSOC_CONFIGDIR=/path/to/your/config/dir

If you do not use our developer environment, you can run the following code to see where to place it on your specific machine as well:

.. doctest::

  >>> from swxsoc import util
  >>> print(util.config._get_user_configdir()) # doctest: +SKIP
  /home/vscode/.config/swxsoc

.. note:: 
  For more information on where to place your configuration file depending on your operating system, you can refer to the `AppDirs module docstrings <https://github.com/sunpy/sunpy/blob/1459206e11dc0c7bfeeeec6aede701ca60a8630c/sunpy/extern/appdirs.py#L165>`_.

Customizing the Mission Configuration
=====================================
The configuration file supports keeping multiple mission configurations. You must select one mission to be used either directly in the configuration file or via an environmental variable.

In the `config.yml` file, you can specify the mission by setting the `selected_mission` variable. Here is an example snippet from a `config.yml` file:

.. code-block:: yaml

  selected_mission: "mission_name"
  missions_data:
    mission_name:
      file_extension: ".txt"
      data_levels: [l0, l1]
      instruments:
        - name: "instrument1"
          shortname: "inst1"
          fullname: "Instrument 1"
          targetname: "Target 1"
        - name: "instrument2"
          shortname: "inst2"
          fullname: "Instrument 2"
          targetname: "Target 2"

The ``data_levels`` of a mission are short names from the top-level ``data_levels`` catalog of :file:`config.yml`.
The ``file_types`` and ``data_levels`` catalogs must be present in your :file:`config.yml`, so copy them from the packaged file if you maintain your own.
``min_valid_time`` and ``max_valid_time`` are optional, and a missing bound means no limit.

When the configuration is loaded, the selected mission is checked with the same rules as :py:func:`~swxsoc.configure_mission` (see :ref:`customization_rules`).
A mission with any problem raises a :py:class:`~swxsoc.util.exceptions.MissionConfigError` that lists all of them.
A selected mission that is not in ``missions_data`` raises the same error.

You can override the selected mission by setting the `SWXSOC_MISSION` environment variable. This is useful for scenarios such as running in different environments (e.g., Lambda containers). For example:

.. code-block:: bash

  export SWXSOC_MISSION=another_mission

.. _customization_configure_mission:

Configuring a Mission without config.yml
========================================
To work with a mission that is not in :file:`config.yml`, for example in a notebook, call :py:func:`~swxsoc.configure_mission`.
The mission replaces the active mission of ``swxsoc.config`` for the rest of the Python session.
Every argument takes exactly one type, and nothing is silently corrected.

.. doctest::

  >>> import os
  >>> from astropy.time import Time
  >>> import swxsoc
  >>> _ = os.environ.pop("SWXSOC_MISSION", None)
  >>> swxsoc.configure_mission(
  ...     mission_name="cnofs",
  ...     instruments=[
  ...         {
  ...             "name": "vefi",
  ...             "shortname": "vefi",
  ...             "fullname": "Vector Electric Field Instrument",
  ...             "targetname": "CNOFS",
  ...         }
  ...     ],
  ...     data_levels=["l1"],
  ...     min_valid_time=Time("2008-04-16"),
  ...     max_valid_time=Time("2015-11-28"),
  ... )
  >>> swxsoc.config["mission"]["mission_name"]
  'cnofs'
  >>> from swxsoc.util.util import create_science_filename
  >>> create_science_filename("vefi", Time("2008-04-16"), "l1", "1.0.0")
  'cnofs_vefi_l1_20080416T000000_v1.0.0.cdf'

``file_extension`` defaults to ``"cdf"`` and may be given with or without a leading ``.``.
``min_valid_time`` and ``max_valid_time`` accept an `astropy.time.Time`, the exact string ``"now"``, or ``None`` (no limit).
Pass ``verbose=True`` to print a summary of the active mission.

Call :py:func:`swxsoc.reconfigure` to go back to the mission of :file:`config.yml`.
:py:func:`~swxsoc.configure_mission` does not rebuild the MetaTracker tables, so call ``swxsoc.db.reconfigure()`` afterwards if you use the tracker, see :ref:`metatracker_guide`.

.. note::
  :py:meth:`SWXData.save() <swxsoc.swxdata.SWXData.save>` always writes a CDF file, whatever ``file_extension`` says.
  The MetaTracker raises an error if it is asked to track a file whose extension is not in the ``file_types`` catalog.

Two warnings can be raised (:py:class:`~swxsoc.util.exceptions.SWXUserWarning`).
One is raised when the mission name is already defined in :file:`config.yml`, because the mission is replaced for the session.
The other is raised when ``SWXSOC_MISSION`` is set to a different mission, because :py:func:`swxsoc.reconfigure` would then switch back to it.

.. _customization_rules:

Mission rules
-------------
All problems found are reported together in a single :py:class:`~swxsoc.util.exceptions.MissionConfigError`.
The same rules apply to missions in :file:`config.yml`, to :py:func:`~swxsoc.configure_mission` and to mission files.

.. list-table::
   :widths: 30 70
   :header-rows: 1

   * - Setting
     - Rule
   * - ``mission_name``
     - Lowercase letters, numbers and underscores, starting with a letter.
   * - ``instruments``
     - At least one.
       Each has the keys ``name``, ``shortname``, ``fullname`` and ``targetname``, all non-empty strings.
       :py:func:`~swxsoc.configure_mission` accepts no other keys; the pipeline-only keys ``instrument_package``, ``extra_inst_names``, ``file_rules`` and ``production_bucket_name`` stay in :file:`config.yml`.
   * - instrument ``name``, ``shortname``
     - Lowercase letters, numbers and hyphens only, so no underscores, and unique within the mission.
   * - ``data_levels``
     - At least one short name from the ``data_levels`` catalog, with no repeats.
   * - ``file_extension``
     - Not empty. It is not checked against the ``file_types`` catalog.
   * - ``min_valid_time``, ``max_valid_time``
     - Optional.
       The minimum may not be after the maximum, checked after ``"now"`` is resolved.

An example error:

.. doctest::

  >>> from swxsoc.util.exceptions import MissionConfigError
  >>> try:
  ...     swxsoc.configure_mission(
  ...         mission_name="cnofs", instruments=[], data_levels=["l9"]
  ...     )
  ... except MissionConfigError as error:
  ...     print(error)  # doctest: +ELLIPSIS
  Found 2 problems in the mission configuration for 'cnofs':
    - Mission, cnofs, must have at least one instrument.
    - Data level, l9, is not a recognized data level. Must be one of [...].

Mission files
-------------
:py:func:`~swxsoc.configure_mission_from_file` reads the same arguments from a YAML file.
``mission_name``, ``instruments`` and ``data_levels`` are required, and the other keys are optional.
Times are ISO 8601 strings (quoted or not) or ``now``.
:py:func:`~swxsoc.write_mission_config` writes the active mission to such a file.
Settings a mission file cannot hold, such as the pipeline-only instrument keys, are left out with a warning.

.. doctest::

  >>> import tempfile
  >>> from pathlib import Path
  >>> path = Path(tempfile.mkdtemp()) / "cnofs.yml"
  >>> path = swxsoc.write_mission_config(path)
  >>> print(path.read_text(), end="")
  mission_name: cnofs
  instruments:
  - name: vefi
    shortname: vefi
    fullname: Vector Electric Field Instrument
    targetname: CNOFS
  data_levels:
  - l1
  file_extension: cdf
  min_valid_time: '2008-04-16T00:00:00.000'
  max_valid_time: '2015-11-28T00:00:00.000'
  >>> swxsoc.configure_mission_from_file(path)

.. _customization_env_vars:

Environment Variables
=====================
The following environment variables change how ``swxsoc`` is configured.
They are read when ``swxsoc`` is imported or reconfigured.

.. list-table::
   :widths: 30 70
   :header-rows: 1

   * - Variable
     - Effect
   * - ``SWXSOC_MISSION``
     - Selects the mission, overriding ``selected_mission`` in :file:`config.yml`.
   * - ``SWXSOC_CONFIGDIR``
     - Directory to look in for your :file:`config.yml` file.
   * - ``SWXSOC_INCOMING_BUCKET``
     - Name of the AWS S3 bucket for incoming files, overriding the default ``<mission>-incoming``.
   * - ``SWXSOC_INSTRUMENT_BUCKETS``
     - JSON object mapping instrument names to production AWS S3 bucket names, for example ``{"craft": "my-existing-craft-bucket"}``.
       Takes precedence over ``production_bucket_name`` in :file:`config.yml` and the default ``<mission>-<instrument>``.
       Only used in production; development always uses ``dev-<mission>-<instrument>``.
   * - ``LAMBDA_ENVIRONMENT``
     - When set, ``swxsoc`` assumes it is running in AWS Lambda and uses :file:`/tmp/.config` and :file:`/tmp/.cache` as its configuration and cache directories.
   * - ``AWS_REGION``
     - AWS region used for the Timestream client, defaults to ``us-east-1``.

Other features read their own environment variables, see :ref:`comms_clients`, :ref:`grafana_annotation_management`, and :ref:`logger`.

.. _customization_reconfigure:

Reloading the Configuration
===========================
If you change :file:`config.yml` or the ``SWXSOC_MISSION`` environment variable after importing ``swxsoc``, call :py:func:`swxsoc.reconfigure` to reload the configuration.
This function reloads the configuration and updates the global ``swxsoc.config`` variable.

.. doctest::

  >>> import os
  >>> import swxsoc
  >>> os.environ["SWXSOC_MISSION"] = "hermes"
  >>> # Reload the configuration so the new mission is used
  >>> swxsoc.reconfigure()
  >>> swxsoc.config["mission"]["mission_name"]
  'hermes'

.. note::
  ``swxsoc.reconfigure()`` does not update the MetaTracker database tables.
  If you use ``swxsoc.db.tracker`` or ``swxsoc.db.tables``, also call ``swxsoc.db.reconfigure()`` after changing the mission, see :ref:`metatracker_guide`.

To learn more about how to set up your development environment, see :ref:`dev_env`.

See below (:ref:`config.yml-sample`) for an example configuration file.

.. _config.yml-sample:


A sample config.yml file
--------------------------------------------------------------------

.. only:: html

    `(download) <../_static/config.yml>`__

.. literalinclude:: ../../swxsoc/data/config.yml