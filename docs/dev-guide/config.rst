.. _config:

***************
Global Settings
***************

This package makes use of a settings file (:file:`config.yml`).
This file contains a number of global settings such as where files should be downloaded by default or the default format for displaying times.
When developing new functionality check this file and make use of the default values if appropriate or, if needed, define a new value.
More information can be found in :ref:`customization`.

Mission configuration
=====================
The mission settings in ``swxsoc.config["mission"]`` are built by a single function, ``swxsoc.util.config.build_mission_config``.
It is used for the mission selected in :file:`config.yml` and for :py:func:`swxsoc.configure_mission`, so both paths produce identical results.
:py:func:`~swxsoc.configure_mission_from_file` and :py:func:`~swxsoc.write_mission_config` are thin wrappers around the same code.

The :file:`config.yml` file holds two catalogs that missions refer to by short name.

``file_types``
  Maps a file extension to its short name and description.

``data_levels``
  Maps a data level short name to its long name and description.
  A mission lists only the short names it uses.

Missions are validated before they are built, and every problem found is reported together in a :py:class:`~swxsoc.util.exceptions.MissionConfigError`.
When you add a mission rule, add it to ``_find_mission_problems`` in :file:`swxsoc/util/config.py` and a test in :file:`swxsoc/util/tests/test_mission_config.py`.
The golden file :file:`swxsoc/util/tests/data/golden_missions.json` holds the expected configuration of every packaged mission.
Update it only when a change to a packaged mission is intended.

The tracker tables are not rebuilt by :py:func:`swxsoc.reconfigure` or :py:func:`~swxsoc.configure_mission`.
Call ``swxsoc.db.reconfigure()`` after them if the tracker is used, see :ref:`metatracker_guide`.