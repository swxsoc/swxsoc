This project uses `semantic versioning <https://semver.org>`_.

Latest
======
* Added ``swxsoc.configure_mission``, ``swxsoc.configure_mission_from_file`` and ``swxsoc.write_mission_config`` to define, load and save a mission without editing ``config.yml``. They replace the active mission of ``swxsoc.config`` for the session until ``swxsoc.reconfigure()`` is called; call ``swxsoc.db.reconfigure()`` as well when using the tracker.
* Added ``swxsoc.util.exceptions.MissionConfigError``. All missions, whether defined in ``config.yml`` or by ``configure_mission``, are now validated by one shared ``build_mission_config`` function, and every problem found is reported in a single error. A selected mission that is missing from ``missions_data`` now raises ``MissionConfigError`` instead of issuing a warning.
* Removed without deprecation: ``DEFAULT_FILE_TYPES``, the list-of-dicts form of a mission's ``data_levels``, and support for user ``config.yml`` files that lack the top-level ``file_types`` and ``data_levels`` catalogs. A mission now lists the short names of its data levels, and the catalogs hold their long names and descriptions. Copy the catalogs from the packaged ``config.yml`` into your own file.
* ``MetaTracker.track`` and ``MetaTracker.parse_file`` now raise ``ValueError`` for a file extension that is not in the ``file_type`` table. Code that calls ``track`` (for example in Lambda handlers) should handle it. Added ``MetaTracker.get_valid_extensions``.
* Add workflow to check that the CHANGELOG is updated for each pull request to main.
* Reduced warning noise: the ERFA "dubious year" warning is now suppressed with the new ``swxsoc.util.exceptions.ignore_dubious_year`` context manager around the time metadata conversions in ``swxsoc``.
* Fixed numpy overflow ``RuntimeWarning``\ s when computing CDF variable formats and float type ranges.
* ``SWXData.plot`` no longer registers the astropy quantity and time converters globally with matplotlib.
* Removed the ``SWXUserWarning`` issued before the ``ValueError`` when loading a CDF file without Epoch variables; the file path is now part of the error message.
* Demoted handled S3 fallback messages (unsigned access retries) and search progress messages in ``swxsoc.net`` from WARNING/INFO to DEBUG.
* Added support for existing, custom-named production instrument buckets. Set ``production_bucket_name`` on an instrument in ``config.yml``, or the ``SWXSOC_INSTRUMENT_BUCKETS`` environment variable (a JSON object, which takes precedence). Development buckets are still ``dev-{mission}-{instrument}``. ``get_instrument_bucket`` accepts an optional ``production`` argument, and ``SWXSOCClient`` searches use the same bucket names. ``config["mission"]["instr_to_bucket_name"]`` is replaced by ``instr_to_production_bucket_name`` and ``instr_to_dev_bucket_name``, which hold the full bucket names for each environment.
* Update Minimum Python Version to 3.11
* Update REACH Instrument Data Level Definitions to include L1G, L1R, L2G, and L2R data levels for GeoMap and Region Indices files.

0.2.4 (2026-11-17)
==================
* Added optional ``cdf`` dependency extra for reading and writing CDF files with the ``spacepy`` and ``sammi-cdf`` package.
* Added optional ``tracker`` dependency extra with SQLAlchemy and tenacity for MetaTracker under ``swxsoc.db.tracker``.
* Reorganized the documentation: the User's Guide is split into Data Management and Pipeline Management sections, the CDF guide was rewritten as a step-by-step guide, and new Quick Reference, CDF validation, and ``SWXData`` examples pages were added.
* Removed the CMAD and tour documentation pages.
* Fixed inaccurate documentation, including ``swxsoc.reconfigure()``, ``swxsoc.print_config(config)``, derived attribute names, and outdated ISTP links.
* Added ``sphinx-llms-txt`` to the ``docs`` extra so the docs build writes ``llms.txt`` and ``llms-full.txt``.
* Replaced ``black`` and ``flake8`` with ``ruff`` for linting and formatting.
* Issued a ``SWXUserWarning`` when ``SWXSOC_MISSION`` or ``selected_mission`` names a mission that is not defined in ``missions_data`` of the config file, instead of failing silently.
* Converted the code examples in the documentation that use the ``swxsoc`` package to ``doctest`` directives so they are executed by the test suite. Examples that need external services use ``+SKIP``.
* Created new Installation Guide (``installation.rst``) and Release Process page (``release_process.rst``).
* Changed the default ``demo`` mission to a single ``craft`` instrument (``instrument_package: demo_craft``) with a ``raw`` data level and the ``csv`` file extension, so the SWxSOC demo pipeline can sort and process its files. The ``MyInstrument1`` and ``MyInstrument2`` placeholder instruments are removed; their optional keys remain in ``config.yml`` as a commented template.
* Fixed ``parse_science_filename`` reading a data level that is not two characters long, such as ``raw``, as an instrument mode in standard-format file names.


0.0.0 (2023-03-22)
==================
Initial project release 

- Initial Release 

