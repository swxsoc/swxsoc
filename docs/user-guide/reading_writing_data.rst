.. _reading_writing_cdf:

*****************************************
Reading and Writing CDF Data with SWXData
*****************************************

The :py:class:`~swxsoc.swxdata.SWXData` class turns your measurements and metadata into archive-ready CDF files, and reads existing CDF files back into Python.
This page shows how to build a ``SWXData`` object, supply the required metadata, add data, plot it, and save it as a CDF file.

.. note::

   **Required install:** ``pip install "swxsoc[cdf]"`` to get the CDF reading and writing functionality.

   The ``cdf`` extra installs `SpacePy <https://spacepy.github.io/>`_, which includes the NASA CDF library.
   You do not need to install the CDF library separately.

Overview
========

``SWXData`` simplifies data management, improves data discovery, and helps your files follow CDF standards.
Data is stored in standard Python objects: `~astropy.timeseries.TimeSeries`, `~astropy.units.Quantity`, `~astropy.nddata.NDData`, and `~ndcube.NDCollection`.
Metadata is stored in dictionaries, with one `dict` of global attributes for the whole file and one `dict` of variable attributes for each variable.
``SWXData`` derives as many of the ISTP-required attributes as it can, so you only supply the ones it cannot work out for itself.
**You do not need a master CDF or a skeleton CDF to create a file**, because ``SWXData`` builds the file from the data and metadata you provide.

Related pages:

- :ref:`cdf_format_guide` explains the CDF file format and the ISTP metadata standards.
- :ref:`schema_information_guide` lists which metadata attributes are required, derived, or optional.
- :ref:`swxdata_examples` has more examples of each piece of a ``SWXData`` object.
- :ref:`tutorial1` is a complete script that creates a CDF file from start to finish.
- :ref:`cdf_validation` shows how to check a CDF file before you submit it to an archive.
- :ref:`fillval_and_masks` explains how missing data and masks are written and read.

Quick Start
===========

Select a mission
----------------

Setup an active mission configuration for ``SWXData`` to use, which holds the instruments, data levels, and file settings for the selected mission.
It uses that configuration to:

- Get the mission name and file extension that go into file metadata and file names.
- Check that the instrument name is one of the mission's instruments.
- Check that the data level is one of the mission's valid data levels.
- Check that the file start time is within the mission's valid time range.

The examples on this page use the ``hermes`` mission, selected with the ``SWXSOC_MISSION`` environment variable:

.. doctest::

    >>> import os
    >>> import swxsoc
    >>> os.environ["SWXSOC_MISSION"] = "hermes"
    >>> swxsoc.reconfigure()

To define your own mission and instruments, see :ref:`customization`.

Create a SWXData object
-----------------------

The smallest valid ``SWXData`` object needs one `~astropy.timeseries.TimeSeries` with at least one measurement, and the three required global attributes:

.. doctest::

    >>> import numpy as np
    >>> import tempfile
    >>> import astropy.units as u
    >>> from astropy.timeseries import TimeSeries
    >>> from swxsoc.swxdata import SWXData
    >>> ts = TimeSeries(
    ...     time_start="2016-03-22T12:30:31",
    ...     time_delta=3 * u.s,
    ...     data={"Bx": u.Quantity(value=[1, 2, 3, 4], unit="nT", dtype=np.int16)},
    ... )
    >>> meta = SWXData.global_attribute_template(
    ...   mission_name="HERMES>Heliophysics Environmental and Radiation Measurement Experiment Suite",
    ...   instr_name="NEM>Noise Eliminating Magnetometer Instrument in a Small Integrated System", 
    ...   data_level="L1>Level 1", 
    ...   version="1.0.0"
    ... )
    >>> sw_data = SWXData(
    ...     timeseries=ts,
    ...     meta=meta
    ... )
    >>> sw_data.timeseries["Bx"].meta["CATDESC"] = "X component of the magnetic field"
    >>> with tempfile.TemporaryDirectory() as tmp_dir:
    ...     cdf_file_path = sw_data.save(output_path=tmp_dir)

Note the use of `astropy.time` and `astropy.units`.
They attach a time scale and a physical unit to every value, and ``SWXData`` requires them.

The ``SWXData`` object converts your `~astropy.timeseries.TimeSeries` ``time`` column to the CDF ``CDF_TIME_TT2000`` type.
This type is required for ISTP-compliant files, and it is the most precise time type available in CDF.

Set the ``dtype`` of each measurement to the smallest type that holds your data, in this case 16-bit integers.
If you do not, NumPy usually defaults to ``float64`` and the CDF file will be larger than needed.
The ``dtype`` values that map to CDF types are ``int8``, ``int16``, ``int32``, ``int64``, ``uint8``, ``uint16``, ``uint32``, ``float32``, and ``float64``.
CDF has no ``float16`` or ``uint64`` type.

For more information about data type mapping for CDF files see :ref:`data_type_mapping`.

.. note::

   **Pass the dtype to Quantity explicitly.**
   `~astropy.units.Quantity` converts integer input to ``float64`` unless you pass ``dtype``, even when the input array is already ``uint16`` or ``int16``.
   Check the dtype of each measurement before you save the file.
   Adding a `~astropy.table.Column` that has a unit to a `~astropy.timeseries.TimeSeries` also loses its ``dtype``, because the column is converted to a `~astropy.units.Quantity` without it.
   See :ref:`adding a column <rw_add_column>` for an example.

The SWXData Data Structure
==========================

A ``SWXData`` object is built from four arguments. 
See :ref:`swxdata_examples` for code examples of each of these:

.. list-table::
   :header-rows: 1
   :widths: 12 10 38 22 18

   * - Argument
     - Required?
     - What goes in it
     - Python type
     - Examples
   * - ``timeseries``
     - Yes
     - A time column plus time-varying **scalar** measurements, **one value per time step**. 
       This is not a two-dimensional array stored in row-major or column-major order.
       Each column is a separate one-dimensional array of shape ``[n]``, and each becomes its own record-varying variable in the CDF file.
       Use a `dict` of ``TimeSeries`` when measurements are sampled on different time axes (multiple epochs).
     - `~astropy.timeseries.TimeSeries`, or `dict` of `str` to ``TimeSeries``
     - - :ref:`Create <swxdata_ts_example>`
       - :ref:`Add <rw_add_measurement>`
   * - ``support``
     - No
     - Data that does not vary with time, such as constants, calibration tables, and masks.
       Also any time-varying data that cannot be described by a World Coordinate System (WCS).
     - `dict` of `str` to `~astropy.units.Quantity` or `~astropy.nddata.NDData`
     - - :ref:`Create <swxdata_support_example>`
       - :ref:`Add <rw_add_support>`
   * - ``spectra``
     - No
     - Time-varying spectral or higher-dimensional data whose array axes are described by a WCS.
     - `~ndcube.NDCollection` of `~ndcube.NDCube`
     - - :ref:`Create <swxdata_spectra_example>`
       - :ref:`Add <rw_add_spectra>`
   * - ``meta``
     - Yes
     - Global metadata attributes for the file.
       Must include the :ref:`required global attributes <rw_required_global_attrs>`.
     - `dict`
     - - :ref:`Create <swxdata_meta_example>`
       - :ref:`Update <rw_updating_metadata>`

Rules that ``SWXData`` enforces when you create the object:

- ``timeseries`` is always required, even if you only have ``spectra`` or ``support`` data.
  It must be a `~astropy.timeseries.TimeSeries` with at least a ``time`` column.
- Every ``timeseries`` column, other than ``time``, must be a one-dimensional `~astropy.units.Quantity` with a unit.
- Every ``support`` value must be a `~astropy.units.Quantity` or `~astropy.nddata.NDData`.
- ``spectra`` must be an `~ndcube.NDCollection`.
- When ``timeseries`` is a `dict` with more than one entry, the keys must use underscores, not hyphens (for example ``REACH_134``, not ``REACH-134``).
  CDF variable names cannot contain hyphens.

You can also create a ``SWXData`` object by loading an existing CDF file, see :ref:`rw_reading_cdf`.

What a WCS is
-------------

A World Coordinate System (WCS) is a mapping from the array index along each axis of a data tensor to a physical coordinate on that axis.
The index of each element goes into the WCS mapping, and the coordinate value, such as a time, energy, angle, or frequency, comes out.
Because the mapping is a defined function, you can find the physical value of any element without storing a separate coordinate array for every point.

The WCS concept comes from the Flexible Image Transport System (FITS) standard, which is widely used in astronomy.
The original description of the WCS representation is `Greisen & Calabretta (2002) <https://doi.org/10.1051/0004-6361:20021327>`_, "Representations of world coordinates in FITS."
The FITS standard itself is documented at `fits.gsfc.nasa.gov <https://fits.gsfc.nasa.gov/fits_standard.html>`_.

The same idea applies to space physics data.
An axis can represent any ordered quantity, such as time, energy, pitch angle, or frequency, when its value is a defined function of the index.
Examples include a linear grid, a logarithmic grid, or a lookup table.
The Python implementation of the WCS standard used by ``swxsoc`` is `~astropy.wcs.WCS`.

Components of a vector, such as ``Ex``, ``Ey``, and ``Ez``, are not coordinates along an axis, so they do not belong in a WCS.

For an example of a WCS for a pitch angle distribution, see :ref:`swxdata_spectra_example`.

Choosing where to put your data
-------------------------------

Use the shape of your data to decide which argument your data belongs in:

- **One value per time step** (for example temperature, count rate, or one magnetic or electric field component): add a column to ``timeseries``.
- **Many values per time step, with axes you can describe with a WCS** (for example an energy spectrum with known energy bins): add an `~ndcube.NDCube` to ``spectra``.
- **Many values per time step, with no WCS** (indexed by IDs or categories rather than physical coordinates): add an `~astropy.nddata.NDData` to ``support``.
  Set its ``VAR_TYPE`` attribute to ``"data"`` so that it is written as a time-varying (record-varying) variable.
  See :ref:`swxdata_support_example` for an example.
- **Values that do not change with time** (for example calibration constants or lookup tables): add a `~astropy.units.Quantity` or `~astropy.nddata.NDData` to ``support``.

**Fields instruments** (for example magnetometers and electric field instruments):

- Put each scalar component, such as ``Bx``, ``By``, and ``Bz``, or ``Ex``, ``Ey``, and ``Ez``, in its own ``timeseries`` column.
- Use ``spectra`` only for data whose array axes are ordered coordinates, such as a wave spectrum on a frequency grid.

**Particle instruments** (for example electron and ion spectrometers and energetic particle telescopes):

- Put scalar quantities, such as total count rate or density, in ``timeseries`` columns.
- Put energy- or angle-resolved distributions in ``spectra`` as an `~ndcube.NDCube` if the energy and angle axes can be described by a WCS.
  For example, any combination of pitch angle, azimuth angle, energy bins, species (electron, proton, alpha), and time can be described by a WCS.
  An example with shape ``[time, energy, pitch angle, species]`` is shown in :ref:`swxdata_spectra_example`.
  If axes cannot be described by a WCS, put them in ``support`` as an `~astropy.nddata.NDData`.

Required Metadata
=================

Metadata attributes describe your data so it is understandable by users and to facilitate archiving, searching, and scientific analysis.
Having high quality metadata is important to make your data broadly discoverable and usable by others!

``SWXData`` derives many attributes for you, such as ``Logical_file_id``, ``FILLVAL``, and ``UNITS``.
The tables in the :ref:`schema_information_guide` list every attribute, and which ones are required or derived.

.. _rw_required_global_attrs:

Required global attributes
--------------------------

``SWXData`` cannot be created unless the global metadata includes these three attributes:

.. list-table::
   :header-rows: 1
   :widths: 20 40 40

   * - Attribute
     - Format
     - Example
   * - ``Descriptor``
     - ``SHORTNAME>Long Name`` of the instrument
     - ``EEA>Electron Electrostatic Analyzer``
   * - ``Data_level``
     - ``SHORTNAME>Long Name`` of the data level
     - ``L1>Level 1``
   * - ``Data_version``
     - Version string in the form ``X.Y.Z``
     - ``1.0.0``

You should pass global attributes with the ``meta`` argument of the ``SWXData`` constructor.
Other ISTP-required attributes, such as ``PI_name`` and ``TEXT``, must also be filled in before you submit a file to an archive.
For a full list of required ISTP global attributes, see :ref:`cdf_format_guide` Section 3.1.

Use :py:func:`~swxsoc.swxdata.SWXData.global_attribute_template` to get a `dict` of the global attributes you need to supply.
See the :ref:`global attribute template example <global_attribute_template>` for an example.

Required variable attributes
----------------------------

Every variable needs a ``CATDESC`` (catalog description) attribute, a short human-readable description of the variable.
Use :py:func:`~swxsoc.swxdata.SWXData.measurement_attribute_template` to get a `dict` of other variable attributes you need to supply.
See the :ref:`measurement attribute template example <measurement_attribute_template>` for an example.

For details on both template functions, and on which attributes ``SWXData`` derives, see :ref:`schema_information_guide`.

.. _rw_updating_metadata:

Updating metadata
-----------------

``SWXData`` is mutable, so you can edit metadata after the object is created.
Global attributes are in the :py:attr:`~swxsoc.swxdata.SWXData.meta` `dict`:

    >>> sw_data.meta["PI_name"] = "Dr. Jane Doe"

Variable attributes are in the ``meta`` `dict` of each variable:

    >>> sw_data.timeseries["Bx"].meta.update({"CATDESC": "X component of the magnetic field, GSE"})

When ``timeseries`` is a `dict` of multiple epochs, select the epoch first, for example ``sw_data.timeseries["Epoch"]["Bx"].meta``.

Be careful when you edit derived attributes, because you might make the file non-compliant.

.. _rw_reading_cdf:

Reading a CDF File
==================

Load an existing CDF file into a ``SWXData`` object with :py:func:`~swxsoc.swxdata.SWXData.load`, passing a `~pathlib.Path` to the file.
This example loads a sample file that is included with ``swxsoc``:

.. doctest::

    >>> from pathlib import Path
    >>> import warnings
    >>> from swxsoc.util.exceptions import SWXUserWarning
    >>> sample_file = (
    ...     Path(swxsoc.__file__).parent
    ...     / "data"
    ...     / "sample"
    ...     / "hermes_nms_default_l1_20160322T123031_v0.0.1.cdf"
    ... )
    >>> with warnings.catch_warnings():
    ...     # The sample file was generated in the past, so its stored Generation_date
    ...     # differs from the value SWXData derives when it loads the file (the current date).
    ...     # SWXData warns about this override, which is expected here, so we ignore it for this load only.
    ...     warnings.filterwarnings(
    ...         "ignore", message="Overriding Global Attribute Generation_date", category=SWXUserWarning
    ...     )
    ...     loaded_data = SWXData.load(sample_file)
    >>> loaded_data.meta["Data_version"]
    '0.0.1'

You can then add measurements, update metadata, and save the result to a new CDF file.

Adding Data
===========

You can add data to an existing ``SWXData`` object.
New ``timeseries`` measurements must have the same number of time stamps as the existing ones.

.. _rw_add_measurement:

Add a time-varying scalar measurement with :py:func:`~swxsoc.swxdata.SWXData.add_measurement`:

.. doctest::

    >>> sw_data.add_measurement(
    ...     measure_name="By",
    ...     data=u.Quantity([4, 3, 2, 1], "nT", dtype=np.int16),
    ...     meta={"CATDESC": "Y component of the magnetic field, GSE"},
    ... )

.. _rw_add_column:

Add a column directly to a `~astropy.timeseries.TimeSeries` with :py:meth:`~astropy.table.Table.add_column`, passing a `~astropy.units.Quantity` that has the ``dtype`` you want.
The following example keeps the ``uint16`` dtype:

.. doctest::

    >>> dist_ts = TimeSeries(time_start="2016-03-22T12:30:31", time_delta=[1, 1, 1, 1] * u.s)
    >>> dist_ts.add_column(u.Quantity([1, 2, 3, 4], "km", dtype=np.uint16), name="Distance")
    >>> dist_ts["Distance"].dtype
    dtype('uint16')

Do not wrap the data in a `~astropy.table.Column` with a unit, because the dtype is lost and the column is stored as ``float64``:

.. doctest:: python

    >>> # Stored as float64, not uint16
    >>> from astropy.table import Column
    >>> dist_ts.add_column(Column(name="Distance2", data=u.Quantity([1, 2, 3, 4], "km", dtype=np.uint16)))
    >>> dist_ts["Distance2"].dtype
    dtype('float64')

.. _rw_add_support:

Add data that does not vary with time with :py:func:`~swxsoc.swxdata.SWXData.add_support`:

    >>> sw_data.add_support(
    ...     name="calibration_const",
    ...     data=u.Quantity([1e-1], "keV", dtype=np.float32),
    ...     meta={"CATDESC": "Calibration factor", "VAR_TYPE": "support_data"},
    ... )

.. _rw_add_spectra:

Add higher-dimensional time-varying data with :py:func:`~swxsoc.swxdata.SWXData.add_spectra`, passing an `~ndcube.NDCube`:

    >>> from astropy.wcs import WCS
    >>> from ndcube import NDCube
    >>> sw_data.add_spectra(
    ...     name="example_spectra",
    ...     data=NDCube(data=np.random.random(size=(4, 10)), wcs=WCS(naxis=2), unit="eV"),
    ...     meta={"CATDESC": "Example spectra variable"},
    ... )

Removing Data
=============

Remove a variable by name with :py:func:`~swxsoc.swxdata.SWXData.remove`.
The method checks the ``timeseries`` columns, ``support``, and ``spectra``, so you do not need to know which argument holds the variable.

.. _rw_remove_variable:

Remove a time-varying scalar measurement, a support variable, and a spectra variable by name:

.. doctest::

    >>> sw_data.remove("By")
    >>> "By" in sw_data.timeseries.colnames
    False
    >>> sw_data.remove("calibration_const")
    >>> "calibration_const" in sw_data.support
    False
    >>> sw_data.remove("example_spectra")
    >>> "example_spectra" in sw_data.spectra
    False

If the name is not found, ``remove`` raises a `ValueError`:

.. doctest::

    >>> sw_data.remove("not_a_variable")
    Traceback (most recent call last):
    ...
    ValueError: Data for Measurement not_a_variable not found.

Visualizing Data
================

:py:func:`~swxsoc.swxdata.SWXData.plot` gives a quick look at the data.
By default, each measurement is plotted in its own panel.
Plotting requires ``matplotlib``, which is installed with the ``cdf`` extra.

.. plot::
    :include-source:

    >>> import numpy as np
    >>> import matplotlib.pyplot as plt
    >>> import astropy.units as u
    >>> from astropy.timeseries import TimeSeries
    >>> from swxsoc.swxdata import SWXData
    >>> bx = np.concatenate([[0], np.random.choice(a=[-1, 0, 1], size=1000)]).cumsum(0)
    >>> by = np.concatenate([[0], np.random.choice(a=[-1, 0, 1], size=1000)]).cumsum(0)
    >>> bz = np.concatenate([[0], np.random.choice(a=[-1, 0, 1], size=1000)]).cumsum(0)
    >>> plot_ts = TimeSeries(time_start="2016-03-22T12:30:31", time_delta=3 * u.s, data={"Bx": u.Quantity(bx, "nT", dtype=np.int16)})
    >>> plot_meta = SWXData.global_attribute_template(
    ...     mission_name="HERMES>Heliophysics Environmental and Radiation Measurement Experiment Suite",
    ...     instr_name="NEM>Noise Eliminating Magnetometer Instrument in a Small Integrated System",
    ...     data_level="L1>Level 1",
    ...     version="1.0.0",
    ... )
    >>> plot_data = SWXData(timeseries=plot_ts, meta=plot_meta)
    >>> plot_data.add_measurement(measure_name="By", data=u.Quantity(by, "nT", dtype=np.int16))
    >>> plot_data.add_measurement(measure_name="Bz", data=u.Quantity(bz, "nT", dtype=np.int16))
    >>> fig = plt.figure()
    >>> plot_data.plot() # doctest: +SKIP
    >>> plt.show() # doctest: +SKIP

Writing a CDF File
==================

Write a CDF file with :py:func:`~swxsoc.swxdata.SWXData.save`.
The ``output_path`` argument can be **either a directory or a file path**, and ``save`` returns the path to the new file.

If ``output_path`` is a directory, the file name is built from the ``Logical_file_id`` attribute.
**This is the recommended option**, because ``swxsoc`` generates the logical file ID for you.

.. doctest::

    >>> import tempfile
    >>> with tempfile.TemporaryDirectory() as tmp_dir:
    ...     cdf_file_path = sw_data.save(output_path=tmp_dir)
    >>> Path(cdf_file_path).name
    'hermes_nem_l1_20160322T123031_v1.0.0.cdf'

If ``output_path`` includes a file name, that name replaces the ``Logical_file_id`` in the file name.
**We do not recommend specifying a file name for archived files**, but it is useful for testing.

.. doctest::

    >>> from pathlib import Path
    >>> with tempfile.TemporaryDirectory() as tmp_dir:
    ...     cdf_file_path = sw_data.save(output_path=Path(tmp_dir) / "my_test_file.cdf")
    >>> Path(cdf_file_path).name
    'my_test_file.cdf'

If you do not pass ``output_path``, the file is written to the current working directory.
Set ``overwrite=True`` to replace an existing file with the same name.

Missing data, ``NaN`` values, and masks are written as the CDF ``FILLVAL``, see :ref:`fillval_and_masks`.

.. note::

    **Multi-epoch data:** When a ``SWXData`` object has more than one ``TimeSeries``, variable names can collide in the CDF file's flat list of variables.
    ``swxsoc`` dynamically prefixes a name only when there is a collision when writing the CDF file.
    The original structure is restored when you load the file back into a ``SWXData`` object.
    See section 6 of the :ref:`cdf_format_guide` for details.

Before you share or archive the file, validate it as described in :ref:`cdf_validation`.
