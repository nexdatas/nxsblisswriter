#!/usr/bin/env python
#   This file is part of nexdatas - Tango Server for NeXus data writer
#
#    Copyright (C) 2026 DESY, Jan Kotanski <jkotan@mail.desy.de>
#
#    nexdatas is free software: you can redistribute it and/or modify
#    it under the terms of the GNU General Public License as published by
#    the Free Software Foundation, either version 3 of the License, or
#    (at your option) any later version.
#
#    nexdatas is distributed in the hope that it will be useful,
#    but WITHOUT ANY WARRANTY; without even the implied warranty of
#    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
#    GNU General Public License for more details.
#
#    You should have received a copy of the GNU General Public License
#    along with nexdatas.  If not, see <http://www.gnu.org/licenses/>.
# \package test nexdatas
# \file nxsfile_test.py
# unittests for the NXSFile API
#
import unittest
import os
import sys
import time
import pathlib
import tempfile
import shutil

import numpy as np

from nxsblisswriter.NXSFile import (
    first,
    NXSFile,
    create_nexus_file,
    snapshot_value,
    ALLOWED_NXS_SURFIXES,
    PTH,
)


if sys.version_info > (3,):
    unicode = str
    long = int


# minimal blissdata-scan replacement exposing only the ``info`` mapping
class FakeScan(object):

    # constructor
    # \param info scan info dictionary
    # \param number scan number
    def __init__(self, info, number=1):
        #: (:obj:`dict`) scan info
        self.info = info
        #: (:obj:`int`) scan number
        self.number = number
        #: (:obj:`dict`) scan streams
        self.streams = {}


# minimal tango-like stream set swallowing log messages
class FakeStreams(object):

    def error(self, *args, **kwargs):
        pass

    def warn(self, *args, **kwargs):
        pass

    def info(self, *args, **kwargs):
        pass

    def debug(self, *args, **kwargs):
        pass


# test fixture
class NXSFileTest(unittest.TestCase):

    # constructor
    # \param methodName name of the test method
    def __init__(self, methodName):
        unittest.TestCase.__init__(self, methodName)

        self.seed = long(time.time() * 256)  # use fractional seconds

        self.__streams = FakeStreams()

    # test starter
    # \brief Common set up
    def setUp(self):
        print("\nsetting up...")
        print("SEED = %s" % self.seed)

    # test closer
    # \brief Common tear down
    def tearDown(self):
        print("tearing down ...")

    # Exception tester
    # \param exception expected exception
    # \param method called method
    # \param args list with method arguments
    # \param kwargs dictionary with method arguments
    def myAssertRaise(self, exception, method, *args, **kwargs):
        try:
            error = False
            method(*args, **kwargs)
        except Exception:
            error = True
        self.assertEqual(error, True)

    # first helper test
    # \brief It tests the first() module function
    def test_first(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        # a one-element array returns its only element
        self.assertEqual(first(np.array([5])), 5)
        # a multi-element array is returned unchanged
        multi = np.array([1, 2, 3])
        self.assertTrue(np.array_equal(first(multi), multi))
        # a non-array value is returned unchanged
        self.assertEqual(first(7), 7)
        self.assertEqual(first("text"), "text")

    # module constants test
    # \brief It tests the module level type tables
    def test_constants(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        for suffix in [".nxs", ".h5", ".hdf5", ".nx"]:
            self.assertTrue(suffix in ALLOWED_NXS_SURFIXES)
        for dtype in ["int64", "int32", "float64", "float32", "str"]:
            self.assertTrue(dtype in PTH)

    # links with datasources test
    # \brief It tests links with targets provided by datasources (#70)
    def test_datasource_links(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))
        import h5py

        tmpdir = tempfile.mkdtemp()
        fpath = pathlib.Path(tmpdir) / "links.nxs"
        extfile = os.path.join(tmpdir, "lima_0000.h5")
        with h5py.File(extfile, "w") as fl:
            fl.create_dataset("entry_0000/measurement/data", data=[1, 2, 3])

        xml = """<definition>
<group type="NXentry" name="scan_00012">
 <group type="NXinstrument" name="instrument">
  <group type="NXdetector" name="pilatus">
   <field name="counts" type="NX_INT32"/>
  </group>
 </group>
 <group type="NXdata" name="data">
  <attribute name="signal" type="NX_CHAR">static</attribute>
  <link name="static" target="/scan_00012/instrument/pilatus/counts"/>
  <link name="init_link">
   <strategy mode="INIT"/>
   <datasource type="TANGO" name="det_path">
    <device name="p/det/1" member="attribute"/>
    <record name="DetPath"/>
   </datasource>
  </link>
  <link name="final_link">
   <strategy mode="FINAL"/>
   <datasource type="CLIENT" name="lima_file">
    <record name="lima_file"/>
   </datasource>
  </link>
  <link name="fallback" target="/scan_00012/instrument/pilatus/counts">
   <strategy mode="INIT"/>
   <datasource type="CLIENT" name="missing">
    <record name="missing"/>
   </datasource>
  </link>
  <link name="no_target">
   <strategy mode="INIT"/>
   <datasource type="CLIENT" name="missing2">
    <record name="missing2"/>
   </datasource>
  </link>
 </group>
</group>
</definition>"""
        info = {
            "filename": str(fpath),
            "snapshot": {
                "nxsdatawriter_xmlsettings": {"value": xml},
                "det_path": {"value": "/NXentry/instrument/pilatus/counts",
                             "strategy": "INIT"},
                "lima_file": {
                    "value": "%s://entry_0000/measurement/data" % extfile,
                    "strategy": "FINAL"},
            },
        }
        nxfl = NXSFile(
            FakeScan(info), fpath, self.__streams,
            "/scan_00012:NXentry/instrument:NXinstrument/collection")
        try:
            nxfl.create_file_structure()
            nxfl.write_init_snapshot()
            with h5py.File(str(fpath), "r") as fl:
                data = fl["scan_00012/data"]
                # the signal of NXdata, as in NeXus
                self.assertEqual(data.attrs["signal"], "static")
                self.assertEqual(
                    data.get("init_link", getlink=True).path,
                    "/scan_00012/instrument/pilatus/counts")
                self.assertEqual(
                    data.get("fallback", getlink=True).path,
                    "/scan_00012/instrument/pilatus/counts")
                self.assertEqual(
                    data.get("static", getlink=True).path,
                    "/scan_00012/instrument/pilatus/counts")
                # FINAL links are created at the end of the scan
                self.assertTrue("final_link" not in data)
                self.assertTrue("no_target" not in data)
            nxfl.write_final_snapshot()
            nxfl.close()
            with h5py.File(str(fpath), "r") as fl:
                lnk = fl["scan_00012/data"].get("final_link", getlink=True)
                self.assertTrue(isinstance(lnk, h5py.ExternalLink))
                self.assertEqual(lnk.filename, extfile)
                self.assertEqual(lnk.path, "/entry_0000/measurement/data")
                self.assertEqual(
                    list(fl["scan_00012/data/final_link"][()]), [1, 2, 3])
                self.assertTrue("no_target" not in fl["scan_00012/data"])
        finally:
            shutil.rmtree(tmpdir)

    # cure vmaps test
    # \brief It tests fitting virtual maps to the vds shape (#65)
    def test_cure_vmaps(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        def vm(offset, block=1, count=1, stride=1, total=5, ssel=None):
            vmap = {
                "class": "VirtualDataMap", "filename": "f%s.h5" % offset,
                "path": "/data",
                "view": {"class": "View",
                         "dataspace": {"class": "Simple",
                                       "shape": [total, 2, 3]},
                         "selection": {"offset": [offset, 0, 0],
                                       "block": [block, 2, 3],
                                       "count": [count, 1, 1],
                                       "stride": [stride, 1, 1]}},
                "sourceview": {"class": "View",
                               "dataspace": {"class": "Simple",
                                             "shape": [block * count, 2, 3]}}}
            if ssel:
                vmap["sourceview"]["selection"] = ssel
            return vmap

        cure = NXSFile.cure_vmaps
        vmaps = [vm(i) for i in range(5)]
        # matching and larger shapes are not changed
        self.assertEqual(cure(vmaps, [5, 2, 3]), vmaps)
        self.assertEqual(cure(vmaps, [7, 2, 3]), vmaps)
        self.assertEqual(cure(vmaps, None), vmaps)
        self.assertEqual(cure([], [3, 2, 3]), [])
        # maps beyond the shape are removed
        self.assertEqual(cure(vmaps, [3, 2, 3]), vmaps[:3])
        # a map crossing the shape is shortened with its source
        cured = cure([vm(0, block=4)], [3, 2, 3])
        self.assertEqual(cured[0]["view"]["selection"]["block"], [3, 2, 3])
        self.assertEqual(cured[0]["sourceview"]["selection"],
                         {"offset": [0, 0, 0], "block": [3, 2, 3],
                          "count": [1, 1, 1], "stride": [1, 1, 1]})
        # strided maps are shortened by their counts
        cured = cure([vm(1, count=4, stride=2, total=9,
                         ssel={"offset": [0, 0, 0], "block": [1, 2, 3],
                               "count": [4, 1, 1], "stride": [1, 1, 1]})],
                     [6, 2, 3])
        self.assertEqual(cured[0]["view"]["selection"]["count"], [3, 1, 1])
        self.assertEqual(cured[0]["sourceview"]["selection"]["count"],
                         [3, 1, 1])
        # maps not fitting the frame shape are removed
        self.assertEqual(cure([vm(0)], [5, 2, 2]), [])
        # the given maps are not changed
        self.assertEqual(vmaps, [vm(i) for i in range(5)])

    # cured vds test
    # \brief It tests virtual datasets of shorter scans (#65)
    def test_cured_vds(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))
        import h5py
        from pninexus import nexus, h5cpp

        tmpdir = tempfile.mkdtemp()
        try:
            vmaps = []
            for i in range(4):
                src = os.path.join(tmpdir, "src_%d.h5" % i)
                with h5py.File(src, "w") as fl:
                    fl["data"] = np.full((1, 2, 3), i + 1, dtype="int32")
                vmaps.append({
                    "class": "VirtualDataMap", "filename": src,
                    "path": "/data",
                    "view": {"class": "View",
                             "dataspace": {"class": "Simple",
                                           "shape": [4, 2, 3]},
                             "selection": {"offset": [i, 0, 0],
                                           "block": [1, 2, 3],
                                           "count": [1, 1, 1],
                                           "stride": [1, 1, 1]}},
                    "sourceview": {"class": "View",
                                   "dataspace": {"class": "Simple",
                                                 "shape": [1, 2, 3]}}})
            fpath = pathlib.Path(tmpdir) / "vds.nxs"
            nxfl = NXSFile(FakeScan({}), fpath, self.__streams)
            for npoints in [2, 4, 6]:
                mfile = nexus.create_file(
                    str(fpath), h5cpp.file.AccessFlags.TRUNCATE)
                nxfl.create_vds(
                    mfile.root(), "data", "int32", [npoints, 2, 3],
                    NXSFile.cure_vmaps(vmaps, [npoints, 2, 3]))
                mfile.close()
                with h5py.File(str(fpath), "r") as fl:
                    data = fl["data"]
                    self.assertEqual(data.shape, (npoints, 2, 3))
                    self.assertEqual(
                        [int(data[i, 0, 0]) for i in range(npoints)],
                        [1, 2, 3, 4, 0, 0][:npoints])
        finally:
            shutil.rmtree(tmpdir)

    # channels/labels test
    # \brief It tests the channels and labels cached properties
    def test_channels_labels(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        info = {"datadesc": {
            "c1": {"label": "det one", "name": "d1"},
            "c2": {"label": "mot two", "name": "d2"},
        }}
        nxfl = NXSFile(FakeScan(info), "dummy.nxs", self.__streams)

        self.assertEqual(len(nxfl.channels), 2)
        # spaces in labels are replaced by underscores
        self.assertEqual(nxfl.labels, ("det_one", "mot_two"))
        # the properties are cached - the same object is returned
        self.assertTrue(nxfl.channels is nxfl.channels)
        self.assertTrue(nxfl.labels is nxfl.labels)

    # file structure test
    # \brief It tests create_file_structure and field creation and close
    def test_create_file_structure(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        fd, fname = tempfile.mkstemp(suffix=".nxs")
        os.close(fd)
        os.remove(fname)
        fpath = pathlib.Path(fname)

        # an empty snapshot creates an empty (truncated) nexus file
        scan = FakeScan({"snapshot": {}})
        nxfl = NXSFile(scan, fpath, self.__streams)
        try:
            nxfl.create_file_structure()
            self.assertTrue(fpath.exists())

            from pninexus import h5cpp
            root = nxfl._NXSFile__mfile.root()

            # a scalar string field keeps its value
            grp = h5cpp.node.Group(root, "entry")
            title = nxfl.create_field(grp, "title", "str", value="hello")
            self.assertTrue("hello" in list(title.read()))

            # an extensible integer field starts empty
            data = nxfl.create_field(
                grp, "data", "int64", value=None, shape=[0], chunk=[1])
            self.assertEqual(
                tuple(data.dataspace.current_dimensions), (0,))

            # create_groupfield builds the intermediate NX groups
            mca = nxfl.create_groupfield(
                root,
                ["entry:NXentry", "instrument:NXinstrument",
                 "mca:NXdetector", "data"],
                "float64", value=None, shape=[0, 10], chunk=[1, 10])
            self.assertEqual(len(mca.dataspace.current_dimensions), 2)

            nxfl.close()
            # the file remains on disk, the handle is released
            self.assertTrue(fpath.exists())
            self.assertTrue(nxfl._NXSFile__mfile is None)
        finally:
            if fpath.exists():
                os.remove(fpath)

    # channel attributes test
    # \brief add_attributes skips empty lists, e.g. plot_axes of sardana
    def test_add_attributes_empty_list(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        fd, fname = tempfile.mkstemp(suffix=".nxs")
        os.close(fd)
        os.remove(fname)
        fpath = pathlib.Path(fname)

        nxfl = NXSFile(FakeScan({"snapshot": {}}), fpath, self.__streams)
        try:
            nxfl.create_file_structure()
            root = nxfl._NXSFile__mfile.root()
            data = nxfl.create_groupfield(
                root, ["entry:NXentry", "instrument:NXinstrument",
                       "ct01:NXdetector", "data"],
                "float64", value=None, shape=[0], chunk=[1])

            nxfl.add_attributes(data, {
                "label": "ct01", "name": "ct01", "shape": [],
                "plot_axes": [], "nested": [[]],
                "units": "s", "axes": ["mot01", "mot02"]})

            attrs = data.attributes
            names = [attrs[i].name for i in range(attrs.size)]
            # empty lists have no type, they are skipped
            self.assertTrue("plot_axes" not in names)
            self.assertTrue("nested" not in names)
            # other attributes are written
            self.assertTrue("units" in names)
            self.assertTrue("axes" in names)
            nxfl.close()
        finally:
            if fpath.exists():
                os.remove(fpath)

    # append mode test - regression test for issue #77
    # \brief create_nexus_file opens an existing file so that root exists
    def test_create_nexus_file_append_existing(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        tdir = tempfile.mkdtemp()
        fpath = pathlib.Path(tdir) / "scan.nxs"
        scan = FakeScan({"filename": str(fpath), "snapshot": {}})
        try:
            # the first call creates the file structure
            nxfl1 = create_nexus_file(scan, self.__streams)
            self.assertTrue(nxfl1._NXSFile__mfile is not None)
            nxfl1.close()
            self.assertTrue(fpath.exists())

            # the second call must open the already existing file so that
            # its root is available - without the fix __mfile stayed None
            # and write_init_snapshot() raised
            # "'NoneType' object has no attribute 'root'"
            nxfl2 = create_nexus_file(scan, self.__streams)
            self.assertTrue(nxfl2._NXSFile__mfile is not None)
            nxfl2.write_init_snapshot()
            nxfl2.close()
        finally:
            if fpath.exists():
                os.remove(fpath)
            os.rmdir(tdir)

    # snapshot_value test
    # \brief It tests reading values of snapshot elements
    def test_snapshot_value(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        snapshot = {
            "serialno": {"name": "serialno", "value": "_00012"},
            "novalue": {"name": "novalue"},
            "entry": {"value": "x"},
        }
        self.assertEqual(
            snapshot_value(snapshot, "serialno", ""), "_00012")
        self.assertEqual(snapshot_value(snapshot, "novalue", "d"), "d")
        self.assertEqual(snapshot_value(snapshot, "missing", "d"), "d")
        self.assertEqual(snapshot_value(snapshot, "missing"), None)
        self.assertEqual(snapshot_value({}, "serialno", ""), "")
        self.assertEqual(snapshot_value(None, "serialno", ""), "")
        self.assertEqual(
            snapshot_value({"serialno": "_00012"}, "serialno", ""), "")

    # create_nexus_file test - regression test for issue #106
    # \brief The entry path uses serialno and entryname of the snapshot
    def test_create_nexus_file_snapshot_path(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        tdir = tempfile.mkdtemp()
        fpath = pathlib.Path(tdir) / "scan.nxs"
        path = "/{entryname}{serialno}:NXentry/collection"
        try:
            for snapshot, expected in [
                    ({"serialno": {"value": "_00012"},
                      "entryname": {"value": "scan"}},
                     "/scan_00012:NXentry/collection"),
                    # an element labelled entry is not the entry name
                    ({"entry": {"value": "x"}},
                     "/entry:NXentry/collection"),
                    ({}, "/entry:NXentry/collection")]:
                scan = FakeScan(
                    {"filename": str(fpath), "snapshot": snapshot})
                nxfl = create_nexus_file(scan, self.__streams, path)
                self.assertEqual(
                    nxfl._NXSFile__default_nexus_path, expected)
                nxfl.close()
            # without a snapshot
            scan = FakeScan({"filename": str(fpath)})
            nxfl = create_nexus_file(scan, self.__streams, path)
            self.assertEqual(
                nxfl._NXSFile__default_nexus_path,
                "/entry:NXentry/collection")
            nxfl.close()
        finally:
            if fpath.exists():
                os.remove(fpath)
            os.rmdir(tdir)

    # create_nexus_file test
    # \brief The scan number is used as serialno when requested
    def test_create_nexus_file_serialno_from_scan_number(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        tdir = tempfile.mkdtemp()
        fpath = pathlib.Path(tdir) / "scan.nxs"
        path = "/scan{serialno}:NXentry/collection"
        try:
            for snapshot, flag, expected in [
                    ({}, True, "/scan_00012:NXentry/collection"),
                    ({}, False, "/scan:NXentry/collection"),
                    # the snapshot serialno takes precedence
                    ({"serialno": {"value": "_00099"}}, True,
                     "/scan_00099:NXentry/collection"),
                    ({"serialno": {"value": ""}}, True,
                     "/scan:NXentry/collection")]:
                scan = FakeScan(
                    {"filename": str(fpath), "snapshot": snapshot},
                    number=12)
                nxfl = create_nexus_file(
                    scan, self.__streams, path,
                    serialno_from_scan_number=flag)
                self.assertEqual(
                    nxfl._NXSFile__default_nexus_path, expected)
                nxfl.close()
        finally:
            if fpath.exists():
                os.remove(fpath)
            os.rmdir(tdir)


if __name__ == '__main__':
    unittest.main()
