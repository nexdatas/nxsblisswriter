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
# \file xmlreport_test.py
# unittests for file structures created by pninexus with the nexdatas dialect
#
import os
import shutil
import tempfile
import unittest

import h5py
import numpy as np

from nxsblisswriter.NXSFile import NXSFile, XML_REPORT

try:
    from h5map_test import FakeScan, FakeStream, FakeStreams
except ImportError:
    from .h5map_test import FakeScan, FakeStream, FakeStreams


XML = """<definition>
<group type="NXentry" name="scan_00001">
 <field name="start_time" type="NX_DATE_TIME">
  <strategy mode="INIT"/>
  <datasource type="CLIENT" name="start_time"/>
 </field>
 <group type="NXinstrument" name="instrument">
  <group type="NXdetector" name="pilatus">
   <field name="data" type="NX_UINT32">
    <dimensions rank="2">
     <dim index="1" value="4"/>
     <dim index="2"><datasource type="CLIENT" name="width"/></dim>
    </dimensions>
    <strategy mode="STEP"/>
    <datasource type="CLIENT" name="pilatus"/>
   </field>
   <field name="mask" type="NX_UINT8">
    <dimensions rank="1"><dim index="1"/></dimensions>
    <strategy mode="INIT"/>
    <datasource type="CLIENT" name="mask"/>
   </field>
  </group>
 </group>
 <group type="NXdata" name="data">
  <link name="fallback" target="/scan_00001/instrument/pilatus/data">
   <strategy mode="INIT"/>
   <datasource type="CLIENT" name="data_link"/>
  </link>
 </group>
</group>
</definition>"""


class XMLReportTest(unittest.TestCase):

    def setUp(self):
        self.tdir = tempfile.mkdtemp()
        self.fname = os.path.join(self.tdir, "scan.nxs")
        self.streams = FakeStreams()

    def tearDown(self):
        shutil.rmtree(self.tdir)

    def scan(self, snapshot=None):
        info = {
            "filename": self.fname,
            "datadesc": {
                "pilatus": {
                    "label": "pilatus", "name": "pilatus",
                    "nexus_path":
                    "/scan_00001:NXentry/instrument:NXinstrument"
                    "/pilatus:NXdetector/data"}},
            "snapshot": {
                "nxsdatawriter_xmlsettings": {
                    "value": XML, "dtype": "string",
                    "strategy": "INIT"},
                "start_time": {
                    "value": "2026-11-30T10:00:00", "strategy": "INIT",
                    "dtype": "string",
                    "nexus_path": "/scan_00001:NXentry/start_time"},
                "mask": {
                    "value": [1, 0, 1, 1, 0], "strategy": "INIT",
                    "dtype": "uint8",
                    "nexus_path": "/scan_00001:NXentry/"
                    "instrument:NXinstrument/pilatus:NXdetector/mask"},
                "data_link": {
                    "value": "/scan_00001/instrument/pilatus/mask",
                    "dtype": "string", "strategy": "INIT"},
            },
        }
        if snapshot:
            info["snapshot"].update(snapshot)
        streams = {
            "pilatus": FakeStream(
                [np.arange(40, dtype="uint32").reshape(2, 4, 5),
                 np.arange(40, 60, dtype="uint32").reshape(1, 4, 5)],
                dtype="uint32", shape=(4, 5))}
        return FakeScan(info, streams)

    def write(self, scan, report):
        nxfl = NXSFile(scan, self.fname_path(), self.streams,
                       "/scan_00001:NXentry/instrument:NXinstrument"
                       "/collection")
        nxfl.xml_report = report
        nxfl.create_file_structure()
        nxfl.write_init_snapshot()
        nxfl.prepareChannels()
        with self.assertRaises(Exception):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.write_final_snapshot()
        nxfl.close()

    def fname_path(self):
        import pathlib
        return pathlib.Path(self.fname)

    @unittest.skipUnless(XML_REPORT, "requires python-pninexus with "
                         "create_from_string_with_report")
    def test_nexdatas_dialect(self):
        self.write(self.scan(), True)
        with h5py.File(self.fname, "r") as fl:
            entry = fl["scan_00001"]
            # NX_DATE_TIME is supported
            self.assertEqual(entry["start_time"][()].decode()
                             if isinstance(entry["start_time"][()], bytes)
                             else str(entry["start_time"][()]),
                             "2026-11-30T10:00:00")
            # the STEP field is created by pninexus, its unknown width
            # is fitted to the stream shape
            data = entry["instrument/pilatus/data"]
            self.assertEqual(data.shape, (3, 4, 5))
            self.assertEqual(data.maxshape, (None, None, None))
            self.assertEqual(data.attrs["type"], "NX_UINT32")
            self.assertEqual(data[2].tolist(),
                             np.arange(40, 60).reshape(4, 5).tolist())
            # the INIT field with an unknown length gets the snapshot value
            mask = entry["instrument/pilatus/mask"]
            self.assertEqual(mask[()].tolist(), [1, 0, 1, 1, 0])
            # the link target is provided by its datasource
            self.assertEqual(
                entry["data"].get("fallback", getlink=True).path,
                "/scan_00001/instrument/pilatus/mask")
        errors = [m for m in self.streams.messages if m[0] == "error"]
        self.assertEqual(errors, [])

    @unittest.skipUnless(XML_REPORT, "requires python-pninexus with "
                         "create_from_string_with_report")
    def test_link_fallback_target(self):
        self.write(self.scan({"data_link": {"value": "", "dtype": "string",
                                            "strategy": "INIT"}}), True)
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(
                fl["scan_00001/data"].get("fallback", getlink=True).path,
                "/scan_00001/instrument/pilatus/data")

    def test_cured_xml(self):
        # pninexus without the nexdatas dialect
        self.write(self.scan(), False)
        with h5py.File(self.fname, "r") as fl:
            entry = fl["scan_00001"]
            data = entry["instrument/pilatus/data"]
            self.assertEqual(data.shape, (3, 4, 5))
            self.assertEqual(entry["instrument/pilatus/mask"][()].tolist(),
                             [1, 0, 1, 1, 0])
            self.assertEqual(
                entry["data"].get("fallback", getlink=True).path,
                "/scan_00001/instrument/pilatus/mask")


if __name__ == '__main__':
    unittest.main()
