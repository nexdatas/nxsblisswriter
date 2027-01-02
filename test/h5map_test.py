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
# \file h5map_test.py
# unittests for writing files from blissdata h5maps
#
import base64
import copy
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest

from unittest.mock import MagicMock, patch

import numpy as np
from pninexus import h5cpp, nexus

from nxsblisswriter.H5Map import (
    H5MapWriter,
    item_type,
    decode,
    pth_name,
    select_h5map,
    item_paths,
)
import nxsblisswriter.NXSFile as NXSFileModule
from nxsblisswriter.NXSFile import IndexNoMoreThereError
from nxsblisswriter.NXSFile import (
    create_nexus_file,
    plugin_writer_class, plugin_writer_plugins,
    NXSFile,
    RawEvents,
    reference_source,
    reference_vmap,
)

try:
    import h5py
except ImportError:
    h5py = None

try:
    from blissdata.exceptions import EndOfStream
except ImportError:
    from blissdata.redis_engine.exceptions import EndOfStream


def broken_reads(number, duration=0):
    """ the limits of failed reads in a row """
    return patch.multiple(NXSFileModule, BROKEN_READS=number,
                          BROKEN_READ_TIME=duration)


class FakeScan(object):
    """ blissdata scan replacement
    """

    def __init__(self, info, streams=None, number=1):
        self.info = info
        self.number = number
        self.streams = streams or {}


class FakeData(object):
    """ stream view replacement
    """

    def __init__(self, data):
        self.__data = data

    def get_data(self):
        return self.__data


class FakeCursor(object):
    """ stream cursor replacement returning one chunk per read
    """

    def __init__(self, chunks):
        self.chunks = list(chunks)
        # the position as in the blissdata cursor
        self._ll_index = 0
        self._ll_eos = False
        self._hl_index = 0
        self._hl_eos = False

    def read(self, block=True, timeout=0, last_only=False):
        if self._ll_index >= len(self.chunks):
            raise EndOfStream("end")
        self._ll_index += 1
        return FakeData(self.chunks[self._ll_index - 1])


class FakeStream(object):
    """ blissdata stream replacement
    """

    def __init__(self, chunks, dtype="float64", shape=(), plugin=None):
        self.chunks = chunks
        self.dtype = dtype
        self.shape = shape
        self.plugin = plugin

    def cursor(self):
        return FakeCursor(self.chunks)


class FakeStreams(object):
    """ log collector
    """

    def __init__(self):
        self.messages = []

    def error(self, msg, *args):
        self.messages.append(("error", msg))

    def warn(self, msg, *args):
        self.messages.append(("warn", msg))

    def info(self, msg, *args):
        self.messages.append(("info", msg))

    def debug(self, msg, *args):
        pass


class FakeRefCursor(object):
    """ raw event cursor replacement returning one chunk per read
    """

    def __init__(self, chunks):
        self.chunks = list(chunks)

    def read(self, block=True, timeout=0, last_only=False):
        if not self.chunks:
            raise EndOfStream("end")
        return FakeData(self.chunks.pop(0))


class FakeRefStream(object):
    """ sardana_ref stream of a missing blissdata plugin,
    i.e. its data, dtype and shape cannot be read
    """

    def __init__(self, chunks, info):
        self.chunks = chunks
        self.info = info
        self.plugin = "sardana_ref"

    @property
    def dtype(self):
        raise Exception("missing plugin")

    @property
    def shape(self):
        raise Exception("missing plugin")

    def cursor(self):
        raise Exception("missing plugin")


class FakeEventStream(object):
    """ low level blissdata event stream replacement with expired events
    """

    def __init__(self, events, expired=0, chunk=2):
        self.events = events
        self.expired = expired
        self.chunk = chunk
        self._data_store = None

    def _read_next(self, index, timeout, count):
        index = max(index, self.expired)
        data = self.events[index:index + min(count, self.chunk)]
        eos = index + len(data) >= len(self.events)
        return index, data, eos


class FakePluginStream(object):
    """ high level stream replacement with an event stream
    """

    def __init__(self, event_stream):
        self.event_stream = event_stream


def fake_raw_cursor(stream):
    """ raw cursor of FakeRefStream
    """
    return FakeRefCursor(stream.chunks)


def b64(array):
    """ encodes an array as an inline_b64 data item
    """
    return {
        "type": "inline_b64",
        "dtype": array.dtype.str,
        "shape": list(array.shape),
        "value": base64.b64encode(array.tobytes()).decode(),
    }


def read(root, path):
    """ reads a dataset value
    """
    return root.get_dataset(path).read()


def attr(node, name):
    """ reads an attribute value
    """
    value = node.attributes[name].read()
    if isinstance(value, np.ndarray) and value.shape == (1,):
        value = value[0]
    return value


class H5MapFunctionsTest(unittest.TestCase):

    def test_item_type(self):
        self.assertEqual(item_type({"type": "group"}), "group")
        self.assertEqual(item_type({"type": "soft_link"}), "soft_link")
        self.assertEqual(item_type(3), "dataset")
        self.assertEqual(item_type([1, 2]), "dataset")
        self.assertEqual(item_type({"type": "stream", "stream": "a"}),
                         "dataset")
        self.assertEqual(item_type({"type": "inline", "dtype": "int8",
                                    "value": 1}), "dataset")

    def test_decode(self):
        self.assertEqual(decode(3).dtype, np.int64)
        self.assertEqual(decode([1.5, 2]).dtype, np.float64)
        self.assertEqual(decode(True).dtype, np.bool_)
        self.assertEqual(str(decode("abc")), "abc")
        val = decode({"type": "inline", "dtype": "float32",
                      "value": ["nan", 1.0]})
        self.assertEqual(val.dtype, np.float32)
        self.assertTrue(np.isnan(val[0]))
        arr = np.arange(6, dtype="<u2").reshape(2, 3)
        self.assertTrue(np.array_equal(decode(b64(arr)), arr))
        self.assertRaises(TypeError, decode,
                          {"type": "stream", "stream": "a"})
        self.assertRaises(ValueError, decode,
                          {"type": "compound", "columns": []})

    def test_pth_name(self):
        self.assertEqual(pth_name("int64"), "int64")
        self.assertEqual(pth_name("<u2"), "uint16")
        self.assertEqual(pth_name("<f8"), "float64")
        self.assertEqual(pth_name("float16"), "float32")
        self.assertEqual(pth_name("bool"), "bool")
        self.assertEqual(pth_name(np.array("a").dtype), "str")
        self.assertRaises(ValueError, pth_name, "complex64")

    def test_select_h5map(self):
        h5maps = {"/data/a.nxs": {"type": "group", "attributes": {"x": 1}},
                  "/data/b.h5": {"type": "group"}}
        self.assertEqual(select_h5map(h5maps, ["/data/a.nxs"]),
                         h5maps["/data/a.nxs"])
        self.assertEqual(select_h5map(h5maps, ["/data/../data/b.h5"]),
                         h5maps["/data/b.h5"])
        self.assertEqual(select_h5map(h5maps, ["/data/c.nxs"]), None)
        self.assertEqual(select_h5map({}, ["/data/a.nxs"]), None)
        self.assertEqual(select_h5map(None, ["/data/a.nxs"]), None)

    def test_item_paths(self):
        h5map = {"type": "group", "children": {
            "entry": {"type": "group",
                      "attributes": {"NX_class": "NXentry"},
                      "children": {"title": "scan", "x": {
                          "type": "dataset", "value": 1,
                          "attributes": {"units": "mm"}}}}}}
        self.assertEqual(item_paths(h5map), {
            "/", "/entry", "/entry@NX_class", "/entry/title", "/entry/x",
            "/entry/x@units"})


class H5MapFileTest(unittest.TestCase):

    def setUp(self):
        self.tdir = tempfile.mkdtemp()
        self.fname = os.path.join(self.tdir, "scan.nxs")
        self.streams = FakeStreams()

    def tearDown(self):
        shutil.rmtree(self.tdir)

    def h5map(self):
        return {
            "type": "group",
            "attributes": {"default": "entry"},
            "children": {
                "entry": {
                    "type": "group",
                    "attributes": {"NX_class": "NXentry"},
                    "children": {
                        "title": "ascan mot01 0 1 2 0.1",
                        "counts": [1, 2, 3],
                        "energy": {"type": "dataset", "value": 12.4,
                                   "attributes": {"units": "keV"}},
                        "flag": True,
                        "short": {"type": "inline", "dtype": "int16",
                                  "value": [1, -2]},
                        "image": b64(np.arange(4, dtype="<i4").reshape(
                            2, 2)),
                        "names": ["a", "bc"],
                        "instrument": {
                            "type": "group",
                            "attributes": {"NX_class": "NXinstrument"},
                            "children": {
                                "mot01": {
                                    "type": "dataset",
                                    "value": {"type": "stream",
                                              "stream": "mot01"},
                                    "attributes": {"units": "mm"}},
                                "ct01": {"type": "stream",
                                         "stream": "ct01"},
                            },
                        },
                        "data": {
                            "type": "group",
                            "attributes": {"NX_class": "NXdata",
                                           "signal": "ct01"},
                            "children": {
                                "mot01": {"type": "stream",
                                          "stream": "mot01"},
                                "ct01": {
                                    "type": "soft_link",
                                    "target_path":
                                    "/entry/instrument/ct01"},
                                "ext": {"type": "external_link",
                                        "target_file": "other.h5",
                                        "target_path": "/data"},
                            },
                        },
                    },
                },
            },
        }

    def scan(self, h5map=None, snapshot=None, streams=None):
        info = {"filename": self.fname,
                "h5maps": {self.fname: h5map or self.h5map()}}
        if snapshot is not None:
            info["snapshot"] = snapshot
        return FakeScan(info, streams)

    def open(self):
        fl = nexus.open_file(self.fname, h5cpp.file.AccessFlags.READONLY)
        return fl, fl.root()

    def test_static_tree(self):
        scan = self.scan()
        nxfl = create_nexus_file(scan, self.streams)
        nxfl.close()

        fl, root = self.open()
        try:
            self.assertEqual(attr(root, "default"), "entry")
            entry = root.get_group("entry")
            self.assertEqual(attr(entry, "NX_class"), "NXentry")
            self.assertEqual(read(root, "/entry/title")[0],
                             "ascan mot01 0 1 2 0.1")
            self.assertEqual(list(read(root, "/entry/counts")), [1, 2, 3])
            energy = root.get_dataset("/entry/energy")
            self.assertAlmostEqual(energy.read()[0], 12.4)
            self.assertEqual(attr(energy, "units"), "keV")
            self.assertEqual(bool(read(root, "/entry/flag")[0]), True)
            short = root.get_dataset("/entry/short")
            self.assertEqual(list(short.read()), [1, -2])
            self.assertEqual(short.datatype.size, 2)
            self.assertEqual(read(root, "/entry/image").tolist(),
                             [[0, 1], [2, 3]])
            self.assertEqual(list(read(root, "/entry/names")),
                             ["a", "bc"])
            data = entry.get_group("data")
            self.assertEqual(attr(data, "signal"), "ct01")
            self.assertEqual(str(data.links["ct01"].type()), "SOFT")
            self.assertEqual(str(data.links["ext"].type()), "EXTERNAL")
            # stream datasets are created by prepareChannels
            self.assertFalse(
                entry.get_group("instrument").has_dataset("mot01"))
        finally:
            root.close()
            fl.close()
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])

    def test_stream_datasets(self):
        streams = {
            "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])]),
            "ct01": FakeStream([np.array([[1, 2], [3, 4]]),
                                np.array([[5, 6]])],
                               dtype="int32", shape=(2,)),
        }
        scan = self.scan(streams=streams)
        nxfl = create_nexus_file(scan, self.streams)
        nxfl.prepareChannels()
        self.assertEqual(sorted(ch["label"] for ch in nxfl.channels),
                         ["ct01", "mot01"])
        with self.assertRaises(EndOfStream):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.write_final_snapshot()
        nxfl.close()

        fl, root = self.open()
        try:
            mot = root.get_dataset("/entry/instrument/mot01")
            self.assertEqual(list(mot.read()), [0.0, 0.5, 1.0])
            self.assertEqual(attr(mot, "units"), "mm")
            self.assertEqual(read(root, "/entry/instrument/ct01").tolist(),
                             [[1, 2], [3, 4], [5, 6]])
            # the second location of a stream is a soft link
            data = root.get_group("/entry/data")
            self.assertEqual(str(data.links["mot01"].type()), "SOFT")
            self.assertEqual(list(read(root, "/entry/data/mot01")),
                             [0.0, 0.5, 1.0])
            self.assertEqual(list(read(root, "/entry/data/ct01")[:, 0]),
                             [1, 3, 5])
        finally:
            root.close()
            fl.close()
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])

    def test_stream_copies(self):
        h5map = self.h5map()
        entry = h5map["children"]["entry"]["children"]
        entry["sample"] = {
            "type": "group", "attributes": {"NX_class": "NXsample"},
            "children": {
                "x": {"type": "dataset",
                      "value": {"type": "stream", "stream": "mot01"},
                      "attributes": {"units": "um",
                                     "transformation_type": "translation"}}}}
        streams = {
            "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])]),
            "ct01": FakeStream([np.array([[1, 2], [3, 4]]),
                                np.array([[5, 6]])],
                               dtype="int32", shape=(2,)),
        }
        scan = self.scan(h5map=h5map, streams=streams)
        nxfl = create_nexus_file(scan, self.streams)
        nxfl.prepareChannels()
        with self.assertRaises(EndOfStream):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.write_final_snapshot()
        nxfl.close()

        fl, root = self.open()
        try:
            sample = root.get_group("/entry/sample")
            # a virtual dataset of the stream with its own attributes
            self.assertEqual(str(sample.links["x"].type()), "HARD")
            x = root.get_dataset("/entry/sample/x")
            self.assertEqual(x.creation_list.layout,
                             h5cpp.property.DatasetLayout.VIRTUAL)
            self.assertEqual(list(x.read()), [0.0, 0.5, 1.0])
            self.assertEqual(attr(x, "units"), "um")
            self.assertEqual(attr(x, "transformation_type"),
                             "translation")
            # the first location keeps its attributes
            mot = root.get_dataset("/entry/instrument/mot01")
            self.assertEqual(attr(mot, "units"), "mm")
            # locations without own attributes stay soft links
            data = root.get_group("/entry/data")
            self.assertEqual(str(data.links["mot01"].type()), "SOFT")
        finally:
            root.close()
            fl.close()
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])
        try:
            import h5py
        except ImportError:
            return
        with h5py.File(self.fname, "r") as h5:
            self.assertTrue(h5["/entry/sample/x"].is_virtual)
            self.assertEqual(h5["/entry/sample/x"][()].tolist(),
                             [0.0, 0.5, 1.0])
            self.assertEqual(h5["/entry/sample/x"].attrs["units"], "um")

    def test_string_streams(self):
        h5map = self.h5map()
        entry = h5map["children"]["entry"]["children"]
        entry["instrument"]["children"]["label"] = {
            "type": "stream", "stream": "label"}
        entry["sample"] = {
            "type": "group", "attributes": {"NX_class": "NXsample"},
            "children": {"label": {
                "type": "dataset",
                "value": {"type": "stream", "stream": "label"},
                "attributes": {"long_name": "labels"}}}}
        streams = {
            "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])]),
            "ct01": FakeStream([np.array([[1, 2], [3, 4]]),
                                np.array([[5, 6]])],
                               dtype="int32", shape=(2,)),
            "label": FakeStream([np.array(["a", "bc"]), np.array(["ddd"])],
                                dtype="string"),
        }
        scan = self.scan(h5map=h5map, streams=streams)
        nxfl = create_nexus_file(scan, self.streams)
        nxfl.prepareChannels()
        with self.assertRaises(EndOfStream):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.write_final_snapshot()
        nxfl.close()
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])

        fl, root = self.open()
        try:
            label = root.get_dataset("/entry/instrument/label")
            # an extensible dataset of strings, one per scan point
            self.assertEqual(
                list(label.dataspace.current_dimensions), [3])
            self.assertEqual([str(v.decode() if isinstance(v, bytes)
                                  else v) for v in label.read()],
                             ["a", "bc", "ddd"])
            # other locations of string streams stay soft links
            sample = root.get_group("/entry/sample")
            self.assertEqual(str(sample.links["label"].type()), "SOFT")
        finally:
            root.close()
            fl.close()

    def test_missing_and_skipped_streams(self):
        streams = {"mot01": FakeStream([np.array([1.0])])}
        scan = self.scan(streams=streams)
        scan.info["datadesc"] = {
            "mot01": {"label": "mot01", "name": "mot01",
                      "stream": "sardana_ref"}}
        nxfl = create_nexus_file(scan, self.streams)
        nxfl.prepareChannels()
        # mot01 is a stream reference and ct01 has no stream
        self.assertEqual(nxfl.channels, ())
        nxfl.close()
        self.assertTrue(any("no stream ct01" in m[1]
                            for m in self.streams.messages))

    def test_final_update(self):
        scan = self.scan()
        nxfl = create_nexus_file(scan, self.streams)
        h5map = self.h5map()
        entry = h5map["children"]["entry"]
        children = entry["children"]
        children["end_time"] = "2026-11-28T10:00:00"
        children["title"] = "changed"
        entry["attributes"]["default"] = "data"
        del children["counts"]
        children["instrument"]["children"]["late"] = {
            "type": "stream", "stream": "late"}
        scan.info["h5maps"] = {self.fname: h5map}
        nxfl.write_final_snapshot()
        nxfl.close()

        fl, root = self.open()
        try:
            self.assertEqual(read(root, "/entry/end_time")[0],
                             "2026-11-28T10:00:00")
            self.assertEqual(read(root, "/entry/title")[0], "changed")
            self.assertEqual(attr(root.get_group("entry"), "default"),
                             "data")
            # removed items are kept
            self.assertEqual(list(read(root, "/entry/counts")), [1, 2, 3])
            self.assertFalse(
                root.get_group("/entry/instrument").links.exists("late"))
        finally:
            root.close()
            fl.close()
        self.assertTrue(any("late" in m[1] and m[0] == "warn"
                            for m in self.streams.messages))
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])

    def test_snapshot_items(self):
        snapshot = {
            "default_path": {"value": 1, "dtype": "int64",
                             "strategy": "INIT"},
            "title": {"value": "snapshot title", "dtype": "string",
                      "strategy": "INIT",
                      "nexus_path": "/entry:NXentry/title"},
            "sample": {"value": "water", "dtype": "string",
                       "strategy": "INIT",
                       "nexus_path": "/entry:NXentry/sample:NXsample/name"},
            "end": {"value": 2.5, "dtype": "float64",
                    "strategy": "FINAL",
                    "nexus_path": "/entry:NXentry/end_value"},
        }
        scan = self.scan(snapshot=snapshot)
        nxfl = create_nexus_file(scan, self.streams)
        nxfl.write_init_snapshot()
        nxfl.write_final_snapshot()
        nxfl.close()

        fl, root = self.open()
        try:
            # the h5map provides the title
            self.assertEqual(read(root, "/entry/title")[0],
                             "ascan mot01 0 1 2 0.1")
            self.assertEqual(read(root, "/entry/sample/name")[0], "water")
            self.assertAlmostEqual(read(root, "/entry/end_value")[0], 2.5)
            # no default nexus path layout
            self.assertFalse(root.has_group("scan"))
        finally:
            root.close()
            fl.close()

    def test_xml_precedence(self):
        xml = '<definition><group type="NXentry" name="xmlentry"/>' \
            '</definition>'
        scan = self.scan(snapshot={
            "nxsdatawriter_xmlsettings": {"value": xml}})
        nxfl = create_nexus_file(scan, self.streams)
        nxfl.close()

        fl, root = self.open()
        try:
            self.assertTrue(root.has_group("xmlentry"))
            self.assertFalse(root.has_group("entry"))
        finally:
            root.close()
            fl.close()

    def test_no_h5map_of_file(self):
        scan = FakeScan({"filename": self.fname, "snapshot": {},
                         "h5maps": {"/other/file.h5": self.h5map()}})
        nxfl = create_nexus_file(scan, self.streams)
        nxfl.close()
        fl, root = self.open()
        try:
            self.assertFalse(root.has_group("entry"))
        finally:
            root.close()
            fl.close()
        self.assertTrue(any("no h5map" in m[1]
                            for m in self.streams.messages))

    def test_append_mode(self):
        scan = self.scan()
        create_nexus_file(scan, self.streams).close()
        h5map = self.h5map()
        h5map["children"]["entry2"] = {
            "type": "group", "attributes": {"NX_class": "NXentry"},
            "children": {"title": "second"}}
        scan.info["h5maps"] = {self.fname: h5map}
        create_nexus_file(scan, self.streams).close()
        fl, root = self.open()
        try:
            self.assertEqual(read(root, "/entry2/title")[0], "second")
            self.assertEqual(read(root, "/entry/title")[0],
                             "ascan mot01 0 1 2 0.1")
        finally:
            root.close()
            fl.close()
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])

    def test_virtual_dataset(self):
        src = os.path.join(self.tdir, "src.h5")
        sfl = nexus.create_file(src, h5cpp.file.AccessFlags.TRUNCATE)
        sroot = sfl.root()
        ds = h5cpp.node.Dataset(
            sroot, h5cpp.Path("data"), h5cpp.datatype.kInt64,
            h5cpp.dataspace.Simple((4,)))
        ds.write(np.array([10, 11, 12, 13], dtype="int64"))
        sroot.close()
        sfl.close()

        h5map = {"type": "group", "children": {"vds": {
            "type": "virtual_dataset",
            "dtype": "<i8",
            "shape": [2],
            "attributes": {"units": "counts"},
            "virtual_sources": [{
                "vspace": {"start": [0], "count": [2]},
                "src_file": src,
                "src_dataset": "/data",
                "src_space": {"start": [1], "count": [2]},
            }],
        }}}
        scan = self.scan(h5map=h5map)
        create_nexus_file(scan, self.streams).close()
        fl, root = self.open()
        try:
            vds = root.get_dataset("/vds")
            self.assertEqual(list(vds.read()), [11, 12])
            self.assertEqual(attr(vds, "units"), "counts")
        finally:
            root.close()
            fl.close()
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])

    def test_reference_source(self):
        ev = {"index": 2, "filename": "h5file:///d/a.h5::/data",
              "file_path": "/d/a.h5", "data_path": "/data",
              "data_index": None}
        self.assertEqual(reference_source(ev), ("/d/a.h5", "/data", None))
        # stacked dataset, by data_index or by the event index
        ev = {"index": 2, "file_path": "/d/a.h5", "data_path": "/data",
              "data_index": 5}
        self.assertEqual(reference_source(ev), ("/d/a.h5", "/data", 5))
        ev = {"index": 2}
        self.assertEqual(
            reference_source(ev, {"file_path": "/d/s.h5",
                                  "data_path": "/entry/data"}),
            ("/d/s.h5", "/entry/data", 2))
        # one dataset per frame
        ev = {"index": 3, "file_path": "/d/a.h5",
              "data_path": "/frame_{index}", "data_index": None}
        self.assertEqual(reference_source(ev),
                         ("/d/a.h5", "/frame_3", None))
        ev["data_index"] = 7
        self.assertEqual(reference_source(ev),
                         ("/d/a.h5", "/frame_7", None))
        # no HDF5 references
        for ev in [{}, None, {"index": 0},
                   {"index": 0, "filename": "file:///d/a.tiff",
                    "file_path": "/d/a.tiff", "data_index": None},
                   {"index": 0, "filename": "file:///d/a.h5",
                    "file_path": "/d/a.h5", "data_path": "/data"}]:
            self.assertEqual(reference_source(ev), None, ev)

    def test_raw_events(self):
        events = [{"index": i, "file_path": "/d/%s.h5" % i}
                  for i in range(5)]
        cursor = RawEvents(
            FakePluginStream(FakeEventStream(events, expired=1))).cursor()
        read = []
        with self.assertRaises(EndOfStream):
            for _ in range(10):
                view = cursor.read(block=False)
                if view is not None:
                    read.extend(view.get_data())
        # the expired event is None
        self.assertEqual(read, [None] + events[1:])

    def test_reference_vmap(self):
        vmap = reference_vmap(2, ("/d/a.h5", "/data", None), [4, 3, 2])
        self.assertEqual(vmap["filename"], "/d/a.h5")
        self.assertEqual(vmap["path"], "/data")
        self.assertEqual(vmap["view"]["dataspace"]["shape"], [4, 3, 2])
        self.assertEqual(vmap["view"]["selection"]["offset"], [2, 0, 0])
        self.assertEqual(vmap["view"]["selection"]["block"], [1, 3, 2])
        self.assertEqual(vmap["sourceview"]["dataspace"]["shape"], [3, 2])
        self.assertTrue("selection" not in vmap["sourceview"])
        vmap = reference_vmap(1, ("/d/s.h5", "/data", 5), [4, 3, 2])
        self.assertEqual(vmap["sourceview"]["dataspace"]["shape"],
                         [6, 3, 2])
        self.assertEqual(vmap["sourceview"]["selection"]["offset"],
                         [5, 0, 0])

    def ref_scan(self, events, info=None, chunks=None):
        """ creates a scan with mot01 and a sardana_ref stream twod
        """
        h5map = {"type": "group", "children": {"entry": {
            "type": "group", "attributes": {"NX_class": "NXentry"},
            "children": {
                "mot01": {"type": "stream", "stream": "mot01"},
                "twod": {"type": "dataset",
                         "value": {"type": "stream", "stream": "twod"},
                         "attributes": {"units": "counts"}},
                "data": {"type": "group",
                         "attributes": {"NX_class": "NXdata"},
                         "children": {
                             "twod": {"type": "stream",
                                      "stream": "twod"}}},
            }}}}
        nb = len(events)
        streams = {
            "mot01": FakeStream([np.arange(nb, dtype="float64")]),
            "twod": FakeRefStream(
                chunks or [events],
                info or {"dtype": "float64", "shape": [3, 2],
                         "plugin": "sardana_ref"}),
        }
        return self.scan(h5map=h5map, streams=streams)

    def write_ref_scan(self, scan):
        original = NXSFile.raw_cursor
        NXSFile.raw_cursor = classmethod(lambda cls, st: fake_raw_cursor(st))
        try:
            nxfl = create_nexus_file(scan, self.streams)
            nxfl.prepareChannels()
            with self.assertRaises(EndOfStream):
                for _ in range(5):
                    nxfl._NXSFile__last_write_time = 0
                    nxfl.write_scan_points()
            nxfl.write_final_snapshot()
            nxfl.close()
        finally:
            NXSFile.raw_cursor = original

    def frames(self, nb, dtype="uint16"):
        return [np.full([3, 2], 10 * (i + 1), dtype=dtype) + np.arange(
            6, dtype=dtype).reshape(3, 2) for i in range(nb)]

    def test_reference_vds(self):
        import h5py
        frames = self.frames(5)
        events = []
        # one frame per file, i.e. a per-point sardana ValueRefPattern
        for i in range(2):
            fname = os.path.join(self.tdir, "img_%05d.h5" % i)
            with h5py.File(fname, "w") as fl:
                fl["data"] = frames[i]
            events.append({"index": i,
                           "filename": "h5file://%s::/data" % fname,
                           "file_path": fname, "data_path": "/data",
                           "data_index": None})
        # no data of the point
        events.append({})
        # a stacked dataset
        stacked = os.path.join(self.tdir, "stacked.h5")
        with h5py.File(stacked, "w") as fl:
            fl["entry/data"] = np.stack([frames[3], frames[0]])
            fl["frame_4"] = frames[4]
        events.append({"index": 3, "file_path": stacked,
                       "data_path": "/entry/data", "data_index": 0})
        # one dataset per frame
        events.append({"index": 4, "file_path": stacked,
                       "data_path": "/frame_{index}", "data_index": None})

        # references in two chunks, a frame dtype unknown to the stream
        self.write_ref_scan(
            self.ref_scan(events, chunks=[events[:2], events[2:]]))
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])
        self.assertTrue(any("frames are uint16 [3, 2]" in m[1]
                            for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            vds = fl["entry/twod"]
            self.assertTrue(vds.is_virtual)
            self.assertEqual(vds.shape, (5, 3, 2))
            self.assertEqual(vds.dtype, np.dtype("uint16"))
            self.assertEqual(vds.attrs["units"], "counts")
            for i in [0, 1, 3, 4]:
                self.assertEqual(vds[i].tolist(), frames[i].tolist(), i)
            # fill value
            self.assertEqual(vds[2].tolist(), [[0, 0]] * 3)
            # the second location is a link
            self.assertEqual(fl["entry/data/twod"][4].tolist(),
                             frames[4].tolist())
            self.assertEqual(fl["entry/mot01"][...].tolist(),
                             [0.0, 1.0, 2.0, 3.0, 4.0])

    def test_reference_vds_missing_files(self):
        import h5py
        events = [{"index": i,
                   "filename": "h5file:///nonexisting/img_%d.h5::/data" % i,
                   "file_path": "/nonexisting/img_%d.h5" % i,
                   "data_path": "/data", "data_index": None}
                  for i in range(3)]
        self.write_ref_scan(self.ref_scan(
            events, info={"dtype": "int32", "shape": [3, 2]}))
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])
        with h5py.File(self.fname, "r") as fl:
            vds = fl["entry/twod"]
            self.assertTrue(vds.is_virtual)
            # dtype and shape of the stream info
            self.assertEqual(vds.shape, (3, 3, 2))
            self.assertEqual(vds.dtype, np.dtype("int32"))
            self.assertEqual(
                sorted(src.file_name for src in vds.virtual_sources()),
                ["/nonexisting/img_%d.h5" % i for i in range(3)])

    def test_reference_strings(self):
        import h5py
        events = [{"index": i,
                   "filename": "file:///data/img_%05d.tiff" % i,
                   "file_path": "/data/img_%05d.tiff" % i,
                   "data_index": None}
                  for i in range(3)]
        self.write_ref_scan(self.ref_scan(events))
        self.assertEqual(
            [m for m in self.streams.messages if m[0] == "error"], [])
        with h5py.File(self.fname, "r") as fl:
            ds = fl["entry/twod"]
            self.assertFalse(ds.is_virtual)
            self.assertEqual(
                [v.decode() if isinstance(v, bytes) else v
                 for v in ds[...]],
                ["file:///data/img_%05d.tiff" % i for i in range(3)])
            self.assertEqual(ds.attrs["units"], "counts")

    def test_reference_stream_without_vds_plugin(self):
        scan = self.ref_scan([{"index": 0}])
        nxfl = create_nexus_file(scan, self.streams,
                                 vds_plugins=["lima"])
        self.assertFalse(nxfl.is_ref_stream(scan.streams["twod"]))
        self.assertFalse(nxfl.is_ref_stream(FakeRefStream([], {})))
        nxfl.close()
        nxfl = create_nexus_file(scan, self.streams)
        self.assertTrue(nxfl.is_ref_stream(scan.streams["twod"]))
        self.assertFalse(nxfl.is_ref_stream(scan.streams["mot01"]))
        nxfl.close()


class FakePluginWriter(object):
    """ writer of a blissdata plugin (blissdata >= 2.5) replacement:
    writes the appended data at data_path when the stream is closed
    """

    created = []

    def __init__(self, stream, file_path, data_path, logger=None):
        self.stream = stream
        self.file_path = file_path
        self.data_path = data_path
        self.data = []
        self.flushed = False
        FakePluginWriter.created.append(self)

    def append(self, view):
        self.data.append(np.asarray(view.get_data()))

    def flush(self, file):
        self.flushed = True

    def close(self, file):
        if not self.data:
            return None
        return file.create_dataset(self.data_path,
                                   data=np.concatenate(self.data))


class FakeLinkWriter(FakePluginWriter):
    """ a writer whose item cannot hold attributes, e.g. a link """

    def close(self, file):
        file[self.data_path] = h5py.SoftLink("/entry/title")
        return None


class FakeFailingFlushWriter(FakePluginWriter):
    """ a writer whose flush fails """

    def flush(self, file):
        raise RuntimeError("flush failed")


class FakeFailingClose(object):
    """ an h5cpp file whose close fails after closing """

    def __init__(self, mfile):
        self.mfile = mfile

    def root(self):
        return self.mfile.root()

    def close(self):
        self.mfile.close()
        raise RuntimeError("close failed")


class FakeStringWriter(FakePluginWriter):
    """ a writer of a string dataset """

    def close(self, file):
        return file.create_dataset(
            self.data_path, data=np.array(["a", "b", "c"], dtype=object),
            dtype=h5py.string_dtype())


class FakeBadAppendWriter(FakePluginWriter):
    """ a writer whose append fails from the second view """

    def append(self, view):
        if self.data:
            raise RuntimeError("bad view")
        FakePluginWriter.append(self, view)


class FakeBrokenStream(FakeStream):
    """ a stream of a broken blissdata plugin: its cursor cannot be read
    """

    kind = "broken_plugin"

    def cursor(self):
        cursor = MagicMock()
        cursor.read.side_effect = RuntimeError("broken plugin")
        return cursor


class FakeMissingPluginStream(FakeBrokenStream):
    """ a stream of a missing blissdata plugin: no shape and dtype """

    kind = "missing_plugin"

    def __init__(self):
        self.chunks = []
        self.plugin = "lima2"

    @property
    def shape(self):
        raise RuntimeError("missing plugin")

    @property
    def dtype(self):
        raise RuntimeError("missing plugin")


class FakeBadShapeStream(FakeStream):
    """ a stream whose shape cannot be read """

    @property
    def shape(self):
        raise RuntimeError("no shape")

    @shape.setter
    def shape(self, value):
        pass


class FakeFailingRoot(object):
    """ an h5cpp file whose root cannot be closed """

    def __init__(self, mfile):
        self.mfile = mfile
        self.closed = False

    def root(self):
        root = MagicMock()
        root.close.side_effect = RuntimeError("root close failed")
        return root

    def close(self):
        self.closed = True
        self.mfile.close()


class FakeFlakyStream(FakeStream):
    """ a stream whose cursor fails: ``failures`` reads after the first
    chunk, or always after it for ``failures=None``
    """

    def __init__(self, chunks, failures=None, good=1, **kwargs):
        FakeStream.__init__(self, chunks, **kwargs)
        self.failures = failures
        self.good = good

    def cursor(self):
        cursor = FakeCursor(self.chunks)
        read = cursor.read
        state = {"reads": 0, "failed": 0}

        def flaky(*args, **kwargs):
            state["reads"] += 1
            if state["reads"] > self.good and (
                    self.failures is None or
                    state["failed"] < self.failures):
                state["failed"] += 1
                raise ConnectionError("redis")
            return read(*args, **kwargs)
        cursor.read = flaky
        return cursor


class FakeFailingData(object):
    """ a view whose data cannot be read ``stream.failures`` times, e.g.
    of detector files written later
    """

    def __init__(self, stream, data):
        self.__stream = stream
        self.__data = data

    def get_data(self):
        if self.__stream.failures:
            self.__stream.failures -= 1
            raise OSError("no detector file")
        return self.__data

    def get_references(self):
        # e.g. of lima-like streams
        return self.get_data()


class FakeMovingStream(FakeStream):
    """ a stream whose cursor moves on although its data cannot be read:
    ``failures`` times, in the view (``view=True``) or in get_data
    """

    def __init__(self, chunks, failures, view=True, known=True, **kwargs):
        FakeStream.__init__(self, chunks, **kwargs)
        self.failures = failures
        self.view = view
        self.known = known

    def cursor(self):
        cursor = FakeCursor(self.chunks)
        read = cursor.read

        def moving(*args, **kwargs):
            data = read()
            if cursor._ll_index == 2 and self.failures:
                if self.view:
                    self.failures -= 1
                    raise RuntimeError("no view")
                return FakeFailingData(self, data.get_data())
            return data
        if self.known:
            cursor.read = moving
            return cursor
        # a cursor with other attributes
        other = MagicMock(spec=["read"])
        other.read.side_effect = moving
        return other


class FakeExternalLinkWriter(FakePluginWriter):
    """ a writer of an external link to a file not available yet """

    def close(self, file):
        file[self.data_path] = h5py.ExternalLink("missing.h5", "/data")
        return None


class FakeFailingCloseWriter(FakePluginWriter):
    """ a writer whose close fails """

    def close(self, file):
        raise RuntimeError("close of the writer failed")


class FakePluginModule(object):
    """ plugin module replacement """

    def __init__(self, writer_cls):
        self.writer_cls = writer_cls


@unittest.skipIf(h5py is None, "h5py not available")
class PluginWriterTest(unittest.TestCase):
    """ streams of plugins written by the writers of their blissdata
    plugins (blissdata >= 2.5) """

    # the helpers of H5MapFileTest, without its tests
    h5map = H5MapFileTest.h5map
    scan = H5MapFileTest.scan
    tearDown = H5MapFileTest.tearDown

    def setUp(self):
        H5MapFileTest.setUp(self)
        FakePluginWriter.created = []
        self.plugins = {
            "lima2": FakePluginModule(FakePluginWriter),
            "linked": FakePluginModule(FakeLinkWriter),
            "noflush": FakePluginModule(FakeFailingFlushWriter),
            "strings": FakePluginModule(FakeStringWriter),
            "badappend": FakePluginModule(FakeBadAppendWriter),
            "noclose": FakePluginModule(FakeFailingCloseWriter),
            "external": FakePluginModule(FakeExternalLinkWriter),
            "scan_sequence": FakePluginModule(None),
        }
        patcher = patch.object(
            NXSFileModule, "load_plugin",
            side_effect=lambda name: self.plugins.get(name))
        patcher.start()
        self.addCleanup(patcher.stop)
        # the fake plugins written by their writers, no retry delays
        for name, value in (
                ("PLUGIN_WRITERS", ["lima2", "linked", "noflush", "strings",
                                    "scan_sequence", "badappend",
                                    "noclose", "external"]),
                ("PLUGIN_OPEN_DELAY", 0)):
            patcher = patch.object(NXSFileModule, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def det_h5map(self):
        h5map = self.h5map()
        inst = h5map["children"]["entry"]["children"]["instrument"]
        inst["children"]["det01"] = {
            "type": "dataset",
            "value": {"type": "stream", "stream": "det01"},
            "attributes": {"interpretation": "image", "units": "counts"}}
        return h5map

    def write(self, plugin, h5map=None, before=None, close=None,
              final=None, frames=None, **kwargs):
        if frames is None:
            frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2),
                      np.arange(8, 12, dtype="uint16").reshape(1, 2, 2)]
        streams = {
            "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])]),
            "ct01": FakeStream([np.array([[1, 2], [3, 4]]),
                                np.array([[5, 6]])],
                               dtype="int32", shape=(2,)),
            "det01": FakeStream(frames, dtype="uint16", shape=(2, 2),
                                plugin=plugin),
        }
        scan = self.scan(h5map=h5map or self.det_h5map(), streams=streams)
        nxfl = create_nexus_file(scan, self.streams, **kwargs)
        if before:
            before(nxfl)
        nxfl.prepareChannels()
        with self.assertRaises(EndOfStream):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        if final:
            final(scan)
        nxfl.write_final_snapshot()
        if close:
            close(nxfl)
        else:
            nxfl.close()
        return frames

    def errors(self):
        return [m for m in self.streams.messages if m[0] == "error"]

    def test_plugin_writer_class(self):
        self.assertIs(plugin_writer_class(FakeStream([], plugin="lima2")),
                      FakePluginWriter)
        self.assertIsNone(plugin_writer_class(FakeStream([], plugin="x")))
        self.assertIsNone(plugin_writer_class(FakeStream([])))
        self.assertIsNone(
            plugin_writer_class(FakeStream([], plugin="scan_sequence")))
        with patch.object(NXSFileModule, "load_plugin", None):
            # blissdata < 2.5
            self.assertIsNone(
                plugin_writer_class(FakeStream([], plugin="lima2")))

    def test_native_plugins(self):
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
        self.plugins["lima"] = FakePluginModule(FakePluginWriter)
        self.plugins["default"] = FakePluginModule(FakePluginWriter)
        # native: default streams, vds plugins (lima, ...) and references
        for plugin in ("default", None, "lima", "sardana_ref",
                       "asapo_stream"):
            with self.subTest(plugin=plugin):
                self.assertIsNone(
                    nxfl.plugin_writer(FakeStream([], plugin=plugin)))
        self.assertIs(nxfl.plugin_writer(FakeStream([], plugin="lima2")),
                      FakePluginWriter)
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams,
                       plugin_writers=False)
        self.assertIsNone(nxfl.plugin_writer(FakeStream([], plugin="lima2")))

    def test_plugin_stream(self):
        frames = self.write("lima2")
        self.assertEqual(self.errors(), [])
        writer, = FakePluginWriter.created
        self.assertEqual(writer.data_path, "/entry/instrument/det01")
        self.assertEqual(writer.file_path, self.fname)
        self.assertTrue(writer.flushed)
        with h5py.File(self.fname, "r") as fl:
            det = fl["/entry/instrument/det01"]
            self.assertEqual(det[()].tolist(),
                             np.concatenate(frames).tolist())
            # the attributes of the h5map
            self.assertEqual(det.attrs["interpretation"], "image")
            self.assertEqual(det.attrs["units"], "counts")
            # the other streams written by nxsblisswriter
            self.assertEqual(fl["/entry/instrument/mot01"][()].tolist(),
                             [0.0, 0.5, 1.0])
            self.assertEqual(fl["/entry/instrument/ct01"][()].tolist(),
                             [[1, 2], [3, 4], [5, 6]])

    def test_plugin_without_writer(self):
        # blissdata < 2.5, a plugin without writer_cls, or disabled:
        # written by nxsblisswriter as before
        for plugin, kwargs, mock in (
                ("lima2", {}, True),
                ("scan_sequence", {}, False),
                ("lima2", {"plugin_writers": False}, False)):
            with self.subTest(plugin=plugin, kwargs=kwargs, mock=mock):
                FakePluginWriter.created = []
                if os.path.exists(self.fname):
                    os.remove(self.fname)
                if mock:
                    with patch.object(NXSFileModule, "load_plugin", None):
                        frames = self.write(plugin, **kwargs)
                else:
                    frames = self.write(plugin, **kwargs)
                self.assertEqual(FakePluginWriter.created, [])
                with h5py.File(self.fname, "r") as fl:
                    self.assertEqual(
                        fl["/entry/instrument/det01"][()].tolist(),
                        np.concatenate(frames).tolist())

    def test_existing_dataset(self):
        # e.g. created by the XML configuration: written natively into it
        def create(nxfl):
            root = nxfl._NXSFile__mfile.root()
            nxfl.create_groupfield(
                root, ["", "entry", "instrument", "det01"], "uint16",
                value=None, shape=[0, 2, 2], chunk=[1, 2, 2])
        frames = self.write("lima2", before=create)
        self.assertEqual(FakePluginWriter.created, [])
        self.assertEqual(self.errors(), [])
        self.assertTrue(any("exists" in m[1] for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             np.concatenate(frames).tolist())

    def test_string_list_attributes(self):
        h5map = self.det_h5map()
        det = h5map["children"]["entry"]["children"]["instrument"][
            "children"]["det01"]
        det["attributes"] = {"axes": ["y", "x"], "units": "counts",
                             "long_name": "frames"}
        self.write("lima2", h5map=h5map)
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            attrs = fl["/entry/instrument/det01"].attrs
            self.assertEqual([str(a) for a in attrs["axes"]], ["y", "x"])
            self.assertEqual(attrs["units"], "counts")
            self.assertEqual(attrs["long_name"], "frames")

    def test_description_attributes(self):
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
        with h5py.File(self.fname, "w") as fl:
            dset = fl.create_dataset("d", data=[1, 2])
            nxfl.add_h5py_attributes(
                dset, {"plot_axes": ["mot01", "mot02"], "units": "mm",
                       "empty": [], "label": "x", "scale": 2.5})
            self.assertEqual([str(a) for a in dset.attrs["plot_axes"]],
                             ["mot01", "mot02"])
            self.assertEqual(dset.attrs["units"], "mm")
            self.assertEqual(dset.attrs["scale"], 2.5)
            # empty lists and the channel keys are not written
            self.assertNotIn("empty", dset.attrs)
            self.assertNotIn("label", dset.attrs)
        self.assertEqual(self.errors(), [])

    def test_h5cpp_close_failure(self):
        def close(nxfl):
            nxfl._NXSFile__mfile = FakeFailingClose(nxfl._NXSFile__mfile)
            with self.assertRaises(RuntimeError):
                nxfl.close()
        self.write("lima2", close=close)
        # the file may be still open in hdf5: not opened with h5py, the
        # plugin streams are reported
        writer, = FakePluginWriter.created
        self.assertFalse(writer.flushed)
        self.assertTrue(any("det01" in m[1] and "not written" in m[1]
                            for m in self.errors()))
        with h5py.File(self.fname, "r") as fl:
            self.assertNotIn("/entry/instrument/det01", fl)

    def test_further_locations(self):
        h5map = self.det_h5map()
        entry = h5map["children"]["entry"]["children"]
        entry["data"]["children"]["det01"] = {
            "type": "dataset",
            "value": {"type": "stream", "stream": "det01"},
            "attributes": {"interpretation": "image"}}
        entry["data"]["children"]["frames"] = {
            "type": "stream", "stream": "det01"}
        frames = self.write("lima2", h5map=h5map)
        self.assertEqual(self.errors(), [])
        self.assertEqual(len(FakePluginWriter.created), 1)
        with h5py.File(self.fname, "r") as fl:
            # with its own attributes: a virtual dataset
            vds = fl["/entry/data/det01"]
            self.assertTrue(vds.is_virtual)
            self.assertEqual(vds.attrs["interpretation"], "image")
            self.assertEqual(vds[()].tolist(),
                             np.concatenate(frames).tolist())
            # without attributes: a soft link
            link = fl.get("/entry/data/frames", getlink=True)
            self.assertIsInstance(link, h5py.SoftLink)
            self.assertEqual(link.path, "/entry/instrument/det01")
            self.assertEqual(fl["/entry/data/frames"].shape, (3, 2, 2))

    def test_failing_flush(self):
        frames = self.write("noflush")
        self.assertTrue(any("flush" in m[1] for m in self.errors()))
        # close is called also after a failing flush
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             np.concatenate(frames).tolist())

    def write_datadesc(self, channels, before=None, filename=None):
        """ writes a scan with channel descriptions, without h5map """
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2),
                  np.arange(8, 12, dtype="uint16").reshape(1, 2, 2)]
        info = {"filename": filename or self.fname, "datadesc": channels}
        streams = {"det01": FakeStream(frames, dtype="uint16",
                                       shape=(2, 2), plugin="lima2")}
        nxfl = create_nexus_file(FakeScan(info, streams), self.streams)
        if before:
            before(nxfl)
        nxfl.prepareChannels()
        with self.assertRaises(EndOfStream):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.write_final_snapshot()
        nxfl.close()
        self.assertEqual(
            [m for m in self.errors()
             if "create_file_structure" not in m[1]], [])
        return np.concatenate(frames).tolist()

    @classmethod
    def channels(cls, attrs=None):
        return {
            "c1": {"label": "det01", "name": "det01",
                   "nexus_path": "/entry:NXentry/instrument:NXinstrument/"
                   "det01", "units": "counts"},
            "c2": dict({"label": "det01", "name": "det01b",
                        "nexus_path": "/entry:NXentry/data:NXdata/det01"},
                       **(attrs or {}))}

    @classmethod
    def create(cls, path):
        """ a dataset of a path, e.g. created by the XML configuration """
        def create(nxfl):
            root = nxfl._NXSFile__mfile.root()
            nxfl.create_groupfield(
                root, path.split("/"), "uint16", value=None,
                shape=[0, 2, 2], chunk=[1, 2, 2])
        return create

    def test_same_label_soft_link(self):
        frames = self.write_datadesc(self.channels())
        self.assertEqual(len(FakePluginWriter.created), 1)
        with h5py.File(self.fname, "r") as fl:
            # groups of the nexus path without the class suffixes
            self.assertNotIn("entry:NXentry", fl)
            self.assertEqual(fl["/entry/data"].attrs["NX_class"], "NXdata")
            link = fl.get("/entry/data/det01", getlink=True)
            self.assertIsInstance(link, h5py.SoftLink)
            self.assertEqual(link.path, "/entry/instrument/det01")
            self.assertEqual(fl["/entry/data/det01"][()].tolist(), frames)

    def test_same_label_existing_first(self):
        # the first location exists: the stream is written natively
        frames = self.write_datadesc(
            self.channels(),
            before=self.create("/entry:NXentry/instrument:NXinstrument/"
                               "det01"))
        self.assertEqual(FakePluginWriter.created, [])
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             frames)
            self.assertEqual(fl["/entry/data/det01"][()].tolist(), frames)

    def test_same_label_existing_second(self):
        # the second location exists: a virtual dataset instead of it
        frames = self.write_datadesc(
            self.channels(),
            before=self.create("/entry:NXentry/data:NXdata/det01"))
        self.assertEqual(len(FakePluginWriter.created), 1)
        with h5py.File(self.fname, "r") as fl:
            vds = fl["/entry/data/det01"]
            self.assertTrue(vds.is_virtual)
            self.assertEqual(vds[()].tolist(), frames)

    def test_relative_file_name(self):
        cwd = os.getcwd()
        os.chdir(self.tdir)
        self.addCleanup(os.chdir, cwd)
        self.write_datadesc(self.channels(), filename="scan.nxs")
        writer, = FakePluginWriter.created
        self.assertTrue(os.path.isabs(writer.file_path))
        self.assertEqual(os.path.realpath(writer.file_path),
                         os.path.realpath(self.fname))
        with h5py.File(self.fname, "r") as fl:
            self.assertIn("/entry/instrument/det01", fl)

    def test_final_h5map(self):
        # h5map changes at the end of the scan: no warning for the plugin
        # dataset, the final attributes on it
        def final(scan):
            # a new version of the h5map, as in the scan info of BLISS
            h5map = copy.deepcopy(scan.info["h5maps"][self.fname])
            scan.info["h5maps"][self.fname] = h5map
            inst = h5map["children"]["entry"]["children"]["instrument"]
            inst["children"]["det01"]["attributes"] = {
                "interpretation": "spectrum", "units": "counts"}
            inst["children"]["end_reason"] = "SUCCESS"
        self.write("lima2", final=final)
        self.assertEqual(self.errors(), [])
        self.assertFalse(any("added after the scan start" in m[1]
                             for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            det = fl["/entry/instrument/det01"]
            self.assertEqual(det.attrs["interpretation"], "spectrum")
            self.assertEqual(fl["/entry/instrument/end_reason"][()],
                             b"SUCCESS")

    def test_h5py_value(self):
        # bytes decoded, also in object arrays, not their repr
        self.assertEqual(NXSFile.h5py_value(np.array([b"y", "x"],
                                                     dtype=object)).tolist(),
                         ["y", "x"])
        self.assertEqual(NXSFile.h5py_value(b"abc"), "abc")
        # a single bytes value of an object array
        self.assertEqual(
            NXSFile.h5py_value(np.array(b"y", dtype=object)), "y")
        self.assertEqual(NXSFile.h5py_value(np.array([b"a", b"b"])).tolist(),
                         ["a", "b"])
        self.assertEqual(
            NXSFile.h5py_value(np.array([["a", "b"], ["c", "d"]])).shape,
            (2, 2))
        self.assertEqual(NXSFile.h5py_value([1, 2]).tolist(), [1, 2])
        self.assertEqual(NXSFile.h5py_value(2.5), 2.5)

    def test_same_label_twice(self):
        # channel descriptions without h5map: one writer, a further path
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2),
                  np.arange(8, 12, dtype="uint16").reshape(1, 2, 2)]
        info = {"filename": self.fname, "datadesc": {
            "c1": {"label": "det01", "name": "det01",
                   "nexus_path": "/entry:NXentry/instrument:NXinstrument/"
                   "det01", "units": "counts"},
            "c2": {"label": "det01", "name": "det01b",
                   "nexus_path": "/entry:NXentry/data:NXdata/det01",
                   "interpretation": "image"}}}
        streams = {"det01": FakeStream(frames, dtype="uint16",
                                       shape=(2, 2), plugin="lima2")}
        nxfl = create_nexus_file(FakeScan(info, streams), self.streams)
        nxfl.prepareChannels()
        with self.assertRaises(EndOfStream):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.write_final_snapshot()
        nxfl.close()
        # a file without XML configuration and h5map is reported
        self.assertEqual(
            [m for m in self.errors()
             if "create_file_structure" not in m[1]], [])
        self.assertEqual(len(FakePluginWriter.created), 1)
        with h5py.File(self.fname, "r") as fl:
            det = fl["/entry/instrument/det01"]
            self.assertEqual(det[()].tolist(),
                             np.concatenate(frames).tolist())
            self.assertEqual(det.attrs["units"], "counts")
            vds = fl["/entry/data/det01"]
            self.assertTrue(vds.is_virtual)
            self.assertEqual(vds.attrs["interpretation"], "image")
            self.assertEqual(vds[()].tolist(),
                             np.concatenate(frames).tolist())

    def second_location(self, attributes=None):
        h5map = self.det_h5map()
        entry = h5map["children"]["entry"]["children"]
        entry["data"]["children"]["det01"] = {
            "type": "dataset",
            "value": {"type": "stream", "stream": "det01"},
            "attributes": attributes or {}}
        return h5map

    def test_string_copy(self):
        # strings stay soft links, also with attributes
        self.write("strings",
                   h5map=self.second_location({"interpretation": "x"}))
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            link = fl.get("/entry/data/det01", getlink=True)
            self.assertIsInstance(link, h5py.SoftLink)
            self.assertEqual(
                fl["/entry/data/det01"].asstr()[()].tolist(),
                ["a", "b", "c"])

    def test_failing_virtual_dataset(self):
        # the soft link back when the virtual dataset cannot be created
        with patch.object(h5py.File, "create_virtual_dataset",
                          side_effect=RuntimeError("no vds")):
            frames = self.write(
                "lima2", h5map=self.second_location({"interpretation": "x"}))
        self.assertTrue(any("no vds" in m[1] for m in self.errors()))
        with h5py.File(self.fname, "r") as fl:
            link = fl.get("/entry/data/det01", getlink=True)
            self.assertIsInstance(link, h5py.SoftLink)
            self.assertEqual(fl["/entry/data/det01"][()].tolist(),
                             np.concatenate(frames).tolist())

    def test_existing_link(self):
        # a dangling soft link at the path: written by nxsblisswriter
        def link(nxfl):
            root = nxfl._NXSFile__mfile.root()
            inst = root.get_group("entry").get_group("instrument")
            h5cpp.node.link(target=h5cpp.Path("/entry/missing"),
                            link_base=inst, link_path=h5cpp.Path("det01"))
        self.write("lima2", before=link)
        self.assertEqual(FakePluginWriter.created, [])
        self.assertTrue(any("exists" in m[1] for m in self.streams.messages))

    def test_final_attributes_of_copy(self):
        # no attributes at the scan start, units in the final h5map
        def final(scan):
            h5map = copy.deepcopy(scan.info["h5maps"][self.fname])
            scan.info["h5maps"][self.fname] = h5map
            h5map["children"]["entry"]["children"]["data"]["children"][
                "det01"]["attributes"] = {"units": "counts"}
        frames = self.write("lima2", h5map=self.second_location(),
                            final=final)
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            vds = fl["/entry/data/det01"]
            self.assertTrue(vds.is_virtual)
            self.assertEqual(vds.attrs["units"], "counts")
            self.assertEqual(vds[()].tolist(),
                             np.concatenate(frames).tolist())

    def test_no_data_no_dangling_link(self):
        # a writer without data: no soft link to nothing
        self.write("lima2", h5map=self.second_location(), frames=[])
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/data/det01", getlink=True))
        self.assertTrue(any("no data" in m[1] for m in self.streams.messages))

    def test_description_attributes_as_native(self):
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
        with h5py.File(self.fname, "w") as fl:
            dset = fl.create_dataset("d", data=[1, 2])
            nxfl.add_h5py_attributes(
                dset, {"plot_axes": [[]], "offset": None, "info": {"a": 1},
                       "units": "mm"})
            self.assertEqual(sorted(dset.attrs), ["units"])
        self.assertEqual(self.errors(), [])

    def test_broken_plugin_writer(self):
        def broken(name):
            raise ImportError("no lima2 writer")
        with patch.object(NXSFileModule, "load_plugin", side_effect=broken):
            self.assertIsNone(plugin_writer_class(
                FakeStream([], plugin="lima2"), self.streams))
        self.assertTrue(any("no lima2 writer" in m[1]
                            for m in self.streams.messages))

    def test_writer_without_node(self):
        self.write("linked")
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            link = fl.get("/entry/instrument/det01", getlink=True)
            self.assertIsInstance(link, h5py.SoftLink)

    def test_broken_location_continues(self):
        # one broken further location does not stop the other ones
        h5map = self.second_location({"interpretation": "x"})
        entry = h5map["children"]["entry"]["children"]
        entry["data"]["children"]["frames"] = {
            "type": "dataset",
            "value": {"type": "stream", "stream": "det01"},
            "attributes": {"interpretation": "y"}}
        original = NXSFile.write_plugin_copy

        def broken(nxfl, fl, cp, node):
            if cp["h5path"] == "/entry/data/det01":
                raise RuntimeError("broken location")
            return original(nxfl, fl, cp, node)
        with patch.object(NXSFile, "write_plugin_copy", autospec=True,
                          side_effect=broken):
            frames = self.write("lima2", h5map=h5map)
        self.assertTrue(any("broken location" in m[1]
                            for m in self.errors()))
        with h5py.File(self.fname, "r") as fl:
            vds = fl["/entry/data/frames"]
            self.assertTrue(vds.is_virtual)
            self.assertEqual(vds.attrs["interpretation"], "y")
            self.assertEqual(vds[()].tolist(),
                             np.concatenate(frames).tolist())

    def test_h5py_open_failure(self):
        # the plugin streams cannot be written: no dangling soft links
        with patch.object(NXSFileModule.h5py, "File",
                          side_effect=OSError("locked")):
            self.write("lima2", h5map=self.second_location())
        self.assertTrue(any("det01" in m[1] and "not written" in m[1]
                            and "locked" in m[1] for m in self.errors()))
        self.assertTrue(any("/entry/data/det01 removed" in m[1]
                            for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/data/det01", getlink=True))

    def test_h5cpp_close_failure_links(self):
        # the dangling soft links are named in the error
        def close(nxfl):
            nxfl._NXSFile__mfile = FakeFailingClose(nxfl._NXSFile__mfile)
            with self.assertRaises(RuntimeError):
                nxfl.close()
        self.write("lima2", h5map=self.second_location(), close=close)
        self.assertTrue(any("/entry/data/det01" in m[1]
                            and "no data" in m[1] for m in self.errors()))

    def test_existing_copy_kept_on_vds_failure(self):
        # an existing dataset at a further location, e.g. of the XML
        # configuration, is kept when the virtual dataset fails
        def fill(nxfl):
            self.create("/entry:NXentry/data:NXdata/det01")(nxfl)
            root = nxfl._NXSFile__mfile.root()
            root.get_group("entry").get_group("data").get_dataset(
                "det01").attributes.create(
                    "origin", h5cpp.datatype.kVariableString).write("xml")
        with patch.object(h5py.File, "create_virtual_dataset",
                          side_effect=RuntimeError("no vds")):
            self.write("lima2", h5map=self.second_location(), before=fill)
        self.assertTrue(any("no vds" in m[1] for m in self.errors()))
        with h5py.File(self.fname, "r") as fl:
            dset = fl["/entry/data/det01"]
            self.assertIsInstance(fl.get("/entry/data/det01",
                                         getlink=True), h5py.HardLink)
            self.assertFalse(dset.is_virtual)
            self.assertEqual(dset.attrs["origin"], "xml")
            self.assertEqual([n for n in fl["/entry/data"] if "nxs" in n],
                             [])

    def test_existing_copy_replaced(self):
        # an existing dataset at a further location: a virtual dataset,
        # no temporary items left
        frames = self.write(
            "lima2", h5map=self.second_location(),
            before=self.create("/entry:NXentry/data:NXdata/det01"))
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            vds = fl["/entry/data/det01"]
            self.assertTrue(vds.is_virtual)
            self.assertEqual(vds[()].tolist(),
                             np.concatenate(frames).tolist())
            self.assertEqual([n for n in fl["/entry/data"] if "nxs" in n],
                             [])

    def test_channel_of_other_stream(self):
        # a channel not read by write_scan_points gets no plugin writer
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2)]
        info = {"filename": self.fname, "datadesc": {
            "c1": {"label": "det01", "name": "det01", "stream": "xyz",
                   "nexus_path": "/entry:NXentry/instrument:NXinstrument/"
                   "det01"},
            "c2": {"label": "mot01", "name": "mot01",
                   "nexus_path": "/entry:NXentry/data:NXdata/mot01"}}}
        streams = {
            "det01": FakeStream(frames, dtype="uint16", shape=(2, 2),
                                plugin="lima2"),
            "mot01": FakeStream([np.array([0.0, 0.5])])}
        nxfl = create_nexus_file(FakeScan(info, streams), self.streams)
        nxfl.prepareChannels()
        with self.assertRaises(EndOfStream):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.write_final_snapshot()
        nxfl.close()
        self.assertEqual(FakePluginWriter.created, [])
        with h5py.File(self.fname, "r") as fl:
            # natively as before: an empty dataset
            self.assertEqual(fl["/entry/instrument/det01"].shape,
                             (0, 2, 2))

    def test_dangling_parent_link(self):
        # a parent group of the path is a dangling soft link
        def link(nxfl):
            root = nxfl._NXSFile__mfile.root()
            if root.has_group("entry"):
                entry = root.get_group("entry")
            else:
                entry = h5cpp.node.Group(root, "entry")
            h5cpp.node.link(target=h5cpp.Path("/entry/dets"),
                            link_base=entry,
                            link_path=h5cpp.Path("detectors"))
        channels = {"c1": {
            "label": "det01", "name": "det01",
            "nexus_path": "/entry:NXentry/detectors:NXcollection/det01"}}
        frames = self.write_datadesc(channels, before=link)
        self.assertEqual(len(FakePluginWriter.created), 1)
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/dets"].attrs["NX_class"],
                             "NXcollection")
            self.assertEqual(fl["/entry/detectors/det01"][()].tolist(),
                             frames)

    def test_final_h5map_without_attributes(self):
        # the final h5map without the attributes of the stream: the
        # attributes of the scan start are kept
        def final(scan):
            h5map = copy.deepcopy(scan.info["h5maps"][self.fname])
            scan.info["h5maps"][self.fname] = h5map
            inst = h5map["children"]["entry"]["children"]["instrument"]
            del inst["children"]["det01"]["attributes"]
            data = h5map["children"]["entry"]["children"]["data"]
            data["children"]["det01"] = {
                "type": "soft_link",
                "target_path": "/entry/instrument/det01"}
        self.write("lima2", final=final,
                   h5map=self.second_location({"interpretation": "x"}))
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            det = fl["/entry/instrument/det01"]
            self.assertEqual(det.attrs["units"], "counts")
            self.assertEqual(fl["/entry/data/det01"].attrs[
                "interpretation"], "x")

    def test_plugin_writer_plugins(self):
        with patch.object(NXSFileModule, "PLUGIN_WRITERS", ["lima2"]):
            self.assertEqual(plugin_writer_plugins(True), ["lima2"])
        self.assertEqual(plugin_writer_plugins(False), [])
        self.assertEqual(plugin_writer_plugins([]), [])
        self.assertEqual(plugin_writer_plugins(None), [])
        self.assertEqual(plugin_writer_plugins("x"), ["x"])
        self.assertEqual(plugin_writer_plugins(["x", "", "*"]), ["x", "*"])
        # none, e.g. of a tango property which cannot be empty
        self.assertEqual(plugin_writer_plugins(["none"]), [])
        self.assertEqual(plugin_writer_plugins(["None", " "]), [])
        self.assertEqual(plugin_writer_plugins("none"), [])
        # separated by commas or spaces, without duplicates
        self.assertEqual(plugin_writer_plugins("lima2,lima"),
                         ["lima2", "lima"])
        self.assertEqual(plugin_writer_plugins(["lima2, lima", "x lima2"]),
                         ["lima2", "lima", "x"])
        self.assertEqual(plugin_writer_plugins("none, "), [])

    def test_plugin_writers_list(self):
        # a plugin which is not in the list: written natively
        frames = self.write("lima2", plugin_writers=["other"])
        self.assertEqual(FakePluginWriter.created, [])
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             np.concatenate(frames).tolist())
        # all plugins
        os.remove(self.fname)
        self.write("lima2", plugin_writers=["*"])
        self.assertEqual(len(FakePluginWriter.created), 1)
        # the default list without the fake plugins
        os.remove(self.fname)
        FakePluginWriter.created = []
        with patch.object(NXSFileModule, "PLUGIN_WRITERS", ["lima2"]):
            self.write("strings")
        self.assertEqual(FakePluginWriter.created, [])

    def test_h5py_open_retry(self):
        # the file shortly opened by another program: written after retries
        original = h5py.File
        attempts = []

        def locked(*args, **kwargs):
            attempts.append(args)
            if len(attempts) < 3:
                raise OSError("locked")
            return original(*args, **kwargs)
        with patch.object(NXSFileModule.h5py, "File", side_effect=locked), \
                patch.object(NXSFileModule, "is_locked", return_value=True):
            frames = self.write("lima2")
        self.assertEqual(len(attempts), 3)
        self.assertEqual(self.errors(), [])
        self.assertTrue(any("attempt 2 of" in m[1]
                            for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             np.concatenate(frames).tolist())

    def test_existing_copy_attributes(self):
        # the attributes of an existing dataset kept on its virtual dataset
        def fill(nxfl):
            self.create("/entry:NXentry/data:NXdata/det01")(nxfl)
            root = nxfl._NXSFile__mfile.root()
            dset = root.get_group("entry").get_group("data").get_dataset(
                "det01")
            for name, value in (("origin", "xml"), ("units", "xml")):
                dset.attributes.create(
                    name, h5cpp.datatype.kVariableString).write(value)
        self.write("lima2", before=fill,
                   h5map=self.second_location({"units": "counts"}))
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            vds = fl["/entry/data/det01"]
            self.assertTrue(vds.is_virtual)
            self.assertEqual(vds.attrs["origin"], "xml")
            # the h5map attributes overwrite the old ones
            self.assertEqual(vds.attrs["units"], "counts")

    def test_append_failure(self):
        # no more views after the first failure, the dataset is reported
        frames = self.write("badappend")
        errors = [m for m in self.errors() if "bad view" in m[1]]
        self.assertEqual(len(errors), 1)
        self.assertTrue(any(m[0] == "warn" and "incomplete" in m[1]
                            for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             frames[0].tolist())

    def datadesc_scan(self, channels, streams, snapshot=None, passes=5):
        info = {"filename": self.fname, "datadesc": channels}
        if snapshot is not None:
            info["snapshot"] = snapshot
        nxfl = create_nexus_file(FakeScan(info, streams), self.streams)
        # as ScanWriter
        nxfl.write_init_snapshot()
        nxfl.prepareChannels()
        with self.assertRaises(EndOfStream):
            for _ in range(passes):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.write_final_snapshot()
        nxfl.close()
        return nxfl

    def test_skipped_channel_first(self):
        # a channel of another stream does not decide the writing
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2)]
        for order in ((0, 1), (1, 0)):
            with self.subTest(order=order):
                if os.path.exists(self.fname):
                    os.remove(self.fname)
                FakePluginWriter.created = []
                chs = [
                    {"label": "det01", "name": "det01x", "stream": "xyz",
                     "nexus_path": "/entry:NXentry/other:NXcollection/"
                     "det01"},
                    {"label": "det01", "name": "det01",
                     "nexus_path": "/entry:NXentry/instrument:"
                     "NXinstrument/det01"}]
                self.datadesc_scan(
                    {"c%s" % i: chs[i] for i in order},
                    {"det01": FakeStream(frames, dtype="uint16",
                                         shape=(2, 2), plugin="lima2")})
                self.assertEqual(len(FakePluginWriter.created), 1)
                with h5py.File(self.fname, "r") as fl:
                    self.assertEqual(
                        fl["/entry/instrument/det01"][()].tolist(),
                        frames[0].tolist())
                    self.assertEqual(fl["/entry/other/det01"].shape,
                                     (0, 2, 2))

    def test_broken_plugin_stream(self):
        # no writer of a broken plugin stream, the other channels written
        self.datadesc_scan(
            {"c1": {"label": "det01", "name": "det01",
                    "nexus_path": "/entry:NXentry/instrument:NXinstrument/"
                    "det01"},
             "c2": {"label": "mot01", "name": "mot01",
                    "nexus_path": "/entry:NXentry/data:NXdata/mot01"}},
            {"det01": FakeBrokenStream([], dtype="uint16", shape=(2, 2),
                                       plugin="lima2"),
             "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])])})
        self.assertEqual(FakePluginWriter.created, [])
        # one error, also in the scan errors
        broken = [m for m in self.errors() if "broken_plugin" in m[1]]
        self.assertEqual(len(broken), 1)
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/data/mot01"][()].tolist(),
                             [0.0, 0.5, 1.0])

    def test_existing_soft_link_to_target(self):
        # a soft link of the configuration to the plugin dataset
        def link(nxfl):
            root = nxfl._NXSFile__mfile.root()
            data = root.get_group("entry").get_group("data")
            h5cpp.node.link(target=h5cpp.Path("/entry/instrument/det01"),
                            link_base=data, link_path=h5cpp.Path("det01"))
        frames = self.write("lima2", h5map=self.second_location(),
                            before=link)
        self.assertEqual(self.errors(), [])
        self.assertFalse(any("not a location" in m[1]
                             for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/data/det01"][()].tolist(),
                             np.concatenate(frames).tolist())

    def test_final_h5map_replaces_attributes(self):
        # attributes given in the final h5map replace the start ones
        def final(scan):
            h5map = copy.deepcopy(scan.info["h5maps"][self.fname])
            scan.info["h5maps"][self.fname] = h5map
            inst = h5map["children"]["entry"]["children"]["instrument"]
            inst["children"]["det01"]["attributes"] = {"unit": "counts"}
        self.write("lima2", final=final)
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            det = fl["/entry/instrument/det01"]
            self.assertEqual(det.attrs["unit"], "counts")
            self.assertNotIn("units", det.attrs)
            self.assertNotIn("interpretation", det.attrs)

    def test_root_close_failure(self):
        # the file is closed also when its root cannot be
        mfiles = []

        def close(nxfl):
            mfile = FakeFailingRoot(nxfl._NXSFile__mfile)
            mfiles.append(mfile)
            nxfl._NXSFile__mfile = mfile
            with self.assertRaises(RuntimeError):
                nxfl.close()
        frames = self.write("lima2", close=close)
        self.assertTrue(mfiles[0].closed)
        # the file is closed: the plugin streams are written
        self.assertTrue(any("root group" in m[1] for m in self.errors()))
        self.assertFalse(any("not written" in m[1] for m in self.errors()))
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             np.concatenate(frames).tolist())

    def plugin_channels(self):
        return {
            "c1": {"label": "det01", "name": "det01",
                   "nexus_path": "/entry:NXentry/instrument:NXinstrument/"
                   "det01"},
            "c2": {"label": "mot01", "name": "mot01",
                   "nexus_path": "/entry:NXentry/data:NXdata/mot01"}}

    def test_final_snapshot_on_plugin_path(self):
        # a FINAL item does not take the path of the plugin writer, its
        # attributes are written on the plugin dataset
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2)]
        snapshot = {
            "det01_final": {
                "value": "x", "dtype": "string", "strategy": "FINAL",
                "nexus_path": "/entry:NXentry/instrument:NXinstrument/"
                "det01"},
            "det01_units": {
                "value": "counts", "dtype": "string", "strategy": "FINAL",
                "nexus_path": "/entry:NXentry/instrument:NXinstrument/"
                "det01@units"}}
        self.datadesc_scan(
            self.plugin_channels(),
            {"det01": FakeStream(frames, dtype="uint16", shape=(2, 2),
                                 plugin="lima2"),
             "mot01": FakeStream([np.array([0.0, 0.5])])},
            snapshot=snapshot)
        self.assertEqual(len(FakePluginWriter.created), 1)
        self.assertTrue(any("snapshot item is not written" in m[1]
                            for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            det = fl["/entry/instrument/det01"]
            self.assertEqual(det[()].tolist(), frames[0].tolist())
            self.assertEqual(det.attrs["units"], "counts")

    def test_target_taken_before_close(self):
        # a node created at the plugin path after prepareChannels
        def close(nxfl):
            root = nxfl._NXSFile__mfile.root()
            inst = root.get_group("entry").get_group("instrument")
            nxfl.create_field(inst, "det01", "uint16", shape=[1, 2, 2])
            nxfl.close()
        self.write("lima2", close=close)
        self.assertTrue(any("exists" in m[1] and "not written" in m[1]
                            for m in self.errors()))
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"].shape,
                             (1, 2, 2))

    def test_target_taken_with_further_location(self):
        # the soft link at a further location is not left to the other
        # object
        def close(nxfl):
            root = nxfl._NXSFile__mfile.root()
            inst = root.get_group("entry").get_group("instrument")
            nxfl.create_field(inst, "det01", "uint16", shape=[1, 2, 2])
            nxfl.close()
            nxfls.append(nxfl)
        nxfls = []
        self.write("lima2", h5map=self.second_location(), close=close)
        self.assertTrue(any("/entry/data/det01 removed" in e
                            for e in nxfls[0].plugin_errors))
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/data/det01", getlink=True))
            self.assertEqual(fl["/entry/instrument/det01"].shape,
                             (1, 2, 2))

    def test_taken_copy(self):
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
        with h5py.File(self.fname, "w") as fl:
            fl.create_dataset("/entry/det/data", data=[1, 2])
            fl.create_dataset("/entry/data/xml", data=[0])
            fl["/entry/data/link"] = h5py.SoftLink("../det/data")
            fl["/entry/data/other"] = h5py.SoftLink("/entry/data/xml")
            for name in ("link", "xml", "other"):
                nxfl.remove_taken_copy(
                    fl, {"h5path": "/entry/data/" + name, "key": "det01",
                         "source": "/entry/det/data"})
            self.assertIsNone(fl.get("/entry/data/link", getlink=True))
            self.assertIsNotNone(fl.get("/entry/data/xml"))
            self.assertIsNotNone(fl.get("/entry/data/other", getlink=True))
        self.assertEqual(len(nxfl.plugin_errors), 3)

    def test_transient_read_failure(self):
        # a short redis error: the channel is read again, nothing lost
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2),
                  np.arange(8, 12, dtype="uint16").reshape(1, 2, 2)]
        nxfl = self.datadesc_scan(
            self.plugin_channels(),
            {"det01": FakeFlakyStream(frames, failures=2, dtype="uint16",
                                      shape=(2, 2), plugin="lima2"),
             "mot01": FakeStream([np.array([0.0, 0.5])])}, passes=10)
        self.assertEqual([m for m in self.errors()
                          if "create_file_structure" not in m[1]], [])
        self.assertEqual(nxfl.read_errors, [])
        self.assertTrue(any("failure 2 for" in m[1]
                            for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             np.concatenate(frames).tolist())

    def test_permanent_read_failure(self):
        # failures in a row: reported once, as a read error, the data read
        # before is written
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2),
                  np.arange(8, 12, dtype="uint16").reshape(1, 2, 2)]
        with broken_reads(3):
            nxfl = self.datadesc_scan(
                self.plugin_channels(),
                {"det01": FakeFlakyStream(frames, dtype="uint16",
                                          shape=(2, 2), plugin="lima2"),
                 "mot01": FakeStream([np.array([0.0, 0.5])])}, passes=10)
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertIn("det01", nxfl.read_errors[0])
        self.assertEqual(nxfl.plugin_errors, [])
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             frames[0].tolist())

    def test_existing_copy_of_strings(self):
        # an existing dataset at a further location gets the strings
        def fill(nxfl):
            self.create("/entry:NXentry/data:NXdata/det01")(nxfl)
            root = nxfl._NXSFile__mfile.root()
            root.get_group("entry").get_group("data").get_dataset(
                "det01").attributes.create(
                    "origin", h5cpp.datatype.kVariableString).write("xml")
        self.write("strings", h5map=self.second_location(), before=fill)
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            self.assertIsInstance(fl.get("/entry/data/det01", getlink=True),
                                  h5py.HardLink)
            dset = fl["/entry/data/det01"]
            self.assertEqual(dset.asstr()[()].tolist(), ["a", "b", "c"])
            self.assertEqual(dset.attrs["origin"], "xml")
            self.assertEqual([n for n in fl["/entry/data"] if "nxs" in n],
                             [])

    def test_one_decision_per_stream(self):
        # a writer which cannot be loaded: a scan error when the stream is
        # prepared, once
        def broken(name):
            raise ImportError("no writer")
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
        stream = FakeStream([], plugin="lima2")
        with patch.object(NXSFileModule, "load_plugin",
                          side_effect=broken) as load:
            self.assertIsNone(nxfl.plugin_writer(stream, "det01"))
            self.assertEqual(
                [m for m in self.streams.messages if "no writer" in m[1]],
                [])
            for _ in range(2):
                self.assertIsNone(
                    nxfl.plugin_writer(stream, "det01", report=True))
            self.assertEqual(load.call_count, 1)
        self.assertEqual(len(nxfl.plugin_errors), 1)
        self.assertIn("det01", nxfl.plugin_errors[0])
        self.assertIn("no writer", nxfl.plugin_errors[0])

    def test_writer_not_loaded(self):
        # the stream written natively, with a scan error
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2)]
        for h5map in (False, True):
            with self.subTest(h5map=h5map):
                if os.path.exists(self.fname):
                    os.remove(self.fname)
                self.streams.messages = []
                nxfls = []

                def close(nxfl):
                    nxfls.append(nxfl)
                    nxfl.close()
                with patch.object(NXSFileModule, "load_plugin",
                                  side_effect=ImportError("no writer")):
                    if h5map:
                        self.write("lima2", frames=frames, close=close)
                    else:
                        nxfl = self.datadesc_scan(
                            self.plugin_channels(),
                            {"det01": FakeStream(
                                frames, dtype="uint16", shape=(2, 2),
                                plugin="lima2"),
                             "mot01": FakeStream([np.array([0.0, 0.5])])})
                if h5map:
                    nxfl = nxfls[0]
                self.assertEqual(len(nxfl.plugin_errors), 1)
                self.assertIn("no writer", nxfl.plugin_errors[0])
                with h5py.File(self.fname, "r") as fl:
                    self.assertEqual(
                        fl["/entry/instrument/det01"][()].tolist(),
                        frames[0].tolist())

    def test_init_snapshot_on_plugin_path(self):
        # INIT items at the plugin path wait for prepareChannels: the
        # stream is written by its plugin writer with the attribute
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2)]
        path = "/entry:NXentry/instrument:NXinstrument/det01"
        snapshot = {
            "det01_units": {"value": "counts", "dtype": "string",
                            "strategy": "INIT", "nexus_path": path + "@units"},
            "det01_init": {"value": "x", "dtype": "string",
                           "strategy": "INIT", "nexus_path": path},
            "title": {"value": "a title", "dtype": "string",
                      "strategy": "INIT",
                      "nexus_path": "/entry:NXentry/title"}}
        self.datadesc_scan(
            self.plugin_channels(),
            {"det01": FakeStream(frames, dtype="uint16", shape=(2, 2),
                                 plugin="lima2"),
             "mot01": FakeStream([np.array([0.0, 0.5])])},
            snapshot=snapshot)
        self.assertEqual(len(FakePluginWriter.created), 1)
        self.assertTrue(any("snapshot item is not written" in m[1]
                            for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            det = fl["/entry/instrument/det01"]
            self.assertEqual(det[()].tolist(), frames[0].tolist())
            self.assertEqual(det.attrs["units"], "counts")
            # other INIT items as before
            self.assertEqual(fl["/entry/title"][()], b"a title")

    def test_channel_without_stream(self):
        # a channel without a cursor, e.g. of virtual datasets, is no
        # failed read
        channels = self.plugin_channels()
        channels["c3"] = {"label": "vds01", "name": "vds01",
                          "nexus_path": "/entry:NXentry/data:NXdata/vds01"}
        nxfl = self.datadesc_scan(
            channels,
            {"det01": FakeStream([np.arange(8, dtype="uint16").reshape(
                2, 2, 2)], dtype="uint16", shape=(2, 2), plugin="lima2"),
             "mot01": FakeStream([np.array([0.0, 0.5])])}, passes=12)
        self.assertEqual(nxfl.read_errors, [])
        self.assertFalse(any("cannot be read" in m[1]
                             for m in self.streams.messages))

    def test_plugin_errors(self):
        # a stream which is not written is a scan error
        nxfls = []

        def close(nxfl):
            nxfls.append(nxfl)
            nxfl.close()
        self.write("noclose", close=close, h5map=self.second_location())
        errors = nxfls[0].plugin_errors
        self.assertEqual(len(errors), 1)
        self.assertIn("close of the writer failed", errors[0])
        # the h5py file cannot be opened
        os.remove(self.fname)
        nxfls.clear()
        with patch.object(NXSFileModule.h5py, "File",
                          side_effect=OSError("locked")):
            self.write("lima2", close=close)
        self.assertTrue(any("not written" in e
                            for e in nxfls[0].plugin_errors))
        # an incomplete stream
        os.remove(self.fname)
        nxfls.clear()
        self.write("badappend", close=close)
        self.assertTrue(any("incomplete" in e
                            for e in nxfls[0].plugin_errors))

    def test_h5map_link_without_data(self):
        # an h5map soft link to the dataset of a writer without data
        h5map = self.det_h5map()
        entry = h5map["children"]["entry"]["children"]
        entry["measurement"] = {
            "type": "group", "attributes": {"NX_class": "NXcollection"},
            "children": {
                "det01": {"type": "soft_link",
                          "target_path": "/entry/instrument/det01"},
                "title": {"type": "soft_link",
                          "target_path": "/entry/title"}}}
        self.write("lima2", h5map=h5map, frames=[])
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/measurement/det01",
                                     getlink=True))
            self.assertIsInstance(
                fl.get("/entry/measurement/title", getlink=True),
                h5py.SoftLink)
        self.assertTrue(any("/entry/measurement/det01 removed" in m[1]
                            for m in self.streams.messages))

    def test_channels_read_before_prepare(self):
        # channels read before prepareChannels: the plugin streams are read
        frames = self.write("lima2", before=lambda nxfl: nxfl.channels)
        self.assertEqual(len(FakePluginWriter.created), 1)
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/det01"][()].tolist(),
                             np.concatenate(frames).tolist())

    def test_stale_temporary_names(self):
        # temporary names of an earlier scan do not stop the replacement
        def stale(nxfl):
            root = nxfl._NXSFile__mfile.root()
            data = root.get_group("entry").get_group("data")
            nxfl.create_field(data, ".det01.nxsnew", "uint16", shape=[1])
            nxfl.create_field(data, ".det01.nxsold", "uint16", shape=[1])
        frames = self.write(
            "lima2", h5map=self.second_location({"interpretation": "x"}),
            before=stale)
        self.assertEqual(self.errors(), [])
        with h5py.File(self.fname, "r") as fl:
            vds = fl["/entry/data/det01"]
            self.assertTrue(vds.is_virtual)
            self.assertEqual(vds[()].tolist(),
                             np.concatenate(frames).tolist())
            self.assertEqual([n for n in fl["/entry/data"] if "nxs" in n],
                             [])

    def test_failing_rollback(self):
        # the old dataset cannot be moved back: the error names it, the
        # temporary dataset is removed
        original = h5py.Group.move

        def move(grp, source, dest):
            if source.endswith(".nxsnew") or source.endswith(".nxsold"):
                raise RuntimeError("busy")
            return original(grp, source, dest)
        with patch.object(h5py.Group, "move", autospec=True,
                          side_effect=move):
            self.write(
                "lima2", before=self.create(
                    "/entry:NXentry/data:NXdata/det01"),
                h5map=self.second_location({"interpretation": "x"}))
        self.assertTrue(any("kept as" in m[1] for m in self.errors()))
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/data/.det01.nxsnew",
                                     getlink=True))
            self.assertIsNotNone(fl.get("/entry/data/.det01.nxsold",
                                        getlink=True))

    def test_missing_plugin_stream_xml(self):
        # a stream of a missing plugin in the XML mode: the other channels
        # are written, the stream is a scan error
        nxfl = self.datadesc_scan(
            self.plugin_channels(),
            {"det01": FakeMissingPluginStream(),
             "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])])})
        self.assertEqual(FakePluginWriter.created, [])
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertIn("missing_plugin", nxfl.read_errors[0])
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/data/mot01"][()].tolist(),
                             [0.0, 0.5, 1.0])

    def test_broken_channel_xml(self):
        # a channel which cannot be prepared does not stop the other ones
        channels = self.plugin_channels()
        channels["c3"] = {"label": "ct01", "name": "ct01",
                          "nexus_path": "/entry:NXentry/data:NXdata/ct01"}
        nxfl = self.datadesc_scan(
            channels,
            {"det01": FakeStream([np.arange(8, dtype="uint16").reshape(
                2, 2, 2)], dtype="uint16", shape=(2, 2), plugin="lima2"),
             "ct01": FakeBadShapeStream([np.array([1.0])]),
             "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])])})
        # one error, also a scan error, and the channel is not read
        errors = [m for m in self.errors() if "ct01" in m[1]]
        self.assertEqual(len(errors), 1)
        self.assertIn("no shape", errors[0][1])
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertIn("ct01", nxfl.read_errors[0])
        self.assertEqual(len(FakePluginWriter.created), 1)
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/data/mot01"][()].tolist(),
                             [0.0, 0.5, 1.0])

    def test_h5map_channel_of_other_stream(self):
        # a channel of another stream in the h5map mode: no plugin writer
        # decision and no deferred INIT items at its path
        h5map = self.det_h5map()
        streams = {
            "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])]),
            "ct01": FakeStream([np.array([[1, 2], [3, 4]]),
                                np.array([[5, 6]])],
                               dtype="int32", shape=(2,)),
            "det01": FakeStream([], dtype="uint16", shape=(2, 2),
                                plugin="lima2")}
        scan = self.scan(h5map=h5map, streams=streams)
        scan.info["datadesc"] = {"c1": {"label": "det01", "name": "det01",
                                        "stream": "xyz"}}
        nxfl = create_nexus_file(scan, self.streams)
        self.assertEqual(nxfl.plugin_stream_paths(), set())
        self.assertNotIn("det01", nxfl._NXSFile__writer_classes)
        nxfl.close()

    def test_missing_plugin_stream_h5map(self):
        # a stream of a missing plugin in the h5map mode: a scan error and
        # no soft links to nothing
        nxfls = []

        def close(nxfl):
            nxfls.append(nxfl)
            nxfl.close()
        h5map = self.second_location()
        streams = {
            "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])]),
            "ct01": FakeStream([np.array([[1, 2], [3, 4]]),
                                np.array([[5, 6]])],
                               dtype="int32", shape=(2,)),
            "det01": FakeMissingPluginStream()}
        scan = self.scan(h5map=h5map, streams=streams)
        nxfl = create_nexus_file(scan, self.streams)
        nxfl.write_init_snapshot()
        nxfl.prepareChannels()
        with self.assertRaises(EndOfStream):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.write_final_snapshot()
        close(nxfl)
        self.assertEqual(len(nxfls[0].read_errors), 1)
        self.assertIn("missing_plugin", nxfls[0].read_errors[0])
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/instrument/det01",
                                     getlink=True))
            self.assertIsNone(fl.get("/entry/data/det01", getlink=True))
            self.assertEqual(fl["/entry/instrument/mot01"][()].tolist(),
                             [0.0, 0.5, 1.0])

    def test_skipped_missing_plugin_stream_xml(self):
        # a channel of another stream with a missing plugin: no scan error
        channels = self.plugin_channels()
        channels["c1"]["stream"] = "other"
        nxfl = self.datadesc_scan(
            channels,
            {"det01": FakeMissingPluginStream(),
             "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])])})
        self.assertEqual(nxfl.read_errors, [])
        self.assertEqual(
            [m for m in self.errors()
             if "create_file_structure" not in m[1]], [])

    def test_append_and_read_failures(self):
        # an append failure before the read failures is reported as well
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2),
                  np.arange(8, 12, dtype="uint16").reshape(1, 2, 2)]
        with broken_reads(2):
            nxfl = self.datadesc_scan(
                self.plugin_channels(),
                {"det01": FakeFlakyStream(frames * 2, good=2,
                                          dtype="uint16", shape=(2, 2),
                                          plugin="badappend"),
                 "mot01": FakeStream([np.array([0.0, 0.5])])}, passes=10)
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertTrue(any("incomplete" in e and "bad view" in e
                            for e in nxfl.plugin_errors))

    def failingGroupfield(self, path):
        """ create_groupfield which fails for a path """
        original = NXSFile.create_groupfield

        def create(nxfl, root, lnxpath, *args, **kwargs):
            if "/".join(nd.split(":")[0] for nd in lnxpath if nd) == path:
                raise RuntimeError("path conflict")
            return original(nxfl, root, lnxpath, *args, **kwargs)
        return patch.object(NXSFile, "create_groupfield", autospec=True,
                            side_effect=create)

    def mot_channels(self, *paths):
        return dict(("c%s" % i, {
            "label": "mot01", "name": "mot01_%s" % i,
            "nexus_path": "/entry:NXentry/data:NXdata/%s" % path})
            for i, path in enumerate(paths))

    def test_failed_channel_of_a_label(self):
        # the other channels of the label are written, one error
        with self.failingGroupfield("entry/data/b"):
            nxfl = self.datadesc_scan(
                self.mot_channels("a", "b", "c"),
                {"mot01": FakeStream([np.array([0.0, 0.5]),
                                      np.array([1.0])])})
        errors = [m for m in self.errors() if "mot01" in m[1]]
        self.assertEqual(len(errors), 1)
        self.assertEqual(len(nxfl.read_errors), 1)
        with h5py.File(self.fname, "r") as fl:
            for path in ("a", "c"):
                self.assertEqual(fl["/entry/data/" + path][()].tolist(),
                                 [0.0, 0.5, 1.0])
            self.assertIsNone(fl.get("/entry/data/b"))

    def test_failed_first_channel_of_a_label(self):
        # the first channel fails: the label is not read, the later
        # channels are not prepared, no plugin writer
        channels = self.mot_channels("a", "b")
        channels["c9"] = {"label": "ct01", "name": "ct01",
                          "nexus_path": "/entry:NXentry/data:NXdata/ct01"}
        with self.failingGroupfield("entry/data/a"):
            nxfl = self.datadesc_scan(
                channels,
                {"mot01": FakeStream([np.array([0.0, 0.5])]),
                 "ct01": FakeStream([np.array([1.0, 2.0])])})
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertNotIn("mot01", nxfl._NXSFile__cursors)
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/data/b"))
            self.assertEqual(fl["/entry/data/ct01"][()].tolist(),
                             [1.0, 2.0])
        # a plugin stream whose first channel fails
        os.remove(self.fname)
        channels = self.plugin_channels()
        channels["c3"] = {"label": "det01", "name": "det01b",
                          "nexus_path": "/entry:NXentry/data:NXdata/det01"}
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2)]
        with patch.object(NXSFile, "add_plugin_stream",
                          side_effect=RuntimeError("no writer")):
            nxfl = self.datadesc_scan(
                channels,
                {"det01": FakeStream(frames, dtype="uint16", shape=(2, 2),
                                     plugin="lima2"),
                 "mot01": FakeStream([np.array([0.0, 0.5])])})
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertEqual(nxfl._NXSFile__pwriters, {})
        self.assertNotIn("det01", nxfl._NXSFile__cursors)
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/data/det01"))
            self.assertEqual(fl["/entry/data/mot01"][()].tolist(),
                             [0.0, 0.5])

    def test_plugin_stream_cursor_failure(self):
        # the cursor cannot be created: no plugin writer left
        class NoCursor(FakeStream):
            def cursor(self):
                raise RuntimeError("no redis")
        nxfl = self.datadesc_scan(
            self.plugin_channels(),
            {"det01": NoCursor([], dtype="uint16", shape=(2, 2),
                               plugin="lima2"),
             "mot01": FakeStream([np.array([0.0, 0.5])])})
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertIn("no redis", nxfl.read_errors[0])
        self.assertEqual(nxfl.plugin_errors, [])
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/instrument/det01"))

    def test_skipped_channel_failure(self):
        # a channel of another stream which cannot be prepared: no scan
        # error
        channels = self.plugin_channels()
        channels["c3"] = {"label": "ct01", "name": "ct01", "stream": "xyz",
                          "nexus_path": "/entry:NXentry/data:NXdata/ct01"}
        nxfl = self.datadesc_scan(
            channels,
            {"det01": FakeStream([np.arange(8, dtype="uint16").reshape(
                2, 2, 2)], dtype="uint16", shape=(2, 2), plugin="lima2"),
             "ct01": FakeBadShapeStream([np.array([1.0])]),
             "mot01": FakeStream([np.array([0.0, 0.5])])})
        self.assertEqual(nxfl.read_errors, [])
        self.assertTrue(any("ct01" in m[1] and m[0] == "warn"
                            for m in self.streams.messages))

    def test_h5map_failed_first_location(self):
        # the first location fails: one scan error, the stream not read
        h5map = self.det_h5map()
        entry = h5map["children"]["entry"]["children"]
        entry["data"]["children"]["mot01"] = {
            "type": "stream", "stream": "mot01"}
        nxfls = []

        def close(nxfl):
            nxfls.append(nxfl)
            nxfl.close()
        with self.failingGroupfield("entry/instrument/mot01"):
            self.write("lima2", h5map=h5map, close=close)
        errors = [e for e in nxfls[0].read_errors if "mot01" in e]
        self.assertEqual(len(errors), 1)
        with h5py.File(self.fname, "r") as fl:
            self.assertIsNone(fl.get("/entry/data/mot01", getlink=True))

    def test_h5map_attribute_failure(self):
        # attributes which cannot be written: the stream is written
        nxfls = []

        def close(nxfl):
            nxfls.append(nxfl)
            nxfl.close()
        original = H5MapWriter.write_attributes

        def write(writer, node, item):
            if (item.get("attributes") or {}).get("units") == "mm":
                raise RuntimeError("bad attribute")
            return original(writer, node, item)
        with patch.object(H5MapWriter, "write_attributes", autospec=True,
                          side_effect=write):
            self.write("lima2", close=close)
        self.assertEqual(nxfls[0].read_errors, [])
        self.assertTrue(any("attributes of mot01" in m[1]
                            for m in self.streams.messages))
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/instrument/mot01"][()].tolist(),
                             [0.0, 0.5, 1.0])

    def test_missing_plugin_logged_once(self):
        self.datadesc_scan(
            self.plugin_channels(),
            {"det01": FakeMissingPluginStream(),
             "mot01": FakeStream([np.array([0.0, 0.5])])})
        self.assertFalse(any("no plugin writer" in m[1]
                             for m in self.streams.messages))
        self.assertEqual(
            len([m for m in self.errors() if "missing_plugin" in m[1]]), 1)

    def moving_scan(self, plugin, **kwargs):
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2),
                  np.arange(8, 12, dtype="uint16").reshape(1, 2, 2),
                  np.arange(12, 16, dtype="uint16").reshape(1, 2, 2)]
        nxfl = self.datadesc_scan(
            self.plugin_channels(),
            {"det01": FakeMovingStream(frames, dtype="uint16", shape=(2, 2),
                                       plugin=plugin, **kwargs),
             "mot01": FakeStream([np.array([0.0, 0.5])])}, passes=20)
        with h5py.File(self.fname, "r") as fl:
            data = fl["/entry/instrument/det01"][()].tolist()
        os.remove(self.fname)
        return nxfl, data, frames

    def test_failed_read_repeated(self):
        # the cursor moved on: the same data is read again
        for plugin, view in (("lima2", True), ("default", True),
                             ("default", False)):
            with self.subTest(plugin=plugin, view=view):
                nxfl, data, frames = self.moving_scan(
                    plugin, failures=3, view=view)
                self.assertEqual(nxfl.read_errors, [])
                self.assertEqual(data, np.concatenate(frames).tolist())
                # for good: a scan error, no shifted points
                with broken_reads(4):
                    nxfl, data, frames = self.moving_scan(
                        plugin, failures=100, view=view)
                self.assertEqual(len(nxfl.read_errors), 1)
                self.assertEqual(data, frames[0].tolist())

    def test_failed_read_unknown_cursor(self):
        # a cursor which cannot be moved back: the data of the view read
        # again
        for plugin in ("default", "lima2"):
            with self.subTest(plugin=plugin):
                nxfl, data, frames = self.moving_scan(
                    plugin, failures=3, view=False, known=False)
                self.assertEqual(nxfl.read_errors, [])
                self.assertEqual(data, np.concatenate(frames).tolist())
        # no view: the channel may miss points, the next ones are written
        nxfl, data, frames = self.moving_scan(
            "default", failures=1, known=False)
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertIn("may miss points", nxfl.read_errors[0])
        self.assertEqual(data, np.concatenate(
            [frames[0], frames[2]]).tolist())

    def test_failed_reads_of_late_data(self):
        # e.g. detector files written later: read until the failures last
        # BROKEN_READ_TIME
        frames = [np.arange(8, dtype="uint16").reshape(2, 2, 2),
                  np.arange(8, 12, dtype="uint16").reshape(1, 2, 2)]
        for duration, errors in ((60, 0), (0, 1)):
            with self.subTest(duration=duration):
                if os.path.exists(self.fname):
                    os.remove(self.fname)
                with broken_reads(2, duration):
                    nxfl = self.datadesc_scan(
                        self.plugin_channels(),
                        {"det01": FakeFlakyStream(
                            frames, failures=6, dtype="uint16",
                            shape=(2, 2), plugin="lima2"),
                         "mot01": FakeStream([np.array([0.0, 0.5])])},
                        passes=20)
                self.assertEqual(len(nxfl.read_errors), errors)
                with h5py.File(self.fname, "r") as fl:
                    self.assertEqual(
                        fl["/entry/instrument/det01"][()].tolist(),
                        (frames[0] if errors
                         else np.concatenate(frames)).tolist())

    def test_real_cursor_position(self):
        # the attributes of the installed blissdata
        cursor = NXSFileModule.Cursor(MagicMock())
        self.assertEqual(
            NXSFile.cursor_position(cursor),
            {"_ll_index": 0, "_ll_eos": False, "_hl_index": 0,
             "_hl_eos": False})

    def test_real_cursor_state(self):
        # the restored attributes are the whole position of the cursor of
        # the installed blissdata, i.e. no other index or flag
        cursor = NXSFileModule.Cursor(MagicMock())
        self.assertEqual(
            set(name for name, value in vars(cursor).items()
                if isinstance(value, (bool, int))),
            set(NXSFileModule.CURSOR_POSITION))

    def test_vds_plugin_data_not_read(self):
        # the frames of virtual datasets are not needed
        nxfl = create_nexus_file(FakeScan(
            {"filename": self.fname, "datadesc": self.plugin_channels()},
            {"det01": FakeMovingStream(
                [np.zeros((1, 2, 2))] * 3, failures=100, view=False,
                dtype="uint16", shape=(2, 2), plugin="lima"),
             "mot01": FakeStream([np.array([0.0, 0.5])])}), self.streams)
        nxfl.prepareChannels()
        with self.assertRaises(EndOfStream):
            for _ in range(10):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.close()
        self.assertEqual(nxfl.read_errors, [])
        self.assertFalse(any("write_scan_points" in m[1]
                             for m in self.errors()))

    def test_channel_without_label(self):
        # only the channel without a label is not written
        channels = self.plugin_channels()
        channels = {"c1": channels["c1"], "b": {"name": "b"},
                    "c2": channels["c2"]}
        nxfl = self.datadesc_scan(
            channels,
            {"det01": FakeStream([np.zeros((2, 2, 2), dtype="uint16")],
                                 dtype="uint16", shape=(2, 2),
                                 plugin="lima2"),
             "mot01": FakeStream([np.array([0.0, 0.5]), np.array([1.0])])})
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertEqual(nxfl.labels, ("det01", "mot01"))
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/data/mot01"][()].tolist(),
                             [0.0, 0.5, 1.0])

    def test_external_link_of_writer(self):
        # the target file is not available yet: the links are kept
        h5map = self.second_location()
        h5map["children"]["entry"]["children"]["data"]["children"][
            "link"] = {"type": "soft_link",
                       "target_path": "/entry/instrument/det01"}
        self.write("external", h5map=h5map)
        with h5py.File(self.fname, "r") as fl:
            self.assertIsInstance(
                fl.get("/entry/instrument/det01", getlink=True),
                h5py.ExternalLink)
            for name in ("det01", "link"):
                self.assertIsInstance(
                    fl.get("/entry/data/" + name, getlink=True),
                    h5py.SoftLink)

    def test_moved_file(self):
        # a file moved before the plugin writers: not created again
        nxfls = []
        moved = self.fname + ".moved"

        def close(nxfl):
            nxfls.append(nxfl)
            orig = NXSFileModule.FILE_ACCESS.exclusive

            def exclusive(*args):
                os.rename(self.fname, moved)
                return orig(*args)
            with patch.object(NXSFileModule.FILE_ACCESS, "exclusive",
                              side_effect=exclusive):
                nxfl.close()
        self.write("lima2", close=close)
        self.assertFalse(os.path.exists(self.fname))
        self.assertEqual(len(nxfls[0].plugin_errors), 1)

    def test_missing_packages_warning(self):
        # once per scan, only for streams of the plugin writers
        for name in ("h5py", "load_plugin"):
            for plugin, number in (("lima2", 1), ("default", 0)):
                with self.subTest(name=name, plugin=plugin):
                    self.streams.messages = []
                    nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
                    with patch.object(NXSFileModule, name, None):
                        for key in ("a", "b"):
                            self.assertIsNone(nxfl.plugin_writer(
                                FakeStream([], plugin=plugin), key))
                    self.assertEqual(
                        len([m for m in self.streams.messages
                             if "not installed" in m[1]]), number)

    def test_open_retry(self):
        # an existing file shortly opened by another program
        NXSFileModule.nexus.create_file(
            self.fname, h5cpp.file.AccessFlags.TRUNCATE).close()
        original = NXSFileModule.nexus.open_file
        with patch.object(
                NXSFileModule.nexus, "open_file",
                side_effect=[RuntimeError("locked"), RuntimeError("locked"),
                             None]) as of:
            of.side_effect = [RuntimeError("locked")] * 2 + [
                original(self.fname, h5cpp.file.AccessFlags.READWRITE)]
            nxfl = create_nexus_file(
                self.scan(h5map=self.det_h5map(), streams={}), self.streams)
            self.assertEqual(of.call_count, 3)
        nxfl.close()

    def test_scans_of_one_file(self):
        # the plugin writers of a scan wait for the next scan, which has
        # the file open; a scan started while they wait or write waits for
        # them
        order = []
        scans = [NXSFile(FakeScan({}), self.fname, self.streams)
                 for _ in range(3)]
        access = NXSFileModule.FileAccess()
        access.enter("f", scans[0])
        access.enter("f", scans[1])
        waiting, writing, go = [threading.Event() for _ in range(3)]

        def plugins():
            with access.exclusive("f", scans[0], waiting.set):
                writing.set()
                go.wait(10)
                order.append("plugins")

        def third():
            access.enter("f", scans[2])
            order.append("third")
            access.leave("f", scans[2])
        threads = [threading.Thread(target=plugins, daemon=True),
                   threading.Thread(target=third, daemon=True)]
        threads[0].start()
        self.assertTrue(waiting.wait(10))
        threads[1].start()
        # another file is not blocked
        access.enter("g", scans[2])
        access.leave("g", scans[2])
        time.sleep(0.1)
        self.assertFalse(writing.is_set())
        self.assertEqual(order, [])
        access.leave("f", scans[1])
        self.assertTrue(writing.wait(10))
        time.sleep(0.1)
        self.assertEqual(order, [])
        go.set()
        for thread in threads:
            thread.join(10)
        self.assertEqual(order, ["plugins", "third"])
        # objects which were not closed do not block the file
        access.enter("f", scans.pop())
        with access.exclusive("f", scans[0]):
            order.append("again")
        self.assertEqual(order[-1], "again")

    def test_overlapping_scans_do_not_starve_writers(self):
        # the scans which start after the scans open before are closed wait
        # for the plugin writers, i.e. they do not delay them for ever
        scans = [NXSFile(FakeScan({}), self.fname, self.streams)
                 for _ in range(4)]
        access = NXSFileModule.FileAccess()
        access.enter("f", scans[0])
        access.enter("f", scans[1])
        waiting = threading.Event()
        order = []
        warned = []

        def plugins():
            with access.exclusive("f", scans[0], waiting.set):
                order.append("plugins")

        def fourth():
            access.enter("f", scans[3], waiting=lambda: warned.append(1))
            order.append("fourth")
            access.leave("f", scans[3])
        with patch.object(NXSFileModule, "ENTER_WAIT_TIME", 0.2):
            thread = threading.Thread(target=plugins, daemon=True)
            thread.start()
            self.assertTrue(waiting.wait(10))
            # a scan after ENTER_WAIT_TIME, while scan 1 is open
            access.enter("f", scans[2])
            # scan 1 closed: scan 4 waits, the writers wait for scan 3
            access.leave("f", scans[1])
            time.sleep(0.1)
            other = threading.Thread(target=fourth, daemon=True)
            other.start()
            time.sleep(0.5)
            self.assertEqual(order, [])
            access.leave("f", scans[2])
            thread.join(10)
            other.join(10)
        self.assertEqual(order, ["plugins", "fourth"])
        # the waiting scan logged once
        self.assertEqual(warned, [1])

    def test_reused_weakref_address(self):
        # a scan opened after the closed one: not taken for it, also if its
        # weakref gets the address of the freed one
        for _ in range(20):
            scans = [NXSFile(FakeScan({}), self.fname, self.streams)
                     for _ in range(3)]
            access = NXSFileModule.FileAccess()
            access.enter("f", scans[0])
            access.enter("f", scans[1])
            waiting, go = threading.Event(), threading.Event()

            def plugins():
                with access.exclusive("f", scans[0], waiting.set):
                    go.wait(10)
            thread = threading.Thread(target=plugins, daemon=True)
            thread.start()
            self.assertTrue(waiting.wait(10))
            # one after another, i.e. the freed weakref of scan 1 before the
            # weakref of scan 3
            with access._FileAccess__condition, \
                    patch.object(NXSFileModule, "ENTER_WAIT_TIME", 0):
                access.leave("f", scans[1])
                access.enter("f", scans[2])
            deadline = time.monotonic() + 5
            while not access._FileAccess__ready.get("f") and \
                    time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertTrue(access._FileAccess__ready.get("f"))
            access.leave("f", scans[2])
            go.set()
            thread.join(10)

    def test_dangling_relative_parent_link(self):
        # the normalised target group is created, not a group named '..'
        with h5py.File(self.fname, "w") as fl:
            fl.create_group("/entry/instrument")
            fl["/entry/instrument/det"] = h5py.SoftLink("../data/det")
            fl["/entry/instrument/sub"] = h5py.SoftLink("subreal")
            NXSFile.create_h5py_groups(
                fl, ["entry", "instrument", "det", "image"])
            NXSFile.create_h5py_groups(
                fl, ["entry", "instrument", "sub", "image"])
            self.assertIsInstance(fl.get("/entry/data/det"), h5py.Group)
            self.assertNotIn("..", fl["/entry/instrument"])
            self.assertIsInstance(fl.get("/entry/instrument/subreal"),
                                  h5py.Group)
            self.assertIsInstance(fl.get("/entry/instrument/sub"),
                                  h5py.Group)

    def test_dropped_writers_released(self):
        # the writers which are not closed, e.g. on a timeout
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
        open_writer, closed_writer = MagicMock(), MagicMock()
        nxfl._NXSFile__pwriters = {
            "a": {"writer": open_writer},
            "b": {"writer": closed_writer, "closed": True}}
        nxfl.drop_writers()
        open_writer.discard.assert_called_once_with()
        closed_writer.discard.assert_not_called()
        self.assertEqual(nxfl._NXSFile__pwriters, {})

    def test_stopped_service_releases_writers(self):
        # the writers of a scan which waits too long are released
        frames = np.zeros((1, 2, 2), dtype="uint16")
        hung = NXSFile(FakeScan({}), self.fname, self.streams)
        NXSFileModule.FILE_ACCESS.enter(os.path.realpath(self.fname), hung)
        released = []

        def close(nxfl):
            nxfl.stopping = lambda: True
            with patch.object(NXSFileModule, "STOP_WAIT_TIME", 0.2), \
                    patch.object(NXSFile, "release_writer", autospec=True,
                                 side_effect=lambda n, pw: released.append(
                                     pw["h5path"])):
                nxfl.close()
        try:
            self.write("lima2", close=close, frames=[frames])
        finally:
            NXSFileModule.FILE_ACCESS.leave(
                os.path.realpath(self.fname), hung)
        self.assertEqual(released, ["/entry/instrument/det01"])

    def test_waiting_log_without_lock(self):
        # the log of the waiting writers does not block the other scans
        scans = [NXSFile(FakeScan({}), self.fname, self.streams)
                 for _ in range(2)]
        access = NXSFileModule.FileAccess()
        access.enter("f", scans[0])
        access.enter("f", scans[1])
        locked = []
        condition = access._FileAccess__condition

        def other():
            free = condition.acquire(timeout=0.5)
            locked.append(not free)
            if free:
                condition.release()

        def waiting():
            thread = threading.Thread(target=other)
            thread.start()
            thread.join(10)
            access.leave("f", scans[1])
        with access.exclusive("f", scans[0], waiting):
            pass
        self.assertEqual(locked, [False])

    def test_released_writer_of_taken_path(self):
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
        writer = MagicMock()
        pw = {"writer": writer}
        nxfl.release_writer(pw)
        self.assertIsNone(pw["writer"])
        writer.discard.assert_called_once_with()
        # without a discard method
        pw = {"writer": object()}
        nxfl.release_writer(pw)
        self.assertIsNone(pw["writer"])

    def test_linked_parent_group(self):
        # h5cpp resolves soft and external links of parent groups as h5py
        with h5py.File(os.path.join(self.tdir, "ext.h5"), "w") as fl:
            fl.create_dataset("/g/data", data=[1])
        NXSFileModule.nexus.create_file(
            self.fname, h5cpp.file.AccessFlags.TRUNCATE).close()
        with h5py.File(self.fname, "a") as fl:
            fl.create_dataset("/real/data", data=[1])
            fl["/entry/soft"] = h5py.SoftLink("/real")
            fl["/entry/ext"] = h5py.ExternalLink("ext.h5", "/g")
            fl["/entry/missing"] = h5py.ExternalLink("missing.h5", "/g")
            fl["/entry/dangling"] = h5py.SoftLink("/nothing")
        nxfl = create_nexus_file(
            self.scan(h5map=self.det_h5map(), streams={}), self.streams)
        try:
            with h5py.File(self.fname, "r") as fl:
                for name in ("soft", "ext", "missing", "dangling"):
                    path = "/entry/%s/data" % name
                    self.assertEqual(
                        nxfl.link_exists(path),
                        fl.get(path, getlink=True) is not None, name)
        finally:
            nxfl.close()

    def test_new_scan_waits_shortly(self):
        # a new scan waits for the waiting plugin writers at most
        # ENTER_WAIT_TIME, then its data is read
        scans = [NXSFile(FakeScan({}), self.fname, self.streams)
                 for _ in range(3)]
        access = NXSFileModule.FileAccess()
        access.enter("f", scans[0])
        access.enter("f", scans[1])
        waiting, go = threading.Event(), threading.Event()
        order = []

        def plugins():
            with access.exclusive("f", scans[0], waiting.set):
                order.append("plugins")
        thread = threading.Thread(target=plugins, daemon=True)
        thread.start()
        self.assertTrue(waiting.wait(10))
        start = time.monotonic()
        with patch.object(NXSFileModule, "ENTER_WAIT_TIME", 0.3):
            access.enter("f", scans[2])
        self.assertGreater(time.monotonic() - start, 0.2)
        self.assertLess(time.monotonic() - start, 5)
        order.append("third")
        # the plugin writers wait for both scans
        access.leave("f", scans[1])
        time.sleep(0.1)
        self.assertEqual(order, ["third"])
        access.leave("f", scans[2])
        thread.join(10)
        self.assertEqual(order, ["third", "plugins"])
        go.set()

    def test_gc_without_lock(self):
        # a full garbage collection does not block the other scans
        scans = [NXSFile(FakeScan({}), self.fname, self.streams)
                 for _ in range(2)]
        access = NXSFileModule.FileAccess()
        access.enter("f", scans[0])
        access.enter("f", scans[1])
        locked = []
        condition = access._FileAccess__condition

        def other():
            # another scan, i.e. another thread
            free = condition.acquire(timeout=0.5)
            locked.append(not free)
            if free:
                condition.release()

        def collect():
            thread = threading.Thread(target=other)
            thread.start()
            thread.join(10)
            access.leave("f", scans[1])
        with patch.object(NXSFileModule.gc, "collect", side_effect=collect):
            with access.exclusive("f", scans[0]):
                pass
        self.assertEqual(locked, [False])

    def test_open_retries_when_stopped(self):
        # no delays of the retries when the service is stopped
        NXSFileModule.nexus.create_file(
            self.fname, h5cpp.file.AccessFlags.TRUNCATE).close()
        nxfl = NXSFile(FakeScan({}), pathlib.Path(self.fname), self.streams)
        nxfl.stopping = lambda: True
        opener = MagicMock(side_effect=[RuntimeError("locked"), "file"])
        with patch.object(NXSFileModule, "is_locked", return_value=True), \
                patch.object(NXSFileModule, "PLUGIN_OPEN_DELAY", 5):
            start = time.monotonic()
            self.assertEqual(nxfl.retry_open(opener), "file")
        self.assertLess(time.monotonic() - start, 2)
        self.assertEqual(opener.call_count, 2)

    def test_open_error_raised_once(self):
        # a file which is not locked: opened once
        nxfl = NXSFile(FakeScan({}), pathlib.Path(self.fname), self.streams)
        opener = MagicMock(side_effect=OSError("damaged"))
        with patch.object(NXSFileModule, "is_locked", return_value=False):
            self.assertRaises(OSError, nxfl.retry_open, opener)
        self.assertEqual(opener.call_count, 1)

    def test_bad_snapshot_item(self):
        # one bad item does not stop the next ones
        written = []

        def write(nxfl, root, item, default):
            written.append(item["name"])
            if item["name"] in ("a", "c"):
                raise RuntimeError("bad item")
        snapshot = {"a": {"name": "a", "strategy": "INIT"},
                    "b": {"name": "b", "strategy": "INIT"},
                    "c": {"name": "c", "strategy": "FINAL"},
                    "d": {"name": "d", "strategy": "FINAL"}}
        nxfl = create_nexus_file(
            self.scan(h5map=self.det_h5map(), streams={},
                      snapshot=snapshot), self.streams)
        with patch.object(NXSFile, "write_snapshot_item", autospec=True,
                          side_effect=write), \
                patch.object(NXSFile, "skip_snapshot_item",
                             return_value=False):
            nxfl.write_init_snapshot()
            nxfl.write_final_snapshot()
        nxfl.close()
        self.assertEqual(written, ["a", "b", "c", "d"])
        self.assertEqual(
            len([m for m in self.errors() if "bad item" in m[1]]), 2)

    def test_prepare_error_not_hidden(self):
        nxfl = create_nexus_file(
            self.scan(h5map=self.det_h5map(), streams={}), self.streams)
        with patch.object(NXSFile, "prepare_h5map_channels",
                          side_effect=RuntimeError("prepare failed")), \
                patch.object(NXSFile, "write_deferred_init",
                             side_effect=RuntimeError("deferred failed")):
            with self.assertRaises(RuntimeError) as cm:
                nxfl.prepareChannels()
        nxfl.close()
        self.assertEqual(str(cm.exception), "prepare failed")
        self.assertTrue(any("deferred failed" in m[1]
                            for m in self.errors()))

    def test_waiting_scan_stopped(self):
        # a scan which waits for the plugin writers of another scan: not
        # waiting when the service is stopped
        scans = [NXSFile(FakeScan({}), self.fname, self.streams)
                 for _ in range(3)]
        access = NXSFileModule.FileAccess()
        access.enter("f", scans[0])
        access.enter("f", scans[1])
        waiting, go = threading.Event(), threading.Event()
        errors = []

        def plugins():
            with access.exclusive("f", scans[0], waiting.set):
                go.wait(10)

        def third():
            try:
                access.enter("f", scans[2], go.is_set)
            except TimeoutError as e:
                errors.append(str(e))
        threads = [threading.Thread(target=plugins, daemon=True),
                   threading.Thread(target=third, daemon=True)]
        threads[0].start()
        self.assertTrue(waiting.wait(10))
        threads[1].start()
        start = time.monotonic()
        go.set()
        threads[1].join(10)
        self.assertLess(time.monotonic() - start, 5)
        self.assertEqual(len(errors), 1)
        access.leave("f", scans[1])
        threads[0].join(10)
        self.assertFalse(threads[0].is_alive())

    def test_scan_which_does_not_end(self):
        # the plugin writers wait at most EXCLUSIVE_WAIT_TIME
        scans = [NXSFile(FakeScan({}), self.fname, self.streams)
                 for _ in range(3)]
        access = NXSFileModule.FileAccess()
        access.enter("f", scans[0])
        access.enter("f", scans[1])
        with patch.object(NXSFileModule, "EXCLUSIVE_WAIT_TIME", 0.2):
            with self.assertRaises(TimeoutError) as cm:
                with access.exclusive("f", scans[0]):
                    pass
        self.assertIn("after 0.2 s", str(cm.exception))
        # the next scans are not blocked
        access.enter("f", scans[2])
        access.leave("f", scans[2])

    def test_stopping_of_created_file(self):
        # the stopping flag before the file is opened
        stopping = MagicMock(return_value=False)
        nxfl = create_nexus_file(
            self.scan(h5map=self.det_h5map(), streams={}), self.streams,
            stopping=stopping)
        self.assertIs(nxfl.stopping, stopping)
        nxfl.close()

    def test_relative_links_of_plugin_copy(self):
        # a relative soft link at a further location, resolved from its
        # group
        self.assertEqual(NXSFile.link_path("/entry/data/d", "../det/data"),
                         "/entry/det/data")
        self.assertEqual(NXSFile.link_path("/entry/data/d", "/a/b"), "/a/b")
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
        with h5py.File(self.fname, "w") as fl:
            fl.create_dataset("/entry/det/data", data=[1, 2])
            fl.create_group("/entry/data")
            fl["/entry/data/valid"] = h5py.SoftLink("../det/data")
            fl["/entry/data/dangling"] = h5py.SoftLink("../det/missing")
            for name in ("valid", "dangling"):
                nxfl.write_plugin_copy(
                    fl, {"h5path": "/entry/data/" + name, "desc": {},
                         "h5map": None, "source": "det01"}, None)
            self.assertIsNotNone(fl.get("/entry/data/valid", getlink=True))
            self.assertIsNone(fl.get("/entry/data/dangling", getlink=True))
            # not dangling links
            fl["/entry/data/rel"] = h5py.SoftLink("../det/missing")
            nxfl.remove_dangling_links(fl, ["/entry/det/missing"])
            self.assertIsNone(fl.get("/entry/data/rel", getlink=True))
            self.assertIsNotNone(fl.get("/entry/data/valid", getlink=True))

    def test_overlapping_scans_of_one_file(self):
        # scan 2 appends to the file before scan 1 is closed
        frames = np.arange(8, dtype="uint16").reshape(2, 2, 2)

        def scan(number):
            nxfl = create_nexus_file(FakeScan(
                {"filename": self.fname, "datadesc": {"c1": {
                    "label": "det01", "name": "det01",
                    "nexus_path": "/scan%s:NXentry/det01" % number}}},
                {"det01": FakeStream([frames * number], dtype="uint16",
                                     shape=(2, 2), plugin="lima2")}),
                self.streams)
            nxfl.prepareChannels()
            nxfl._NXSFile__last_write_time = 0
            nxfl.write_scan_points()
            return nxfl
        first, second = scan(1), scan(2)
        thread = threading.Thread(target=first.close, daemon=True)
        thread.start()
        time.sleep(0.2)
        self.assertTrue(thread.is_alive())
        second.close()
        thread.join(10)
        self.assertFalse(thread.is_alive())
        self.assertEqual(first.plugin_errors + second.plugin_errors, [])
        with h5py.File(self.fname, "r") as fl:
            for number in (1, 2):
                self.assertEqual(fl["/scan%s/det01" % number][()].tolist(),
                                 (frames * number).tolist())

    def test_stopped_service(self):
        # a scan which does not end: waited for only shortly
        frames = np.zeros((1, 2, 2), dtype="uint16")
        hung = NXSFile(FakeScan({}), self.fname, self.streams)
        NXSFileModule.FILE_ACCESS.enter(os.path.realpath(self.fname), hung)
        nxfls = []

        def close(nxfl):
            nxfls.append(nxfl)
            nxfl.stopping = lambda: True
            start = time.monotonic()
            with patch.object(NXSFileModule, "STOP_WAIT_TIME", 0.2):
                nxfl.close()
            self.assertLess(time.monotonic() - start, 5)
        self.write("lima2", close=close, frames=[frames])
        self.assertEqual(len(nxfls[0].plugin_errors), 1)
        self.assertIn("still open by another scan",
                      nxfls[0].plugin_errors[0])
        # the file can be used again
        NXSFileModule.FILE_ACCESS.leave(os.path.realpath(self.fname), hung)
        os.remove(self.fname)
        self.write("lima2")

    def datadesc_file(self, streams, channels=None):
        nxfl = create_nexus_file(FakeScan(
            {"filename": self.fname,
             "datadesc": channels or self.plugin_channels()}, streams),
            self.streams)
        nxfl.prepareChannels()
        return nxfl

    def real_view(self, index, expired, data):
        """ a view of the installed blissdata """
        try:
            from blissdata.streams import EventRange
        except ImportError:
            from blissdata.streams.base import EventRange
        try:
            # blissdata >= 2.5
            from blissdata.streams.default.stream import View
        except ImportError:
            try:
                from blissdata.streams.default import View
            except ImportError:
                # e.g. blissdata 2.0
                from blissdata.streams.base import View
        return View(EventRange(index, expired, data, False))

    def test_expired_points(self):
        # only the expired points are missing, the next ones not shifted
        views = [self.real_view(0, 0, np.array([1.0, 2.0])),
                 self.real_view(2, 3, np.array([6.0])),
                 self.real_view(6, 1, np.array([])),
                 self.real_view(7, 0, np.array([8.0]))]
        cursor = FakeCursor([])

        def read(*args, **kwargs):
            if not views:
                raise EndOfStream("end")
            return views.pop(0)
        cursor.read = read
        stream = FakeStream([])
        stream.cursor = lambda: cursor
        channels = {"c2": self.plugin_channels()["c2"]}
        nxfl = self.datadesc_scan(channels, {"mot01": stream}, passes=10)
        self.assertEqual(nxfl.read_errors, [
            "4 points of mot01 have expired before they were read"])
        with h5py.File(self.fname, "r") as fl:
            data = fl["/entry/data/mot01"][()]
        self.assertEqual(len(data), 8)
        self.assertEqual(data[[0, 1, 5, 7]].tolist(), [1.0, 2.0, 6.0, 8.0])

    def test_no_new_data(self):
        # a read without data is not the end of the stream
        chunks = [None, np.array([0.5]), None, np.array([1.0])]
        cursor = FakeCursor(chunks)
        read = cursor.read

        def timeout(*args, **kwargs):
            # at most READ_TIMEOUT for all channels, never blocking for ever
            if "timeout" in kwargs:
                self.assertGreater(kwargs["timeout"], 0)
                self.assertLessEqual(
                    kwargs["timeout"], NXSFileModule.READ_TIMEOUT)
            else:
                self.assertIs(kwargs["block"], False)
            view = read()
            return None if view.get_data() is None else view
        cursor.read = timeout
        stream = FakeStream([])
        stream.cursor = lambda: cursor
        nxfl = self.datadesc_scan({"c2": self.plugin_channels()["c2"]},
                                  {"mot01": stream}, passes=10)
        self.assertEqual(nxfl.read_errors, [])
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/data/mot01"][()].tolist(),
                             [0.5, 1.0])

    def test_flush_failure_error(self):
        # the dataset can be incomplete: a scan error
        nxfls = []

        def close(nxfl):
            nxfls.append(nxfl)
            nxfl.close()
        self.write("noflush", close=close)
        self.assertEqual(len(nxfls[0].plugin_errors), 1)
        self.assertIn("flush", nxfls[0].plugin_errors[0])

    def test_temporary_reference_error(self):
        # an error of the references before the writer takes the view
        frames = [np.zeros((2, 2, 2), dtype="uint16"),
                  np.ones((1, 2, 2), dtype="uint16")]
        for error, number, lost in (
                (ConnectionError("server"), 3, 0),
                (NXSFileModule.IndexNoMoreThereError("x"), 1, 1)):
            with self.subTest(error=error):
                FakePluginWriter.created = []
                errors = [error] * number
                cursor = FakeCursor(frames)
                read = cursor.read

                def references():
                    if errors:
                        raise errors.pop()

                def view(*args, **kwargs):
                    data = read()
                    data.get_references = references
                    return data
                cursor.read = view
                stream = FakeStream([], dtype="uint16", shape=(2, 2),
                                    plugin="lima2")
                stream.cursor = lambda: cursor
                nxfl = self.datadesc_scan(
                    {"c1": self.plugin_channels()["c1"]},
                    {"det01": stream}, passes=20)
                # expired references: the view skipped, a scan error, the
                # writer gets the next views
                self.assertEqual(len(nxfl.read_errors), lost)
                # each view once
                self.assertEqual(len(FakePluginWriter.created[0].data),
                                 2 - lost)
                self.assertEqual(nxfl.plugin_errors, [])
                os.remove(self.fname)

    def test_reference_stream_errors(self):
        # short errors of the cursor of references, also of the last ones
        for failures, number in ((3, 0), (100, 1)):
            with self.subTest(failures=failures):
                refs = [["a", "b"], ["c"]]
                cursor = FakeCursor(refs)
                read = cursor.read
                left = [failures]

                def flaky(*args, **kwargs):
                    if cursor._ll_index == 1 and left[0]:
                        left[0] -= 1
                        raise ConnectionError("redis")
                    return read()
                cursor.read = flaky
                nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
                with patch.object(NXSFile, "raw_cursor",
                                  return_value=cursor), \
                        patch.object(NXSFileModule, "REF_RETRY_DELAY", 0), \
                        broken_reads(10):
                    nxfl.add_ref_stream("ref", FakeRefStream([], {}), [])
                    self.assertEqual(nxfl.read_refs(), {"ref"})
                    nxfl.read_last_refs()
                self.assertEqual(
                    nxfl._NXSFile__refs["ref"],
                    ["a", "b"] if number else ["a", "b", "c"])
                self.assertEqual(len(nxfl.read_errors), number)

    def test_unwritten_data(self):
        # a dataset which does not fit: a scan error once, the other
        # dataset of the label is written
        original = NXSFile.write_points
        nxfl = self.datadesc_file(
            {"mot01": FakeStream([np.array([0.5]), np.array([1.0])])},
            self.mot_channels("a", "b"))
        # released before the file is closed
        bad = [nxfl._NXSFile__nxfields["mot01_0"]]

        def write(field, *args):
            if field is bad[0]:
                raise RuntimeError("no space")
            return original(field, *args)
        with patch.object(NXSFile, "write_points", side_effect=write):
            with self.assertRaises(EndOfStream):
                for _ in range(5):
                    nxfl._NXSFile__last_write_time = 0
                    nxfl.write_scan_points()
        bad.clear()
        nxfl.close()
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertIn("no space", nxfl.read_errors[0])
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/data/b"][()].tolist(), [0.5, 1.0])

    def test_failures_counted_once_per_pass(self):
        # also for several channels of the label, which is read once per
        # pass: the first pass reads the good chunk
        nxfl = self.datadesc_file(
            {"mot01": FakeFlakyStream([np.array([0.5])] * 3)},
            self.mot_channels("a", "b"))
        for _ in range(6):
            nxfl._NXSFile__last_write_time = 0
            nxfl.write_scan_points()
        self.assertEqual(
            nxfl._NXSFile__read_failures["mot01"], 5)
        nxfl.close()

    def test_label_read_once_per_pass(self):
        # the channels of a label get the same data, with one read per
        # pass, and the reads of idle channels wait READ_TIMEOUT together
        reads = []
        nxfl = self.datadesc_file(
            {"mot01": FakeStream([np.array([0.5]), np.array([1.0])])},
            self.mot_channels("a", "b", "c"))
        cursor = nxfl._NXSFile__cursors["mot01"]
        read = cursor.read

        def counted(*args, **kwargs):
            reads.append(kwargs)
            return read(*args, **kwargs)
        cursor.read = counted
        with self.assertRaises(EndOfStream):
            for _ in range(5):
                nxfl._NXSFile__last_write_time = 0
                nxfl.write_scan_points()
        nxfl.close()
        self.assertEqual(len(reads), 3)
        with h5py.File(self.fname, "r") as fl:
            for name in ("a", "b", "c"):
                self.assertEqual(fl["/entry/data/%s" % name][()].tolist(),
                                 [0.5, 1.0])

    def test_idle_channels_wait_together(self):
        # idle channels: READ_TIMEOUT for the pass, not for each channel
        class IdleCursor(object):
            def read(self, block=True, timeout=0):
                if block:
                    time.sleep(timeout)
                return None
        channels = dict(("c%s" % i, {
            "label": "m%s" % i, "name": "m%s" % i,
            "nexus_path": "/entry:NXentry/data:NXdata/m%s" % i})
            for i in range(5))
        nxfl = self.datadesc_file(
            dict(("m%s" % i, FakeStream([])) for i in range(5)), channels)
        for key in list(nxfl._NXSFile__cursors):
            nxfl._NXSFile__cursors[key] = IdleCursor()
        with patch.object(NXSFileModule, "READ_TIMEOUT", 0.3):
            start = time.monotonic()
            nxfl._NXSFile__last_write_time = 0
            nxfl.write_scan_points()
            self.assertLess(time.monotonic() - start, 0.9)
        nxfl.close()

    def test_expired_in_read(self):
        # points expired before the view is built: not read again, a scan
        # error once, the next points written
        chunks = [np.array([0.5]), np.array([1.0]), np.array([2.0])]
        cursor = FakeCursor(chunks)
        read = cursor.read

        def expiring(*args, **kwargs):
            view = read()
            if cursor._ll_index == 2:
                raise IndexNoMoreThereError("trimmed")
            return view
        cursor.read = expiring
        stream = FakeStream([])
        stream.cursor = lambda: cursor
        nxfl = self.datadesc_scan({"c2": self.plugin_channels()["c2"]},
                                  {"mot01": stream}, passes=10)
        self.assertEqual(len(nxfl.read_errors), 1)
        self.assertIn("expired before they were read", nxfl.read_errors[0])
        with h5py.File(self.fname, "r") as fl:
            self.assertEqual(fl["/entry/data/mot01"][()].tolist(),
                             [0.5, 2.0])

    def test_expired_references(self):
        # the references after the expired ones are read
        cursor = FakeCursor([["a", "b"], ["c"], ["d"]])
        read = cursor.read

        def expiring(*args, **kwargs):
            view = read()
            if cursor._ll_index == 2:
                raise IndexNoMoreThereError("trimmed")
            return view
        cursor.read = expiring
        nxfl = NXSFile(FakeScan({}), self.fname, self.streams)
        with patch.object(NXSFile, "raw_cursor", return_value=cursor), \
                patch.object(NXSFileModule, "REF_RETRY_DELAY", 0):
            nxfl.add_ref_stream("ref", FakeRefStream([], {}), [])
            for _ in range(3):
                nxfl.read_refs()
        self.assertEqual(nxfl._NXSFile__refs["ref"], ["a", "b", "d"])
        self.assertEqual(len(nxfl.read_errors), 1)

    def test_permanent_open_error(self):
        # no retries for a file which is not locked
        with open(self.fname, "w") as fl:
            fl.write("no hdf5")
        nxfl = NXSFile(FakeScan({}), pathlib.Path(self.fname), self.streams)
        with patch.object(NXSFileModule.time, "sleep") as sleep:
            self.assertRaises(Exception, nxfl.open_file_structure)
            sleep.assert_not_called()

    def test_locked_file(self):
        # the lock of another hdf5 program
        with h5py.File(self.fname, "w"):
            pass
        self.assertFalse(NXSFileModule.is_locked(self.fname))
        self.assertFalse(NXSFileModule.is_locked(self.fname + "x"))
        code = ("import h5py, sys; f = h5py.File(sys.argv[1], 'r'); "
                "print('open', flush=True); sys.stdin.read()")
        proc = subprocess.Popen(
            [sys.executable, "-c", code, self.fname],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        try:
            self.assertIn(b"open", proc.stdout.readline())
            self.assertTrue(NXSFileModule.is_locked(self.fname))
        finally:
            proc.communicate()
        self.assertFalse(NXSFileModule.is_locked(self.fname))


if __name__ == '__main__':
    unittest.main()
