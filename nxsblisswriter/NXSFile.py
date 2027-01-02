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
#

""" Provides the access to a database with NDTS configuration files """

import contextlib
import functools
import gc
import threading
import time
import pathlib
import posixpath
import weakref
from pninexus import nexus, h5cpp
import xml.etree.ElementTree as et
from lxml.etree import XMLParser
from lxml import etree
import numpy as np
import json
import os

# from blissdata.redis_engine.store import DataStore
# from blissdata.redis_engine.scan import ScanState
try:
    # blissdata >= 2 (blissdata.redis_engine.exceptions is removed in 3)
    from blissdata.exceptions import EndOfStream, IndexNoMoreThereError
except ImportError:
    from blissdata.redis_engine.exceptions import (
        EndOfStream, IndexNoMoreThereError)

try:
    import fcntl
except ImportError:
    fcntl = None

try:
    # blissdata >= 2.4 (blissdata.streams.base is deprecated)
    from blissdata.streams import Cursor
except ImportError:
    from blissdata.streams.base import Cursor

try:
    import h5py
except ImportError:
    h5py = None

try:
    # blissdata >= 2.5: plugins with writers of their streams
    from blissdata.streams.plugins import load_plugin
except ImportError:
    load_plugin = None

from .H5Map import H5MapWriter, select_h5map, decode, h5_value, \
    find_item, attributes, item_type
# from blissdata.exceptions import NoScanAvailable


ALLOWED_NXS_SURFIXES = {".nxs", ".h5", ".hdf5", ".nx"}

#: (:obj:`bool`) pninexus creates file structures as the NeXus Data Writer
#:     and reports skipped xml elements (python-pninexus >= 3.7)
XML_REPORT = bool(getattr(nexus, "XML_REPORT", False))

try:
    _npver = np.version.version.split(".")
    NPMAJOR = int(_npver[0])
except Exception:
    NPMAJOR = 1

utf8 = h5cpp.datatype.kVariableString
utf8.encoding = h5cpp.datatype.CharacterEncoding.UTF8

PTH = {
    "long": h5cpp.datatype.Integer,
    "str": utf8,
    "unicode": utf8,
    "ascii": h5cpp.datatype.kVariableString,
    "bool": h5cpp.datatype.kEBool,
    "int": h5cpp.datatype.kInt64,
    "int64": h5cpp.datatype.kInt64,
    "int32": h5cpp.datatype.kInt32,
    "int16": h5cpp.datatype.kInt16,
    "int8": h5cpp.datatype.kInt8,
    "uint": h5cpp.datatype.kInt64,
    "uint64": h5cpp.datatype.kUInt64,
    "uint32": h5cpp.datatype.kUInt32,
    "uint16": h5cpp.datatype.kUInt16,
    "uint8": h5cpp.datatype.kUInt8,
    "float": h5cpp.datatype.kFloat32,
    "float64": h5cpp.datatype.kFloat64,
    "float32": h5cpp.datatype.kFloat32,
    "string": h5cpp.datatype.kVariableString,
}

ATTRDESC = {
    "nexus_type": "type",
    "unit": "units",
    "depends_on": "depends_on",
    "trans_type": "transformation_type",
    "trans_vector": "vector",
    "trans_offset": "offset",
    # "source": "nexdatas_source",
    "strategy": "nexdatas_strategy",
}


NOATTRS = {"name", "label", "dtype", "value", "nexus_path",
           "shape", "stream", "__vmaps__", "__vmaps_shape__"}


#: (:obj:`list` <:obj:`str`>) plugins of streams with JSON references
#:    to frames stored in HDF5 files, e.g. channels of sardana with
#:    value references
REF_PLUGINS = ["sardana_ref"]

#: (:obj:`list` <:obj:`str`>) default VDS plugins
VDS_PLUGINS = ["lima", "asapo_stream", "sardana_ref"]


def stream_plugin(stream):
    """ provides the plugin name of a stream

    :param stream: blissdata stream
    :type stream: :class:`blissdata.streams.base.BaseStream`
    :returns: plugin name or None
    :rtype: :obj:`str`
    """
    try:
        return stream.plugin
    except Exception:
        return None


#: (:obj:`list` <:obj:`str`>) plugins of streams written by nxsblisswriter
#:    itself, i.e. as datasets of their values
NATIVE_PLUGINS = ["default", None]

#: (:obj:`list` <:obj:`str`>) default plugins of streams written by the
#:    writers of their blissdata plugins, i.e. writers which keep only
#:    references to the frames until the end of the scan
PLUGIN_WRITERS = ["lima2"]

#: (:obj:`int`) failed reads of a channel in a row, after which the
#:    channel is not read any more, if they last :data:`BROKEN_READ_TIME`
BROKEN_READS = 10

#: (:obj:`float`) time in seconds of failed reads of a channel in a row,
#:    after which the channel is not read any more, e.g. so that frames of
#:    detector files written later are read
BROKEN_READ_TIME = 120.0

#: (:obj:`float`) delay in seconds of repeated reads of the last references
REF_RETRY_DELAY = 0.2

#: (:obj:`tuple` <:obj:`str`>) attributes of the position of a blissdata
#:    cursor, restored before a failed read is repeated
CURSOR_POSITION = ("_ll_index", "_ll_eos", "_hl_index", "_hl_eos")

#: (:obj:`float`) time in seconds to wait for the next data of a channel,
#:    e.g. so that a scan without data can be stopped
READ_TIMEOUT = 1.0

#: (:obj:`float`) time in seconds to wait for the other scans of a file when
#:    the service is stopped
STOP_WAIT_TIME = 10.0

#: (:obj:`float`) time in seconds the plugin writers wait for the other
#:    scans of a file, e.g. for a scan which does not end
EXCLUSIVE_WAIT_TIME = 3600.0

#: (:obj:`float`) time in seconds a new scan of a file waits for the plugin
#:    writers of a closed scan while the scans which had the file open when
#:    they started waiting are open; then it opens the file, i.e. its data
#:    does not expire in redis.  When those scans are closed, new scans wait
#:    until the plugin writers have written, i.e. for the scans which have
#:    opened the file meanwhile, at most :data:`EXCLUSIVE_WAIT_TIME`, so that
#:    overlapping scans do not delay the plugin writers for ever
ENTER_WAIT_TIME = 30.0

#: (:obj:`int`) retries of opening an existing file, e.g. for the plugin
#:    writers
PLUGIN_OPEN_RETRIES = 5

#: (:obj:`float`) delay of the first retry in seconds, longer for the next
PLUGIN_OPEN_DELAY = 0.5


def is_locked(fname):
    """ checks if a file is locked by HDF5 of another program

    :param fname: file name
    :type fname: :obj:`str`
    :returns: if the file is locked
    :rtype: :obj:`bool`
    """
    if fcntl is None:
        return False
    try:
        with open(fname, "r+b") as fl:
            try:
                fcntl.flock(fl, fcntl.LOCK_EX | fcntl.LOCK_NB)
                fcntl.flock(fl, fcntl.LOCK_UN)
            except BlockingIOError:
                return True
    except OSError:
        # e.g. missing or without the permissions
        pass
    return False


class FileAccess(object):

    """ access to the files of the scan writer threads: a file is opened by
    the plugin writers, i.e. with h5py, only if no scan has it open with
    h5cpp, and the other way round
    """

    def __init__(self):
        """ constructor """
        #: (:class:`threading.Condition`) condition of the access
        self.__condition = threading.Condition()
        #: (:obj:`dict` <:obj:`str`, :obj:`list` <:class:`weakref.ref`>>)
        #:    :class:`NXSFile` objects with the file open with h5cpp
        self.__users = {}
        #: (:obj:`set` <:obj:`str`>) files open by the plugin writers
        self.__exclusive = set()
        #: (:obj:`dict` <:obj:`str`, :obj:`int`>) plugin writers waiting
        #:    for the files, the scans which start later wait for them
        self.__pending = {}
        #: (:obj:`dict` <:obj:`str`, :obj:`int`>) plugin writers whose
        #:    scans, which had the files open when they started waiting,
        #:    have closed them: no new scan opens the files
        self.__ready = {}

    def __remove(self, path, owner=None):
        """ removes an object and the deleted ones, in the condition """
        users = [ref for ref in self.__users.get(path, [])
                 if ref() is not None and ref() is not owner]
        if users:
            self.__users[path] = users
        else:
            self.__users.pop(path, None)
        return users

    def enter(self, path, owner, stopping=None, waiting=None):
        """ waits for the plugin writers before the file is opened, also
        for the ones which wait for the other scans of the file: at most
        :data:`ENTER_WAIT_TIME` while the scans which had the file open when
        they started waiting are not closed, then until they have written

        :param path: file path
        :type path: :obj:`str`
        :param owner: object which opens the file
        :type owner: :class:`NXSFile`
        :param stopping: provides if the service is stopped, then the file
                         is not opened
        :type stopping: `callable`
        :param waiting: called once, outside the lock, if the scan waits
                        for plugin writers which wait for other scans
        :type waiting: `callable`
        """
        warned = False
        while True:
            with self.__condition:
                last = time.monotonic() + ENTER_WAIT_TIME
                while path in self.__exclusive or self.__ready.get(path) or (
                        self.__pending.get(path) and
                        time.monotonic() < last):
                    if stopping is not None and stopping():
                        raise TimeoutError(
                            "the file is used by the plugin writers of "
                            "another scan and the service is stopped")
                    if not warned and waiting is not None and \
                            self.__ready.get(path) and \
                            path not in self.__exclusive:
                        break
                    self.__condition.wait(0.5)
                else:
                    self.__users.setdefault(path, []).append(
                        weakref.ref(owner))
                    return
            warned = True
            # not in the lock, e.g. a slow log
            waiting()

    def leave(self, path, owner):
        """ the file is closed

        :param path: file path
        :type path: :obj:`str`
        :param owner: object which closed the file
        :type owner: :class:`NXSFile`
        """
        with self.__condition:
            self.__remove(path, owner)
            self.__condition.notify_all()

    @contextlib.contextmanager
    def exclusive(self, path, owner, waiting=None, stopping=None):
        """ the closed file for the plugin writers, when the other scans
        have closed it, but at most :data:`EXCLUSIVE_WAIT_TIME`; scans which
        start while they wait or write wait for them, at most
        :data:`ENTER_WAIT_TIME` while the scans which had the file open
        before are not closed, i.e. only the scans which start in this time
        are waited for as well

        :param path: file path
        :type path: :obj:`str`
        :param owner: object which closed the file
        :type owner: :class:`NXSFile`
        :param waiting: called once if the file is open
        :type waiting: `callable`
        :param stopping: provides if the service is stopped, then the other
                         scans are waited for only :data:`STOP_WAIT_TIME`
        :type stopping: `callable`
        """
        with self.__condition:
            self.__remove(path, owner)
            self.__condition.notify_all()
            users = bool(self.__remove(path))
        if users:
            # e.g. not closed objects of a failed scan, without blocking
            # the other scans
            gc.collect()
        with self.__condition:
            # the scans which have the file open now, as the weakref
            # objects: the ids of freed ones could be reused
            before = list(self.__remove(path))
        if before and waiting is not None:
            # not in the lock, e.g. a slow log
            waiting()
        with self.__condition:
            self.__pending[path] = self.__pending.get(path, 0) + 1
            ready = False
            try:
                end = None
                last = time.monotonic() + EXCLUSIVE_WAIT_TIME
                while path in self.__exclusive or self.__remove(path):
                    if not ready and not any(
                            ref is old for ref in self.__remove(path)
                            for old in before):
                        # no new scans, i.e. only the ones which have
                        # started since are waited for
                        ready = True
                        self.__ready[path] = self.__ready.get(path, 0) + 1
                    if stopping is not None and stopping():
                        if end is None:
                            end = time.monotonic() + STOP_WAIT_TIME
                        elif time.monotonic() > end:
                            raise TimeoutError(
                                "the file is still open by another scan")
                    if time.monotonic() > last:
                        raise TimeoutError(
                            "the file is still open by another scan after "
                            "%s s" % EXCLUSIVE_WAIT_TIME)
                    self.__condition.wait(0.5)
                self.__exclusive.add(path)
            finally:
                self.__pending[path] -= 1
                if not self.__pending[path]:
                    self.__pending.pop(path)
                if ready:
                    self.__ready[path] -= 1
                    if not self.__ready[path]:
                        self.__ready.pop(path)
                self.__condition.notify_all()
        try:
            yield
        finally:
            with self.__condition:
                self.__exclusive.discard(path)
                self.__condition.notify_all()


#: (:class:`FileAccess`) access to the files of all scans
FILE_ACCESS = FileAccess()


def plugin_writer_plugins(plugin_writers):
    """ provides the plugins of streams written by their plugin writers

    :param plugin_writers: True for :data:`PLUGIN_WRITERS`, a list of
        plugins, also separated by commas or spaces, ``*`` for all plugins,
        False, empty or ``none`` for none
    :type plugin_writers: :obj:`bool` or :obj:`list` <:obj:`str`>
    :returns: plugins
    :rtype: :obj:`list` <:obj:`str`>
    """
    if plugin_writers is True:
        return list(PLUGIN_WRITERS)
    if not plugin_writers:
        return []
    if isinstance(plugin_writers, str):
        plugin_writers = [plugin_writers]
    plugins = []
    for pls in plugin_writers:
        # e.g. lima2,lima of a tango property
        for pl in str(pls or "").replace(",", " ").split():
            # none, e.g. of a tango property, which cannot be empty
            if pl.lower() != "none" and pl not in plugins:
                plugins.append(pl)
    return plugins


def plugin_writer_class(stream, streams=None, errors=None):
    """ provides the writer class of the blissdata plugin of a stream,
    i.e. ``writer_cls`` of the plugin module (blissdata >= 2.5)

    :param stream: blissdata stream
    :type stream: :class:`blissdata.streams.BaseStream`
    :param streams: logs, e.g. of a broken plugin
    :type streams: :class:`StreamSet` or :class:`tango.LatestDeviceImpl`
    :param errors: gets the error if the writer cannot be loaded
    :type errors: :obj:`list` <:obj:`str`>
    :returns: writer class or None
    :rtype: :obj:`type`
    """
    if load_plugin is None:
        return None
    plugin = stream_plugin(stream)
    if not plugin:
        return None
    try:
        module = load_plugin(plugin)
        return getattr(module, "writer_cls", None) if module else None
    except Exception as e:
        if errors is not None:
            errors.append(str(e))
        if streams is not None:
            streams.warn(
                "plugin_writer_class() - the writer of the %s plugin "
                "cannot be loaded, the stream is written by "
                "nxsblisswriter: %s" % (plugin, str(e)))
        return None


def stream_info(stream):
    """ provides the info of a stream definition

    It does not need the stream plugin, i.e. it works also for streams
    of missing blissdata plugins.

    :param stream: blissdata stream
    :type stream: :class:`blissdata.streams.base.BaseStream`
    :returns: stream info
    :rtype: :obj:`dict` <:obj:`str`, `any`>
    """
    try:
        return dict(stream.info or {})
    except Exception:
        return {}


class RawEvents(object):

    """ raw events of a stream, e.g. JSON references of a sardana_ref
    stream, read without the blissdata plugin of the stream
    """

    def __init__(self, stream):
        """ constructor

        :param stream: blissdata stream
        :type stream: :class:`blissdata.streams.base.BaseStream`
        """
        self.__stream = stream

    @property
    def event_stream(self):
        """ low level event stream
        """
        return self.__stream.event_stream

    def _need_last_only(self, last_only):
        return last_only

    def _build_view_from_events(self, index, events, last_only):
        return RawEventView(events)

    def cursor(self):
        """ provides a cursor of raw events

        :returns: cursor
        :rtype: :class:`blissdata.streams.base.Cursor`
        """
        return Cursor(self)


class RawEventView(object):

    """ view of raw events, expired events are None
    """

    def __init__(self, events):
        """ constructor

        :param events: event range
        :type events: :class:`blissdata.streams.base.EventRange`
        """
        self.__events = events

    @property
    def index(self):
        return self.__events.index

    def __len__(self):
        return len(self.__events)

    def get_data(self):
        """ provides events

        :returns: events, None for expired events
        :rtype: :obj:`list`
        """
        return [None] * int(self.__events.nb_expired) \
            + list(self.__events.data)


def reference_source(event, info=None):
    """ provides the HDF5 source of a frame reference event

    The ``data_index`` of the event selects a frame of a stacked
    dataset, ``None`` the whole dataset and its absence the event index.
    The ``{index}`` placeholder of ``data_path`` is resolved with
    ``data_index`` or the event index, as the sardana_ref plugin does.

    :param event: reference event, i.e. ``{"index", "filename",
                  "file_path", "data_path", "data_index"}``
    :type event: :obj:`dict` <:obj:`str`, `any`>
    :param info: stream info with ``file_path`` and ``data_path`` defaults
    :type info: :obj:`dict` <:obj:`str`, `any`>
    :returns: (file path, data path, data index) or None if the event
              does not refer to an HDF5 dataset
    :rtype: (:obj:`str`, :obj:`str`, :obj:`int`)
    """
    if not isinstance(event, dict) or not event:
        return None
    info = info or {}
    uri = str(event.get("filename") or "").strip()
    if uri and "://" in uri and \
            not uri.lower().startswith("h5file:"):
        # e.g. file:///<path>.tiff
        return None
    file_path = event.get("file_path") or info.get("file_path")
    data_path = event.get("data_path") or info.get("data_path")
    if not file_path or not data_path:
        return None
    index = event.get("index")
    data_index = event["data_index"] if "data_index" in event else index
    if "{index}" in str(data_path):
        try:
            data_path = str(data_path).format(
                index=int(data_index if data_index is not None else index))
        except Exception:
            return None
        data_index = None
    if data_index is not None:
        try:
            data_index = int(data_index)
        except Exception:
            return None
    return str(file_path), str(data_path), data_index


def reference_vmap(position, source, shape):
    """ provides a virtual map of one frame reference

    :param position: frame position in the virtual dataset
    :type position: :obj:`int`
    :param source: (file path, data path, data index),
                   see :func:`reference_source`
    :type source: :obj:`tuple`
    :param shape: shape of the virtual dataset, i.e. [points] + frame shape
    :type shape: :obj:`list` < :obj:`int` >
    :returns: virtual map
    :rtype: :obj:`dict`
    """
    file_path, data_path, data_index = source
    frame = list(shape[1:])
    block = [1] + frame
    offset = [0] * len(shape)
    offset[0] = position
    vmap = {
        "class": "VirtualDataMap",
        "filename": file_path,
        "path": data_path,
        "view": {"class": "View",
                 "dataspace": {"class": "Simple", "shape": list(shape)},
                 "selection": {"offset": offset, "block": block,
                               "stride": block,
                               "count": [1] * len(block)}},
    }
    if data_index is None:
        # one whole frame in the dataset
        vmap["sourceview"] = {
            "class": "View",
            "dataspace": {"class": "Simple", "shape": frame or [1]}}
    else:
        soffset = [0] * len(block)
        soffset[0] = data_index
        vmap["sourceview"] = {
            "class": "View",
            "dataspace": {"class": "Simple",
                          "shape": [data_index + 1] + frame},
            "selection": {"offset": soffset, "block": block,
                          "stride": block, "count": [1] * len(block)}}
    return vmap


def reference_frame(source):
    """ provides dtype and shape of a referenced frame from its file

    :param source: (file path, data path, data index),
                   see :func:`reference_source`
    :type source: :obj:`tuple`
    :returns: (dtype, frame shape) or None if the file cannot be read
    :rtype: (:obj:`str`, :obj:`list` < :obj:`int` >)
    """
    if h5py is None or source is None:
        return None
    file_path, data_path, data_index = source
    try:
        with h5py.File(file_path, "r") as h5:
            dset = h5[data_path]
            shape = list(dset.shape)
            if data_index is not None:
                shape = shape[1:]
            return dset.dtype.name, shape
    except Exception:
        return None


def first(array):
    """  get first element if the only

    :param array: numpy array
    :type array: :class:`numpy.ndarray`
    :returns: first element of the array
    :type array: :obj:`any`
    """
    try:
        if isinstance(array, np.ndarray) and len(array) == 1:
            return array[0]
    except Exception:
        try:
            if hasattr(array, "all"):
                if NPMAJOR < 2:
                    array = array.all()
                if hasattr(array, "decode"):
                    return array.decode()
        except Exception:
            pass
    return array


def saving_requested(scan_info):
    """ checks if the publisher requests saving of the scan

    Scans published with ``save`` set to false, e.g. Sardana scans with
    disabled NeXus saving, or without ``filename`` are not saved.
    Scans without ``save`` are saved if ``filename`` is given.

    :param scan_info: blissdata scan info
    :type scan_info: :obj:`dict` <:obj:`str`, `any`>
    :returns: True if the scan should be saved
    :rtype: :obj:`bool`
    """
    if "save" in scan_info and not scan_info["save"]:
        return False
    return bool(scan_info.get("filename"))


def snapshot_value(snapshot, name, default=None):
    """ provides the value of a snapshot element

    :param snapshot: scan snapshot, i.e. ``scan.info["snapshot"]``
    :type snapshot: :obj:`dict` <:obj:`str`, `any`>
    :param name: element name, e.g. ``serialno``
    :type name: :obj:`str`
    :param default: value used when the element or its value is missing
    :type default: `any`
    :returns: element value
    :rtype: `any`
    """
    element = snapshot.get(name) if hasattr(snapshot, "get") else None
    if hasattr(element, "get") and "value" in element:
        return element["value"]
    return default


def create_nexus_file(scan,
                      streams,
                      default_nexus_path="/scan{serialno}:NXentry/"
                      "instrument:NXinstrument/collection",
                      vmaps_shape_plugins=None,
                      vds_plugins=None,
                      serialno_from_scan_number=False,
                      plugin_writers=True,
                      stopping=None):
    """ open nexus file

    :param scan: blissdata scan
    :type scan: :obj:`blissdata.redis_engine.scan.Scan`
    :param streams: tango-like steamset class
    :type streams: :class:`StreamSet` or :class:`tango.LatestDeviceImpl`
    :param default_nexus_path: default nexus path
    :type default_nexus_path: :obj:`str`
    :param vmaps_shape_plugins: vmaps_shape plugins
    :type vmaps_shape_plugins: :obj:`list` <:obj:`str`>
    :param vds_plugins: vds plugins
    :type vds_plugins: :obj:`list` <:obj:`str`>
    :param serialno_from_scan_number: use ``_<scan number>`` with 5 digits
        as ``serialno`` when the scan snapshot does not provide it,
        e.g. ``/scan_00012`` for Sardana scans as the NeXus file recorder
    :type serialno_from_scan_number: :obj:`bool`
    :param plugin_writers: plugins of streams written by the writers of
        their blissdata plugins (blissdata >= 2.5), True for
        :data:`PLUGIN_WRITERS`, ``*`` for all plugins
    :type plugin_writers: :obj:`bool` or :obj:`list` <:obj:`str`>
    :param stopping: provides if the service is stopped
    :type stopping: `callable`
    :returns: nexus file object
    :rtype: :obj:`NXSFile`
    """
    fpath = pathlib.Path(scan.info["filename"])
    if fpath.suffix not in ALLOWED_NXS_SURFIXES:
        fpath = fpath.with_suffix(".nxs")

    fdir = fpath.parent
    if not fdir.is_dir():
        fdir.mkdir(parents=True)

    number = scan.number
    snapshot = scan.info.get("snapshot") or {}
    serialno = snapshot_value(snapshot, "serialno", None)
    if serialno is None:
        serialno = ""
        if serialno_from_scan_number and number is not None:
            serialno = "_%05i" % int(number)
    entryname = snapshot_value(snapshot, "entryname", "entry")

    nxsfl = NXSFile(scan, fpath,
                    streams,
                    default_nexus_path.format(
                        number=number, serialno=serialno, entryname=entryname),
                    vmaps_shape_plugins, vds_plugins,
                    plugin_writers=plugin_writers
                    )
    # also when the file waits for the plugin writers of another scan
    nxsfl.stopping = stopping
    # append mode: open the existing file so that its root is available,
    # otherwise create a new file structure
    if not fpath.exists():
        nxsfl.create_file_structure()
    else:
        nxsfl.open_file_structure()
    return nxsfl


class NXSFile:

    def __init__(self, scan, fpath, streams,
                 default_nexus_path="/scan{serialno}:NXentry/"
                 "instrument:NXinstrument/collection",
                 vmaps_shape_plugins=None,
                 vds_plugins=None,
                 max_write_interval=1,
                 plugin_writers=True):
        """ constructor

        :param scan: blissdata scan
        :type scan: :obj:`blissdata.redis_engine.scan.Scan`
        :param fpath: nexus file path
        :type fpath: :obj:`pathlib.Path`
        :param streams: tango-like steamset class
        :type streams: :class:`StreamSet` or :class:`tango.LatestDeviceImpl`
        :param default_nexus_path: default nexus path
        :type default_nexus_path: :obj:`str`
        :param vmaps_shape_plugins: vmaps_shape plugins
        :type vmaps_shape_plugins: :obj:`list` <:obj:`str`>
        :param vds_plugins: vds plugins
        :type vds_plugins: :obj:`list` <:obj:`str`>
        :param max_write_interval: max write interval
        :type max_write_interval: :obj:`int`
        :param plugin_writers: plugins of streams without the native
            writing, e.g. lima2, written by the writers of their
            blissdata plugins (blissdata >= 2.5) after the scan, True for
            :data:`PLUGIN_WRITERS`, ``*`` for all plugins.  The writers
            get the file only after the scan, i.e. a writer which buffers
            its data, not only frame references, keeps it in memory.
        :type plugin_writers: :obj:`bool` or :obj:`list` <:obj:`str`>
        """
        self.__scan = scan
        self.__fpath = fpath
        #: (:class:`StreamSet` or :class:`tango.LatestDeviceImpl`) stream set
        self._streams = streams
        self.__default_nexus_path = default_nexus_path
        self.__mfile = None
        self.__cursors = {}
        self.__nxfields = {}
        self.__lbnames = {}
        self.__last_write_time = 0
        self.__max_write_interval = max_write_interval
        #: (:obj:`list` <:obj:`str`>) vmaps shape plugins
        self.__vmaps_shape_plugins = vmaps_shape_plugins or []
        self.__vds = {}
        #: (:obj:`list` <:obj:`str`>) vds plugins
        self.__vds_plugins = vds_plugins or list(VDS_PLUGINS)
        #: (:obj:`list` <:obj:`str`>) plugins of streams written by the
        #:     writers of their blissdata plugins (blissdata >= 2.5)
        self.__plugin_writers = plugin_writer_plugins(plugin_writers)
        #: (:obj:`set` <:obj:`str`>) channels whose cursors cannot be read
        self.__broken_channels = set()
        #: (:obj:`dict` <:obj:`str`, :obj:`type`>) writer classes of the
        #:     streams, None for native writing
        self.__writer_classes = {}
        #: (:obj:`dict` <:obj:`str`, :obj:`int`>) failed reads in a row
        self.__read_failures = {}
        #: (:obj:`dict` <:obj:`str`, :obj:`float`>) start of the failed
        #:     reads in a row
        self.__failure_start = {}
        #: (:obj:`dict` <:obj:`str`, `any`>) views whose data cannot be
        #:     read, read again for cursors whose position is not known
        self.__failed_views = {}
        #: (:obj:`set` <:obj:`str`>) channels which may miss points
        self.__missing = set()
        #: (:obj:`set` <:obj:`str`>) channels with lost points
        self.__lost = set()
        #: (:obj:`dict` <:obj:`str`, :obj:`str`>) errors of plugin writers
        #:     which cannot be loaded
        self.__writer_errors = {}
        #: (:obj:`list` <:obj:`str`>) errors of channels not read any more
        self.__read_errors = []
        #: (:obj:`list` <:obj:`str`>) errors of the plugin streams
        self.__plugin_errors = []
        #: (:obj:`dict` <:obj:`str`, :obj:`int`>) expired points of channels
        self.__expired = {}
        #: (:obj:`set` <:obj:`str`>) datasets with data not written
        self.__unwritten = set()
        #: (`callable`) provides if the service is stopped
        self.stopping = None
        #: (:obj:`bool`) missing packages of the plugin writers reported
        self.__nowriters = False
        #: (:obj:`set` <:obj:`str`>) paths of the plugin streams, whose
        #:     INIT snapshot items and links wait for prepareChannels
        self.__defer_paths = set()
        #: (:obj:`list` <:obj:`dict`>) deferred INIT snapshot items
        self.__deferred_items = []
        #: (:obj:`list` <:obj:`dict`>) deferred INIT datasource links
        self.__deferred_links = []
        #: (:obj:`dict` <:obj:`str`, :obj:`dict`>) plugin writers of streams
        #:     with their nexus paths and attributes
        self.__pwriters = {}
        #: (:obj:`set` <:obj:`str`>) streams written by nxsblisswriter
        #:     itself, i.e. not by plugin writers
        self.__native_keys = set()
        #: (:obj:`list` <:obj:`dict`>) further locations of plugin streams
        #:     with their own attributes, virtual datasets of the dataset
        #:     written by the plugin writer
        self.__pcopies = []
        #: (:obj:`dict` <:obj:`str`, :class:`Cursor`>) cursors of raw
        #:     events of reference streams, e.g. sardana_ref
        self.__ref_cursors = {}
        #: (:obj:`dict` <:obj:`str`, :obj:`list`>) reference events
        #:     of reference streams
        self.__refs = {}
        #: (:obj:`list` <:obj:`dict`>) links with datasources, i.e. links
        #:     with targets provided by datasources
        self.__dslinks = []
        #: (:class:`nxsblisswriter.H5Map.H5MapWriter`) writer of the h5map
        #:     of the file used without the XML configuration
        self.__h5map = None
        #: (:obj:`list` <:obj:`dict`>) channels of the h5map stream datasets
        self.__h5map_channels = []
        #: (:obj:`list` <:obj:`dict`>) further h5map locations of streams
        #:     with their own attributes, i.e. virtual datasets of the
        #:     first locations at the end of the scan
        self.__stream_copies = []
        #: (:obj:`bool`) create the file structure with the nexdatas xml
        #:     dialect of pninexus, otherwise the xml is cured before
        self.xml_report = XML_REPORT

    @functools.cached_property
    def channels(self):
        """ returns a list of channels with description

        Without the XML configuration, they are the streams of
        the h5map stream datasets.

        :returns: list of channels descriptions
        :rtype: :obj:`list` <:obj: `dict` >
        """
        if self.__h5map is not None:
            return tuple(self.__h5map_channels)
        return tuple(ch for ch in self.__scan.info["datadesc"].values())

    @functools.cached_property
    def labels(self):
        """ returns a list of channels with description

        :returns: list of channel labels
        :rtype: :obj:`list` <:obj: `str` >
        """
        labels = (ch["label"] for ch in self.channels if "label" in ch)
        return tuple(label.replace(" ", "_") for label in labels)

    def create_file_structure(self):
        """ create nexus structure
        """
        si = self.__scan.info
        filename = str(self.__fpath.absolute())
        snapshot = {}
        if "snapshot" in si:
            snapshot = si["snapshot"]
        xmlc = self.xml_configuration(snapshot)
        self.open_h5cpp_file(
            lambda: nexus.create_file(filename,
                                      h5cpp.file.AccessFlags.TRUNCATE))
        root = self.__mfile.root()
        if xmlc:
            if self.xml_report:
                self.create_from_xml(root, xmlc)
            else:
                nexus.create_from_string(root, self.cure_xml(xmlc))
        else:
            self.write_h5map(root)

    def open_h5cpp_file(self, opener):
        """ opens the file with h5cpp, not at the same time as the plugin
        writers of another scan

        :param opener: function opening the file
        :type opener: `callable`
        """
        path = os.path.realpath(str(self.__fpath))
        FILE_ACCESS.enter(
            path, self,
            lambda: self.stopping is not None and self.stopping(),
            lambda: self._streams.warn(
                "NXSFile::open_h5cpp_file() - %s waits for the plugin "
                "writers of another scan, which wait for the other scans "
                "of the file" % self.__fpath))
        try:
            self.__mfile = opener()
        except Exception:
            FILE_ACCESS.leave(path, self)
            raise

    def retry_open(self, opener):
        """ opens an existing file with retries if it is locked, e.g. when
        it is shortly opened by another program; other errors, e.g. of a
        damaged or read-only file, are raised at once

        :param opener: function opening the file
        :type opener: `callable`
        :returns: file
        :rtype: `any`
        """
        for attempt in range(PLUGIN_OPEN_RETRIES):
            try:
                return opener()
            except Exception as e:
                locked = is_locked(str(self.__fpath.absolute()))
                if not locked and "lock" not in str(e).lower():
                    # e.g. a damaged or read-only file
                    raise
                if not locked or (
                        self.stopping is not None and self.stopping()):
                    # once more, as the lock could be released just now
                    break
                self._streams.warn(
                    "NXSFile::retry_open() - %s cannot be opened, "
                    "attempt %s of %s: %s"
                    % (self.__fpath, attempt + 1, PLUGIN_OPEN_RETRIES + 1,
                       str(e)))
                time.sleep(PLUGIN_OPEN_DELAY * (attempt + 1))
        return opener()

    def create_from_xml(self, root, xmlc):
        """ creates the file structure from the xml configuration

        pninexus creates the objects as the NeXus Data Writer and reports
        the links with datasources, which are created by
        :meth:`create_datasource_links`.

        :param root: nexus root group
        :type root: :class:`pninexus.h5cpp.node.Group`
        :param xmlc: xml configuration
        :type xmlc: :obj:`str`
        """
        self.__dslinks = []
        skipped = nexus.create_from_string_with_report(
            root, xmlc, "nexdatas")
        for item in skipped:
            if item.tag == "link":
                try:
                    link = et.fromstring(
                        item.xml, parser=XMLParser(collect_ids=False))
                except Exception as e:
                    self._streams.error(
                        "NXSFile::create_from_xml() - %s: %s"
                        % (item.path, str(e)))
                    continue
                if link.find("datasource") is not None:
                    parent = item.path.rsplit("/", 1)[0] or "/"
                    self.__dslinks.append(
                        self.datasource_link(link, parent))
                    continue
            self._streams.info(
                "NXSFile::create_from_xml() - %s %s not created: %s"
                % (item.tag, item.path, item.reason))

    def cure_xml(self, xmlc):
        """ adapts the xml configuration to pninexus without
        the nexdatas xml dialect, i.e. python-pninexus < 3.7

        Links with datasources and fields with dimensions are removed,
        the latter are created with the scan data.

        :param xmlc: xml configuration
        :type xmlc: :obj:`str`
        :returns: xml configuration for pninexus
        :rtype: :obj:`str`
        """
        xmlc1 = xmlc.replace('"NX_DATE_TIME"', '"NX_CHAR"')
        xmlc2 = xmlc1.replace('index="1"', 'index="0"').replace(
            'index="2"', 'index="1"').replace('index="3"', 'index="2"')
        etroot = et.fromstring(
            xmlc2, parser=XMLParser(collect_ids=False))
        self.__dslinks = self.extract_datasource_links(etroot)
        etdims = etroot.findall(".//dimensions")
        for etdim in etdims:
            dparent = etdim.getparent()
            if dparent.tag in ["field", "vds"]:
                ddparent = dparent.getparent()
                ddparent.remove(dparent)
        return etree.tostring(etroot, encoding='unicode',
                              method='xml', pretty_print=True)

    def open_file_structure(self):
        """ open an existing nexus file in append mode

        It ensures that the file root exists so that writing the snapshot
        and the scan points does not fail with
        ``'NoneType' object has no attribute 'root'``.
        """
        filename = str(self.__fpath.absolute())
        self.open_h5cpp_file(
            lambda: self.retry_open(
                lambda: nexus.open_file(
                    filename, h5cpp.file.AccessFlags.READWRITE)))
        if not self.xml_configuration(self.__scan.info.get("snapshot")):
            self.write_h5map(self.__mfile.root())

    @classmethod
    def xml_configuration(cls, snapshot):
        """ provides the XML configuration of NXSDataWriter

        :param snapshot: scan snapshot
        :type snapshot: :obj:`dict` <:obj:`str`, `any`>
        :returns: XML configuration or None
        :rtype: :obj:`str`
        """
        try:
            return snapshot["nxsdatawriter_xmlsettings"]["value"] or None
        except Exception:
            return None

    def find_h5map(self):
        """ provides the h5map of the file from the scan info

        :returns: root group of the h5map or None
        :rtype: :obj:`dict` <:obj:`str`, `any`>
        """
        si = self.__scan.info
        return select_h5map(
            si.get("h5maps"),
            [str(self.__fpath), si.get("filename")])

    def write_h5map(self, root):
        """ writes the file structure from the h5map of the scan

        It is used when the scan has no XML configuration.

        :param root: nexus root group
        :type root: :class:`pninexus.h5cpp.node.Group`
        :returns: if the h5map was written
        :rtype: :obj:`bool`
        """
        h5map = self.find_h5map()
        if h5map is None:
            self._streams.error(
                "NXSFile::create_file_structure() - "
                "no XML configuration and no h5map of %s" % self.__fpath)
            return False
        writer = H5MapWriter(self, h5map)
        try:
            writer.write(root)
        except Exception as e:
            self._streams.error(
                "NXSFile::write_h5map() - %s" % str(e))
            return False
        self.__h5map = writer
        self._streams.info(
            "NXSFile::write_h5map() - h5map of %s written" % self.__fpath)
        return True

    def update_h5map(self):
        """ writes items added to the h5map until the end of the scan,
        e.g. FINAL fields
        """
        if self.__h5map is None or self.__mfile is None:
            return
        h5map = self.find_h5map()
        if h5map is None:
            return
        try:
            self.__h5map.update(self.__mfile.root(), h5map)
        except Exception as e:
            self._streams.error(
                "NXSFile::update_h5map() - %s" % str(e))
        # the attributes of the plugin streams of the final h5map, only of
        # a dataset or stream item with attributes; without them the
        # attributes of the scan start are kept
        for pw in list(self.__pwriters.values()) + self.__pcopies:
            if pw.get("fromh5map"):
                item = find_item(h5map, pw["h5path"])
                if isinstance(item, dict) and "attributes" in item and \
                        item_type(item) not in (
                            "group", "soft_link", "external_link"):
                    pw["h5map"] = dict(attributes(item))

    def skip_snapshot_item(self, item):
        """ checks if a snapshot item is provided by the h5map

        Snapshot items without a nexus path, or with a path of
        the h5map, are skipped when the h5map is used.

        :param item: snapshot item
        :type item: :obj:`dict` <:obj:`str`, `any`>
        :returns: if the item should be skipped
        :rtype: :obj:`bool`
        """
        if self.__h5map is None:
            return False
        nxpath = item.get("nexus_path") if isinstance(item, dict) else None
        if not nxpath:
            return True
        attr = None
        if "@" in nxpath:
            nxpath, attr = nxpath.split("@", 1)
        h5path = "/" + "/".join(
            nd.split(":")[0] for nd in nxpath.split("/") if nd)
        if attr:
            h5path = "%s@%s" % (h5path, attr)
        return h5path in self.__h5map.paths

    def plugin_stream_paths(self):
        """ provides the paths of the streams of the plugin writers
        before prepareChannels

        :returns: hdf5 paths
        :rtype: :obj:`set` <:obj:`str`>
        """
        paths = set()
        if not self.__plugin_writers:
            return paths
        try:
            streams = self.__scan.streams
            if self.__h5map is not None:
                # without the channels of other streams, as in
                # prepare_h5map_channels
                skipped = set()
                for ch in (self.__scan.info.get("datadesc") or {}).values():
                    if "stream" in ch and ch["stream"] not in ["stream"]:
                        skipped.add(ch.get("label"))
                        skipped.add(ch.get("name"))
                locations = [(key, path)
                             for path, key, _ in self.__h5map.streams
                             if key not in skipped]
            else:
                locations = []
                for ch in (self.__scan.info.get("datadesc") or {}).values():
                    if "stream" in ch and ch["stream"] not in ["stream"]:
                        continue
                    key = ch.get("label")
                    locations.append((key, ch.get(
                        "nexus_path",
                        "%s/%s" % (self.__default_nexus_path, key))))
            for key, nxpath in locations:
                stream = streams.get(key)
                kind = getattr(stream, "kind", None)
                if isinstance(kind, str) and kind in (
                        "broken_plugin", "missing_plugin"):
                    # reported by prepareChannels
                    continue
                if stream is not None and \
                        self.plugin_writer(stream, key) is not None:
                    paths.add("/" + "/".join(
                        nd.split(":")[0] for nd in nxpath.split("/") if nd))
        except Exception as e:
            self._streams.warn(
                "NXSFile::plugin_stream_paths() - %s" % str(e))
        return paths

    def snapshot_item_path(self, item, default_nexus_path):
        """ provides the hdf5 path of a snapshot item without attribute

        :param item: snapshot item
        :type item: :obj:`dict`
        :param default_nexus_path: default nexus path
        :type default_nexus_path: :obj:`str`
        :returns: hdf5 path
        :rtype: :obj:`str`
        """
        nxpath = (item.get("nexus_path", default_nexus_path) or "")
        nxpath = nxpath.split("@", 1)[0]
        return "/" + "/".join(
            nd.split(":")[0] for nd in nxpath.split("/") if nd)

    def write_deferred_init(self):
        """ writes the INIT snapshot items and datasource links at the
        paths of plugin streams, after prepareChannels
        """
        self.__defer_paths = set()
        items, self.__deferred_items = self.__deferred_items, []
        links, self.__deferred_links = self.__deferred_links, []
        if items:
            root = self.__mfile.root()
            for ds, item, default in items:
                try:
                    self.write_snapshot_item(root, item, default)
                except Exception as e:
                    self._streams.error(
                        "NXSFile::write_deferred_init() %s %s %s"
                        % (ds, item, str(e)))
        if links:
            self.create_datasource_links(["INIT"], links)

    def write_init_snapshot(self):
        """ write init data
        """
        si = self.__scan.info
        root = self.__mfile.root()
        # the paths of the plugin streams are known after prepareChannels
        self.__defer_paths = self.plugin_stream_paths()
        snapshot = {}
        if "snapshot" in si:
            snapshot = si["snapshot"]
        for ds, items in snapshot.items():
            if not isinstance(items, list):
                items = [items]
            for item in items:
                strategy = None
                if "strategy" in item:
                    strategy = item["strategy"]
                if not strategy or strategy in ["INIT"]:
                    if self.skip_snapshot_item(item):
                        continue
                    default = "%s/%s" % (self.__default_nexus_path, ds)
                    if self.__defer_paths and self.snapshot_item_path(
                            item, default) in self.__defer_paths:
                        self.__deferred_items.append((ds, item, default))
                        continue
                    try:
                        # print("WRITE", ds, strategy)
                        self.write_snapshot_item(
                            root, item,
                            "%s/%s" % (self.__default_nexus_path, ds))
                    except Exception as e:
                        self._streams.error(
                            "NXSFile::write_init_snapshot() %s %s %s %s"
                            % (ds, strategy, item, str(e)))
        self.create_datasource_links(["INIT"])

    def prepareChannels(self):
        """ prepare cursors
        """
        try:
            if self.__h5map is not None:
                self.prepare_h5map_channels()
            else:
                self.prepare_xml_channels()
        except Exception:
            self.__dict__.pop("channels", None)
            self.__dict__.pop("labels", None)
            try:
                self.write_deferred_init()
            except Exception as e:
                # the error of prepareChannels is raised
                self._streams.error(
                    "NXSFile::write_deferred_init() - %s" % str(e))
            raise
        # the channels of the prepared streams, not of an earlier read
        self.__dict__.pop("channels", None)
        self.__dict__.pop("labels", None)
        self.write_deferred_init()

    def prepare_xml_channels(self):
        """ prepare cursors of the channels of the XML configuration
        """
        self.__cursors = {}
        self.__nxfields = {}
        #         for key, stream in self.__scan.streams.items():
        # -           self.__cursors[key] = stream.cursor()
        for ch in self.channels:
            # one broken channel, e.g. of a missing blissdata plugin,
            # does not stop the other ones
            key = ch.get("label")
            newcursor = key not in self.__cursors
            nnames = len(self.__lbnames.get(key, []))
            try:
                self.prepare_xml_channel(ch)
            except Exception as e:
                # no name of the channel, i.e. no dataset to write
                if key in self.__lbnames:
                    del self.__lbnames[key][nnames:]
                if "stream" in ch and ch["stream"] not in ["stream"]:
                    # a channel of another stream, which is not read
                    self._streams.warn(
                        "NXSFile::prepareChannels() - %s of another stream "
                        "is not created: %s" % (ch.get("name", key), e))
                    continue
                # a scan error, and no cursor of the channel created here
                message = "%s is not written: %s" % (
                    ch.get("name", key), str(e))
                self._streams.error(
                    "NXSFile::prepareChannels() - %s" % message)
                self.__read_errors.append(message)
                if newcursor:
                    self.__cursors.pop(key, None)
                    self.__native_keys.discard(key)
                    pw = self.__pwriters.pop(key, None)
                    if pw is not None and self.__h5map is not None:
                        self.__h5map.skip_paths.discard(pw["h5path"])
                    self.__broken_channels.add(key)

    def prepare_xml_channel(self, ch):
        """ prepares the cursor and the dataset of a channel of the XML
        configuration

        :param ch: channel description
        :type ch: :obj:`dict` <:obj:`str`, `any`>
        """
        key = ch["label"]
        name = ch.get("name", key)
        if key in self.__broken_channels:
            # e.g. its first channel cannot be prepared: not read
            self._streams.info(
                "NXSFile::prepareChannels() - SKIP %s of the broken %s"
                % (name, key))
            return
        if key in self.__lbnames:
            self.__lbnames[key].append(name)
        else:
            self.__lbnames[key] = [name]
        # print("CH", key, list(self.__scan.streams.keys()))
        nxpath = ch.get(
            'nexus_path',
            "%s/%s" % (self.__default_nexus_path, key))
        lnxpath = nxpath.split("/")
        h5path = "/".join([nd.split(":")[0] for nd in lnxpath])
        if key in list(self.__scan.streams.keys()):
            stream = self.__scan.streams[key]
            if self.is_ref_stream(stream):
                root = self.__mfile.root()
                try:
                    root.get_dataset(h5path)
                    self._streams.warn(
                        "NXSFile::prepareChannels() - %s exists, "
                        "the frame references of %s are not written"
                        % (h5path, key))
                except Exception:
                    self.add_ref_stream(key, stream, lnxpath)
                return
            # plugin writer or native writing, decided once per stream
            # by its channels read by write_scan_points; a channel of
            # another stream gets an empty dataset as before, without
            # deciding it and without changing the cursor, but none for
            # a stream of a broken or missing plugin without a shape
            skipped = "stream" in ch and ch["stream"] not in ["stream"]
            if self.broken_plugin_stream(key, stream, skipped):
                return
            wcls = None if key in self.__native_keys or skipped \
                else self.plugin_writer(stream, key, report=True)
            if wcls is not None and key in self.__pwriters:
                # one writer per stream, the other paths are soft links
                # or virtual datasets
                self.add_plugin_copy(key, lnxpath, ch)
                return
            if wcls is not None and not self.dataset_exists(h5path) \
                    and self.add_plugin_stream(
                        key, stream, lnxpath, wcls, ch):
                return
            # the shape and dtype before the cursor, e.g. for an error
            shape = [0] + list(stream.shape)
            chunk = [1] + list(stream.shape)
            dtype = str(stream.dtype)
            if hasattr(dtype, "__name__"):
                dtype = str(dtype.__name__)
            if dtype == "string":
                dtype = "str"
            if not skipped:
                self.__native_keys.add(key)
                self.__cursors[key] = stream.cursor()
            root = self.__mfile.root()
            dataset = None
            try:
                self.__nxfields[name] = root.get_dataset(h5path)
                dataset = self.__nxfields[name]
                if not self.fit_dataset(dataset, shape):
                    self._streams.warn(
                        "NXSFile::prepareChannels() - %s does not fit "
                        "the %s shape %s" % (h5path, key, shape))
            except Exception as e:
                if str(e).startswith("No node ["):
                    # print("S", key, shape, chunk, stream.dtype, ch)
                    if stream.plugin in self.__vds_plugins:
                        self.__vds[key] = {
                            "nxpath": lnxpath, "dtype": dtype}
                    else:
                        self.__nxfields[name] = self.create_groupfield(
                            root, lnxpath, dtype, value=None,
                            shape=shape, chunk=chunk)
                        dataset = self.__nxfields[name]
                elif str(e).startswith("Node ["):
                    self._streams.warn(
                        "NXSFile::prepareChannels() - %s" % (str(e)))

                else:
                    # reported by prepare_xml_channels
                    raise
            self.add_attributes(dataset, ch)

    def broken_plugin_stream(self, key, stream, skipped=False):
        """ checks if a stream is of a broken or missing blissdata plugin,
        e.g. of a plugin which is not installed: no shape, dtype and data;
        it is a scan error if the channel is read

        :param key: stream name
        :type key: :obj:`str`
        :param stream: blissdata stream
        :type stream: :class:`blissdata.streams.BaseStream`
        :param skipped: channel not read, i.e. of another stream
        :type skipped: :obj:`bool`
        :returns: if the stream is of a broken or missing plugin
        :rtype: :obj:`bool`
        """
        kind = getattr(stream, "kind", None)
        if not isinstance(kind, str) or kind not in (
                "broken_plugin", "missing_plugin"):
            return False
        if skipped:
            self._streams.info(
                "NXSFile::prepareChannels() - SKIP %s of the %s plugin: %s"
                % (key, stream_plugin(stream), kind))
        elif key not in self.__broken_channels:
            message = "%s of the %s plugin is not written: %s" % (
                key, stream_plugin(stream), kind)
            self._streams.error(
                "NXSFile::prepareChannels() - %s" % message)
            self.__read_errors.append(message)
            self.__broken_channels.add(key)
        return True

    def prepare_h5map_channels(self):
        """ prepares cursors and datasets of the h5map stream datasets

        A stream with more locations in the h5map is written into
        its first location, the others are soft links to it.  Other
        locations with their own attributes become virtual datasets of
        the first location at the end of the scan.
        """
        self.__cursors = {}
        self.__nxfields = {}
        self.__lbnames = {}
        self.__h5map_channels = []
        self.__stream_copies = []
        skipped = set()
        for ch in (self.__scan.info.get("datadesc") or {}).values():
            if "stream" in ch and ch["stream"] not in ["stream"]:
                skipped.add(ch.get("label"))
                skipped.add(ch.get("name"))
        root = self.__mfile.root()
        first = {}
        for path, key, attrs in self.__h5map.streams:
            lnxpath = [nd for nd in path.split("/") if nd]
            h5path = "/" + "/".join(lnxpath)
            try:
                if key in first:
                    if key in self.__pwriters:
                        self.add_plugin_copy(key, lnxpath, h5map=attrs or {})
                        continue
                    self.create_soft_link(root, lnxpath, first[key])
                    if attrs and first[key] in self.__nxfields:
                        self.__stream_copies.append({
                            "key": key, "nxpath": lnxpath,
                            "source": first[key], "attributes": attrs})
                    continue
                if key in self.__broken_channels:
                    # its first location cannot be prepared: not read
                    self._streams.info(
                        "NXSFile::prepare_h5map_channels() - "
                        "SKIP %s of the broken %s" % (h5path, key))
                    continue
                stream = self.__scan.streams.get(key)
                if stream is not None and self.is_ref_stream(stream):
                    first[key] = h5path
                    self.add_ref_stream(key, stream, lnxpath, attrs)
                    continue
                if key in skipped:
                    self._streams.info(
                        "NXSFile::prepare_h5map_channels() - "
                        "SKIP %s" % key)
                    continue
                if key not in self.__scan.streams:
                    self._streams.warn(
                        "NXSFile::prepare_h5map_channels() - "
                        "no stream %s of %s" % (key, h5path))
                    continue
                if self.broken_plugin_stream(key, stream):
                    # no first location, i.e. no soft links to nothing
                    continue
                first[key] = h5path
                wcls = self.plugin_writer(stream, key, report=True)
                if wcls is not None and not self.dataset_exists(h5path) \
                        and self.add_plugin_stream(
                            key, stream, lnxpath, wcls, h5map=attrs or {}):
                    # read in write_scan_points for the plugin writer
                    self.__h5map_channels.append({"label": key, "name": key})
                    continue
                dtype = str(stream.dtype)
                if dtype == "string":
                    dtype = "str"
                if getattr(stream, "plugin", None) in self.__vds_plugins:
                    self.__vds[key] = {
                        "nxpath": lnxpath, "dtype": dtype, "h5map": attrs}
                    continue
                shape = [0] + list(stream.shape)
                chunk = [1] + list(stream.shape)
                try:
                    dataset = root.get_dataset(h5path)
                    self.fit_dataset(dataset, shape)
                except Exception:
                    dataset = self.create_groupfield(
                        root, lnxpath, dtype, value=None,
                        shape=shape, chunk=chunk)
                self.__cursors[key] = stream.cursor()
                self.__nxfields[h5path] = dataset
                self.__lbnames[key] = [h5path]
                self.__h5map_channels.append({"label": key, "name": key})
                try:
                    self.__h5map.write_attributes(
                        dataset, {"type": "dataset", "attributes": attrs})
                except Exception as e:
                    # the stream is written, without some attributes
                    self._streams.warn(
                        "NXSFile::prepare_h5map_channels() - attributes "
                        "of %s %s: %s" % (key, h5path, str(e)))
            except Exception as e:
                message = "%s %s is not written: %s" % (key, h5path, str(e))
                self._streams.error(
                    "NXSFile::prepare_h5map_channels() - %s" % message)
                self.__read_errors.append(message)
                if first.get(key) == h5path and \
                        key not in self.__pwriters and \
                        h5path not in self.__nxfields and \
                        key not in self.__vds:
                    # no soft links of the other locations to nothing
                    first.pop(key)
                    self.__broken_channels.add(key)

    def plugin_writer(self, stream, key=None, report=False):
        """ provides the writer class for a stream written by its blissdata
        plugin, i.e. a stream of a plugin which nxsblisswriter does not
        write itself, with ``writer_cls`` (blissdata >= 2.5, h5py)

        :param stream: blissdata stream
        :type stream: :class:`blissdata.streams.BaseStream`
        :param key: stream name, for one decision and warning per stream
        :type key: :obj:`str`
        :param report: a writer which cannot be loaded is reported as a
                       scan error, once, i.e. when the stream is prepared
        :type report: :obj:`bool`
        :returns: writer class or None
        :rtype: :obj:`type`
        """
        if key is not None:
            if key not in self.__writer_classes:
                errors = []
                self.__writer_classes[key] = self.__plugin_writer(
                    stream, errors)
                if errors:
                    self.__writer_errors[key] = errors[0]
            if report and key in self.__writer_errors:
                self.plugin_error(
                    "NXSFile::plugin_writer() - %s is written by "
                    "nxsblisswriter, the writer of the %s plugin cannot be "
                    "loaded: %s" % (key, stream_plugin(stream),
                                    self.__writer_errors.pop(key)))
            return self.__writer_classes[key]
        errors = []
        wcls = self.__plugin_writer(stream, errors)
        if errors:
            self._streams.warn(
                "NXSFile::plugin_writer() - the writer of the %s plugin "
                "cannot be loaded, the stream is written by nxsblisswriter: "
                "%s" % (stream_plugin(stream), errors[0]))
        return wcls

    def __plugin_writer(self, stream, errors=None):
        """ provides the writer class for a stream written by its blissdata
        plugin

        :param stream: blissdata stream
        :type stream: :class:`blissdata.streams.BaseStream`
        :param errors: gets the error if the writer cannot be loaded
        :type errors: :obj:`list` <:obj:`str`>
        :returns: writer class or None
        :rtype: :obj:`type`
        """
        if not self.__plugin_writers:
            return None
        plugin = stream_plugin(stream)
        if plugin in NATIVE_PLUGINS or plugin in self.__vds_plugins or \
           plugin in REF_PLUGINS:
            return None
        if plugin not in self.__plugin_writers and \
                "*" not in self.__plugin_writers:
            return None
        # a broken or missing plugin, e.g. of blissdata BrokenPluginStream
        kind = getattr(stream, "kind", None)
        if isinstance(kind, str) and kind in (
                "broken_plugin", "missing_plugin"):
            self._streams.warn(
                "NXSFile::plugin_writer() - the %s stream of the %s "
                "plugin is %s, no plugin writer"
                % (getattr(stream, "name", ""), plugin, kind))
            return None
        if h5py is None or load_plugin is None:
            if not self.__nowriters:
                # once per scan
                self.__nowriters = True
                self._streams.warn(
                    "NXSFile::plugin_writer() - the %s streams are not "
                    "written by their plugin writers: %s" % (
                        plugin, "h5py is not installed" if h5py is None
                        else "blissdata >= 2.5 is not installed"))
            return None
        # reported when the stream is prepared
        return plugin_writer_class(stream, errors=errors)

    def link_exists(self, h5path):
        """ checks if a link exists at a path, i.e. a dataset, a group, a
        soft or an external link

        :param h5path: hdf5 path
        :type h5path: :obj:`str`
        :returns: if the link exists
        :rtype: :obj:`bool`
        """
        nodes = [nd for nd in (h5path or "").split("/") if nd]
        if not nodes:
            return True
        try:
            grp = self.__mfile.root()
            for name in nodes[:-1]:
                if not grp.has_group(name):
                    return False
                grp = grp.get_group(name)
            return bool(grp.links.exists(nodes[-1]))
        except Exception:
            return False

    def plugin_location(self, h5path):
        """ provides the plugin stream or its further location of a path

        :param h5path: hdf5 path
        :type h5path: :obj:`str`
        :returns: plugin stream or further location with its key
        :rtype: :obj:`dict` <:obj:`str`, `any`>
        """
        if not self.__pwriters:
            return None
        path = "/" + "/".join(nd for nd in (h5path or "").split("/") if nd)
        for pw in self.__pwriters.values():
            if pw["h5path"] == path:
                return pw
        for copy in self.__pcopies:
            if copy["h5path"] == path:
                return copy
        return None

    def soft_link_target(self, h5path):
        """ provides the absolute target path of a soft link

        :param h5path: hdf5 path of the link
        :type h5path: :obj:`str`
        :returns: target path or None for other links
        :rtype: :obj:`str`
        """
        nodes = [nd for nd in (h5path or "").split("/") if nd]
        if not nodes:
            return None
        try:
            grp = self.__mfile.root()
            for name in nodes[:-1]:
                grp = grp.get_group(name)
            link = grp.links[nodes[-1]]
            if link.type() != h5cpp.node.LinkType.SOFT:
                return None
            target = str(link.target().object_path)
            if not target.startswith("/"):
                target = "/" + "/".join(nodes[:-1] + [target])
            return posixpath.normpath(
                "/" + "/".join(nd for nd in target.split("/") if nd))
        except Exception:
            return None

    def dataset_exists(self, h5path):
        """ checks if the path of a stream is taken, e.g. by the XML
        configuration or in an appended file, by a dataset, a group or a
        link; then the stream is written by nxsblisswriter

        :param h5path: hdf5 path
        :type h5path: :obj:`str`
        :returns: if the path is taken
        :rtype: :obj:`bool`
        """
        if not self.link_exists(h5path):
            return False
        self._streams.info(
            "NXSFile::dataset_exists() - %s exists, the stream is not "
            "written by its plugin writer" % h5path)
        return True

    def add_plugin_copy(self, key, lnxpath, desc=None, h5map=None):
        """ adds a further location of a stream written by its plugin
        writer: a soft link, or a virtual dataset after the scan, i.e.
        with its own attributes or instead of an existing dataset, e.g. of
        the XML configuration

        :param key: stream name
        :type key: :obj:`str`
        :param lnxpath: nexus path, e.g. ['', 'entry:NXentry', 'data']
        :type lnxpath: :obj:`list` <:obj:`str`>
        :param desc: channel description with attributes
        :type desc: :obj:`dict` <:obj:`str`, `any`>
        :param h5map: h5map attributes, None without h5map
        :type h5map: :obj:`dict` <:obj:`str`, `any`>
        """
        nodes = [nd for nd in lnxpath if nd]
        h5path = "/" + "/".join([nd.split(":")[0] for nd in nodes])
        target = self.__pwriters[key]["h5path"]
        if h5path == target:
            return
        exists = False
        linked = False
        if self.link_exists(h5path):
            try:
                self.__mfile.root().get_dataset(h5path)
                exists = True
            except Exception:
                if self.soft_link_target(h5path) == target:
                    # e.g. a link of the XML configuration to the dataset
                    # of the plugin writer, dangling until it writes
                    linked = True
                else:
                    # a group or a link which is not a dataset is kept
                    self._streams.warn(
                        "NXSFile::add_plugin_copy() - %s exists, it is "
                        "not a location of %s" % (h5path, key))
                    return
        if not exists and not linked:
            try:
                # dangling until the plugin writer writes the dataset
                grp = self.__mfile.root()
                for node in nodes[:-1]:
                    name, _, nxclass = node.partition(":")
                    if grp.has_group(name):
                        grp = grp.get_group(name)
                    else:
                        grp = h5cpp.node.Group(grp, name)
                        if nxclass:
                            grp.attributes.create(
                                "NX_class", h5cpp.datatype.kVariableString
                            ).write(nxclass)
                h5cpp.node.link(target=h5cpp.Path(target),
                                link_base=grp,
                                link_path=h5cpp.Path(
                                    nodes[-1].split(":")[0]))
            except Exception as e:
                self._streams.error(
                    "NXSFile::add_plugin_copy() - %s %s: %s"
                    % (key, h5path, str(e)))
                return
        # all locations: virtual datasets with attributes, also of the
        # final h5map, and dangling soft links of writers without data
        self.__pcopies.append({
            "key": key, "nxpath": lnxpath, "h5path": h5path,
            "source": target, "desc": desc or {}, "h5map": h5map or {},
            "fromh5map": h5map is not None, "exists": exists})
        if self.__h5map is not None:
            self.__h5map.skip_paths.add(h5path)

    def add_plugin_stream(self, key, stream, lnxpath, wcls, desc=None,
                          h5map=None):
        """ registers a stream written by the writer of its plugin

        The writer gets the data during the scan and writes it after
        the scan, when the file is closed by nxsblisswriter.

        :param key: stream name
        :type key: :obj:`str`
        :param stream: blissdata stream
        :type stream: :class:`blissdata.streams.BaseStream`
        :param lnxpath: nexus path
        :type lnxpath: :obj:`list` <:obj:`str`>
        :param wcls: writer class of the plugin
        :type wcls: :obj:`type`
        :param desc: channel description with attributes
        :type desc: :obj:`dict` <:obj:`str`, `any`>
        :param h5map: h5map attributes
        :type h5map: :obj:`dict` <:obj:`str`, `any`>
        """
        h5path = "/" + "/".join(
            [nd.split(":")[0] for nd in lnxpath if nd])
        try:
            # the absolute path, e.g. for relative links of the writer
            writer = wcls(stream, str(self.__fpath.absolute()), h5path)
        except Exception as e:
            self._streams.error(
                "NXSFile::add_plugin_stream() - %s: %s" % (key, str(e)))
            return False
        # the cursor first: no writer without a cursor
        cursor = stream.cursor()
        self.__pwriters[key] = {
            "key": key, "writer": writer, "nxpath": lnxpath,
            "h5path": h5path, "desc": desc or {}, "h5map": h5map or {},
            "fromh5map": h5map is not None}
        if self.__h5map is not None:
            # written after the scan, not by the updates of the h5map
            self.__h5map.skip_paths.add(h5path)
        self.__cursors[key] = cursor
        self._streams.info(
            "NXSFile::add_plugin_stream() - %s written by the %s plugin "
            "at %s" % (key, stream_plugin(stream), h5path))
        return True

    def write_plugin_streams(self):
        """ writes the streams of the plugin writers, after the scan with
        h5py, when the file is closed by nxsblisswriter

        The writers get the file only here, i.e. their flush is called
        once before close, and a writer which buffers its data keeps it
        in memory until the end of the scan.  Lima-like writers keep only
        references to the frames in the detector files.
        """
        if not self.__pwriters:
            return
        path = os.path.realpath(str(self.__fpath))
        try:
            with FILE_ACCESS.exclusive(
                    path, self, lambda: self._streams.warn(
                        "NXSFile::write_plugin_streams() - waiting for the "
                        "other scans of %s" % self.__fpath),
                    lambda: self.stopping is not None and self.stopping()):
                self.write_plugin_file()
        except TimeoutError as e:
            self.plugin_error(
                "NXSFile::write_plugin_streams() - the plugin streams "
                "%s are not written: %s"
                % (", ".join(sorted(self.__pwriters)), str(e)))
            links = self.dangling_plugin_links()
            if links:
                self._streams.error(
                    "NXSFile::write_plugin_streams() - the soft links %s "
                    "point to no data" % ", ".join(links))
            self.drop_writers()

    def write_plugin_file(self):
        """ writes the streams of the plugin writers into the file, which is
        not open by other scans
        """
        try:
            try:
                fl = self.open_h5py_file()
            except Exception as e:
                self.plugin_error(
                    "NXSFile::write_plugin_streams() - the plugin streams "
                    "%s are not written: %s"
                    % (", ".join(sorted(self.__pwriters)), str(e)))
                self.remove_plugin_links()
                return
            nodes = {}
            # streams not written as their paths are taken
            taken = set()
            with fl:
                for key, pw in self.__pwriters.items():
                    try:
                        self.create_h5py_groups(fl, pw["nxpath"])
                    except Exception as e:
                        self.plugin_error(
                            "NXSFile::write_plugin_streams() - %s %s is not "
                            "written: %s" % (key, pw["h5path"], str(e)))
                        continue
                    if fl.get(pw["h5path"], getlink=True) is not None:
                        # e.g. created after prepareChannels
                        self.plugin_error(
                            "NXSFile::write_plugin_streams() - %s exists, "
                            "the %s stream of its plugin writer is not "
                            "written" % (pw["h5path"], key))
                        # the writer cannot be closed without writing at
                        # the path: it is released
                        taken.add(key)
                        self.release_writer(pw)
                        continue
                    try:
                        pw["writer"].flush(fl)
                    except Exception as e:
                        self.plugin_error(
                            "NXSFile::write_plugin_streams() - flush %s %s, "
                            "the data can be incomplete: %s"
                            % (key, pw["h5path"], str(e)))
                    try:
                        pw["closed"] = True
                        node = pw["writer"].close(fl)
                    except Exception as e:
                        self.plugin_error(
                            "NXSFile::write_plugin_streams() - close %s %s: "
                            "%s" % (key, pw["h5path"], str(e)))
                        continue
                    nodes[key] = node
                    if pw.get("failed") and not pw.get("failedbyread"):
                        # a channel which cannot be read any more is
                        # reported once, in the read errors
                        self.plugin_error(
                            "NXSFile::write_plugin_streams() - %s %s is "
                            "incomplete: only %s views appended before: %s"
                            % (key, pw["h5path"], pw.get("appended", 0),
                               pw["failed"]), warning=True)
                    if node is not None:
                        self.add_h5py_attributes(node, pw["desc"])
                        self.add_h5py_h5map_attributes(node, pw["h5map"])
                        self.add_h5py_snapshot_attributes(
                            node, pw.get("snapshot"))
                for copy in self.__pcopies:
                    # one broken location does not stop the other ones
                    try:
                        if copy["key"] in taken:
                            self.remove_taken_copy(fl, copy)
                            continue
                        self.write_plugin_copy(
                            fl, copy, nodes.get(copy["key"]))
                    except Exception as e:
                        self._streams.error(
                            "NXSFile::write_plugin_streams() - %s %s: %s"
                            % (copy["key"], copy["h5path"], str(e)))
                # other soft links, e.g. of the h5map or datasources, to
                # the paths of writers without data
                # (an external link to a file not available yet is data)
                missing = [pw["h5path"] for pw in self.__pwriters.values()
                           if fl.get(pw["h5path"], getlink=True) is None]
                if missing:
                    try:
                        self.remove_dangling_links(fl, missing)
                    except Exception as e:
                        self._streams.error(
                            "NXSFile::write_plugin_streams() - soft links "
                            "to %s: %s" % (", ".join(missing), str(e)))
        finally:
            self.drop_writers()

    def plugin_error(self, message, warning=False):
        """ logs an error of the plugin streams, reported as a scan error

        :param message: error message
        :type message: :obj:`str`
        :param warning: logged as a warning
        :type warning: :obj:`bool`
        """
        if warning:
            self._streams.warn(message)
        else:
            self._streams.error(message)
        self.__plugin_errors.append(message.split(" - ", 1)[-1])

    @property
    def plugin_errors(self):
        """ errors of the plugin streams, e.g. not written or incomplete

        :returns: error messages
        :rtype: :obj:`list` <:obj:`str`>
        """
        return list(self.__plugin_errors)

    @classmethod
    def link_path(cls, path, target):
        """ provides the absolute path of a soft link target

        :param path: hdf5 path of the link
        :type path: :obj:`str`
        :param target: target of the link, also relative
        :type target: :obj:`str`
        :returns: absolute target path
        :rtype: :obj:`str`
        """
        if not target.startswith("/"):
            target = posixpath.join(posixpath.dirname(path), target)
        return posixpath.normpath(target)

    def remove_dangling_links(self, fl, targets):
        """ removes soft links to not written paths of plugin streams,
        also to items below them

        :param fl: h5py file
        :type fl: :class:`h5py.File`
        :param targets: paths of the plugin streams
        :type targets: :obj:`list` <:obj:`str`>
        """
        dangling = []

        def walk(grp):
            for name in list(grp.keys()):
                link = grp.get(name, getlink=True)
                path = "%s/%s" % (grp.name.rstrip("/"), name)
                if isinstance(link, h5py.SoftLink):
                    target = self.link_path(path, link.path)
                    if any(target == tg or target.startswith(tg + "/")
                           for tg in targets) and fl.get(path) is None:
                        dangling.append(path)
                elif isinstance(link, h5py.HardLink):
                    child = grp.get(name)
                    if isinstance(child, h5py.Group):
                        walk(child)
        walk(fl)
        for path in dangling:
            del fl[path]
        if dangling:
            self._streams.warn(
                "NXSFile::remove_dangling_links() - %s removed: %s not "
                "written" % (", ".join(dangling), ", ".join(targets)))

    def open_h5py_file(self):
        """ opens the closed file with h5py for the plugin writers, with
        retries, e.g. when the file is shortly opened by a viewer; a file
        which was moved is not created again

        :returns: h5py file
        :rtype: :class:`h5py.File`
        """
        fname = str(self.__fpath.absolute())
        return self.retry_open(lambda: h5py.File(fname, "r+"))

    def dangling_plugin_links(self):
        """ provides the soft links of the further locations of the plugin
        streams, which are dangling until the plugin writers write

        :returns: hdf5 paths of the soft links
        :rtype: :obj:`list` <:obj:`str`>
        """
        return [copy["h5path"] for copy in self.__pcopies
                if not copy["exists"]]

    def remove_plugin_links(self):
        """ removes the dangling soft links of the further locations of the
        plugin streams with h5cpp, when the plugin writers cannot write,
        i.e. the file is closed but cannot be opened with h5py
        """
        paths = self.dangling_plugin_links()
        if not paths:
            return
        left = list(paths)
        try:
            fl = h5cpp.file.open(
                str(self.__fpath.absolute()),
                h5cpp.file.AccessFlags.READWRITE)
            try:
                root = fl.root()
                for path in paths:
                    try:
                        h5cpp.node.remove(base=root, path=h5cpp.Path(path))
                        left.remove(path)
                    except Exception:
                        pass
                root.close()
            finally:
                fl.close()
        except Exception as e:
            self._streams.error(
                "NXSFile::remove_plugin_links() - %s" % str(e))
        if left:
            self._streams.error(
                "NXSFile::remove_plugin_links() - the soft links %s point "
                "to no data" % ", ".join(left))
        if len(left) < len(paths):
            self._streams.warn(
                "NXSFile::remove_plugin_links() - %s removed: their plugin "
                "streams have no data"
                % ", ".join(p for p in paths if p not in left))

    def drop_writers(self):
        """ drops the plugin writers and their further locations, the ones
        which are not closed are released
        """
        for pw in self.__pwriters.values():
            if not pw.get("closed"):
                self.release_writer(pw)
        self.__pwriters = {}
        self.__pcopies = []

    def release_writer(self, pw):
        """ releases a plugin writer which is not closed, e.g. its buffered
        data, with its discard method if it has one

        :param pw: plugin stream with its writer
        :type pw: :obj:`dict` <:obj:`str`, `any`>
        """
        writer, pw["writer"] = pw.get("writer"), None
        discard = getattr(writer, "discard", None)
        if callable(discard):
            try:
                discard()
            except Exception as e:
                self._streams.warn(
                    "NXSFile::release_writer() - %s" % str(e))

    def remove_taken_copy(self, fl, copy):
        """ removes a further location of a plugin stream whose path is
        taken by another object, i.e. a soft link to it, an existing
        dataset stays without data

        :param fl: h5py file
        :type fl: :class:`h5py.File`
        :param copy: location with its attributes
        :type copy: :obj:`dict` <:obj:`str`, `any`>
        """
        path = copy["h5path"]
        link = fl.get(path, getlink=True)
        if isinstance(link, h5py.SoftLink) and \
                self.link_path(path, link.path) == copy["source"]:
            del fl[path]
            self.plugin_error(
                "NXSFile::write_plugin_streams() - %s removed: %s of %s "
                "is another object" % (path, copy["source"], copy["key"]))
        elif link is not None:
            self.plugin_error(
                "NXSFile::write_plugin_streams() - %s has no data of %s: "
                "%s is another object" % (path, copy["key"], copy["source"]))

    def write_plugin_copy(self, fl, copy, node):
        """ writes a further location of a plugin stream: a virtual
        dataset of the written dataset with its own attributes or
        instead of an existing dataset, otherwise the soft link is kept;
        strings and empty datasets stay soft links, as for native streams

        :param fl: h5py file
        :type fl: :class:`h5py.File`
        :param copy: location with its attributes
        :type copy: :obj:`dict` <:obj:`str`, `any`>
        :param node: dataset written by the plugin writer
        :type node: :class:`h5py.Dataset`
        """
        path = copy["h5path"]
        attrs = bool(set(copy["desc"].keys()) - NOATTRS or copy["h5map"]
                     or copy.get("snapshot"))
        if not isinstance(node, h5py.Dataset):
            # no data: no dangling soft link
            link = fl.get(path, getlink=True)
            # an external link of the writer can be to a file which is not
            # available yet
            if isinstance(link, h5py.SoftLink) and fl.get(
                    self.link_path(path, link.path), getlink=True) is None:
                del fl[path]
                self._streams.warn(
                    "NXSFile::write_plugin_copy() - %s removed: %s has "
                    "no data" % (path, copy["source"]))
            return
        if not attrs and not copy["exists"]:
            return
        if h5py.check_string_dtype(node.dtype) is not None or \
                node.dtype.kind in ("O", "S", "U") or not node.shape or \
                not node.shape[0]:
            if not copy["exists"]:
                self._streams.info(
                    "NXSFile::write_plugin_copy() - %s stays a link to %s"
                    % (path, copy["source"]))
                return

            # an existing dataset, e.g. of the XML configuration, gets
            # the values: no virtual dataset of strings or empty data
            def create(name):
                return fl.create_dataset(
                    name, data=node[()], dtype=node.dtype)
        else:
            try:
                layout = h5py.VirtualLayout(
                    shape=node.shape, dtype=node.dtype)
                layout[...] = h5py.VirtualSource(node)
            except Exception as e:
                self._streams.error(
                    "NXSFile::write_plugin_copy() - %s: %s" % (path, str(e)))
                return

            def create(name):
                return fl.create_virtual_dataset(name, layout)
        self.replace_h5py_dataset(fl, copy, create)

    def replace_h5py_dataset(self, fl, copy, create):
        """ replaces the link or dataset of a further location by a new
        dataset, created under a temporary name first and then moved over
        the old link, so the old link or dataset is kept on failure

        :param fl: h5py file
        :type fl: :class:`h5py.File`
        :param copy: location with its attributes
        :type copy: :obj:`dict` <:obj:`str`, `any`>
        :param create: creates the new dataset of a given path
        :type create: :obj:`callable`
        """
        path = copy["h5path"]
        parent, _, name = path.rpartition("/")
        tmp = "%s/.%s.nxsnew" % (parent, name)
        old = "%s/.%s.nxsold" % (parent, name)
        for stale in (tmp, old):
            # e.g. of a previous scan in the appended file
            if fl.get(stale, getlink=True) is not None:
                del fl[stale]
        try:
            dset = create(tmp)
        except Exception as e:
            self._streams.error(
                "NXSFile::write_plugin_copy() - %s: %s" % (path, str(e)))
            return
        if copy["exists"]:
            # the attributes of the existing dataset, e.g. of the XML
            # configuration, overwritten by the channel and h5map ones
            try:
                for aname, avalue in fl[path].attrs.items():
                    dset.attrs[aname] = avalue
            except Exception as e:
                self._streams.warn(
                    "NXSFile::write_plugin_copy() - attributes of %s: %s"
                    % (path, str(e)))
        self.add_h5py_attributes(dset, copy["desc"])
        self.add_h5py_h5map_attributes(dset, copy["h5map"])
        self.add_h5py_snapshot_attributes(dset, copy.get("snapshot"))
        try:
            if fl.get(path, getlink=True) is None:
                old = None
            else:
                fl.move(path, old)
        except Exception as e:
            del fl[tmp]
            self._streams.error(
                "NXSFile::write_plugin_copy() - %s: %s" % (path, str(e)))
            return
        try:
            fl.move(tmp, path)
        except Exception as e:
            # the old link or dataset back
            if old is not None:
                try:
                    fl.move(old, path)
                except Exception as e2:
                    self._streams.error(
                        "NXSFile::write_plugin_copy() - %s kept as %s: %s"
                        % (path, old, str(e2)))
            try:
                del fl[tmp]
            except Exception:
                pass
            self._streams.error(
                "NXSFile::write_plugin_copy() - %s: %s" % (path, str(e)))
            return
        if old is not None:
            del fl[old]

    def add_h5py_snapshot_attributes(self, node, attributes):
        """ adds attributes of snapshot items, e.g. FINAL ones, of the
        dataset of a plugin stream with h5py

        :param node: h5py dataset
        :type node: :class:`h5py.Dataset`
        :param attributes: attributes ``{name: value}``
        :type attributes: :obj:`dict` <:obj:`str`, `any`>
        """
        for name, value in (attributes or {}).items():
            try:
                node.attrs[name] = self.h5py_value(value)
            except Exception as e:
                self._streams.error(
                    "NXSFile::add_h5py_snapshot_attributes() - %s %s: %s"
                    % (node.name, name, str(e)))

    @classmethod
    def h5py_value(cls, value):
        """ converts an attribute value for h5py: strings and lists of
        strings as variable-length strings

        :param value: attribute value
        :type value: `any`
        :returns: value for h5py
        :rtype: `any`
        """
        array = np.asarray(value)
        if array.dtype.kind in ("U", "S", "O"):
            def text(item):
                if isinstance(item, bytes):
                    return item.decode("utf-8")
                return str(item)
            if not array.shape:
                return text(array.item())
            strings = [text(item) for item in array.flat]
            return np.array(strings, dtype=h5py.string_dtype()).reshape(
                array.shape)
        return array if array.shape else array.item()

    def add_h5py_h5map_attributes(self, node, attributes):
        """ adds h5map attributes with h5py, each on its own

        :param node: h5py dataset
        :type node: :class:`h5py.Dataset`
        :param attributes: h5map attributes
        :type attributes: :obj:`dict` <:obj:`str`, `any`>
        """
        for name, value in (attributes or {}).items():
            try:
                node.attrs[name] = self.h5py_value(h5_value(decode(value)))
            except Exception as e:
                self._streams.error(
                    "NXSFile::add_h5py_h5map_attributes() - %s %s: %s"
                    % (node.name, name, str(e)))

    @classmethod
    def create_h5py_groups(cls, fl, lnxpath):
        """ creates the parent groups of a nexus path with h5py

        :param fl: h5py file
        :type fl: :class:`h5py.File`
        :param lnxpath: nexus path, e.g. ['entry:NXentry', 'data']
        :type lnxpath: :obj:`list` <:obj:`str`>
        """
        grp = fl
        for node in [nd for nd in lnxpath if nd][:-1]:
            name, _, nxclass = node.partition(":")
            # 'in' of h5py is False for dangling soft links
            link = grp.get(name, getlink=True)
            if link is None:
                grp = grp.create_group(name)
                if nxclass:
                    grp.attrs["NX_class"] = nxclass
                continue
            target = grp.get(name)
            if target is None and isinstance(link, h5py.SoftLink):
                # a dangling soft link: its target group is created
                target = fl.require_group(cls.link_path(
                    "%s/%s" % (grp.name.rstrip("/"), name), link.path))
                if nxclass and "NX_class" not in target.attrs:
                    target.attrs["NX_class"] = nxclass
            if not isinstance(target, h5py.Group):
                raise ValueError(
                    "%s/%s is not a group" % (grp.name.rstrip("/"), name))
            grp = target

    def add_h5py_attributes(self, node, item):
        """ adds attributes of a channel description with h5py, each on
        its own, as :meth:`add_attributes` without empty lists, None or
        dictionaries

        :param node: h5py dataset
        :type node: :class:`h5py.Dataset`
        :param item: channel descrition
        :type item: :obj:`dict` <:obj:`str`, `any`>
        """
        for anm in set((item or {}).keys()) - NOATTRS:
            avl = item[anm]
            first = avl
            while isinstance(first, list) and len(first):
                first = first[0]
            if isinstance(first, list) or first is None or \
                    isinstance(first, dict):
                # e.g. empty lists of sardana channels have no type
                continue
            nanm = ATTRDESC.get(anm, anm)
            try:
                node.attrs[nanm] = self.h5py_value(avl)
            except Exception as e:
                self._streams.error(
                    "NXSFile::add_h5py_attributes() - %s %s: %s"
                    % (node.name, nanm, str(e)))

    def is_ref_stream(self, stream):
        """ checks if a stream provides references to frames which are
        stored as a virtual dataset, i.e. its plugin is one of the
        reference and VDS plugins

        :param stream: blissdata stream
        :type stream: :class:`blissdata.streams.base.BaseStream`
        :returns: True for a reference stream
        :rtype: :obj:`bool`
        """
        plugin = stream_plugin(stream)
        return plugin in REF_PLUGINS and plugin in self.__vds_plugins

    @classmethod
    def raw_cursor(cls, stream):
        """ provides a cursor of raw stream events

        :param stream: blissdata stream
        :type stream: :class:`blissdata.streams.base.BaseStream`
        :returns: cursor
        :rtype: :class:`blissdata.streams.base.Cursor`
        """
        return RawEvents(stream).cursor()

    def add_ref_stream(self, key, stream, lnxpath, h5map=None):
        """ adds a reference stream which is stored as a virtual dataset

        The references are read without the stream plugin, so the frames
        are neither read nor copied.

        :param key: stream name
        :type key: :obj:`str`
        :param stream: blissdata stream
        :type stream: :class:`blissdata.streams.base.BaseStream`
        :param lnxpath: nexus path list
        :type lnxpath: :obj:`list` <:obj:`str`>
        :param h5map: h5map attributes of the dataset
        :type h5map: :obj:`dict` <:obj:`str`, `any`>
        """
        info = stream_info(stream)
        vds = {"nxpath": lnxpath, "dtype": str(info.get("dtype") or ""),
               "refs": True, "info": info}
        if h5map is not None:
            vds["h5map"] = h5map
        self.__vds[key] = vds
        self.__refs[key] = []
        self.__ref_cursors[key] = self.raw_cursor(stream)

    def read_refs(self):
        """ reads available events of reference streams

        :returns: names of reference streams which are not finished
        :rtype: :obj:`set` <:obj:`str`>
        """
        active = set()
        for key, cursor in list(self.__ref_cursors.items()):
            position = None
            view = None
            try:
                while True:
                    position = self.cursor_position(cursor)
                    view = self.__failed_views.pop(key, None)
                    if view is None:
                        view = cursor.read(block=False)
                    if view is None:
                        break
                    self.__refs[key].extend(view.get_data())
                    view = None
                self.__read_failures.pop(key, None)
                active.add(key)
            except EndOfStream:
                self.__ref_cursors.pop(key)
            except IndexNoMoreThereError as e:
                # trimmed in redis: not read again
                self.__failed_views.pop(key, None)
                self.__read_failures.pop(key, None)
                self.points_lost(key, e)
                active.add(key)
            except Exception as e:
                # the same references read again by the next call
                if position is None and view is not None:
                    self.__failed_views[key] = view
                if self.read_failed(key, e, cursor, position):
                    self.__ref_cursors.pop(key)
                else:
                    active.add(key)
        return active

    def read_last_refs(self):
        """ reads the last events of reference streams, also after short
        errors
        """
        self.read_refs()
        while any(key in self.__read_failures for key in self.__ref_cursors):
            if self.stopping is not None and self.stopping():
                break
            time.sleep(REF_RETRY_DELAY)
            self.read_refs()

    def create_ref_dataset(self, root, key, vl):
        """ creates a virtual dataset of frames referenced by a stream
        or a dataset of reference strings if they do not refer to HDF5
        datasets

        :param root: nexus root group
        :type root: :class:`pninexus.h5cpp.node.Group`
        :param key: stream name
        :type key: :obj:`str`
        :param vl: reference stream description
        :type vl: :obj:`dict` <:obj:`str`, `any`>
        :returns: nexus field
        :rtype: :class:`pninexus.h5cpp.node.Dataset`
        """
        info = vl.get("info") or {}
        events = self.__refs.get(key) or []
        nxpath = vl["nxpath"]
        expired = sum(1 for ev in events if ev is None)
        if expired:
            self._streams.warn(
                "NXSFile::create_ref_dataset() - %s: %s references "
                "expired before they were read" % (key, expired))
        sources = [reference_source(ev, info) for ev in events]
        strings = [ev for ev, src in zip(events, sources)
                   if ev and src is None]
        if strings:
            # e.g. references to tiff files
            uris = [str((ev or {}).get("filename")
                        or (ev or {}).get("file_path") or "")
                    for ev in events]
            self._streams.info(
                "NXSFile::create_ref_dataset() - %s: references are "
                "not HDF5 datasets, they are stored as strings" % key)
            return self.create_groupfield(
                root, nxpath, "str", value=uris, chunk=[1])
        dtype = str(info.get("dtype") or "float64")
        frame = [int(dm) for dm in (info.get("shape") or [])]
        first_src = next((src for src in sources if src is not None), None)
        found = reference_frame(first_src)
        if found is not None:
            if (found[0], found[1]) != (dtype, frame):
                self._streams.info(
                    "NXSFile::create_ref_dataset() - %s: frames are %s %s "
                    "in %s, the stream declares %s %s"
                    % (key, found[0], found[1], first_src[0], dtype, frame))
            dtype, frame = found
        if dtype not in PTH:
            self._streams.warn(
                "NXSFile::create_ref_dataset() - %s: dtype %s is "
                "replaced by float64" % (key, dtype))
            dtype = "float64"
        shape = [len(events)] + frame
        vmaps = [reference_vmap(pos, src, shape)
                 for pos, src in enumerate(sources) if src is not None]
        return self.create_groupvds(root, nxpath, dtype, shape, vmaps)

    def create_soft_link(self, root, lnxpath, target):
        """ creates a soft link and its parent groups

        :param root: nexus root group
        :type root: :class:`pninexus.h5cpp.node.Group`
        :param lnxpath: link path list
        :type lnxpath: :obj:`list` <:obj:`str`>
        :param target: link target
        :type target: :obj:`str`
        """
        grp = root
        for gn in lnxpath[:-1]:
            if grp.has_group(gn):
                grp = grp.get_group(gn)
            else:
                grp = h5cpp.node.Group(grp, gn)
        if not grp.links.exists(lnxpath[-1]):
            h5cpp.node.link(target=h5cpp.Path(target),
                            link_base=grp,
                            link_path=h5cpp.Path(lnxpath[-1]))

    def create_stream_copies(self):
        """ replaces soft links to stream datasets by virtual datasets
        of the whole stream datasets with their own attributes, i.e.
        further h5map locations of streams with attributes
        """
        if not self.__stream_copies or self.__h5map is None:
            return
        root = self.__mfile.root()
        for cp in self.__stream_copies:
            path = "/" + "/".join(cp["nxpath"])
            try:
                source = self.__nxfields.get(cp["source"])
                stream = self.__scan.streams.get(cp["key"])
                if source is None or stream is None:
                    continue
                dtype = str(stream.dtype)
                shape = [] if dtype in ["str", "string"] or \
                    dtype not in PTH else \
                    list(source.dataspace.current_dimensions)
                if not shape or not shape[0]:
                    # strings and empty datasets stay soft links
                    self._streams.info(
                        "NXSFile::create_stream_copies() - "
                        "%s stays a link to %s" % (path, cp["source"]))
                    continue
                vmap = {
                    "filename": ".", "path": cp["source"],
                    "view": {"dataspace": {"shape": shape}},
                    "sourceview": {"dataspace": {"shape": shape}}}
                grp = root
                for gn in cp["nxpath"][:-1]:
                    grp = grp.get_group(gn)
                h5cpp.node.remove(base=grp,
                                  path=h5cpp.Path(cp["nxpath"][-1]))
                vds = self.create_groupvds(
                    root, cp["nxpath"], dtype, shape, [vmap])
                self.__h5map.write_attributes(
                    vds, {"type": "dataset",
                          "attributes": cp["attributes"]})
            except Exception as e:
                self._streams.error(
                    "NXSFile::create_stream_copies() - %s: %s"
                    % (path, str(e)))

    def updateVDS(self):
        """ prepare cursors
        """
        si = self.__scan.info
        if "datadesc" not in si:
            return
        channels = si["datadesc"]
        for _, ch in channels.items():
            try:
                key = ch["label"]
                nxpath = ch.get(
                    'nexus_path',
                    "%s/%s" % (self.__default_nexus_path, key))
                lnxpath = nxpath.split("/")
                if key not in list(self.__scan.streams.keys()):
                    dtype = ch['dtype']
                    self.__vds[key] = {
                        "nxpath": lnxpath, "dtype": dtype}
                    _ = ch["__vmaps_shape__"]
                    _ = ch["__vmaps__"]
            except Exception as e:
                self._streams.error(
                    "NXSFile::prepareChannels() - %s" % (str(e)))

    def add_attributes(self, dataset, item):
        """ add dataset attribute

        :param dataset: h5cpp dataset
        :type dataset: :class:`pninexus.h5cpp.node.Dataset`
        :param item: channel descrition
        :type item: :obj:`dict` <:obj:`str`, `any`>
        """
        if dataset is not None:
            attrs = set(item.keys()) - NOATTRS
            am = dataset.attributes
            for anm in attrs:
                avl = item[anm]
                if isinstance(avl, list):
                    av = avl
                    while isinstance(av, list) and len(av):
                        av = av[0]
                    if isinstance(av, list):
                        # an empty list, e.g. plot_axes of sardana
                        # channels, has no type
                        continue
                    dtp = str(type(av).__name__)
                elif hasattr(avl, "dtype"):
                    dtp = str(avl.dtype.__name__)
                else:
                    dtp = str(type(avl).__name__)
                nanm = ATTRDESC.get(anm, anm)
                try:
                    self.write_attr(am, nanm, dtp, avl, item)
                except Exception as e:
                    self._streams.error(
                        "NXSFile::prepareChannels() "
                        "- %s %s %s %s %s %s"
                        % (am, nanm, dtp, avl, item, str(e)))

    def write_scan_points(self):
        """ write step data
        """
        now = time.monotonic()
        if (now - self.__last_write_time) < self.__max_write_interval:
            return

        rs = self.read_refs()
        eos = set()
        eose = None
        # labels to be read again in the next call
        retrying = set()
        # labels read in this call, e.g. of several channels
        done = set()
        # the time to wait for new data, for all channels together
        deadline = time.monotonic() + READ_TIMEOUT
        for ch in self.channels:
            if "label" not in ch:
                # reported by prepareChannels
                continue
            if ch["label"] in self.__refs:
                continue
            if "stream" in ch and ch["stream"] not in ["stream"]:
                self._streams.info(
                    "NXSFile::write_scan_point() - "
                    "SKIP {}".format(ch["label"]))
                continue
            if ch["label"] in self.__broken_channels:
                eos.add(ch["label"])
                continue
            if ch["label"] not in self.__cursors:
                # e.g. a channel of virtual datasets without a stream
                continue
            if ch["label"] in eos or ch["label"] in retrying or \
                    ch["label"] in done:
                continue
            done.add(ch["label"])
            cursor = self.__cursors[ch["label"]]
            position = self.cursor_position(cursor)
            values = None
            expired = 0
            val = None
            try:
                val = self.__failed_views.pop(ch["label"], None)
                if val is None:
                    val = self.read_cursor(cursor, deadline)
                if val is None:
                    # no new data yet
                    self.__read_failures.pop(ch["label"], None)
                    rs.add(ch["label"])
                    continue
                # virtual datasets are created after the scan, without data
                vds = ch["label"] in self.__vds and not any(
                    name in self.__nxfields
                    for name in self.__lbnames.get(ch["label"], []))
                if ch["label"] in self.__pwriters:
                    # before the writer uses it, e.g. a short error of the
                    # references to the frames
                    self.check_references(val)
                elif not vds:
                    # also e.g. frames of files not available yet
                    values, expired = self.view_data(val)
                    if expired:
                        self.points_expired(ch["label"], expired)
                rs.add(ch["label"])
            except EndOfStream as e:
                self._streams.debug(
                    "NXSFile::write_scan_point() - "
                    "End of stream for ct column {}".format(ch))
                eose = e
                eos.add(ch["label"])
                continue
                # raise
            except IndexNoMoreThereError as e:
                # e.g. trimmed in redis before a plugin view is built:
                # reading it again does not help, the cursor stays where
                # blissdata has moved it
                self.__failed_views.pop(ch["label"], None)
                self.__read_failures.pop(ch["label"], None)
                self.points_lost(ch["label"], e)
                retrying.add(ch["label"])
                continue
            except Exception as e:
                # e.g. a stream of a broken plugin or a short redis error:
                # the same data read again, the other channels are written
                if position is None and val is not None:
                    self.__failed_views[ch["label"]] = val
                if self.read_failed(ch["label"], e, cursor, position):
                    eos.add(ch["label"])
                else:
                    retrying.add(ch["label"])
                continue
            self.__read_failures.pop(ch["label"], None)
            if vds:
                continue
            if ch["label"] in self.__pwriters:
                # the plugin writer gets the view of its plugin, until
                # its first failure
                pw = self.__pwriters[ch["label"]]
                if pw.get("failed"):
                    continue
                try:
                    pw["writer"].append(val)
                    pw["appended"] = pw.get("appended", 0) + 1
                except Exception as e:
                    pw["failed"] = str(e)
                    self._streams.error(
                        "NXSFile::write_scan_points() - %s: %s, the next "
                        "data of the stream is not written"
                        % (ch["label"], str(e)))
                continue
            key = ch["label"]
            for name in self.__lbnames.get(key, [key]):
                # one dataset does not stop the other ones of the stream
                try:
                    self.write_points(self.__nxfields[name], values, expired)
                except Exception as e:
                    message = "the data of %s is not written into %s: %s" % (
                        key, name, str(e))
                    self._streams.error(
                        "NXSFile::write_scan_points() - %s" % message)
                    if name not in self.__unwritten:
                        self.__unwritten.add(name)
                        self.__read_errors.append(message)
        # npoints = len(values[0])

        # for i in range(npoints):
        self.__last_write_time = now
        if not len(rs) and not retrying:
            self._streams.info(
                "NXSFile::write_scan_point() - "
                "End of stream for all columns: %s" % (str(eos)))
            if eose is not None:
                raise eose
            else:
                raise EndOfStream("No active channels")

    @classmethod
    def write_points(cls, field, values, expired=0):
        """ adds points to a dataset

        :param field: dataset
        :type field: :class:`pninexus.h5cpp.node.Dataset`
        :param values: values of the points
        :type values: :obj:`list` <`any`>
        :param expired: number of expired points before them, which get the
                        fill value, so that the next points are not shifted
        :type expired: :obj:`int`
        """
        npoints = len(values)
        rank = len(field.dataspace.current_dimensions)
        if not rank:
            return
        if expired:
            field.extent(0, expired)
        if npoints:
            oldshape = field.dataspace.current_dimensions
            offset = [0] * rank
            block = list(oldshape)
            offset[0] = oldshape[0]
            block[0] = npoints
            selection = h5cpp.dataspace.Hyperslab(
                offset=offset, block=block)
            field.extent(0, npoints)
            field.write(values, selection)

    @classmethod
    def view_data(cls, view):
        """ provides the data of a view without the points which have
        expired in redis, as reading them again does not help; the
        ``nb_expired`` events of a blissdata view are at its start, i.e.
        they are counted in its length

        :param view: stream view
        :type view: :class:`blissdata.streams.BaseView`
        :returns: data and the number of expired points before it
        :rtype: (:obj:`list` <`any`>, :obj:`int`)
        """
        try:
            return view.get_data(), 0
        except IndexNoMoreThereError:
            number = len(view)
            expired = getattr(
                getattr(view, "_events", None), "nb_expired", number)
            if not isinstance(expired, int) or not 0 < expired < number:
                return [], number
            try:
                return view.get_data(expired), expired
            except IndexNoMoreThereError:
                return [], number

    @classmethod
    def check_references(cls, view):
        """ gets the references of a view, e.g. of lima-like streams, whose
        errors can be temporary, before the plugin writer takes the view: it
        could have taken a part of it before an error; a view with expired
        references is not given to the writer, i.e. it does not stop it

        :param view: stream view
        :type view: :class:`blissdata.streams.BaseView`
        """
        references = getattr(view, "get_references", None)
        if references is not None:
            # expired references raise IndexNoMoreThereError: the view is
            # skipped, the writer gets the next ones
            references()

    def points_expired(self, label, number):
        """ counts points which have expired in redis before they are read

        :param label: channel label
        :type label: :obj:`str`
        :param number: number of points
        :type number: :obj:`int`
        """
        self.__expired[label] = self.__expired.get(label, 0) + number
        self._streams.error(
            "NXSFile::write_scan_points() - %s points of %s have expired, "
            "i.e. they have fill values" % (number, label))

    @classmethod
    def read_cursor(cls, cursor, deadline):
        """ reads the next view of a cursor, waiting at most until the
        deadline, i.e. not waiting for each channel

        :param cursor: blissdata cursor
        :type cursor: :class:`blissdata.streams.Cursor`
        :param deadline: time of :func:`time.monotonic` to wait until
        :type deadline: :obj:`float`
        :returns: view or None
        :rtype: :class:`blissdata.streams.BaseView`
        """
        remaining = deadline - time.monotonic()
        if remaining < 0.01:
            # a timeout of 0 ms would block for ever
            return cursor.read(block=False)
        return cursor.read(timeout=remaining)

    def points_lost(self, label, error):
        """ reports points which have expired in redis before their view was
        built, i.e. their number is not known, once per channel

        :param label: channel label
        :type label: :obj:`str`
        :param error: read error
        :type error: :obj:`Exception`
        """
        self._streams.error(
            "NXSFile::write_scan_points() - points of %s have expired before "
            "they were read, the next points are written: %s"
            % (label, str(error)))
        if label not in self.__lost:
            self.__lost.add(label)
            self.__read_errors.append(
                "points of %s have expired before they were read, the next "
                "points are shifted: %s" % (label, str(error)))

    @classmethod
    def cursor_position(cls, cursor):
        """ provides the position of a cursor, which moves on also if the
        data of its events cannot be read

        :param cursor: blissdata cursor
        :type cursor: :class:`blissdata.streams.Cursor`
        :returns: attributes of the position, None if they are not known
        :rtype: :obj:`dict` <:obj:`str`, `any`>
        """
        try:
            return dict((name, getattr(cursor, name))
                        for name in CURSOR_POSITION)
        except AttributeError:
            return None

    def read_failed(self, label, error, cursor=None, position=None):
        """ handles a failed read of a channel: the same data is read again,
        and the channel not any more after :data:`BROKEN_READS` failures in
        a row during :data:`BROKEN_READ_TIME`, or for a stream of a broken or
        missing plugin; for a cursor which cannot be moved back, the view is
        read again, or the channel may miss points

        :param label: channel label
        :type label: :obj:`str`
        :param error: read error
        :type error: :obj:`Exception`
        :param cursor: blissdata cursor
        :type cursor: :class:`blissdata.streams.Cursor`
        :param position: position before the read
        :type position: :obj:`dict` <:obj:`str`, `any`>
        :returns: if the channel is not read any more
        :rtype: :obj:`bool`
        """
        count = self.__read_failures.get(label, 0) + 1
        self.__read_failures[label] = count
        now = time.monotonic()
        if count == 1:
            self.__failure_start[label] = now
        duration = now - self.__failure_start.get(label, now)
        try:
            kind = getattr(self.__scan.streams.get(label), "kind", None)
        except Exception:
            kind = None
        broken = isinstance(kind, str) and kind in (
            "broken_plugin", "missing_plugin")
        if position is not None:
            for name, value in position.items():
                setattr(cursor, name, value)
        elif label not in self.__failed_views and label not in self.__missing:
            # e.g. another blissdata version: the failed data is not read
            # again
            self.__missing.add(label)
            message = "%s may miss points: %s" % (label, error)
            self._streams.error(
                "NXSFile::write_scan_points() - %s" % message)
            self.__read_errors.append(message)
        if not broken and (count < BROKEN_READS
                           or duration < BROKEN_READ_TIME):
            if count <= BROKEN_READS or not count % BROKEN_READS:
                self._streams.warn(
                    "NXSFile::write_scan_points() - %s cannot be read, "
                    "failure %s for %.0f s, not read any more after %s and "
                    "%s s: %s" % (label, count, duration, BROKEN_READS,
                                  BROKEN_READ_TIME, error))
            return False
        message = "%s cannot be read, its next data is not written: %s" \
            % (label, error)
        self._streams.error("NXSFile::write_scan_points() - %s" % message)
        self.__read_errors.append(message)
        self.__broken_channels.add(label)
        if label in self.__pwriters and \
                not self.__pwriters[label].get("failed"):
            self.__pwriters[label]["failed"] = str(error)
            # reported once, as a read error
            self.__pwriters[label]["failedbyread"] = True
        return True

    @property
    def read_errors(self):
        """ errors of channels which cannot be read any more, or whose data
        is not complete

        :returns: error messages
        :rtype: :obj:`list` <:obj:`str`>
        """
        return list(self.__read_errors) + [
            "%s points of %s have expired before they were read"
            % (number, label) for label, number in self.__expired.items()]

    def write_final_snapshot(self):
        """ write final data
        """
        self.update_h5map()
        root = self.__mfile.root()
        si = self.__scan.info
        snapshot = {}
        if "snapshot" in si:
            snapshot = si["snapshot"]
        for ds, items in snapshot.items():
            if not isinstance(items, list):
                items = [items]
            for item in items:
                strategy = None
                if "strategy" in item:
                    strategy = item["strategy"]
                if strategy in ["FINAL"]:
                    if self.skip_snapshot_item(item):
                        continue
                    try:
                        # print("WRITE", ds, strategy)
                        self.write_snapshot_item(
                            root, item,
                            "%s/%s" % (self.__default_nexus_path, ds))
                    except Exception as e:
                        self._streams.error(
                            "NXSFile::write_final_snapshot() %s %s %s %s"
                            % (ds, strategy, item, str(e)))
        self.create_datasource_links(["STEP", "FINAL"])
        self.create_stream_copies()
        ddesc = si.get("datadesc") or {}
        if not ddesc and self.__h5map is None:
            return
        # self._streams.info("CREATE VDS %s" % (self.__vds))

        self.read_last_refs()
        for key, vl in self.__vds.items():
            if key in ddesc:
                desc = ddesc[key]
            elif "h5map" in vl:
                desc = {}
            else:
                continue
            if vl.get("refs"):
                try:
                    root = self.__mfile.root()
                    self.__nxfields[key] = self.create_ref_dataset(
                        root, key, vl)
                    self.add_attributes(self.__nxfields[key], desc)
                    if "h5map" in vl and self.__h5map is not None:
                        self.__h5map.write_attributes(
                            self.__nxfields[key],
                            {"type": "dataset",
                             "attributes": vl["h5map"]})
                except Exception as e:
                    self._streams.error(
                        "NXSFile::write_final_snapshot() - %s: %s"
                        % (key, str(e)))
                continue
            # self._streams.info("CREATE DESC %s" % (desc))
            nxpath = vl["nxpath"]
            dtype = vl["dtype"]
            stream = self.__scan.streams[key] \
                if key in self.__scan.streams else None
            shape = None
            if key in self.__vmaps_shape_plugins and "__vmaps_shape__" in desc:
                shape = desc["__vmaps_shape__"]
            elif stream is not None:
                shape = [len(stream)] + list(stream.shape)
            elif "__vmaps_shape__" in desc:
                shape = desc["__vmaps_shape__"]
            vmaps = []
            if hasattr(stream, "info") and "format" in stream.info and \
                    stream.info["format"] in ["lima_v1"]:
                linfo = stream.info["lima_info"]
                fp = linfo["file_path"]
                fn = self.__fpath
                common_prefix = os.path.commonprefix(
                    [os.path.split(fn)[0], fp])
                if common_prefix in ["/", "", os.sep]:
                    tfn = os.path.splitext(fn)
                    ofp = fp.split(os.sep)
                    file_pattern = os.sep.join([tfn[0], key, ofp[-1]])
                else:
                    file_pattern = os.path.relpath(fp, common_prefix)

                frame_per_acquisition = linfo["frame_per_acquisition"]
                # acquisition_offset = linfo["acquisition_offset"]
                file_offset = linfo["file_offset"]
                file_format = linfo["file_format"]
                data_path = linfo["data_path"]
                frame_per_file = linfo["frame_per_file"]
                vmaps = self.generate_vmaps(
                    shape,
                    frame_per_acquisition,
                    file_offset,
                    file_format,
                    file_pattern,
                    data_path,
                    frame_per_file)
            elif "__vmaps__" in desc:
                vmaps = self.cure_vmaps(
                    desc["__vmaps__"], shape, self._streams)
            root = self.__mfile.root()
            # self._streams.info(
            #     "CREATE GROUP %s %s %s %s" % (nxpath, key, dtype, shape))
            self.__nxfields[key] = self.create_groupvds(
                root, nxpath, dtype, shape, vmaps)
            self.add_attributes(self.__nxfields[key], desc)
            if "h5map" in vl and self.__h5map is not None:
                self.__h5map.write_attributes(
                    self.__nxfields[key],
                    {"type": "dataset", "attributes": vl["h5map"]})

    def create_field(self, grp, name, dtype,
                     value=None, shape=None, chunk=None):
        """ create field

        :param grp: nexus group
        :type grp: :class:`pninexus.h5cpp.node.Group`
        :param name: group name
        :type name: :obj:`str`
        :param dtype: nexus field type
        :type dtype: :obj:`str`
        :param shape: shape
        :type shape: :obj:`list` < :obj:`int` >
        :param chunk: chunk
        :type chunk: :obj:`list` < :obj:`int` >
        :returns: file tree field
        :rtype: :class:`pninexus.h5cpp.node.Dataset`
        """
        # print("CREATE", name, dtype, value, shape, chunk)
        dcpl = h5cpp.property.DatasetCreationList()
        if shape is None and hasattr(value, "shape"):
            shape = value.shape
        elif dtype in ["str", "unicode", "string"] and not shape:
            # strings without a shape, e.g. snapshot values,
            # strings of stream channels are extensible datasets
            dataspace = h5cpp.dataspace.Scalar()
            field = h5cpp.node.Dataset(
                grp, h5cpp.Path(name), PTH[dtype], dataspace,
                dcpl=dcpl)
            if value is not None:
                field.write(value)
            return field
        shape = shape or [1]
        dataspace = h5cpp.dataspace.Simple(
            tuple(shape), tuple([h5cpp.dataspace.UNLIMITED] * len(shape)))
        if chunk is None:
            chunk = [(dm if dm != 0 else 1) for dm in shape]
        dcpl.layout = h5cpp.property.DatasetLayout.CHUNKED
        dcpl.chunk = tuple(chunk)
        field = h5cpp.node.Dataset(
            grp, h5cpp.Path(name), PTH[dtype], dataspace, dcpl=dcpl)
        if value is not None:
            field.write(value)
        return field

    def create_groupfield(self, root, lnxpath, dtype,
                          value=None, shape=None, chunk=None):
        """ create field

        :param root: root object
        :type root: :class:`pninexus.h5cpp.node.Group`
        :param lnxpath: nexus path list
        :type lnxpath: :obj:`list` <:obj:`str`>
        :param dtype: nexus field type
        :type dtype: :obj:`str`
        :param value: field value
        :type value: :obj:`any`
        :param shape: shape
        :type shape: :obj:`list` < :obj:`int` >
        :param chunk: chunk
        :type chunk: :obj:`list` < :obj:`int` >
        :returns: nexus field
        :rtype: :class:`pninexus.h5cpp.node.Dataset`
        """
        grp = root
        for gr in lnxpath[:-1]:
            gn = gr
            gt = None
            if ":" in gr:
                gn, gt = gr.split(":")

            if grp.has_group(gn):
                grp = grp.get_group(gn)
            else:
                grp = h5cpp.node.Group(grp, gn)
                if gt is not None:
                    grp.attributes.create(
                        "NX_class",
                        h5cpp.datatype.kVariableString).write(gt)
            # print(gn)
        name = lnxpath[-1]
        if isinstance(value, list):
            value = np.array(value, dtype=dtype)
        # print("CREATE %s (%s)" % (nxpath, dtype))
        dataset = self.create_field(grp, name, dtype, value, shape, chunk)
        return dataset

    def add_vmap(self, vfl, vmap):
        """ create field

        :param n: group name
        :type n: :obj:`str`
        :param type_code: nexus field type
        :type type_code: :obj:`str`
        :param shape: shape
        :type shape: :obj:`list` < :obj:`int` >
        :returns: file tree field
        :rtype: :class:`pninexus.h5cpp.node.Dataset`
        """
        lview = vmap["view"]
        fname = vmap["filename"]
        eview = vmap["sourceview"]
        path = vmap["path"]
        sds = eview["dataspace"]
        lds = lview["dataspace"]
        shape = lds["shape"]
        eshape = sds["shape"]
        h5_lds = h5cpp.dataspace.Simple(tuple(shape))
        h5_sds = h5cpp.dataspace.Simple(tuple(eshape))

        if "selection" in lview:
            selection = lview["selection"]
            h5_selection = h5cpp.dataspace.Hyperslab(**selection)
            h5_lview = h5cpp.dataspace.View(h5_lds, h5_selection)
        else:
            h5_lview = h5cpp.dataspace.View(h5_lds)

        if "selection" in eview:
            usel = eview["selection"]
            h5_usel = h5cpp.dataspace.Hyperslab(**usel)
            h5_eview = h5cpp.dataspace.View(h5_sds, h5_usel)
        else:
            h5_eview = h5cpp.dataspace.View(h5_sds)

        # self._streams.info("ADD %s %s " % (fname, path))
        vfl.add(h5cpp.property.VirtualDataMap(
            h5_lview, str(fname), h5cpp.Path(path), h5_eview))

    @classmethod
    def cure_vmaps(cls, vmaps, shape, streams=None):
        """ fits virtual maps to the shape of the virtual dataset

        Virtual maps which select points beyond the shape are removed
        or shortened along the first dimension, e.g. for scans stopped
        before all points were acquired.  Maps within the shape and
        unlimited selections are not changed.

        :param vmaps: virtual map list
        :type vmaps: :obj:`list` <:obj:`dict`>
        :param shape: shape of the virtual dataset
        :type shape: :obj:`list` < :obj:`int` >
        :param streams: tango-like steamset class
        :type streams: :class:`StreamSet` or :class:`tango.LatestDeviceImpl`
        :returns: virtual map list
        :rtype: :obj:`list` <:obj:`dict`>
        """
        if not shape or not vmaps:
            return vmaps
        unlimited = int(h5cpp.dataspace.UNLIMITED)
        cured = []
        for vmap in vmaps:
            vmap = json.loads(json.dumps(vmap))
            lview = vmap.get("view") or {}
            sel = lview.get("selection")
            if not sel or len(sel.get("offset") or []) != len(shape):
                cured.append(vmap)
                continue
            offset = list(sel["offset"])
            block = list(sel.get("block") or [1] * len(shape))
            count = list(sel.get("count") or [1] * len(shape))
            stride = list(sel.get("stride") or block)
            if any(int(ct) >= unlimited for ct in count):
                cured.append(vmap)
                continue
            if any(int(offset[d]) >= int(shape[d])
                   for d in range(len(shape))):
                # the map is beyond the shape
                continue
            ends = [offset[d] + (count[d] - 1) * stride[d] + block[d]
                    for d in range(len(shape))]
            if any(ends[d] > shape[d] for d in range(1, len(shape))):
                if streams:
                    streams.warn(
                        "NXSFile::cure_vmaps() - %s:%s does not fit %s"
                        % (vmap.get("filename"), vmap.get("path"), shape))
                continue
            if ends[0] <= shape[0]:
                cured.append(vmap)
                continue
            # shorten the map along the first dimension
            available = shape[0] - offset[0]
            if count[0] == 1:
                old = block[0]
                block[0] = available
            else:
                old = count[0] * block[0]
                count[0] = max(1, -(-(available - block[0]) // stride[0]) + 1)
                while count[0] > 1 and \
                        offset[0] + (count[0] - 1) * stride[0] + block[0] \
                        > shape[0]:
                    count[0] -= 1
                if offset[0] + (count[0] - 1) * stride[0] + block[0] \
                        > shape[0]:
                    block[0] = available
            new = count[0] * block[0]
            sel.update({"offset": offset, "block": block, "count": count,
                        "stride": stride})
            cls.__shorten_source(vmap, old, new)
            cured.append(vmap)
        return cured

    @classmethod
    def __shorten_source(cls, vmap, old, new):
        """ selects the first points of the source of a shortened map

        :param vmap: virtual map
        :type vmap: :obj:`dict`
        :param old: number of points along the first dimension
        :type old: :obj:`int`
        :param new: new number of points along the first dimension
        :type new: :obj:`int`
        """
        if new >= old:
            return
        eview = vmap.setdefault("sourceview", {})
        sds = eview.get("dataspace") or {}
        sshape = list(sds.get("shape") or [])
        sel = eview.get("selection")
        if sel:
            block = list(sel.get("block") or [1] * len(sshape))
            count = list(sel.get("count") or [1] * len(sshape))
            if count and count[0] > 1 and block[0] == 1:
                count[0] = new
            elif block:
                block[0] = new // max(1, count[0]) or 1
            sel["block"] = block
            sel["count"] = count
        elif sshape:
            block = list(sshape)
            block[0] = new
            eview["selection"] = {
                "offset": [0] * len(sshape), "block": block,
                "count": [1] * len(sshape), "stride": [1] * len(sshape)}

    def generate_vmaps(self, shape, frame_per_acquisition,
                       file_offset, file_format, file_pattern,
                       data_path, frame_per_file):
        """ generate virtual map list

        :param shape: shape
        :type shape: :obj:`list` < :obj:`int` >
        :param frame_per_acquisition: frame per acquisition
        :type frame_per_acquisition: :obj:`int`
        :param file_offset: file offset
        :type file_offset: :obj:`int`
        :param file_format: file format
        :type file_format: :obj:`str`
        :param file_pattern: file pattern
        :type file_pattern: :obj:`str`
        :param data_path: nexus data path
        :type data_path: :obj:`str`
        :param frame_per_file: frame per file
        :type frame_per_file: :obj:`int`
        :returns: virtual map list
        :rtype: :obj:`list` <:obj:`dict`>
        """
        vmaps = []
        if file_format not in ["hdf5"] or not frame_per_acquisition \
           or not data_path or not frame_per_file:
            return vmaps
        length = shape[0]
        acq_nb, remaining_scan_frame_nb = divmod(length, frame_per_acquisition)
        acq_files_nb, last_file_scan_frame_nb = divmod(
            frame_per_acquisition, frame_per_file)
        remaining_acq_files_nb, remaining_last_file_scan_frame_nb = divmod(
            remaining_scan_frame_nb, frame_per_file)
        acq_frames = [frame_per_file] * acq_files_nb
        if last_file_scan_frame_nb:
            acq_frames += [last_file_scan_frame_nb]
        remaining_frames = [frame_per_file] * remaining_acq_files_nb
        if remaining_last_file_scan_frame_nb:
            remaining_frames += [remaining_last_file_scan_frame_nb]
        frame_nb = []
        for acq in range(acq_nb):
            frame_nb.extend(acq_frames)
        frame_nb.extend(remaining_frames)
        off = 0
        for nid, nb in enumerate(frame_nb):
            vmap = {}
            fid = file_offset + nid
            try:
                fname = file_pattern % fid
            except Exception:
                fname = file_pattern
            vmap["class"] = "VirtualDataMap"
            vmap["filename"] = fname
            vmap["path"] = data_path
            vshape = shape[:]
            vshape[0] = nb
            offset = [0] * len(shape)
            offset[0] = off
            vmap["view"] = {"class": "View",
                            "dataspace": {"class": "Simple",
                                          "shape": vshape},
                            "selection": {"block": vshape,
                                          "offset": offset,
                                          "stride": vshape,
                                          "count": [1] * len(vshape)
                                          }
                            }
            vmap["sourceview"] = {"class": "View",
                                  "dataspace": {"class": "Simple",
                                                "shape": vshape}}
            off += nb
            vmaps.append(vmap)
            # print("VMAP", vmap)
        return vmaps

    def create_vds(self, grp, name, dtype, shape, vmaps, fillvalue=0):
        """ create field

        :param n: group name
        :type n: :obj:`str`
        :param type_code: nexus field type
        :type type_code: :obj:`str`
        :param shape: shape
        :type shape: :obj:`list` < :obj:`int` >
        :param vmaps: virtual map list
        :type: :obj:`list` <:obj:`dict`>
        :param fillvalue: vds file value
        :type fillvalue: :any:
        :returns: file tree field
        :rtype: :class:`pninexus.h5cpp.node.Dataset`
        """
        # self._streams.info(
        #    "CREATE %s %s %s %s " % (name, dtype, shape, vmaps))

        vfl = h5cpp.property.VirtualDataMaps()
        for vmap in vmaps:
            self.add_vmap(vfl, vmap)
        dcpl = h5cpp.property.DatasetCreationList()
        dcpl.set_fill_value(fillvalue, PTH[dtype])
        dataspace = h5cpp.dataspace.Simple(
            tuple(shape),
            tuple([h5cpp.dataspace.UNLIMITED] * len(shape)))
        vf = h5cpp.node.VirtualDataset(
            grp, h5cpp.Path(name), PTH[dtype], dataspace, vfl, dcpl=dcpl)

        return vf

    def create_groupvds(self, root, lnxpath, dtype, shape, vmaps):
        """ create field

        :param root: root object
        :type root: :class:`nxgroup`
        :param lnxpath: nexus path list
        :type lnxpath: :obj:`list` <:obj:`str`>
        :param dtype: nexus field type
        :type dtype: :obj:`str`
        :param shape: shape
        :type shape: :obj:`list` < :obj:`int` >
        :returns: nexus field
        :rtype: :class:`pninexus.h5cpp.node.Dataset`
        """
        grp = root
        for gr in lnxpath[:-1]:
            gn = gr
            gt = None
            if ":" in gr:
                gn, gt = gr.split(":")

            if grp.has_group(gn):
                grp = grp.get_group(gn)
            else:
                grp = h5cpp.node.Group(grp, gn)
                if gt is not None:
                    grp.attributes.create(
                        "NX_class",
                        h5cpp.datatype.kVariableString).write(gt)
            # print(gn)
        name = lnxpath[-1]
        # print("CREATE VDS", name, dtype, shape, vmaps)
        dataset = self.create_vds(grp, name, dtype, shape, vmaps)
        return dataset

    def write_attr(self, am, name, dtype, value, item=None):
        """ write attribute

        :param am: attribute manager
        :type am: :class:`pninexus.h5cpp.attribute.AttributeManager`
        :param name: attribute name
        :type name: :obj:`str`
        :param name: attribute type
        :type name: :obj:`str`
        :param name: attribute value
        :type name: :any:
        :param item: element description
        :type item: :obj:`dict`
        """
        at = None
        try:
            if name in [att.name for att in am]:
                at = am[name]
        except Exception:
            pass
        if at is None:
            try:
                vshape = None
                if isinstance(value, list):
                    vshape = np.array(value).shape
                elif hasattr(value, "shape"):
                    vshape = value.shape
                if not vshape:
                    at = am.create(name, PTH[str(dtype)])
                else:
                    at = am.create(name, PTH[str(dtype)], vshape)
            except Exception as e:
                self._streams.error(
                    "NXSFile::write_attr() - %s %s %s %s"
                    % (name, dtype, PTH[str(dtype)], str(e)))
        try:
            if at is not None:
                try:
                    rvalue = None
                    try:
                        if at.dataspace.type == h5cpp.dataspace.Type.SCALAR \
                           or sum(at.dataspace.current_dimensions):
                            rvalue = at.read()
                    except Exception:
                        pass
                    ashape = None
                    vshape = None
                    if isinstance(value, list):
                        vshape = np.array(value).shape
                    elif hasattr(value, "shape"):
                        vshape = value.shape
                    if at.dataspace.type == h5cpp.dataspace.Type.SCALAR:
                        rvalue = first(rvalue)
                    else:
                        ashape = at.dataspace.current_dimensions
                    if str(rvalue) != str(value):
                        if ashape != vshape:
                            am.remove(name)
                            at = am.create(name, PTH[str(dtype)], vshape)
                        at.write(value)
                        # print("WRITE", am, name, dtype, value,
                        #       type(value), rvalue)
                        # print("DIFF", name, str(value), str(rvalue))
                    else:
                        pass
                        # print("THE SAME", name, value)
                except Exception as e:
                    self._streams.error(
                        "NXSFile::write_attr() - %s %s %s %s"
                        % (name, dtype, PTH[str(dtype)], str(e)))
                    # print("at", at.read(), dir(at))
                    shape = None
                    if hasattr(at.dataspace, "current_dimensions"):
                        shape = at.dataspace.current_dimensions
                    if shape:
                        if not isinstance(value, list) and \
                                not hasattr(value, "shape"):
                            value = json.loads(value)
                    at.write(value)
        except Exception as e:
            # print("READ", at.read())
            self._streams.error(
                "NXSFile::write_attr() - %s %s %s %s %s"
                % (name, am, dtype, PTH[str(dtype)], str(e)))
            # print("WW", am, name, dtype, value, item)
            # print(at, dir(at))

    @classmethod
    def extract_datasource_links(cls, etroot):
        """ removes links with datasources from the xml configuration

        Targets of the links are provided by values of their datasources,
        so they are created by :meth:`create_datasource_links`.

        :param etroot: xml configuration root
        :type etroot: :class:`lxml.etree._Element`
        :returns: descriptions of links with datasources
        :rtype: :obj:`list` <:obj:`dict` <:obj:`str`, :obj:`str`>>
        """
        dslinks = []
        for link in list(etroot.iter("link")):
            dsnode = link.find("datasource")
            if dsnode is None:
                continue
            names = []
            parent = link.getparent()
            while parent is not None and parent.tag in ["group"]:
                names.append(parent.get("name") or
                             (parent.get("type") or "")[2:])
                parent = parent.getparent()
            dslinks.append(cls.datasource_link(
                link, "/" + "/".join(reversed(names))))
            link.getparent().remove(link)
        return dslinks

    @classmethod
    def datasource_link(cls, link, parent):
        """ describes a link with a datasource

        :param link: link xml element with a datasource
        :type link: :class:`lxml.etree._Element`
        :param parent: hdf5 path of the link parent
        :type parent: :obj:`str`
        :returns: description of the link with the datasource
        :rtype: :obj:`dict` <:obj:`str`, :obj:`str`>
        """
        dsnode = link.find("datasource")
        strategy = link.find("strategy")
        record = dsnode.find("record")
        dsname = dsnode.get("name")
        return {
            "parent": parent,
            "name": link.get("name"),
            "strategy": (strategy.get("mode") if strategy is not None
                         else None) or "INIT",
            "datasource": dsname,
            "record": (record.get("name") if record is not None
                       else None) or dsname,
            "target": link.get("target"),
        }

    def fit_dataset(self, dataset, shape, first=1):
        """ extends dimensions of a dataset to a shape

        Dimensions of fields created from the xml configuration can be
        unknown, i.e. 0, before the data are known.

        :param dataset: h5cpp dataset
        :type dataset: :class:`pninexus.h5cpp.node.Dataset`
        :param shape: required shape
        :type shape: :obj:`list` <:obj:`int`>
        :param first: index of the first dimension to extend
        :type first: :obj:`int`
        :returns: if the dataset fits the shape
        :rtype: :obj:`bool`
        """
        try:
            space = dataset.dataspace
            if space.type != h5cpp.dataspace.Type.SIMPLE:
                return True
            current = list(space.current_dimensions)
            maximum = list(space.maximum_dimensions)
            if len(current) != len(shape):
                return False
            for index in range(first, len(shape)):
                if current[index] < shape[index]:
                    if maximum[index] != h5cpp.dataspace.UNLIMITED and \
                            maximum[index] < shape[index]:
                        return False
                    dataset.extent(index, shape[index] - current[index])
            return True
        except Exception as e:
            self._streams.warn(
                "NXSFile::fit_dataset() - %s %s: %s"
                % (dataset.link.path, shape, str(e)))
            return False

    @classmethod
    def link_target(cls, root, target):
        """ converts a nexus link target to an hdf5 path

        Group types without names, e.g. ``NXentry``, are replaced by
        names of the groups of the types.

        :param root: nexus root group
        :type root: :class:`pninexus.h5cpp.node.Group`
        :param target: nexus path, e.g. ``/scan:NXentry/data``
        :type target: :obj:`str`
        :returns: hdf5 path
        :rtype: :obj:`str`
        """
        names = []
        group = root
        for node in [nd for nd in str(target).split("/") if nd]:
            name = node.split(":")[0] if ":" in node else node
            if ":" not in node and group is not None and \
               not group.has_group(name) and \
               not group.has_dataset(name):
                for gr in group.nodes:
                    if gr.type != h5cpp.node.Type.GROUP:
                        continue
                    try:
                        nxclass = gr.attributes["NX_class"].read()
                    except Exception:
                        continue
                    if nxclass == node:
                        name = gr.link.path.name
                        break
            names.append(name)
            if group is not None and group.has_group(name):
                group = group.get_group(name)
            else:
                group = None
        return "/" + "/".join(names)

    def datasource_value(self, dslink):
        """ provides a value of a link datasource from the scan snapshot

        :param dslink: description of a link with a datasource
        :type dslink: :obj:`dict` <:obj:`str`, :obj:`str`>
        :returns: target value or None
        :rtype: :obj:`str`
        """
        snapshot = self.__scan.info.get("snapshot") or {}
        for key in [dslink["datasource"], dslink["record"]]:
            if key in snapshot:
                items = snapshot[key]
                if not isinstance(items, list):
                    items = [items]
                for item in items:
                    value = item.get("value") \
                        if isinstance(item, dict) else None
                    if isinstance(value, (list, tuple)) and value:
                        value = value[0]
                    if isinstance(value, bytes):
                        value = value.decode()
                    if value is not None and str(value).strip():
                        return str(value).strip()
        return None

    def create_datasource_links(self, strategies, dslinks=None):
        """ creates links with targets provided by their datasources

        :param strategies: link strategies, e.g. ``["INIT"]``
        :type strategies: :obj:`list` <:obj:`str`>
        :param dslinks: links, all links for None
        :type dslinks: :obj:`list` <:obj:`dict`>
        """
        if dslinks is None:
            dslinks = self.__dslinks
        if not dslinks or self.__mfile is None:
            return
        root = self.__mfile.root()
        localfile = os.path.abspath(str(self.__fpath))
        for dslink in dslinks:
            if dslink["strategy"] not in strategies:
                continue
            if self.__defer_paths and "/" + "/".join(
                    nd for nd in ("%s/%s" % (
                        dslink["parent"], dslink["name"])).split("/")
                    if nd) in self.__defer_paths:
                # after prepareChannels
                self.__deferred_links.append(dslink)
                continue
            target = self.datasource_value(dslink) or dslink["target"]
            if not target:
                self._streams.warn(
                    "NXSFile::create_datasource_links() - "
                    "no target of %s/%s from %s" % (
                        dslink["parent"], dslink["name"],
                        dslink["datasource"]))
                continue
            location = self.plugin_location(
                "%s/%s" % (dslink["parent"], dslink["name"]))
            if location is not None:
                self._streams.warn(
                    "NXSFile::create_datasource_links() - %s/%s is written "
                    "by the plugin writer of %s" % (
                        dslink["parent"], dslink["name"], location["key"]))
                continue
            try:
                parent = root.get_group(dslink["parent"]) \
                    if dslink["parent"] != "/" else root
                if parent.has_group(dslink["name"]) or \
                   parent.has_dataset(dslink["name"]):
                    self._streams.warn(
                        "NXSFile::create_datasource_links() - "
                        "%s/%s exists" % (dslink["parent"], dslink["name"]))
                    continue
                filename, path = None, target
                if ":/" in target:
                    filename, path = target.split(":/", 1)
                    path = "/" + path.lstrip("/")
                if filename and os.path.abspath(filename) != localfile:
                    h5cpp.node.link(target_file=filename,
                                    target=h5cpp.Path(path),
                                    link_base=parent,
                                    link_path=h5cpp.Path(dslink["name"]))
                else:
                    h5cpp.node.link(target=h5cpp.Path(
                                    self.link_target(root, path)),
                                    link_base=parent,
                                    link_path=h5cpp.Path(dslink["name"]))
            except Exception as e:
                self._streams.error(
                    "NXSFile::create_datasource_links() - %s/%s -> %s: %s"
                    % (dslink["parent"], dslink["name"], target, str(e)))

    def write_snapshot_item(self, root, item, default_nexus_path=None):
        """ write snapshot item

        :param root: nexus root group
        :type root: :class:`pninexus.h5cpp.node.Group`
        :param item: element description
        :type item: :obj:`dict`
        :param default_nexus_path: default nexus path
        :type default_nexus_path: :obj:`str`
        """
        nxpath = item.get('nexus_path', default_nexus_path)
        value = item.get('value', None)
        dtype = item.get('dtype', None)
        if dtype == "string":
            dtype = "str"
        dataset = None
        if nxpath and value is not None:
            attr = None
            if "@" in nxpath:
                nxpath, attr = nxpath.split("@", 1)
            lnxpath = nxpath.split("/")
            h5path = "/".join([nd.split(":")[0] for nd in lnxpath])
            location = self.plugin_location(h5path)
            if location is not None:
                # written by a plugin writer after the scan
                if attr:
                    location.setdefault("snapshot", {})[attr] = value
                else:
                    self._streams.warn(
                        "NXSFile::write_snapshot_item() - %s is written by "
                        "the plugin writer of %s, the snapshot item is not "
                        "written" % (h5path, location["key"]))
                return
            try:
                if not attr:
                    dataset = root.get_dataset(h5path)
                    vshape = list(np.shape(value))
                    if vshape and not isinstance(value, str):
                        # e.g. dimensions unknown in the xml configuration
                        self.fit_dataset(dataset, vshape, 0)
                    elif dataset.dataspace.type != \
                            h5cpp.dataspace.Type.SCALAR:
                        if not dataset.dataspace.size:
                            try:
                                dataset.extent(0, 1)
                            except Exception:
                                pass
                    dataset.write(value)
                else:
                    if ":" not in lnxpath:
                        try:
                            adataset = root.get_dataset(h5path)
                            am = adataset.attributes
                        except Exception:
                            group = root.get_group(h5path)
                            am = group.attributes
                    else:
                        group = root.get_group(h5path)
                        am = group.attributes
                    self.write_attr(am, attr, dtype, value)
            except Exception as e:
                # print(nxpath, str(e))
                if str(e).startswith("No node ["):
                    dataset = self.create_groupfield(
                        root, lnxpath, dtype, value)
                else:
                    self._streams.error(
                        "NXSFile::write_snapshot_item() - %s %s %s %s"
                        % (am, dtype, PTH[str(dtype)], str(e)))
                    raise
        self.add_attributes(dataset, item)

    def close(self):
        """ close file
        """
        # no open h5cpp objects of the file, e.g. datasets, which would
        # keep the file open for the plugin writers
        self.__cursors = {}
        self.__nxfields = {}
        self.__lbnames = {}
        root_error = None
        try:
            if self.__mfile is not None:
                try:
                    self.__mfile.root().close()
                except Exception as e:
                    # the file is closed also when its root cannot be
                    root_error = e
                    self._streams.error(
                        "NXSFile::close() - the root group: %s" % str(e))
                self.__mfile.close()
        except Exception:
            # the file may be still open in hdf5: not opened with h5py,
            # possibly with another hdf5 library
            self.__mfile = None
            if self.__pwriters:
                self.plugin_error(
                    "NXSFile::close() - the file is not closed properly, "
                    "the plugin streams %s are not written"
                    % ", ".join(sorted(self.__pwriters)))
            links = self.dangling_plugin_links()
            if links:
                self._streams.error(
                    "NXSFile::close() - the soft links %s point to no data"
                    % ", ".join(links))
            self.drop_writers()
            FILE_ACCESS.leave(os.path.realpath(str(self.__fpath)), self)
            raise
        self.__mfile = None
        if self.__pwriters:
            # with h5py, the file is closed
            self.write_plugin_streams()
        else:
            FILE_ACCESS.leave(os.path.realpath(str(self.__fpath)), self)
        if root_error is not None:
            raise root_error
