# -*- coding: utf-8 -*-
#
# This file is part of the NXSBlissWriter project
#
#
#
# Distributed under the terms of the GPL license.
# See LICENSE.txt for more info.

"""
NeXus Bliss Writer

NeXus Bliss Writer stores (meta)data from blissdata provided by NXSDataWriter
"""

import threading
import time

from tango import DebugIt, DevState
from tango.server import Device
# from tango.server import DevStatus
from tango.server import command
from tango.server import attribute
from tango.server import device_property

from .NXSWriterService import NXSWriterService as NWS

#: (:obj:`float`) time in seconds the Stop command waits for the scan
#:    writers and the service loop, within the default timeout of tango
#:    clients
STOP_TIMEOUT = 2.0


__all__ = ["NXSBlissWriter"]


class NXSBlissWriter(Device):
    """
    NeXus Bliss Writer stores (meta)data from blissdata provided
    by NXSDataWriter

    **Properties:**

    - Device Property
        RedisUrl
            - Dlissdata redis url
            - Type:'str'
        Session
            - session to be recorder
            - Type:'str'
        NextScanTimeout
            - timeout for next scan writing
            - Type:'int'
        DefaultNeXusPath
            - default NeXus path
            - Type:'str'
        PointSleepTime
            - sleep time between write_point command calls
            - Type:'float'
        VMapsShapePlugins
            - use __vmaps_shape__ variable
            - Type:'DevVarStringArray'
        VDSPlugins
            - list of VDS plugins
            - Type:'DevVarStringArray'
        SaveRequestedScansOnly
            - write only scans requested with the SaveScan command
            - Type:'bool'
        SerialNoFromScanNumber
            - use _<scan number> as serialno of DefaultNeXusPath when
              the scan snapshot has no serialno, e.g. for Sardana scans
            - Type:'bool'
        PluginWriters
            - plugins of streams without the native writing, e.g. lima2,
              written by the writers of their blissdata plugins
              (blissdata >= 2.5), see PluginFile,
              * for all plugins, none for no plugins; a writer which
              buffers its data, i.e. not only frame references, keeps it
              in memory until the end of the scan
            - Type:'DevVarStringArray'
        PluginFile
            - file of the plugin writers: auto, i.e. the nexus file if
              h5py and pninexus share the HDF5 library, otherwise as
              separate, or separate, i.e. a file of their own linked by
              the nexus file
            - Type:'DevString'
    """

    # -----------------
    # Device Properties
    # -----------------

    RedisUrl = device_property(
        dtype='str',
        default_value="redis://localhost:6380",
        doc="Blissdata redis url"
    )

    Session = device_property(
        dtype='str',
        doc="session to be recorder"
    )

    NextScanTimeout = device_property(
        dtype='int',
        default_value=2,
        doc="timeout for next scan writing"
    )

    DefaultNeXusPath = device_property(
        dtype='str',
        default_value="/scan{serialno}:NXentry/"
        "instrument:NXinstrument/collection",
        doc="default NeXus path"
    )

    PointSleepTime = device_property(
        dtype='float',
        default_value=0.01,
        doc="sleep time between write_point command calls"
    )

    VMapsShapePlugins = device_property(
        dtype='DevVarStringArray',
        doc="use __vmaps_shape__ variable",
        default_value=[]
    )

    VDSPlugins = device_property(
        dtype='DevVarStringArray',
        default_value=["lima", "asapo_stream", "sardana_ref"],
        doc="list of VDS plugins"
    )

    SaveRequestedScansOnly = device_property(
        dtype='bool',
        default_value=False,
        doc="write only scans requested with the SaveScan command, "
        "i.e. not all scans of the session"
    )

    SerialNoFromScanNumber = device_property(
        dtype='bool',
        default_value=False,
        doc="use _<scan number> with 5 digits as serialno of "
        "DefaultNeXusPath when the scan snapshot has no serialno, "
        "e.g. /scan_00012 for Sardana scans"
    )

    PluginWriters = device_property(
        dtype='DevVarStringArray',
        default_value=["lima2"],
        doc="plugins of streams without the native writing, e.g. lima2, "
        "written by the writers of their blissdata plugins "
        "(blissdata >= 2.5), see PluginFile, "
        "* for all plugins, none for no plugins; a writer which buffers "
        "its data, i.e. not only frame references, keeps it in memory "
        "until the end of the scan"
    )

    PluginFile = device_property(
        dtype='DevString',
        default_value="auto",
        doc="file of the plugin writers: auto, i.e. the nexus file if h5py "
        "and pninexus share the HDF5 library, otherwise as separate, or "
        "separate, i.e. a file of their own linked by the nexus file"
    )
    # ----------
    # Attributes
    # ----------

    Errors = attribute(
        dtype=('DevString', ),
        max_dim_x=1024,
        label="errors",
        doc="list of errors",
    )

    # ---------------
    # General methods
    # ---------------

    def init_device(self):
        """Initializes the attributes and properties of the NXSBlissWriter."""
        Device.init_device(self)
        self.info_stream("Initializing device...")
        self.nxs_writer_service = NWS(
            self.RedisUrl, self.Session, self.NextScanTimeout,
            self.DefaultNeXusPath,
            self.PointSleepTime,
            self.VMapsShapePlugins,
            self.VDSPlugins,
            self,
            requested_scans_only=self.SaveRequestedScansOnly,
            serialno_from_scan_number=self.SerialNoFromScanNumber,
            plugin_writers=list(self.PluginWriters or []),
            plugin_file=self.PluginFile or "auto"
        )
        self.Start()

    def dev_status(self):
        return self.nxs_writer_service.get_status()

    # ------------------
    # Attributes methods
    # ------------------

    def read_Errors(self):
        return self.nxs_writer_service.errors()

    # --------
    # Commands
    # --------

    @command(
    )
    @DebugIt()
    def Start(self):
        thread = getattr(self, "thread", None)
        if thread is not None and thread.is_alive() and \
                self.nxs_writer_service.is_running():
            # already running
            self.set_state(DevState.ON)
            return
        # running before the thread starts, i.e. a Stop which follows is
        # not undone; a loop of a previous Start ends, e.g. when it gets
        # its next scan
        loop = self.nxs_writer_service.begin()
        self.thread = threading.Thread(
            target=self.nxs_writer_service.start, args=(loop,))
        # also the loops of previous Starts, which end when they get their
        # next scan
        self.threads = [th for th in getattr(self, "threads", [])
                        if th.is_alive()] + [self.thread]
        self.thread.start()
        self.set_state(DevState.ON)

    @command(
    )
    @DebugIt()
    def Stop(self):
        # within the client timeout: the scan writers which still close
        # their files and the loop waiting for the next scan are joined
        # later
        end = time.monotonic() + STOP_TIMEOUT
        self.nxs_writer_service.stop(STOP_TIMEOUT)
        for thread in getattr(self, "threads", None) or [self.thread]:
            thread.join(max(0.0, end - time.monotonic()))
        self.set_state(DevState.OFF)

    @command(
        dtype_in=str,
        doc_in="blissdata scan key",
        dtype_out=bool,
        doc_out="True if the scan is accepted",
    )
    @DebugIt()
    def SaveScan(self, scan_key):
        """ requests writing of the given blissdata scan,
            e.g. by a Sardana scan saver

        :param scan_key: blissdata scan key
        :type scan_key: :obj:`str`
        :returns: True if the scan is accepted
        :rtype: :obj:`bool`
        """
        return self.nxs_writer_service.save_scan(scan_key)

    def delete_device(self):
        """Destructs the attributes and properties of the NXSBlissWriter."""
        # within the client timeout, e.g. of Init: the scan writers which
        # still close their files finish in the background, also at the
        # server exit, as their threads are not daemon threads
        self.Stop()
        closing = self.nxs_writer_service.closing_writers()
        if closing:
            self.warn_stream(
                "NXSBlissWriter::delete_device() - %s scan writers still "
                "close their files in the background" % closing)
