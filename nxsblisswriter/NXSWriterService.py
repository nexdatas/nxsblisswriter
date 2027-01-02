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

import collections
import weakref
import time
import threading

from blissdata.redis_engine.store import DataStore
from blissdata.redis_engine.scan import ScanState
try:
    # blissdata >= 2 (blissdata.redis_engine.exceptions is removed in 3)
    from blissdata.exceptions import EndOfStream
    from blissdata.exceptions import NoScanAvailable
except ImportError:
    from blissdata.redis_engine.exceptions import EndOfStream
    from blissdata.redis_engine.exceptions import NoScanAvailable

from .NXSFile import create_nexus_file, saving_requested, VDS_PLUGINS
from .StreamSet import StreamSet


class NXSWriterService:

    #: (:obj:`int`) number of the last scan keys kept to avoid writing
    #  scans twice
    MAX_WRITTEN_KEYS = 1000

    def __init__(self, redis_url, session, next_scan_timeout,
                 default_nexus_path="/scan{serialno}:NXentry/"
                 "instrument:NXinstrument/collection",
                 point_sleep_time=0.01,
                 vmaps_shape_plugins=None, vds_plugins=None,
                 server=None, datastore=None, requested_scans_only=False,
                 serialno_from_scan_number=False, plugin_writers=True,
                 plugin_file="auto"):
        """ constructor

        :param redis_url: blissdata redis url
        :type redis_url: :obj:`str`
        :param session: blissdata session name
        :type session: :obj:`str`
        :param next_scan_timeout: timeout  between the scans in seconds
        :type next_scan_timeout: :obj:`int`
        :param default_nexus_path: default nexus path
        :type default_nexus_path: :obj:`str`
        :param point_sleep_time: sleep time between write point calls
        :type point_sleep_time: :obj:`float`
        :param vmaps_shape_plugins: vmaps_shape plugins
        :type vmaps_shape_plugins: :obj:`list` <:obj:`str`>
        :param vds_plugins: vds plugins
        :type vds_plugins: :obj:`list` <:obj:`str`>
        :param server: NXSConfigServer instance
        :type server: :class:`tango.LatestDeviceImpl`
        :param datastore: blissdata datastore instance. When provided it is
                          used instead of creating one from ``redis_url``.
                          It allows injecting a mocked blissdata datastore
                          in tests.
        :type datastore: :class:`blissdata.redis_engine.store.DataStore`
        :param requested_scans_only: write only scans requested with
                                     :meth:`save_scan`, i.e. do not write
                                     the scans of the session
        :type requested_scans_only: :obj:`bool`
        :param serialno_from_scan_number: use the scan number as serialno
                                          when the snapshot has no serialno
        :type serialno_from_scan_number: :obj:`bool`
        :param plugin_writers: plugins of streams without the native
                               writing, e.g. lima2, written by the
                               writers of their blissdata plugins
                               (blissdata >= 2.5), True for the default
                               plugins, ``*`` for all plugins
        :type plugin_writers: :obj:`bool` or :obj:`list` <:obj:`str`>
        :param plugin_file: mode of the file of the plugin writers:
                            ``auto`` or ``separate``
        :type plugin_file: :obj:`str`
        """
        #: (:class:`StreamSet` or :class:`tango.LatestDeviceImpl`) stream set
        self._streams = StreamSet(weakref.ref(server) if server else None)
        #: (:obj:`bool`) service running flag
        self.__running = False
        #: (:obj:`bool`) service error flag
        self.__error = False
        #: (:obj:`int`) scan timeout in seconds
        self.__next_scan_timeout = next_scan_timeout
        #: (:obj:`str`) default nexus path
        self.__default_nexus_path = default_nexus_path
        #: (:obj:`str`) session name
        self.__session = session
        #: (:obj:`float`) sleep time between write point calls
        self.__point_sleep_time = point_sleep_time
        #: (:obj:`list` <:obj:`str`>) vmaps shape plugins
        self.__vmaps_shape_plugins = vmaps_shape_plugins or []
        #: (:obj:`list` <:obj:`str`>) vds plugins
        self.__vds_plugins = vds_plugins or list(VDS_PLUGINS)
        #: (:obj:`str`) blissdata redis url
        self.__redis_url = redis_url
        #: (:class:`blissdata.redis_engine.store.DataStore`) datastore.
        #  When not injected it is created lazily on start() so that the
        #  service (and the Tango device embedding it) can be built without
        #  a live redis connection.
        self.__datastore = datastore
        #: (:obj:`list`<:obj:`str`>) error list
        self.__errors = []
        #: (:class:`threading.Lock`) threading lock
        self.__error_lock = threading.Lock()
        #: (:obj:`dict`<:obj:`str`, :class:`ScanWriter`>) scan writers
        self.__sws = {}
        #: (:obj:`object`) token of the running loop
        self.__loop = None
        #: (:obj:`list`<:class:`ScanWriter`>) stopped scan writers which
        #:    still close their files
        self.__closing = []
        #: (:obj:`bool`) use the scan number as serialno by default
        self.__serialno_from_scan_number = serialno_from_scan_number
        #: (:obj:`bool`) streams of other plugins written by their writers
        self.__plugin_writers = plugin_writers
        #: (:obj:`str`) mode of the file of the plugin writers
        self.__plugin_file = plugin_file
        #: (:obj:`bool`) write only scans requested with save_scan
        self.__requested_scans_only = requested_scans_only
        #: (:class:`collections.deque` <:obj:`str`>) keys of the last
        #  scans which are written, i.e. which are not written again
        self.__written_keys = collections.deque(maxlen=self.MAX_WRITTEN_KEYS)
        #: (:class:`threading.Lock`) lock of the scan writers
        self.__sws_lock = threading.Lock()
        #: (:class:`threading.Lock`) lock of the datastore creation
        self.__datastore_lock = threading.Lock()

    def begin(self):
        """ marks the service as running before its loop is started, e.g. in
        another thread, i.e. a stop which follows is not undone by the loop

        :returns: token of the loop, an older loop ends
        :rtype: :obj:`object`
        """
        self.__running = True
        with self.__error_lock:
            self.__error = False
            self.__errors = []
        self.__loop = object()
        return self.__loop

    def is_running(self):
        """ provides if the service is running

        :returns: if the service is running
        :rtype: :obj:`bool`
        """
        return self.__running

    def start(self, loop=None):
        """ start writer service

        :param loop: token of :meth:`begin`, a new one for None
        :type loop: :obj:`object`
        """
        if loop is None:
            loop = self.begin()
        timestamp = None

        try:
            self.__get_datastore()
        except Exception as e:
            self.__error = True
            with self.__error_lock:
                self.__errors.append(str(e))
            if self.__loop is loop:
                # not a loop of a later start
                self.__running = False
            return

        # a loop of a previous start ends, e.g. after a stop
        while self.__running and self.__loop is loop:
            try:
                try:
                    timestamp, key = self.__datastore.get_next_scan(
                        since=timestamp, timeout=self.__next_scan_timeout
                    )
                except NoScanAvailable:
                    continue
                if self.__requested_scans_only or self.__loop is not loop:
                    # e.g. a loop of a previous start
                    continue
                scan = self.__datastore.load_scan(key)
                if self.__session in ["__all__", scan.session]:
                    self.__write_scan(key, scan)
            except Exception as e:
                self.__error = True
                with self.__error_lock:
                    self.__errors.append(str(e))

    def __get_datastore(self):
        """ provides the blissdata datastore, created on the first call

        :returns: blissdata datastore
        :rtype: :class:`blissdata.redis_engine.store.DataStore`
        """
        with self.__datastore_lock:
            if self.__datastore is None:
                self.__datastore = DataStore(self.__redis_url)
            return self.__datastore

    def __write_scan(self, key, scan):
        """ starts a scan writer unless the scan is already written

        :param key: blissdata scan key
        :type key: :obj:`str`
        :param scan: blissdata scan
        :type scan: :class:`Scan`
        :returns: True if a new scan writer is started or the scan is already
                  written, False if the service is stopped
        :rtype: :obj:`bool`
        """
        self.join_scans()
        with self.__sws_lock:
            if not self.__running:
                # e.g. stopped after the scan has arrived: join_scans of
                # stop has taken the writers in this lock
                self._streams.warn(
                    "NXSWriterService::write_scan %s refused: the service "
                    "is stopped" % key)
                return False
            if key in self.__written_keys:
                return True
            self.__written_keys.append(key)
            sw = ScanWriter(
                scan, self._streams,
                self.__next_scan_timeout,
                self.__default_nexus_path,
                self.__point_sleep_time,
                self.__vmaps_shape_plugins,
                self.__vds_plugins,
                self.__serialno_from_scan_number,
                plugin_writers=self.__plugin_writers,
                plugin_file=self.__plugin_file,
            )
            sw.key = key
            self.__sws[key] = sw
            sw.start()
        return True

    def save_scan(self, key):
        """ requests writing of the given scan, e.g. by a Sardana scan saver

        The scan is accepted when it is or will be written. The scan info
        may be complete only when the scan is prepared, so a scan is refused
        only if its current info sets ``save`` to false. The scan writer
        skips the scan when saving is not requested by the prepared scan.

        :param key: blissdata scan key
        :type key: :obj:`str`
        :returns: True if the scan is accepted
        :rtype: :obj:`bool`
        """
        if not self.__running:
            self._streams.warn(
                "NXSWriterService::save_scan %s refused: "
                "the service is not running" % key)
            return False
        try:
            scan = self.__get_datastore().load_scan(key)
        except Exception as e:
            with self.__error_lock:
                self.__errors.append(str(e))
            self._streams.error(
                "NXSWriterService::save_scan cannot load %s: %s" % (key, e))
            return False
        info = scan.info or {}
        if "save" in info and not info["save"]:
            self._streams.info(
                "NXSWriterService::save_scan %s refused: "
                "saving not requested" % key)
            return False
        # e.g. refused if the service is stopped meanwhile
        return self.__write_scan(key, scan)

    def join_scans(self, stop=False, timeout=None):
        """ join scans  which are stopped

        Writers which still close their files, e.g. wait for another scan
        of the file, are joined later, or with the stop flag waited for,
        at most the timeout, then they are joined later.

        :param stop: stop all scans flag
        :type stop: :obj:`bool`
        :param timeout: time in seconds to wait for the stopped writers,
                        None for no limit
        :type timeout: :obj:`float`
        """
        stopped = []
        with self.__sws_lock:
            for key in list(self.__sws.keys()):
                sw = self.__sws[key]
                if stop:
                    sw.stopping = True
                    sw.running = False
                if not sw.running and (stop or not sw.is_alive()):
                    stopped.append(self.__sws.pop(key))
            stopped.extend(self.__closing)
            self.__closing = []
        end = None if timeout is None else time.monotonic() + timeout
        for sw in stopped:
            # its last errors are added when the file is closed
            if end is not None:
                sw.join(max(0, end - time.monotonic()))
            else:
                # the writers which still close their files not waited for
                # without the stop flag
                sw.join(None if stop else 0)
            if sw.is_alive():
                # e.g. its plugin writers still write
                with self.__sws_lock:
                    self.__closing.append(sw)
                continue
            if getattr(sw, "skipped", False):
                # no file: the scan is not written yet
                with self.__sws_lock:
                    if sw.key in self.__written_keys:
                        self.__written_keys.remove(sw.key)
                self._streams.info(
                    "NXSWriterService::join_scans %s not written: stopped "
                    "before the scan was prepared" % sw.key)
            if sw.error:
                with self.__error_lock:
                    self.__errors.extend(sw.errors[:])

    def get_status(self):
        """ get writer service status
        """
        if self.__error:
            status = "is FAILED"
        else:
            status = "is RUNNING" if self.__running else "is STOPPED"
        return "NXSBlissWriter %s" % status

    def stop(self, timeout=None):
        """ stop writer service

        :param timeout: time in seconds to wait for the scan writers, which
            are joined later, e.g. by :meth:`errors`, None for no limit
        :type timeout: :obj:`float`
        """
        self.__running = False
        self.join_scans(stop=True, timeout=timeout)

    def closing_writers(self):
        """ provides the number of stopped scan writers which still close
        their files

        :returns: number of scan writers
        :rtype: :obj:`int`
        """
        with self.__sws_lock:
            return sum(1 for sw in self.__closing if sw.is_alive())

    def errors(self):
        """ list of errors
        """
        errors = []
        if self.__closing:
            # the errors of the stopped writers which have finished
            self.join_scans()
        with self.__error_lock:
            errors = self.__errors[:]
        return errors


class ScanWriter(threading.Thread):

    def __init__(self, scan, streams, next_scan_timeout,
                 default_nexus_path="/scan{serialno}:NXentry/"
                 "instrument:NXinstrument/collection",
                 point_sleep_time=0.01,
                 vmaps_shape_plugins=None, vds_plugins=None,
                 serialno_from_scan_number=False, plugin_writers=True,
                 plugin_file="auto"):
        """ constructor

        :param scan: blissdata redis url
        :type scan: :class:`Scan`
        :param streams: tango streams
        :type streams: :class:`StreamSet` or :class:`tango.LatestDeviceImpl`
        :param next_scan_timeout: timeout  between the scans in seconds
        :type next_scan_timeout: :obj:`int`
        :param default_nexus_path: default nexus path
        :type default_nexus_path: :obj:`str`
        :param point_sleep_time: sleep time between write point calls
        :type point_sleep_time: :obj:`float`
        :param vmaps_shape_plugins: vmaps_shape plugins
        :type vmaps_shape_plugins: :obj:`list` <:obj:`str`>
        :param vds_plugins: vds plugins
        :type vds_plugins: :obj:`list` <:obj:`str`>
        :param serialno_from_scan_number: use the scan number as serialno
                                          when the snapshot has no serialno
        :type serialno_from_scan_number: :obj:`bool`
        :param plugin_writers: plugins of streams without the native
                               writing, e.g. lima2, written by the
                               writers of their blissdata plugins
                               (blissdata >= 2.5), True for the default
                               plugins, ``*`` for all plugins
        :type plugin_writers: :obj:`bool` or :obj:`list` <:obj:`str`>
        :param plugin_file: mode of the file of the plugin writers
        :type plugin_file: :obj:`str`
        """
        threading.Thread.__init__(self)
        #: (:class:`Scan`) blissdata scan
        self._scan = scan
        #: (:class:`StreamSet` or :class:`tango.LatestDeviceImpl`) stream set
        self._streams = streams
        #: (:obj:`bool`) service running flag
        self.running = True
        #: (:obj:`bool`) the service is stopped
        self.stopping = False
        #: (:obj:`bool`) service error flag
        self.error = False
        #: (:obj:`int`) scan timeout in seconds
        self.__next_scan_timeout = next_scan_timeout
        #: (:obj:`str`) default nexus path
        self.__default_nexus_path = default_nexus_path
        #: (:obj:`float`) sleep time between write point calls
        self.__point_sleep_time = point_sleep_time
        #: (:obj:`list` <:obj:`str`>) vmaps shape plugins
        self.__vmaps_shape_plugins = vmaps_shape_plugins or []
        #: (:obj:`list` <:obj:`str`>) vds plugins
        self.__vds_plugins = vds_plugins or list(VDS_PLUGINS)
        #: (:obj:`bool`) use the scan number as serialno by default
        self.__serialno_from_scan_number = serialno_from_scan_number
        #: (:obj:`bool`) streams of other plugins written by their writers
        self.__plugin_writers = plugin_writers
        #: (:obj:`str`) mode of the file of the plugin writers
        self.__plugin_file = plugin_file
        #: (:obj:`list`<:obj:`str`>) error list
        self.errors = []
        #: (:class:`threading.Lock`) threading lock
        self.error_lock = threading.Lock()
        #: (:obj:`str`) blissdata scan key
        self.key = None
        #: (:obj:`bool`) stopped before the file is created
        self.skipped = False

    def run(self):
        """ write scan data

        """
        # running is set in the constructor, i.e. not after a stop
        nxsfl = None
        try:
            while self._scan.state < ScanState.PREPARED and self.running:
                time.sleep(self.__point_sleep_time)
                self._scan.update()
            if not self.running:
                # stopped before the file is created: can be written again
                self.skipped = True
                return
            if not saving_requested(self._scan.info):
                self._streams.info(
                    "NXSWriterService::write_scan SKIP: %s "
                    "(saving not requested)" % self._scan.number)
                return
            self._streams.info(
                "NXSWriterService::write_scan CREATE FILE: %s"
                % self._scan.number)

            nxsfl = create_nexus_file(
                self._scan,
                self._streams,
                self.__default_nexus_path,
                self.__vmaps_shape_plugins,
                self.__vds_plugins,
                self.__serialno_from_scan_number,
                plugin_writers=self.__plugin_writers,
                stopping=lambda: self.stopping,
                plugin_file=self.__plugin_file
            )

            if nxsfl is None:
                return

            self._streams.info(
                "NXSWriterService::write_scan INIT: %s" % self._scan.number)
            nxsfl.write_init_snapshot()

            nxsfl.prepareChannels()

            # while scan.state < ScanState.STOPPED:
            while self.running:
                try:
                    self._scan.update(block=False)
                    self._streams.debug(
                        "NXSWriterService::write_scan SCAN POINT: %s"
                        % self._scan.number)
                    nxsfl.write_scan_points()
                    time.sleep(self.__point_sleep_time)
                except EndOfStream:
                    break
                except Exception as e:
                    self.error = True
                    with self.error_lock:
                        self.errors.append(
                            "the scan points are not written: %s" % str(e))
                    self._streams.error(
                        "NXSWriterService::write_scan SCAN POINT: %s %s"
                        % (self._scan.number, str(e)))
                    break
            counter = 0
            while self._scan.state < ScanState.CLOSED and self.running:
                counter += 1
                time.sleep(self.__point_sleep_time)
                self._scan.update(timeout=self.__next_scan_timeout)
                if counter > 30:
                    self._streams.error(
                        "NXSWriterService::write_scan scan.info not CLOSED: %s"
                        % self._scan.number)
                    self.running = False

            self._streams.debug(
                "NXSWriterService::update VDS: %s" % self._scan.number)
            nxsfl.updateVDS()
            self._streams.info(
                "NXSWriterService::write_scan FINAL: %s" % self._scan.number)
            nxsfl.write_final_snapshot()
        except Exception as e:
            self.error = True
            with self.error_lock:
                self.errors.append(str(e))
            self._streams.error("NXSWriterService::error %s" % str(e))
        finally:
            try:
                if nxsfl is not None:
                    nxsfl.close()
            except Exception as e:
                self.error = True
                with self.error_lock:
                    self.errors.append(str(e))
                self._streams.error("NXSWriterService::error %s" % str(e))
            # channels and plugin streams which are not written or incomplete
            for name in ("read_errors", "plugin_errors"):
                errors = getattr(nxsfl, name, None)
                if isinstance(errors, list) and errors:
                    self.error = True
                    with self.error_lock:
                        self.errors.extend(errors)
            self.running = False


def main():
    """ main function
    """

    import argparse

    parser = argparse.ArgumentParser(
        description="Start a Tango server for saving data from blisdata"
        "in NeXus file"
    )
    parser.add_argument(
        "--redis-url", "-u",
        type=str,
        dest="redis_url",
        default="redis://localhost:6380",
        help="Blissdata redis url ('redis://localhost:6380' by default)",
    )
    parser.add_argument(
        "--session", "-s",
        type=str,
        dest="session",
        default="",
        help="Blissdata session name ('' by default)",
    )
    parser.add_argument(
        "--scan-timeout", "-t",
        type=int,
        dest="scan_timeout",
        default=0,
        help="Scan timeout (0 by default)",
    )

    args = parser.parse_args()
    NXSWriterService(args.redis_url, args.session, args.scan_timeout).start()


if __name__ == "__main__":
    main()
