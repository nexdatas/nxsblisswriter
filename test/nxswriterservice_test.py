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
# \file nxswriterservice_test.py
# unittests for the NXSWriterService API with a mocked blissdata datastore
#
import unittest
from unittest.mock import MagicMock
import sys
import threading
import time

from blissdata.redis_engine.scan import ScanState

import nxsblisswriter.NXSWriterService as NXSWriterServiceModule
from nxsblisswriter.NXSWriterService import NXSWriterService, ScanWriter
from nxsblisswriter.NXSFile import saving_requested
from nxsblisswriter.StreamSet import StreamSet


if sys.version_info > (3,):
    unicode = str
    long = int


# a mocked blissdata scan exposing only the attributes used by the service
class MockScan(object):

    # constructor
    # \param session scan session name
    def __init__(self, session="mock_session"):
        #: (:obj:`str`) scan session
        self.session = session


# a mocked prepared blissdata scan with scan info
class MockPreparedScan(object):

    # constructor
    # \param info scan info
    def __init__(self, info):
        #: (:obj:`dict`) scan info
        self.info = info
        #: (:obj:`int`) scan number
        self.number = 12
        #: (:class:`ScanState`) scan state
        self.state = ScanState.PREPARED
        #: (:obj:`str`) scan session
        self.session = "mock_session"

    # mocked update
    def update(self, *args, **kwargs):
        pass


# a mocked blissdata datastore replacing
# :class:`blissdata.redis_engine.store.DataStore`.
# It never connects to redis so it can be injected in tests.
class MockDataStore(object):

    # constructor
    def __init__(self):
        #: (:obj:`int`) number of get_next_scan calls
        self.get_next_scan_calls = 0
        #: (:obj:`list` <:obj:`str`>) loaded scan keys
        self.loaded_keys = []
        #: (:class:`NXSWriterService`) service to stop after the first scan
        self.service = None
        #: (:class:`MockScan`) scan returned by load_scan
        self.scan = MockScan()

    # mocked get_next_scan
    # \param since last timestamp
    # \param timeout scan timeout
    def get_next_scan(self, since=None, timeout=None):
        self.get_next_scan_calls += 1
        # stop the service loop after the first iteration
        if self.service is not None:
            self.service._NXSWriterService__running = False
        return (123, "scankey")

    # mocked load_scan
    # \param key scan key
    def load_scan(self, key):
        self.loaded_keys.append(key)
        return self.scan


# test fixture
class NXSWriterServiceTest(unittest.TestCase):

    # constructor
    # \param methodName name of the test method
    def __init__(self, methodName):
        unittest.TestCase.__init__(self, methodName)

        self.seed = long(time.time() * 256)  # use fractional seconds

        #: (:obj:`str`) dummy redis url - never used with the mock datastore
        self.__url = "redis://localhost:6380"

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

    # helper creating a service with an injected mocked datastore
    # \param session blissdata session name
    # \returns (service, mocked datastore) tuple
    def __service(self, session="__all__", requested_scans_only=False):
        ds = MockDataStore()
        svc = NXSWriterService(
            self.__url, session, 0, datastore=ds,
            requested_scans_only=requested_scans_only)
        ds.service = svc
        return svc, ds

    # helper replacing create_nexus_file by a recorder of the created scans
    # \returns list of the created scans
    def __record_created(self):
        created = []

        def create_nexus_file(scan, *args, **kwargs):
            created.append(scan)

        orig = NXSWriterServiceModule.create_nexus_file
        NXSWriterServiceModule.create_nexus_file = create_nexus_file
        self.addCleanup(
            setattr, NXSWriterServiceModule, "create_nexus_file", orig)
        return created

    # constructor test
    # \brief It tests that the mocked datastore is injected
    def test_constructor(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        # the injected datastore is used instead of a real one
        self.assertTrue(svc._NXSWriterService__datastore is ds)
        # a freshly built service is stopped and error free
        self.assertEqual(svc.get_status(), "NXSBlissWriter is STOPPED")
        self.assertEqual(svc.errors(), [])

    # get_status test
    # \brief It tests the three service status strings
    def test_get_status(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, _ = self.__service()
        self.assertEqual(svc.get_status(), "NXSBlissWriter is STOPPED")

        svc._NXSWriterService__running = True
        self.assertEqual(svc.get_status(), "NXSBlissWriter is RUNNING")

        svc._NXSWriterService__error = True
        self.assertEqual(svc.get_status(), "NXSBlissWriter is FAILED")

    # errors test
    # \brief It tests that errors() returns a copy of the error list
    def test_errors(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, _ = self.__service()
        self.assertEqual(svc.errors(), [])

        svc._NXSWriterService__errors.append("boom")
        errs = svc.errors()
        self.assertEqual(errs, ["boom"])
        # a copy is returned - mutating it does not affect the service
        self.assertTrue(errs is not svc._NXSWriterService__errors)
        errs.append("other")
        self.assertEqual(svc.errors(), ["boom"])

    # join_scans test
    # \brief It tests join_scans with no running scan writers
    def test_join_scans_empty(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, _ = self.__service()
        # with no scan writers join_scans is a no-op and does not raise
        svc.join_scans()
        svc.join_scans(stop=True)
        self.assertEqual(svc.errors(), [])

    # start test
    # \brief It tests one start() iteration with a mocked datastore
    def test_start_skips_other_session(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        # the service session differs from the scan session so no
        # ScanWriter is spawned and start() returns after one iteration
        svc, ds = self.__service(session="my_session")
        ds.scan = MockScan(session="other_session")

        svc.start()

        self.assertEqual(ds.get_next_scan_calls, 1)
        self.assertEqual(ds.loaded_keys, ["scankey"])
        self.assertEqual(svc.get_status(), "NXSBlissWriter is STOPPED")
        self.assertEqual(svc.errors(), [])

    # saving_requested test
    # \brief It tests which scans are saved
    def test_saving_requested(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        self.assertTrue(saving_requested({"filename": "/tmp/a.nxs"}))
        self.assertTrue(
            saving_requested({"save": True, "filename": "/tmp/a.nxs"}))
        self.assertFalse(
            saving_requested({"save": False, "filename": "/tmp/a.nxs"}))
        self.assertFalse(
            saving_requested({"save": None, "filename": "/tmp/a.nxs"}))
        self.assertFalse(saving_requested({"save": True, "filename": None}))
        self.assertFalse(saving_requested({"save": True}))
        self.assertFalse(saving_requested({}))

    # ScanWriter test
    # \brief It tests that scans without requested saving are skipped
    def test_scan_writer_skips_unsaved_scans(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = []

        def create_nexus_file(scan, *args, **kwargs):
            created.append(scan)

        orig = NXSWriterServiceModule.create_nexus_file
        NXSWriterServiceModule.create_nexus_file = create_nexus_file
        try:
            for info in [
                    {"save": False, "filename": "/tmp/nxsbw_skip.nxs"},
                    {"save": True, "filename": None},
                    {"save": True}]:
                sw = ScanWriter(
                    MockPreparedScan(info), StreamSet(None), 0)
                sw.run()
                self.assertEqual(created, [])
                self.assertFalse(sw.running)
                self.assertFalse(sw.error)
                self.assertEqual(sw.errors, [])

            # a scan to save reaches the file creation
            scan = MockPreparedScan(
                {"save": True, "filename": "/tmp/nxsbw_skip.nxs"})
            sw = ScanWriter(scan, StreamSet(None), 0)
            sw.run()
            self.assertEqual(created, [scan])
            self.assertFalse(sw.running)
            self.assertEqual(sw.errors, [])
        finally:
            NXSWriterServiceModule.create_nexus_file = orig

    # SaveScan test
    # \brief It tests that requested scans are written once
    def test_save_scan(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = self.__record_created()
        svc, ds = self.__service(session="other_session")
        scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/nxsbw_save.nxs"})
        ds.scan = scan

        # the service is not running
        self.assertFalse(svc.save_scan("scankey"))
        self.assertEqual(ds.loaded_keys, [])

        svc._NXSWriterService__running = True
        # scans of other sessions are written when requested
        self.assertTrue(svc.save_scan("scankey"))
        # a scan requested again is accepted but not written twice
        self.assertTrue(svc.save_scan("scankey"))
        svc.join_scans(stop=True)
        self.assertEqual(created, [scan])
        self.assertEqual(ds.loaded_keys, ["scankey", "scankey"])
        self.assertEqual(svc.errors(), [])

    # SaveScan test
    # \brief It tests that scans with saving switched off are refused
    def test_save_scan_refused(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = self.__record_created()
        svc, ds = self.__service()
        svc._NXSWriterService__running = True
        ds.scan = MockPreparedScan(
            {"save": False, "filename": "/tmp/nxsbw_save.nxs"})

        self.assertFalse(svc.save_scan("scankey"))

        # the scan info is complete only when the scan is prepared, i.e.
        # scans without save are accepted and skipped by the scan writer
        ds.scan = MockPreparedScan({})
        self.assertTrue(svc.save_scan("scankey2"))
        svc.join_scans(stop=True)
        self.assertEqual(created, [])
        self.assertEqual(svc.errors(), [])

    # SaveScan test
    # \brief It tests that unknown scans are refused
    def test_save_scan_unknown(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        svc._NXSWriterService__running = True

        def load_scan(key):
            raise KeyError(key)

        ds.load_scan = load_scan

        self.assertFalse(svc.save_scan("unknown"))
        self.assertEqual(len(svc.errors()), 1)

    # start test
    # \brief It tests that requested scans are not written again
    def test_start_skips_requested_scan(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = self.__record_created()
        svc, ds = self.__service()
        scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/nxsbw_save.nxs"})
        ds.scan = scan
        svc._NXSWriterService__running = True
        self.assertTrue(svc.save_scan("scankey"))

        # the session listener gets the same scan
        svc.start()
        svc.join_scans(stop=True)

        self.assertEqual(created, [scan])
        self.assertEqual(svc.errors(), [])

    # start test
    # \brief It tests that session scans are not written in the
    #  requested scans only mode
    def test_start_requested_scans_only(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = self.__record_created()
        svc, ds = self.__service(requested_scans_only=True)
        ds.scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/nxsbw_save.nxs"})

        svc.start()
        svc.join_scans(stop=True)

        self.assertEqual(ds.get_next_scan_calls, 1)
        self.assertEqual(ds.loaded_keys, [])
        self.assertEqual(created, [])

    # join_scans test
    # \brief It tests that running scan writers are kept
    def test_join_scans_keeps_running_writers(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        sws = svc._NXSWriterService__sws

        class Writer(object):

            def __init__(self, running):
                self.running = running
                self.error = False
                self.joined = False

            def is_alive(self):
                return self.running

            def join(self, timeout=None):
                self.joined = True

        running, stopped = Writer(True), Writer(False)
        sws.update({"running": running, "stopped": stopped})

        svc.join_scans()
        self.assertEqual(list(sws.keys()), ["running"])
        self.assertTrue(stopped.joined)
        self.assertFalse(running.joined)

        svc.join_scans(stop=True)
        self.assertEqual(sws, {})
        self.assertTrue(running.joined)
        self.assertFalse(running.running)

    # join_scans test
    # \brief It tests that stop waits for the writers at most the timeout
    def test_stop_with_timeout(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        sws = svc._NXSWriterService__sws
        done = threading.Event()

        class Writer(threading.Thread):

            def __init__(self):
                threading.Thread.__init__(self, daemon=True)
                self.running = True
                self.stopping = False
                self.error = True
                self.errors = ["plugin streams not written"]

            def run(self):
                # e.g. the plugin writers still write
                done.wait(10)

        writer = Writer()
        writer.start()
        sws["slow"] = writer
        start = time.monotonic()
        svc.stop(0.2)
        self.assertLess(time.monotonic() - start, 5)
        self.assertTrue(writer.stopping)
        self.assertEqual(sws, {})
        self.assertEqual(svc.errors(), [])
        done.set()
        writer.join(10)
        # the errors of the writer when it has finished
        self.assertEqual(svc.errors(), ["plugin streams not written"])
        self.assertEqual(svc.errors(), ["plugin streams not written"])

    # write_scan test
    # \brief It tests that no writer is started after stop
    def test_no_writer_after_stop(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        svc._NXSWriterService__running = False
        scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/nxsbw_after_stop.nxs"})
        self.assertFalse(svc._NXSWriterService__write_scan("key", scan))
        self.assertEqual(svc._NXSWriterService__sws, {})

    # save_scan test
    # \brief It tests that a scan refused by a stop is not accepted
    def test_save_scan_refused_by_stop(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        ds.scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/nxsbw_refused.nxs"})
        load = ds.load_scan

        def stopped(key):
            # the service is stopped while the scan is loaded
            svc._NXSWriterService__running = False
            return load(key)
        ds.load_scan = stopped
        svc._NXSWriterService__running = True
        self.assertFalse(svc.save_scan("scankey"))
        self.assertEqual(svc._NXSWriterService__sws, {})
        # an already written scan is accepted
        ds.load_scan = load
        svc._NXSWriterService__running = True
        svc._NXSWriterService__written_keys.append("written")
        self.assertTrue(svc.save_scan("written"))

    # start test
    # \brief It tests that a loop of a previous start ends
    def test_loop_of_previous_start(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        calls = []

        def next_scan(since=None, timeout=None):
            calls.append(threading.current_thread())
            time.sleep(0.05)
            raise NXSWriterServiceModule.NoScanAvailable()
        ds.get_next_scan = next_scan
        first = threading.Thread(target=svc.start, args=(svc.begin(),))
        first.start()
        time.sleep(0.2)
        svc.stop()
        # started again before the first loop has ended
        second = threading.Thread(target=svc.start, args=(svc.begin(),))
        second.start()
        first.join(5)
        self.assertFalse(first.is_alive())
        self.assertTrue(second.is_alive())
        svc.stop()
        second.join(5)
        self.assertFalse(second.is_alive())

    # start test
    # \brief It tests that a failing datastore of an old loop does not stop
    #         the service
    def test_datastore_failure_of_old_loop(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        old = svc.begin()
        svc.begin()

        def failing():
            raise RuntimeError("redis")
        svc._NXSWriterService__get_datastore = failing
        svc.start(old)
        self.assertTrue(svc.is_running())
        self.assertIn("redis", svc.errors())

    # start test
    # \brief It tests that a stop before the loop thread runs is kept
    def test_stop_before_loop(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        ds.service = None
        loop = svc.begin()
        svc.stop()
        svc.start(loop)
        self.assertEqual(ds.get_next_scan_calls, 0)
        self.assertFalse(svc.is_running())

    # Start test
    # \brief It tests that Start of a running device does not wait
    def test_start_of_running_device(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        import nxsblisswriter.NXSBlissWriter as NXSBlissWriterModule
        device = MagicMock()
        done = threading.Event()
        device.thread = threading.Thread(target=done.wait, args=(10,))
        device.thread.start()
        device.nxs_writer_service.is_running.return_value = True
        start = time.monotonic()
        NXSBlissWriterModule.NXSBlissWriter.Start(device)
        self.assertLess(time.monotonic() - start, 1)
        device.nxs_writer_service.begin.assert_not_called()
        device.set_state.assert_called_once()
        done.set()
        device.thread.join(10)

    # delete_device test
    # \brief It tests that delete_device does not wait for the writers
    def test_delete_device_time(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        import nxsblisswriter.NXSBlissWriter as NXSBlissWriterModule
        device = MagicMock()
        device.nxs_writer_service.closing_writers.return_value = 1
        start = time.monotonic()
        NXSBlissWriterModule.NXSBlissWriter.delete_device(device)
        self.assertLess(time.monotonic() - start, 1)
        device.Stop.assert_called_once_with()
        self.assertIn("in the background",
                      device.warn_stream.call_args[0][0])

    # Stop test
    # \brief It tests that Stop joins the loops of all Starts
    def test_stop_joins_all_loops(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        import nxsblisswriter.NXSBlissWriter as NXSBlissWriterModule
        device = MagicMock()
        device.threads = [threading.Thread(target=time.sleep, args=(0.3,))
                          for _ in range(2)]
        device.thread = device.threads[-1]
        for thread in device.threads:
            thread.start()
        NXSBlissWriterModule.NXSBlissWriter.Stop(device)
        self.assertFalse(any(th.is_alive() for th in device.threads))

    # start test
    # \brief It tests that a loop of a previous start writes no scan
    def test_previous_loop_writes_no_scan(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        ds.service = None
        ds.scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/nxsbw_previous.nxs"})
        calls = []

        def next_scan(since=None, timeout=None):
            calls.append(1)
            if len(calls) == 1:
                # a new Start while the loop waits for the next scan
                svc.begin()
                return 1, "scankey"
            raise NXSWriterServiceModule.NoScanAvailable()
        ds.get_next_scan = next_scan
        svc.start(svc.begin())
        self.assertEqual(ds.loaded_keys, [])
        self.assertEqual(svc._NXSWriterService__sws, {})

    # save_scan test
    # \brief It tests that a scan stopped before it is prepared can be
    #         written again
    def test_scan_stopped_before_prepared(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        svc, ds = self.__service()
        scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/nxsbw_unprepared.nxs"})
        scan.state = ScanState.CREATED
        ds.scan = scan
        svc._NXSWriterService__running = True
        self.assertTrue(svc.save_scan("scankey"))
        self.assertIn("scankey", svc._NXSWriterService__written_keys)
        svc.stop(5)
        self.assertNotIn("scankey", svc._NXSWriterService__written_keys)
        # written after a new start
        created = []
        orig = NXSWriterServiceModule.create_nexus_file
        NXSWriterServiceModule.create_nexus_file = \
            lambda *args, **kwargs: created.append(args)
        self.addCleanup(
            setattr, NXSWriterServiceModule, "create_nexus_file", orig)
        scan.state = ScanState.PREPARED
        svc._NXSWriterService__running = True
        self.assertTrue(svc.save_scan("scankey"))
        svc.join_scans(stop=True)
        self.assertEqual(len(created), 1)

    # Stop test
    # \brief It tests that Stop waits at most STOP_TIMEOUT
    def test_stop_command_time(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        import nxsblisswriter.NXSBlissWriter as NXSBlissWriterModule
        device = MagicMock()
        # the loop waiting for the next scan and a writer closing its file
        device.thread = threading.Thread(target=time.sleep, args=(3,))
        device.thread.start()
        device.nxs_writer_service.stop.side_effect = \
            lambda timeout: time.sleep(timeout * 0.75)
        start = time.monotonic()
        NXSBlissWriterModule.NXSBlissWriter.Stop(device)
        self.assertLess(time.monotonic() - start,
                        NXSBlissWriterModule.STOP_TIMEOUT + 0.5)
        device.set_state.assert_called_once()
        # a new Start waits for the previous loop
        NXSBlissWriterModule.NXSBlissWriter.Start(device)
        self.assertFalse(device.thread is None)
        device.thread.join(10)

    # ScanWriter test
    # \brief It tests that a writer stopped before it runs does not write
    def test_writer_stopped_before_run(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        created = []
        orig = NXSWriterServiceModule.create_nexus_file
        NXSWriterServiceModule.create_nexus_file = \
            lambda *args, **kwargs: created.append(args)
        self.addCleanup(
            setattr, NXSWriterServiceModule, "create_nexus_file", orig)
        scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/nxsbw_stopped.nxs"})
        sw = NXSWriterServiceModule.ScanWriter(scan, MagicMock(), 0, "/x")
        sw.running = False
        sw.run()
        self.assertEqual(created, [])
        self.assertFalse(sw.running)

    # SaveScan test
    # \brief It tests that serialno_from_scan_number reaches the file
    def test_save_scan_serialno_from_scan_number(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        calls = []

        def create_nexus_file(scan, *args, **kwargs):
            calls.append(args)

        orig = NXSWriterServiceModule.create_nexus_file
        NXSWriterServiceModule.create_nexus_file = create_nexus_file
        self.addCleanup(
            setattr, NXSWriterServiceModule, "create_nexus_file", orig)
        for flag in [True, False]:
            ds = MockDataStore()
            svc = NXSWriterService(
                self._NXSWriterServiceTest__url, "__all__", 0, datastore=ds,
                serialno_from_scan_number=flag)
            ds.scan = MockPreparedScan(
                {"save": True, "filename": "/tmp/nxsbw_save.nxs"})
            svc._NXSWriterService__running = True
            self.assertTrue(svc.save_scan("scankey"))
            svc.join_scans(stop=True)
            self.assertEqual(calls[-1][-1], flag)

    def test_save_scan_plugin_writers(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        calls = []

        def create_nexus_file(scan, *args, **kwargs):
            calls.append(kwargs)

        orig = NXSWriterServiceModule.create_nexus_file
        NXSWriterServiceModule.create_nexus_file = create_nexus_file
        self.addCleanup(
            setattr, NXSWriterServiceModule, "create_nexus_file", orig)
        for kwargs, expected in [({}, True),
                                 ({"plugin_writers": True}, True),
                                 ({"plugin_writers": False}, False)]:
            ds = MockDataStore()
            svc = NXSWriterService(
                self._NXSWriterServiceTest__url, "__all__", 0, datastore=ds,
                **kwargs)
            ds.scan = MockPreparedScan(
                {"save": True, "filename": "/tmp/nxsbw_save.nxs"})
            svc._NXSWriterService__running = True
            self.assertTrue(svc.save_scan("scankey"))
            svc.join_scans(stop=True)
            self.assertEqual(calls[-1].get("plugin_writers"), expected)

    def test_save_scan_plugin_file(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        calls = []

        def create_nexus_file(scan, *args, **kwargs):
            calls.append(kwargs)

        orig = NXSWriterServiceModule.create_nexus_file
        NXSWriterServiceModule.create_nexus_file = create_nexus_file
        self.addCleanup(
            setattr, NXSWriterServiceModule, "create_nexus_file", orig)
        for kwargs, expected in [({}, "auto"),
                                 ({"plugin_file": "separate"},
                                  "separate")]:
            ds = MockDataStore()
            svc = NXSWriterService(
                self._NXSWriterServiceTest__url, "__all__", 0, datastore=ds,
                **kwargs)
            ds.scan = MockPreparedScan(
                {"save": True, "filename": "/tmp/nxsbw_save.nxs"})
            svc._NXSWriterService__running = True
            self.assertTrue(svc.save_scan("scankey"))
            svc.join_scans(stop=True)
            self.assertEqual(calls[-1].get("plugin_file"), expected)

    def test_save_scan_close_and_plugin_errors(self):
        fun = sys._getframe().f_code.co_name
        print("Run: %s.%s() " % (self.__class__.__name__, fun))

        stopping = []

        class FakeFile(object):
            plugin_errors = ["the plugin streams lima2 are not written"]
            # also of the last references
            read_errors = ["ref cannot be read"]

            def write_init_snapshot(self):
                pass

            def prepareChannels(self):
                pass

            def write_scan_points(self):
                raise KeyError("points")

            def updateVDS(self):
                pass

            def write_final_snapshot(self):
                pass

            def close(self):
                # the service is stopped while the file is closed
                time.sleep(0.3)
                stopping.append(self.stopping())
                raise RuntimeError("root close failed")

        orig = NXSWriterServiceModule.create_nexus_file

        def create(*args, **kwargs):
            # as create_nexus_file, with the stopping flag of the writer
            fl = FakeFile()
            fl.stopping = kwargs.get("stopping")
            return fl
        NXSWriterServiceModule.create_nexus_file = create
        self.addCleanup(
            setattr, NXSWriterServiceModule, "create_nexus_file", orig)
        ds = MockDataStore()
        svc = NXSWriterService(
            self._NXSWriterServiceTest__url, "__all__", 0, datastore=ds)
        ds.scan = MockPreparedScan(
            {"save": True, "filename": "/tmp/nxsbw_save.nxs"})
        svc._NXSWriterService__running = True
        self.assertTrue(svc.save_scan("scankey"))
        # the errors of closing are collected as well
        time.sleep(0.1)
        svc.join_scans(stop=True)
        errors = svc.errors()
        self.assertEqual(stopping, [True])
        self.assertIn("ref cannot be read", errors)
        self.assertIn("root close failed", errors)
        self.assertIn("the plugin streams lima2 are not written", errors)
        self.assertIn("the scan points are not written: 'points'", errors)


if __name__ == '__main__':
    unittest.main()
