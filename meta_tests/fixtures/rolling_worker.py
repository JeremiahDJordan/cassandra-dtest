# Copyright IBM Corp.
import os
import signal
from multiprocessing import Event, Process
from unittest.mock import Mock

import pytest

from dtest import Tester
from dtest_setup import DTestSetup
from upgrade_tests import upgrade_through_versions_test as rolling


@pytest.fixture
def fixture_dtest_setup():
    return DTestSetup()


def write_to_queue(tester, queue, verified, rewrite_probability, stop_writes, traffic):
    signal.signal(signal.SIGTERM, lambda *_: None)
    queue.put(bytes(4 * 1024 * 1024))
    queue.close()
    tester.writer_started.set()
    queue.join_thread()


def write_last_row(tester, queue, verified, rewrite_probability, stop_writes, traffic):
    queue.put(('key', 'expected', None))
    assert stop_writes.wait(10)
    queue.put(None)


class TestRollingWorker(Tester):
    _check_on_subprocs = rolling.TestUpgrade._check_on_subprocs
    _wait_until_queue_condition = rolling.TestUpgrade._wait_until_queue_condition

    def test_upgrade_fails_before_drain(self, monkeypatch):
        self.writer_started = Event()

        def fail_before_drain(*args, **kwargs):
            assert self.writer_started.wait(10)
            raise AssertionError("rolling upgrade failed before drain")

        monkeypatch.setattr(self, "_wait_until_queue_condition", fail_before_drain)
        monkeypatch.setattr(rolling, "data_writer", write_to_queue)
        rolling.TestUpgrade._start_continuous_write_and_verify(self, Event(), wait_for_rowcount=1)

    def test_last_row_mismatch(self, monkeypatch):
        stop_writes = Event()
        reading = Event()

        def read_last_row(*args, **kwargs):
            reading.set()
            assert stop_writes.wait(10)
            return [('wrong',)]

        self.node1 = None
        self.protocol_version = None
        session = Mock()
        session.execute.side_effect = read_last_row
        monkeypatch.setattr(self, "patient_cql_connection", Mock(return_value=session))
        monkeypatch.setattr(rolling, "data_writer", write_last_row)
        monkeypatch.setattr(rolling, "log_wrong_read", Mock())
        writer, checker, queue = rolling.TestUpgrade._start_continuous_write_and_verify(self, stop_writes)
        assert reading.wait(10)
        rolling.finish_rolling_writes(self, stop_writes, writer, checker, queue)

    def test_worker_fails(self):
        writer = Process(name="data_writer", target=os._exit, args=(17,))
        self.fixture_dtest_setup.subprocs.append(writer)
        writer.start()
        writer.join()
