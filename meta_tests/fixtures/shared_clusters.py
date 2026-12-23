# Copyright IBM Corp.
"""
Generated upgrade tests on nodes that only exist in this file. SCENARIO names what goes wrong.
"""
import os
import tempfile
import time

import pytest

from ccmlib.node import TimeoutError, _grep_log_for_errors

from dtest_setup import DTestSetup
from upgrade_tests import shared_cluster, upgrade_base
from upgrade_tests.upgrade_base import UpgradeTester
from upgrade_tests.upgrade_manifest import UpgradePath, indev_4_0_x, indev_5_0_x

SCENARIO = os.environ['SCENARIO']
shared_cluster.SETTLE_SECONDS = upgrade_base.SETTLE_SECONDS = 0
if SCENARIO == 'time_spent':
    shared_cluster.RECOVERY_SECONDS = 0.1


class FakeNode:
    def __init__(self, name):
        self.name, self.running, self.directory = name, True, tempfile.mkdtemp()
        self.log('INFO  started')

    def log(self, line):
        with open(self.logfilename(), 'a') as f:
            f.write(line + '\n')

    def logfilename(self):
        return os.path.join(self.directory, 'system.log')

    def log_directory(self):
        return self.directory

    def grep_log_for_errors(self):
        with open(self.logfilename()) as f:
            return _grep_log_for_errors(f.read())

    def is_running(self):
        return self.running

    def nodetool(self, command):
        return '\nUN  1\nUN  2', ''

    def get_cassandra_version(self):
        return '4.0'


class FakeCluster:
    name = 'fake'

    def __init__(self):
        self.nodes, self.keyspaces, self.upgraded = {}, [], False

    def nodelist(self):
        return list(self.nodes.values())

    def version(self):
        return '4.0'

    def stop(self, gently=False):
        pass

    def remove(self):
        self.nodes = {}


class FakeSession:
    def __init__(self):
        self.cluster = self

    def set_keyspace(self, keyspace):
        pass

    def prepare(self, query):
        pass

    def shutdown(self):
        pass


def initialize_cluster(dtest_setup, create_cluster):
    dtest_setup.cluster = FakeCluster()


DTestSetup.initialize_cluster = initialize_cluster
DTestSetup.begin_active_log_watch = lambda self: None
DTestSetup.patient_cql_connection = DTestSetup.patient_exclusive_cql_connection = lambda self, node, **kwargs: FakeSession()
upgrade_base.create_ks = lambda session, name, rf: None


def finish(clusters, request, test):
    finish_test(clusters, request, test)
    if SCENARIO == 'late_error' and request.node.name == 'test_3':
        test.dtest_setup.cluster.nodelist()[1].log('ERROR [main] 2026-12-23 00:00:00,000 Fake.java:1 - after test_3')


finish_test = shared_cluster.SharedClusters.finish
shared_cluster.SharedClusters.finish = finish


class TestFake(UpgradeTester):
    __test__ = True
    SHARES_CLUSTER = True
    UPGRADE_PATH = UpgradePath('fake', '4.0', '5.0', indev_4_0_x, indev_5_0_x)
    # what happened once in SCENARIO
    once = set()

    def _start_cluster(self, *args):
        self.cluster.nodes = {name: FakeNode(name) for name in ('node1', 'node2')}

    def upgrade_first_node(self, *args, **kwargs):
        if SCENARIO == 'refused_schema' and 'ks_bad' in self.cluster.keyspaces:
            raise RuntimeError('refused to start')
        if SCENARIO == 'upgrade_hangs' and len(self.cluster.keyspaces) > 1:
            time.sleep(60)
        if SCENARIO in ('error_at_every_upgrade', 'time_spent'):
            self.cluster.nodelist()[0].log('ERROR [main] 2026-12-23 00:00:00,000 Fake.java:1 - at every upgrade')
        if SCENARIO == 'only_together' and len(self.cluster.keyspaces) > 4:
            raise RuntimeError('too many')
        if SCENARIO in ('rerun_hides_failure', 'rerun_of_last', 'other_failure') and self.is_first('upgrade'):
            raise RuntimeError('only once')
        self.cluster.upgraded = True

    def is_first(self, event):
        first = event not in self.once
        self.once.add(event)
        return first

    def run_test(self, number):
        session = self.prepare()
        self.cluster.keyspaces.append('ks_bad' if number == 3 else self.keyspace)
        for is_upgraded, session in self.do_upgrade(session):
            assert self.cluster.upgraded
        if (SCENARIO, number) in (('rerun', 3), ('rerun_hides_failure', 1), ('rerun_of_last', 7)) and self.is_first('timeout'):
            raise TimeoutError('once')
        assert SCENARIO != 'other_failure' or number != 7, 'another failure'
        if number != 3:
            return
        if SCENARIO == 'failure':
            assert False, 'wrong result'
        if SCENARIO == 'skip':
            pytest.skip('not here')
        if SCENARIO == 'test_hangs':
            time.sleep(5)
        if SCENARIO == 'node_left_down':
            self.cluster.nodelist()[1].running = False
        if SCENARIO == 'log_error':
            self.cluster.nodelist()[1].log('ERROR [main] 2026-12-23 00:00:00,000 Fake.java:1 - of test_3')

    @pytest.mark.since('9.0')
    def test_0_excluded(self):
        raise AssertionError('runs only from 9.0')

    def test_1(self):
        self.run_test(1)

    def test_2(self):
        self.run_test(2)

    def test_3(self):
        self.run_test(3)

    def test_4(self):
        self.run_test(4)

    def test_5(self):
        self.run_test(5)

    def test_6(self):
        self.run_test(6)

    @pytest.mark.own_cluster('in the fixture')
    def test_7(self):
        self.run_test(7)
