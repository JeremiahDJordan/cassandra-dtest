# Copyright IBM Corp.
import glob
import logging
import os
import re
import time

import pytest

from cassandra import ConsistencyLevel, Unavailable
from cassandra.policies import FallthroughRetryPolicy
from cassandra.query import BatchStatement, BatchType, SimpleStatement

from dtest import mk_bman_path
from tools.assertions import assert_all, assert_none, assert_one
from . import downgrade_through_versions_test as rollback_tests
from .dse_procedure import (repair_after_upgrade, restart_in_mode, wait_for_dse_6_hints_files_gone,
                            wait_for_hints_files_gone, wait_for_one_schema_version)
from .upgrade_manifest import DSE_5_1, DSE_FAMILIES, build_upgrade_pairs, is_converged_core_6_0

logger = logging.getLogger(__name__)


class DseToMetadataServiceMixin(object):
    """
    The upgrade from DSE to converged core 6.0: a rolling upgrade in the DSE mode, rolling restarts in UPGRADING and
    in NONE, the initialization of the cluster metadata service, and a last rolling restart.
    """

    @pytest.mark.timeout(3000)
    def test_upgrade_with_data_and_grants(self):
        """
        After each step of each node, writes, logged batches and counter updates through every node are read at ALL, with
        a secondary index too, and LWTs at SERIAL, and the roles and grants made on DSE apply. Each node fills the reverse
        index of the permissions in UPGRADING, so that a table made again after a DROP doesn't take the old grants. The
        schema changes once the metadata service is initialized with three members, and all of it is there through the
        last rolling restart and after a cold restart.
        """
        self.prepare()
        cluster = self.cluster
        cluster.set_configuration_options({'roles_validity_in_ms': 0, 'permissions_validity_in_ms': 0})
        cluster.set_dse_configuration_options({'authentication_options': {'enabled': True, 'default_scheme': 'internal'},
                                               'authorization_options': {'enabled': True}})
        nodes = self._start_dse_nodes()
        self.keys = []
        session = self._superuser_session(nodes[0])
        for statement in ["ALTER KEYSPACE system_auth WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}",
                          "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}",
                          "CREATE TABLE ks.t (k int PRIMARY KEY, v int)",
                          "CREATE TABLE ks.u (k int PRIMARY KEY, v int)",
                          "CREATE TABLE ks.dropped (k int PRIMARY KEY, v int)",
                          "CREATE TABLE ks.data (k int PRIMARY KEY, v int)",
                          self.INDEX_ON_V.replace('ks.t', 'ks.data'),
                          "CREATE TABLE ks.lwt (k int PRIMARY KEY, v int)",
                          "CREATE TABLE ks.batched (k int PRIMARY KEY, v int)",
                          "CREATE TABLE ks.cnt (k int PRIMARY KEY, c counter)",
                          "CREATE ROLE dse_readers",
                          "CREATE ROLE dse_user WITH PASSWORD = 'dse_user' AND LOGIN = true",
                          "GRANT dse_readers TO dse_user",
                          "GRANT SELECT ON ks.t TO dse_readers",
                          "GRANT SELECT ON ks.dropped TO dse_user",
                          "GRANT MODIFY ON ks.u TO dse_user"]:
            session.execute(statement)
        session.cluster.shutdown()
        nodes[0].nodetool('repair -full system_auth')
        self._write_and_check('DSE')

        for node in nodes:
            self.upgrade_to_starting_version(nodes=[node])
            self._write_and_check('{} in the DSE mode'.format(node.name))
        self._assert_ready_to_leave_dse_mode(nodes)

        marks = [node.mark_log() for node in nodes]
        for node in nodes:
            self._restart_in_mode(node, 'UPGRADING')
            self._write_and_check('{} in UPGRADING'.format(node.name), counter_leader_started=True)
        repair_after_upgrade(cluster)
        for node, mark in zip(nodes, marks):
            node.watch_log_for(r'Filled system_auth\.resource_role_permissons_index', from_mark=mark, timeout=120)
        for node in nodes:
            self._assert_access(node, 'dse_user', allowed=["SELECT * FROM ks.dropped"])
        session = self._superuser_session(nodes[1])
        session.execute("DROP TABLE ks.dropped")
        session.execute("CREATE TABLE ks.dropped (k int PRIMARY KEY, v int)")
        session.cluster.shutdown()
        wait_for_one_schema_version(cluster)
        for node in nodes:
            self._assert_access(node, 'dse_user', refused=["SELECT * FROM ks.dropped"])

        for node in nodes:
            self._restart_in_mode(node, 'NONE')
            self._write_and_check('{} in NONE'.format(node.name))

        nodes[0].nodetool('cms initialize')
        self._assert_metadata_service(members=nodes[:1])
        nodes[0].nodetool('cms reconfigure 3')
        self._wait_for_cms_reconfiguration(nodes[0])
        self._assert_metadata_service(members=nodes)
        session = self._superuser_session(nodes[1])
        session.execute("ALTER TABLE ks.data ADD added int")
        session.execute("CREATE TABLE ks.created (k int PRIMARY KEY, v int)")
        session.execute("GRANT SELECT ON ks.created TO dse_user")
        for statement in ("INSERT INTO ks.created (k, v) VALUES (1, 1)", "INSERT INTO ks.data (k, v, added) VALUES (-1, -1, 1)"):
            session.execute(SimpleStatement(statement, consistency_level=ConsistencyLevel.ALL))
        session.cluster.shutdown()
        self._write_and_check('initialized')
        self._assert_rows_after_initialization()

        # the restart that gives the tables of system_schema their layout of converged core 6.0
        for node in nodes:
            self._restart_in_mode(node, 'NONE')
            assert not os.path.exists(os.path.join(node.get_path(), 'metadata', 'upgrade_source_mode'))
            self._write_and_check('{} restarted last'.format(node.name))
            self._assert_rows_after_initialization()

        for node in nodes:
            node.drain()
            node.stop(wait_other_notice=False)
        for node in nodes:
            node.start(wait_other_notice=False, wait_for_binary_proto=False)
        for node in nodes:
            node.wait_for_binary_interface(from_mark=node.mark)
        self._check_ring()
        self._write_and_check('after a cold restart')
        self._assert_metadata_service(members=nodes)
        self._assert_rows_after_initialization()
        for node in nodes:
            self._assert_access(node, 'dse_user', allowed=["SELECT * FROM ks.created"], refused=["SELECT * FROM ks.dropped"])

    @pytest.mark.timeout(3000)
    def test_hints_and_batches_across_mode_switches(self):
        """
        A node restarts from the DSE mode in UPGRADING, and from UPGRADING in NONE, while it holds a batch and hints for
        a replica that is down: the replica has their rows on its own once it is back, whichever mode it is in.
        """
        self.prepare()
        nodes = self._start_dse_nodes()
        session = self.patient_cql_connection(nodes[0], protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE KEYSPACE ks_one WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        for table in ('ks.batched', 'ks_one.batched', 'ks.hinted'):
            session.execute("CREATE TABLE {} (k int PRIMARY KEY, v int)".format(table))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()
        for node in nodes:
            self.upgrade_to_starting_version(nodes=[node])
        self._assert_ready_to_leave_dse_mode(nodes)

        self._hold_batch_and_hints_over_restart(nodes, 'UPGRADING', 0)
        for node in nodes[1:]:
            self._restart_in_mode(node, 'UPGRADING')
        repair_after_upgrade(self.cluster)
        self._hold_batch_and_hints_over_restart(nodes, 'NONE', 1000)

    def _hold_batch_and_hints_over_restart(self, nodes, mode, first):
        node1, node2, node3 = nodes
        node1.stop(wait_other_notice=True)
        node1.byteman_port = '4100'
        node1.update_startup_byteman_script(mk_bman_path('dse_rollback/keep_batch.btm'))
        node1.start(wait_other_notice=True, wait_for_binary_proto=True)
        key = next(k for k in range(first, first + 200) if self._replicas(node2, 'ks_one', 'batched', k) == [node3.address()])
        node3_host_id = self._host_id(node3)
        # node 2 keeps its hints, which hold the batch's rows too, until node 3 is checked
        node2.nodetool('pausehandoff')
        node3.stop(wait_other_notice=True)

        # with node 3 down, node 2 stores the batch in node 1's batchlog only
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.ANY)
        for table in ('ks.batched', 'ks_one.batched'):
            batch.add(SimpleStatement("INSERT INTO {} (k, v) VALUES ({}, 1)".format(table, key)))
        session.execute(batch)
        session.cluster.shutdown()
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_one(session, "SELECT count(*) FROM system.batches", [1])
        for k in range(key, key + 10):
            session.execute(SimpleStatement("INSERT INTO ks.hinted (k, v) VALUES ({}, 1)".format(k), consistency_level=ConsistencyLevel.QUORUM))
        session.cluster.shutdown()
        deadline = time.time() + 60
        while not glob.glob(os.path.join(node1.get_path(), 'hints', node3_host_id + '-*.hints')):
            assert time.time() < deadline, 'node1 has no hints file for node3'
            time.sleep(1)

        node1.byteman_port = '0'
        node1.byteman_startup_script = None
        restart_in_mode([node1], mode, dse_mode=True)
        node3.start(wait_other_notice=True, wait_for_binary_proto=True)
        self._check_restart_in_mode(node1, mode)
        wait_for_hints_files_gone(node1, '*.hints')
        node1.nodetool('replaybatchlog')
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_none(session, "SELECT * FROM system.batches")
        session.cluster.shutdown()
        wait_for_hints_files_gone(node1, '*.hints')
        node1.stop(wait_other_notice=True)
        node2.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node3, protocol_version=self.protocol_version)
        for table in ('ks.batched', 'ks_one.batched'):
            assert_one(session, "SELECT k, v FROM {} WHERE k = {}".format(table, key), [key, 1], cl=ConsistencyLevel.ONE)
        for k in range(key, key + 10):
            assert_one(session, "SELECT k, v FROM ks.hinted WHERE k = {}".format(k), [k, 1], cl=ConsistencyLevel.ONE)
        session.cluster.shutdown()
        for node in (node1, node2):
            node.start(wait_other_notice=True, wait_for_binary_proto=True)
        wait_for_hints_files_gone(node2, '*.hints')
        wait_for_one_schema_version(self.cluster)

    def _assert_ready_to_leave_dse_mode(self, nodes):
        """
        What the procedure checks before the first restart in UPGRADING.
        """
        wait_for_dse_6_hints_files_gone(nodes)
        self._check_ring()
        wait_for_one_schema_version(self.cluster)
        for node in nodes:
            out = node.nodetool('compatstatus')[0]
            assert re.search(r'^DSE peers\s*: 0$', out, re.M), out

    def _restart_in_mode(self, node, mode):
        """
        Restarts the node in UPGRADING or NONE, with the checks of the procedure before the next node.
        """
        restart_in_mode([node], mode, dse_mode=True)
        self._check_restart_in_mode(node, mode)

    def _check_restart_in_mode(self, node, mode):
        out = node.nodetool('compatstatus')[0]
        assert re.search(r'^Storage compatibility mode\s*: {}$'.format(mode), out, re.M), out
        self._check_ring()
        wait_for_one_schema_version(self.cluster)

    def _assert_metadata_service(self, members):
        """
        Waits until each node runs with the initialized cluster metadata service, whose members are `members`.
        """
        expected = sorted(member.address() for member in members)
        deadline = time.time() + 60
        for node in self.cluster.nodelist():
            while True:
                out = node.nodetool('cms describe')[0]
                state = re.search(r'^Service State: (LOCAL|REMOTE)$', out, re.M)
                epoch = re.search(r'^Epoch: (\d+)$', out, re.M)
                listed = re.search(r'^Members: (.*)$', out, re.M)
                if (state and epoch and listed and int(epoch.group(1)) > 1
                        and sorted(re.findall(r'(\d+\.\d+\.\d+\.\d+):', listed.group(1))) == expected):
                    break
                assert time.time() < deadline, out
                time.sleep(1)

    def _wait_for_cms_reconfiguration(self, node, timeout=120):
        deadline = time.time() + timeout
        while True:
            out = node.nodetool('cms reconfigure --status')[0]
            if 'No active reconfiguration' in out:
                return
            assert time.time() < deadline, 'the reconfiguration has not ended after {} s: {}'.format(timeout, out)
            time.sleep(1)

    def _assert_rows_after_initialization(self):
        for node in self.cluster.nodelist():
            session = self._superuser_session(node)
            assert_one(session, "SELECT k, v FROM ks.created", [1, 1], cl=ConsistencyLevel.ALL)
            assert_one(session, "SELECT k, v, added FROM ks.data WHERE k = -1", [-1, -1, 1], cl=ConsistencyLevel.ALL)
            session.cluster.shutdown()

    def _write_and_check(self, step, counter_leader_started=False):
        """
        Writes through every node, then checks through every node what was written until now, and the grants. With
        `counter_leader_started`, a counter update that finds no leader is sent again.
        """
        logger.info('Writing and reading: {}'.format(step))
        nodes = self.cluster.nodelist()
        for node in nodes:
            k = len(self.keys)
            session = self._superuser_session(node)
            quorum = ConsistencyLevel.QUORUM
            session.execute(SimpleStatement("INSERT INTO ks.data (k, v) VALUES ({}, {})".format(k, k), consistency_level=quorum))
            assert_one(session, "INSERT INTO ks.lwt (k, v) VALUES ({}, 0) IF NOT EXISTS".format(k), [True], cl=quorum)
            assert_one(session, "UPDATE ks.lwt SET v = {} WHERE k = {} IF v = 0".format(k + 1, k), [True], cl=quorum)
            batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=quorum)
            # two partitions: a batch of one skips the batchlog
            batch.add(SimpleStatement("INSERT INTO ks.batched (k, v) VALUES ({}, {})".format(k, k)))
            batch.add(SimpleStatement("INSERT INTO ks.u (k, v) VALUES ({}, {})".format(k + 1000, k)))
            session.execute(batch)
            update = SimpleStatement("UPDATE ks.cnt SET c = c + 1 WHERE k = 1", consistency_level=quorum,
                                     retry_policy=FallthroughRetryPolicy())
            try:
                session.execute(update)
            except Unavailable as e:
                # the leader can be a node that just started in UPGRADING, as the procedure says; the write didn't start
                if not counter_leader_started:
                    raise
                logger.info('Sending the counter update through {} again after {}'.format(node.name, e))
                time.sleep(5)
                session.execute(update)
            session.cluster.shutdown()
            self.keys.append(k)
        rows = [[k, k] for k in self.keys]
        for node in nodes:
            session = self._superuser_session(node)
            assert_all(session, "SELECT k, v FROM ks.data WHERE k IN ({})".format(', '.join(str(k) for k in self.keys)), rows,
                       cl=ConsistencyLevel.ALL, ignore_order=True)
            assert_all(session, "SELECT k, v FROM ks.batched", rows, cl=ConsistencyLevel.ALL, ignore_order=True)
            assert_all(session, "SELECT k, v FROM ks.u", [[k + 1000, k] for k in self.keys], cl=ConsistencyLevel.ALL, ignore_order=True)
            assert_one(session, "SELECT c FROM ks.cnt WHERE k = 1", [len(self.keys)], cl=ConsistencyLevel.ALL)
            for k in self.keys:
                assert_one(session, "SELECT k FROM ks.data WHERE v = {}".format(k), [k], cl=ConsistencyLevel.ALL)
                assert_one(session, "SELECT k, v FROM ks.lwt WHERE k = {}".format(k), [k, k + 1], cl=ConsistencyLevel.SERIAL)
            session.cluster.shutdown()
            self._assert_access(node, 'dse_user', allowed=["SELECT * FROM ks.t"], refused=["SELECT * FROM ks.u"])

    @staticmethod
    def _wait_for_gossip_status(nodes, peer, status, timeout=120):
        """
        Waits until each of `nodes` has `status` for `peer` in gossip.
        """
        pattern = r'^\S*/{}(?::\d+)?\n(?:\s.*\n)*?\s+STATUS\S*:{}\b'.format(re.escape(peer.address()), status)
        deadline = time.time() + timeout
        for node in nodes:
            while True:
                out = node.nodetool('gossipinfo')[0]
                if re.search(pattern, out, re.M):
                    break
                assert time.time() < deadline, '{} not {} on {} after {} s:\n{}'.format(peer.name, status, node.name, timeout, out)
                time.sleep(1)

    def _check_ring(self):
        """
        Waits until each node shows every node up.
        """
        deadline = time.time() + 60
        for node in self.cluster.nodelist():
            while True:
                status = node.nodetool('status')[0]
                if len(re.findall(r'^UN ', status, re.M)) == 3:
                    break
                assert time.time() < deadline, status
                time.sleep(1)


def create_upgrade_class(pair):
    """
    The class of the tests above for the path, with the helpers of the rollback tests between the same releases, without
    those tests.
    """
    rollback = rollback_tests.Dse51RollbackMixin if pair.starting_meta.family == DSE_5_1 else rollback_tests.DseRollbackMixin
    parent_classes = (DseToMetadataServiceMixin, rollback_tests.TestDowngrade, rollback)
    attributes = {name: None for cls in parent_classes[1:] for base in cls.__mro__ for name in vars(base)
                  if name.startswith('test_') and name not in vars(DseToMetadataServiceMixin)}
    attributes.update({'test_version_metas': [pair.upgrade_meta, pair.starting_meta], '__test__': True, '__module__': __name__,
                       'protocol_version': min(pair.upgrade_meta.max_proto_v, pair.starting_meta.max_proto_v),
                       'extra_config': (('partitioner', 'org.apache.cassandra.dht.Murmur3Partitioner'),)})
    name = 'Test' + pair.name
    globals()[name] = type(name, parent_classes, attributes)


def create_upgrade_classes():
    for pair in build_upgrade_pairs():
        if pair.starting_meta.family in DSE_FAMILIES and is_converged_core_6_0(pair.upgrade_meta):
            create_upgrade_class(pair)


create_upgrade_classes()
