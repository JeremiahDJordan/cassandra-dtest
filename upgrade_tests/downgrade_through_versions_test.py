import glob
import logging
import operator
import os
import pprint
import pytest
import psutil
import random
import re
import shutil
import subprocess
import threading
import time
import uuid

from collections import defaultdict
from contextlib import contextmanager
from multiprocessing import Process, Queue

from cassandra import ConsistencyLevel, WriteTimeout
from cassandra.query import BatchStatement, BatchType, SimpleStatement
from ccmlib.node import NodeError, ToolError

from dtest import Tester
from tools.assertions import assert_all, assert_invalid, assert_none, assert_not_running, assert_one
from tools.misc import generate_ssl_stores
from .dse_procedure import (DSE_6_9_STALE_VERSION_HINT_ERROR, DSE_JVM_OPTIONS, assert_no_transaction_logs,
                            dse_snitch_location, mark_from_dse, prepare_files_for_rollback_to_dse,
                            restart_after_rollback_to_dse_6_9, set_dse_internode_ssl, set_dse_location, set_dse_nodesync,
                            set_jvm_options, stop_dse_nodes_for_upgrade, stop_nodes_for_rollback_to_dse,
                            tiered_table_directories, wait_for_hints_delivered, wait_for_hints_files_gone)
from .upgrade_manifest import (build_downgrade_pairs,
                               CC4, CC5, DSE_6_9, HCD_1, HCD_2, dse_mode_path,
                               get_cluster_class, upgrade_options)
from .upgrade_through_versions_test import (data_writer, data_checker,
                                            counter_incrementer, counter_checker)

logger = logging.getLogger(__name__)

CC_FAMILIES = (CC4, CC5, HCD_1, HCD_2)

# CC5-specific config options that CC4 does not understand.
CC5_CONFIG_OPTIONS_TO_PRUNE = [
    'user_defined_functions_threads_enabled',
    'scripted_user_defined_functions_enabled',
    'storage_compatibility_mode',
]

# Options of a converged core 5.0 node from DSE that DSE doesn't take: it runs its own snitch, and the cluster's internode
# encryption options are in DSE's form.
DSE_ROLLBACK_OPTIONS_TO_PRUNE = [
    'storage_compatibility_mode',
    'paxos_variant',
    'endpoint_snitch',
    'server_encryption_options',
    'tiered_storage_options',
]


@pytest.mark.upgrade_test
@pytest.mark.resource_intensive
class TestDowngrade(Tester):
    """
    Downgrades a 3-node Murmur3Partitioner cluster from CC5 to CC4 or DSE.
    Verifies data written on CC5 is preserved after downgrade.
    The cluster starts on CC4 or DSE and is upgraded to CC5 in the storage compatibility mode of that upgrade, which is
    where a rollback starts from.
    """
    test_version_metas = None  # set on init to know which versions to use
    subprocs = None
    extra_config = None

    @pytest.fixture(autouse=True)
    def fixture_add_additional_log_patterns(self, fixture_dtest_setup):
        fixture_dtest_setup.ignore_log_patterns = (
            r'Can\'t send migration request: node.*is down',
            r'RejectedExecutionException.*ThreadPoolExecutor has shut down',
            r'Cannot update data center or rack from.*for live host',
            r'Invalid memtable configuration.*Falling back to default',
            r'unexpected exception caught while deserializing.*GOSSIP_SHUTDOWN',
            r'Snitch definitions.*do not define a location',
        )

    def reinit_cluster_for_family(self, meta):
        meta_family_class = get_cluster_class(meta.family)
        if self.cluster.__class__ != meta_family_class:
            logger.info("changing cluster type to {} (from {} bc {})".format(meta_family_class, self.cluster.__class__, meta))
            self.cluster.__class__ = meta_family_class
            self.cluster._cassandra_version = self.cluster.dse_username = self.cluster.dse_password = self.cluster.opscenter = None
            if self.is_dse_mode_path():
                set_dse_nodesync(self.cluster)
            return True
        return False

    def is_dse_mode_path(self):
        return dse_mode_path(self.test_version_metas[1], self.test_version_metas[0])

    def prepare(self):
        if type(self).__name__ == "TestDowngrade":
            pytest.skip("Skip base class, only generated classes run the tests")

        if len(self.test_version_metas) < 2:
            pytest.skip("Skipping downgrade test, not enough versions: {}".format(self.test_version_metas))

        target_meta = self.test_version_metas[1]
        logger.debug("Downgrade test beginning, setting CASSANDRA_VERSION to {}, and jdk to {}.".format(
            target_meta.version, target_meta.java_version))
        cluster = self.cluster
        self.reinit_cluster_for_family(target_meta)
        cluster.set_install_dir(version=target_meta.version)
        self.install_nodetool_legacy_parsing()
        self.fixture_dtest_setup.reinitialize_cluster_for_different_version()
        logger.debug("Versions to test (%s): %s" % (type(self), str([v.version for v in self.test_version_metas])))

    def init_config(self):
        Tester.init_config(self)

        if self.extra_config is not None:
            logger.debug("Setting extra configuration options:\n{}".format(
                pprint.pformat(dict(self.extra_config), indent=4))
            )
            self.cluster.set_configuration_options(
                values=dict(self.extra_config)
            )

    @pytest.mark.timeout(3000)
    def test_parallel_downgrade(self):
        """
        Test downgrading cluster all at once (requires cluster downtime).
        """
        self.downgrade_scenario()

    @pytest.mark.timeout(3000)
    def test_rolling_downgrade(self):
        """
        Test rolling downgrade of the cluster, so we have mixed versions part way through.
        """
        self.downgrade_scenario(rolling=True)

    @pytest.mark.timeout(3000)
    def test_parallel_downgrade_with_internode_ssl(self):
        """
        Test downgrading cluster all at once, with internode ssl.
        """
        self.downgrade_scenario(internode_ssl=True)

    @pytest.mark.timeout(3000)
    def test_rolling_downgrade_with_internode_ssl(self):
        """
        Rolling downgrade test using internode ssl.
        """
        self.downgrade_scenario(rolling=True, internode_ssl=True)

    def downgrade_scenario(self, rolling=False, internode_ssl=False):
        self.prepare()
        self.row_values = set()
        cluster = self.cluster

        if internode_ssl:
            logger.debug("***using internode ssl***")
            generate_ssl_stores(self.fixture_dtest_setup.test_path)
            self.cluster.enable_internode_ssl(self.fixture_dtest_setup.test_path)
            if self.is_dse_mode_path():
                set_dse_internode_ssl(self.cluster, self.test_version_metas[1])

        logger.debug('Creating cluster (%s)' % self.test_version_metas[1].version)
        cluster.populate(3)
        if self.is_dse_mode_path():
            set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)

        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]

        for i, node in enumerate(cluster.nodelist(), 1):
            setattr(self, 'node' + str(i), node)
        self.dse_location = dse_snitch_location(cluster, self.node1) if self.is_dse_mode_path() else None

        if rolling:
            self._create_schema_for_rolling()
        else:
            self._create_schema()

        self.upgrade_to_starting_version(internode_ssl=internode_ssl)

        self._log_current_ver(self.test_version_metas[0])

        if rolling:
            write_proc, verify_proc, verification_queue = self._start_continuous_write_and_verify(wait_for_rowcount=5000)

            # downgrade one node at a time
            target_meta = self.test_version_metas[1]
            for num, node in enumerate(self.cluster.nodelist()):
                time.sleep(60)

                self.downgrade_to_version(target_meta, partial=True, nodes=(node,), internode_ssl=internode_ssl)

                logger.debug(str(self.fixture_dtest_setup.subprocs))
                self._check_on_subprocs(self.fixture_dtest_setup.subprocs)
                logger.debug('Successfully downgraded %d of %d nodes to %s' %
                      (num + 1, len(self.cluster.nodelist()), target_meta.version))

            self.cluster.set_install_dir(version=target_meta.version)
            self.install_nodetool_legacy_parsing()
            self.fixture_dtest_setup.reinitialize_cluster_for_different_version()
            if self.is_dse_mode_path() and target_meta.family == DSE_6_9:
                restart_after_rollback_to_dse_6_9(self.cluster, self.cluster.nodelist())
                self._check_on_subprocs(self.fixture_dtest_setup.subprocs)

            # Stop write processes
            write_proc.terminate()
            self._check_on_subprocs([verify_proc])
            self._wait_until_queue_condition('writes pending verification', verification_queue, operator.le, 0, max_wait_s=1200)
            self._check_on_subprocs([verify_proc])

            self._terminate_subprocs()
        else:
            # parallel downgrade
            self._write_values()
            self._increment_counters()

            target_meta = self.test_version_metas[1]
            self.downgrade_to_version(target_meta, internode_ssl=internode_ssl)
            self.cluster.set_install_dir(version=target_meta.version)
            self.install_nodetool_legacy_parsing()
            self.fixture_dtest_setup.reinitialize_cluster_for_different_version()
            if self.is_dse_mode_path() and target_meta.family == DSE_6_9:
                # the data as rolled back, before the repair
                self._check_values()
                self._check_counters()
                restart_after_rollback_to_dse_6_9(self.cluster, self.cluster.nodelist())

            self._check_values()
            self._check_counters()
            self._check_select_count()

            # write more data on the downgraded version and verify
            self._write_values()
            self._check_values()

        cluster.stop()

    def downgrade_to_version(self, version_meta, partial=False, nodes=None, internode_ssl=False, killed=False, start_args=None):
        """
        Downgrade nodes. If *partial* is True, only downgrade those nodes
        specified by *nodes*, otherwise downgrade all nodes. With *killed*, the nodes were killed and are started on
        the target version without a drain, as after a crash. *start_args* are added to each node's start.
        """
        logger.debug('Downgrading {nodes} to {version}'.format(
            nodes=[n.name for n in nodes] if nodes is not None else 'all nodes',
            version=version_meta.version))
        logger.debug("JAVA_HOME: " + os.environ.get('JAVA_HOME', 'not set'))

        if not partial:
            nodes = self.cluster.nodelist()

        self.install_nodetool_legacy_parsing()
        to_dse = self.is_dse_mode_path()
        if to_dse and version_meta.family == DSE_6_9 and DSE_6_9_STALE_VERSION_HINT_ERROR not in self.fixture_dtest_setup.ignore_log_patterns:
            self.fixture_dtest_setup.ignore_log_patterns = (DSE_6_9_STALE_VERSION_HINT_ERROR,)
        if killed:
            assert not any(node.is_running() for node in nodes)
            if to_dse:
                running = [node for node in self.cluster.nodelist() if node.is_running()]
                tiered_tables = tiered_table_directories(running[0]) if running else None
                for node in nodes:
                    prepare_files_for_rollback_to_dse(node, tiered_tables)
        elif to_dse:
            logger.debug('Shutting down nodes: ' + ', '.join(node.name for node in nodes))
            stop_nodes_for_rollback_to_dse(nodes, wait_other_notice=False)
        else:
            for node in nodes:
                logger.debug('Flushing node: ' + node.name)
                node.nodetool('flush')
                logger.debug('Shutting down node: ' + node.name)
                node.drain()
                node.watch_log_for("DRAINED")
                node.stop(wait_other_notice=False)

        self.reinit_cluster_for_family(version_meta)
        for node in nodes:
            if node.__class__ != self.cluster.getNodeClass():
                old_conf = node.get_conf_dir()
                node.__class__ = self.cluster.getNodeClass()
                new_conf = node.get_conf_dir()
                if old_conf != new_conf and os.path.exists(old_conf) and not os.path.exists(new_conf):
                    shutil.copytree(old_conf, new_conf)
            node.set_install_dir(version=version_meta.version)
            self.install_legacy_parsing(node)
            logger.debug("Set new cassandra dir for %s: %s" % (node.name, node.get_install_dir()))

            # Prune CC5-specific config options before starting on CC4 or DSE
            self._prune_config_for_downgrade(node, version_meta)

            if internode_ssl and not to_dse:
                node.set_configuration_options({'server_encryption_options': {'enabled': True, 'enable_legacy_ssl_storage_port': True}})

        self.cluster._Cluster__update_topology_files()

        for node in nodes:
            logger.debug('Starting %s on new version (%s)' % (node.name, version_meta.version))
            node.set_log_level("INFO")
            node.start(wait_other_notice=400, wait_for_binary_proto=True,
                       jvm_args=['-Dcassandra.disable_max_protocol_auto_override=true'], **(start_args or {}))

    def upgrade_to_starting_version(self, internode_ssl=False, nodes=None, killed=False, start=True):
        """
        Upgrades the nodes (all by default), a node at a time, to the version the cluster is rolled back from. With
        *killed*, the nodes were killed and are started on that version as they are, with no drain and no file moved.
        Without *start*, the nodes are set up on that version and left stopped.
        """
        starting_meta, target_meta = self.test_version_metas
        from_dse = self.is_dse_mode_path()
        self.reinit_cluster_for_family(starting_meta)
        for node in nodes or self.cluster.nodelist():
            if killed:
                assert not node.is_running()
            if from_dse:
                if killed:
                    assert_no_transaction_logs(node)
                    mark_from_dse(node)
                else:
                    stop_dse_nodes_for_upgrade([node], wait_other_notice=False)
                old_conf = node.get_conf_dir()
                node.__class__ = self.cluster.getNodeClass()
                if not os.path.exists(node.get_conf_dir()):
                    shutil.copytree(old_conf, node.get_conf_dir())
            elif not killed:
                node.drain()
                node.stop(wait_other_notice=False)
            node.set_install_dir(version=starting_meta.version)
            self.install_legacy_parsing(node)
            node.set_configuration_options(upgrade_options(target_meta, starting_meta))
            if from_dse:
                if internode_ssl:
                    node.set_configuration_options({'server_encryption_options': {'enabled': True, 'enable_legacy_ssl_storage_port': True}})
                set_dse_location(node, self.dse_location)
            if start:
                logger.debug('Starting %s on %s' % (node.name, starting_meta.version))
                node.start(wait_other_notice=400, wait_for_binary_proto=True)

    def _prune_config_for_downgrade(self, node, target_meta):
        """
        Remove config options from node's cassandra.yaml that the target version doesn't understand.
        """
        if self.is_dse_mode_path():
            node.set_configuration_options({opt: None for opt in DSE_ROLLBACK_OPTIONS_TO_PRUNE}, delete_empty=True)
            set_jvm_options([node], *DSE_JVM_OPTIONS)
            return
        for opt in CC5_CONFIG_OPTIONS_TO_PRUNE:
            node.set_configuration_options({opt: None})

    def tearDown(self):
        self._terminate_subprocs()
        super(TestDowngrade, self).tearDown()

    def _check_on_subprocs(self, subprocs):
        subproc_statuses = [s.is_alive() for s in subprocs]
        if not all(subproc_statuses):
            message = "A subprocess has terminated early. Subprocess statuses: "
            for s in subprocs:
                message += "{name} (is_alive: {aliveness}, exitCode: {exitCode}), ".format(name=s.name, aliveness=s.is_alive(), exitCode=s.exitcode)
            message += "attempting to terminate remaining subprocesses now."
            self._terminate_subprocs()
            raise RuntimeError(message)

    def _terminate_subprocs(self):
        for s in self.fixture_dtest_setup.subprocs:
            if s.is_alive():
                try:
                    psutil.Process(s.pid).kill()
                except Exception:
                    logger.debug("Error terminating subprocess. There could be a lingering process.")
                    pass

    def _log_current_ver(self, current_version_meta):
        vers = [m.version for m in self.test_version_metas]
        curr_index = vers.index(current_version_meta.version)
        logger.debug(
            "Current downgrade path: {}".format(
                vers[:curr_index] + ['***' + current_version_meta.version + '***'] + vers[curr_index + 1:]))

    def _create_schema_for_rolling(self):
        session = self.patient_cql_connection(self.node2, protocol_version=self.protocol_version)

        session.execute("CREATE KEYSPACE upgrade WITH replication = {'class':'SimpleStrategy', 'replication_factor':3};")

        session.execute('use upgrade')
        session.execute('CREATE TABLE cf ( k uuid PRIMARY KEY, v uuid )')
        session.execute('CREATE INDEX vals ON cf (v)')

        session.execute("""
            CREATE TABLE countertable (
                k1 uuid,
                c counter,
                PRIMARY KEY (k1)
                );""")
        session.cluster.control_connection.wait_for_schema_agreement()

    def _create_schema(self):
        session = self.patient_cql_connection(self.node2, protocol_version=self.protocol_version)

        session.execute("CREATE KEYSPACE upgrade WITH replication = {'class':'SimpleStrategy', 'replication_factor':2};")

        session.execute('use upgrade')
        session.execute('CREATE TABLE cf ( k int PRIMARY KEY, v text )')
        session.execute('CREATE INDEX vals ON cf (v)')

        session.execute("""
            CREATE TABLE countertable (
                k1 text,
                k2 int,
                c counter,
                PRIMARY KEY (k1, k2)
                );""")
        session.cluster.control_connection.wait_for_schema_agreement()

    def _write_values(self, num=100):
        session = self.patient_cql_connection(self.node2, protocol_version=self.protocol_version)
        session.execute("use upgrade")
        for i in range(num):
            x = len(self.row_values) + 1
            session.execute("UPDATE cf SET v='%d' WHERE k=%d" % (x, x))
            self.row_values.add(x)

    def _check_values(self, consistency_level=ConsistencyLevel.ALL):
        for node in self.cluster.nodelist():
            session = self.patient_cql_connection(node, protocol_version=self.protocol_version)
            session.execute("use upgrade")
            for x in self.row_values:
                query = SimpleStatement("SELECT k,v FROM cf WHERE k=%d" % x, consistency_level=consistency_level)
                result = session.execute(query)
                k, v = result[0]
                assert x == k
                assert str(x) == v

    def _wait_until_queue_condition(self, label, queue, opfunc, required_len, max_wait_s=600):
        wait_end_time = time.time() + max_wait_s

        while time.time() < wait_end_time:
            try:
                qsize = queue.qsize()
            except NotImplementedError:
                logger.debug("Queue size may not be checkable on Mac OS X. Test will continue without waiting.")
                break
            if opfunc(qsize, required_len):
                logger.debug("{} queue size ({}) is '{}' to {}. Continuing.".format(label, qsize, opfunc.__name__, required_len))
                break

            if divmod(round(time.time()), 30)[1] == 0:
                logger.debug("{} queue size is at {}, target is to reach '{}' {}".format(label, qsize, opfunc.__name__, required_len))

            time.sleep(0.1)
            continue
        else:
            raise RuntimeError("Ran out of time waiting for queue size ({}) to be '{}' to {}. Aborting.".format(qsize, opfunc.__name__, required_len))

    def _start_continuous_write_and_verify(self, wait_for_rowcount=0, max_wait_s=600):
        to_verify_queue = Queue(10000)
        verification_done_queue = Queue(maxsize=500)

        writer = Process(name="data_writer", target=data_writer, args=(self, to_verify_queue, verification_done_queue, 25))
        writer.daemon = True
        self.fixture_dtest_setup.subprocs.append(writer)
        writer.start()

        if wait_for_rowcount > 0:
            self._wait_until_queue_condition('rows written (but not verified)', to_verify_queue, operator.ge, wait_for_rowcount, max_wait_s=max_wait_s)

        verifier = Process(name="data_checker", target=data_checker, args=(self, to_verify_queue, verification_done_queue))
        verifier.daemon = True
        self.fixture_dtest_setup.subprocs.append(verifier)
        verifier.start()

        return writer, verifier, to_verify_queue

    def _increment_counters(self, opcount=25000):
        logger.debug("performing {opcount} counter increments".format(opcount=opcount))
        session = self.patient_cql_connection(self.node2, protocol_version=self.protocol_version)
        session.execute("use upgrade;")

        update_counter_query = ("UPDATE countertable SET c = c + 1 WHERE k1='{key1}' and k2={key2}")

        self.expected_counts = {}
        for i in range(10):
            self.expected_counts[uuid.uuid4()] = defaultdict(int)

        fail_count = 0

        for i in range(opcount):
            key1 = random.choice(list(self.expected_counts.keys()))
            key2 = random.randint(1, 10)
            try:
                query = SimpleStatement(update_counter_query.format(key1=key1, key2=key2), consistency_level=ConsistencyLevel.ALL)
                session.execute(query)
            except WriteTimeout:
                fail_count += 1
            else:
                self.expected_counts[key1][key2] += 1
            if fail_count > 100:
                break

        assert fail_count < 100, "Too many counter increment failures"

    def _check_counters(self):
        logger.debug("Checking counter values...")
        session = self.patient_cql_connection(self.node2, protocol_version=self.protocol_version)
        session.execute("use upgrade;")

        for key1 in list(self.expected_counts.keys()):
            for key2 in list(self.expected_counts[key1].keys()):
                expected_value = self.expected_counts[key1][key2]

                query = SimpleStatement("SELECT c from countertable where k1='{key1}' and k2={key2};".format(key1=key1, key2=key2),
                                        consistency_level=ConsistencyLevel.ONE)
                results = session.execute(query)

                if results is not None:
                    actual_value = results[0][0]
                else:
                    actual_value = None

                assert actual_value == expected_value

    def _check_select_count(self, consistency_level=ConsistencyLevel.ALL):
        logger.debug("Checking SELECT COUNT(*)")
        session = self.patient_cql_connection(self.node2, protocol_version=self.protocol_version)
        session.execute("use upgrade;")

        expected_num_rows = len(self.row_values)

        countquery = SimpleStatement("SELECT COUNT(*) FROM cf;", consistency_level=consistency_level)
        result = session.execute(countquery)

        if result is not None:
            actual_num_rows = result[0][0]
            assert actual_num_rows == expected_num_rows, "SELECT COUNT(*) returned %s when expecting %s" % (actual_num_rows, expected_num_rows)
        else:
            pytest.fail("Count query did not return")


class DseRollbackMixin(object):
    """
    Can be mixed into TestDowngrade for a rollback to DSE, to check that DSE reads the state a node wrote in the DSE
    compatibility mode.
    """

    def test_rollback_with_paxos_batches_hints_and_indexes(self):
        """
        A node in the DSE mode coordinates LWTs, a logged batch and writes to SAI indexed columns (and a vector column
        from DSE 6.9) while one DSE replica is down, delivers the hints it holds for it, and is rolled back to DSE.
        While it runs in the mode, the DSE nodes take no state change of it after its start, and SAI queries at ALL
        return the rows through every node. Through the DSE nodes after the rollback, reads at ALL, index and ANN queries
        and SERIAL reads return the rows; after the ordered restart DSE 6.9 needs, repair succeeds and the queries work
        without DSE's JVM options; the replica that was down has the hinted rows on its own; the rolled back node keeps its
        Paxos state, and its own sstables and index files answer the reads and queries.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        vectors = target_meta.family == DSE_6_9
        cluster = self.cluster
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.lwt (k int PRIMARY KEY, v int)")
        session.execute("CREATE KEYSPACE repaired WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE repaired.t (k int PRIMARY KEY)")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int{})".format(', e vector<float, 2>' if vectors else ''))
        session.execute("CREATE CUSTOM INDEX ON ks.t (v) USING 'StorageAttachedIndex'")
        if vectors:
            session.execute("CREATE CUSTOM INDEX ON ks.t (e) USING 'StorageAttachedIndex'")
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        mark = node2.mark_log()
        self.upgrade_to_starting_version(nodes=[node1])
        jump = 'Node /{} state jump to NORMAL'.format(node1.address())
        node2.watch_log_for(jump, from_mark=mark)
        mark = node2.mark_log()
        node3.stop(wait_other_notice=True)

        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        for k in range(10):
            assert_one(session, "INSERT INTO ks.lwt (k, v) VALUES ({}, 0) IF NOT EXISTS".format(k), [True], cl=ConsistencyLevel.QUORUM)
            assert_one(session, "UPDATE ks.lwt SET v = {} WHERE k = {} IF v = 0".format(k + 1, k), [True], cl=ConsistencyLevel.QUORUM)
        insert = "INSERT INTO ks.t (k, v, e) VALUES (%s, %s, %s)" if vectors else "INSERT INTO ks.t (k, v) VALUES (%s, %s)"
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        for k in range(10):
            batch.add(SimpleStatement(insert), (k, k, [1.0, float(k)]) if vectors else (k, k))
        session.execute(batch)
        for k in range(10, 20):
            session.execute(SimpleStatement(insert, consistency_level=ConsistencyLevel.QUORUM), (k, k, [1.0, float(k)]) if vectors else (k, k))
        session.cluster.shutdown()

        # the replica that was down, alone, before any read through several replicas can repair it
        node3.start(wait_for_binary_proto=True)
        wait_for_hints_delivered(node1)
        # DSE takes every gossiped state as a change, so the node in the DSE mode sends it only newer ones
        assert not node2.grep_log(jump, from_mark=mark)
        node2.stop(wait_other_notice=True)
        node1.stop(wait_other_notice=True)
        self._assert_replica_rows(node3, vectors=False)
        node2.start(wait_for_binary_proto=True)
        node1.start(wait_for_binary_proto=True)
        for node in (node1, node2, node3):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            assert_one(session, "SELECT k FROM ks.t WHERE v = 15", [15], cl=ConsistencyLevel.ALL)
            session.cluster.shutdown()

        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,))

        # the rolled back node's own Paxos state, sstables and index files, before reads through several nodes can
        # write to it
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        lwt_id = session.execute("SELECT id FROM system_schema.tables WHERE keyspace_name = 'ks' AND table_name = 'lwt'").one().id
        rows = session.execute("SELECT cf_id, most_recent_commit_at FROM system.paxos")
        assert len([row for row in rows if row.cf_id == lwt_id and row.most_recent_commit_at is not None]) == 10
        session.cluster.shutdown()
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        self._assert_replica_rows(node1, vectors)
        # a SERIAL quorum that needs the rolled back node's Paxos state
        node3.start(wait_for_binary_proto=True)
        session = self.patient_exclusive_cql_connection(node3, protocol_version=self.protocol_version)
        self._assert_lwt_rows(session)
        session.cluster.shutdown()
        node2.start(wait_for_binary_proto=True)

        for node in (node1, node2, node3):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            assert_all(session, "SELECT k, v FROM ks.t", [[k, k] for k in range(20)], cl=ConsistencyLevel.ALL, ignore_order=True)
            assert_one(session, "SELECT k FROM ks.t WHERE v = 15", [15], cl=ConsistencyLevel.ALL)
            if vectors:
                assert_one(session, "SELECT k FROM ks.t ORDER BY e ANN OF [1.0, 5.0] LIMIT 1", [5])
            self._assert_lwt_rows(session)
            session.cluster.shutdown()

        if vectors:
            # DSE 6.9 fails to flush a vector index over several data directories when it shuts down
            self.fixture_dtest_setup.ignore_log_patterns = tuple(self.fixture_dtest_setup.ignore_log_patterns) + (
                r'\[ks\.t\.\S+\] (Error while flushing index|Failed to complete an index build).*VectorPostings\.computeRowIds',)
            restart_after_rollback_to_dse_6_9(cluster, [node1])
        else:
            node2.nodetool('repair repaired')
        for node in (node1, node2, node3):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            assert_one(session, "SELECT k FROM ks.t WHERE v = 15", [15], cl=ConsistencyLevel.ALL)
            if vectors:
                assert_one(session, "SELECT k FROM ks.t ORDER BY e ANN OF [1.0, 5.0] LIMIT 1", [5])
            session.cluster.shutdown()

    def test_upgrade_and_rollback_of_killed_node(self):
        """
        A DSE node holding unflushed writes and hints for the two other replicas, which are down, is killed and started in
        the DSE mode, with no drain and its commit log segments and hints files left in place: it has the writes on its
        own, keeps none of DSE's segments, and delivers DSE's hints. Killed in the same state in the mode and started on
        DSE again, it has every write on its own, keeps none of the mode's segments, and DSE delivers the mode's hints.
        Each replica then has every row on its own.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        cluster = self.cluster
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int, c int, v text, PRIMARY KEY (k, c))")
        for k in (100, 200):
            session.execute(SimpleStatement("INSERT INTO ks.t (k, c, v) VALUES ({}, 0, 'deleted')".format(k), consistency_level=ConsistencyLevel.ALL))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self._write_and_kill(node1, (node2, node3), range(0, 10), 100, 'CommitLog-680-*', '*-v1.hints')
        self.upgrade_to_starting_version(nodes=[node1], killed=True)
        rows = [[k, 'v{}'.format(k)] for k in range(10)] + [[200, 'deleted']]
        self._assert_killed_node_rows(node1, rows, 'CommitLog-680-*')
        node2.start(wait_for_binary_proto=True)
        node3.start(wait_for_binary_proto=True)
        wait_for_hints_files_gone(node1, '*-v1.hints')
        node1.stop(wait_other_notice=True)
        self._assert_alone_rows(node2, node3, rows)

        node1.start(wait_for_binary_proto=True)
        self._write_and_kill(node1, (), range(10, 20), 200, 'CommitLog-6-*', '*-1.hints')
        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,), killed=True)
        rows = [[k, 'v{}'.format(k)] for k in range(20)]
        self._assert_killed_node_rows(node1, rows, 'CommitLog-6-*')
        node2.start(wait_for_binary_proto=True)
        node3.start(wait_for_binary_proto=True)
        wait_for_hints_files_gone(node1, '*-1.hints')
        node1.stop(wait_other_notice=True)
        self._assert_alone_rows(node2, node3, rows)

    @pytest.mark.timeout(3600)
    def test_full_repair_while_mixed(self):
        """
        With one node in the DSE mode and two DSE nodes, a full repair started on either kind of node finds replicas
        that are in sync consistent and streams nothing, and streams the rows and counter updates that only some replicas
        took both ways, after which a repair finds them consistent. A repair a DSE node starts doesn't delay writes at ALL
        that it coordinates, and one of a keyspace whose tables all have NodeSync on, which DSE leaves out, succeeds. The
        node in the DSE mode refuses an incremental repair, also one that a DSE node starts.
        """
        self.prepare()
        cluster = self.cluster
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        for ks in ('ks', 'ks2'):
            session.execute("CREATE KEYSPACE {} WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 3}}".format(ks))
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int) WITH nodesync = {'enabled': 'false'}")
        session.execute("CREATE TABLE ks.n (k int PRIMARY KEY, n counter) WITH nodesync = {'enabled': 'false'}")
        session.execute("CREATE TABLE ks.w (k int PRIMARY KEY, v int) WITH nodesync = {'enabled': 'false'}")
        session.execute("CREATE TABLE ks2.t (k int PRIMARY KEY, v int) WITH nodesync = {'enabled': 'true'}")
        for k in range(10):
            session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, {})".format(k, k), consistency_level=ConsistencyLevel.ALL))
            session.execute(SimpleStatement("UPDATE ks.n SET n = n + 1 WHERE k = {}".format(k), consistency_level=ConsistencyLevel.ALL))
            session.execute(SimpleStatement("INSERT INTO ks2.t (k, v) VALUES ({}, {})".format(k, k), consistency_level=ConsistencyLevel.ALL))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()
        cluster.flush()

        self.upgrade_to_starting_version(nodes=[node1])
        for coordinator in (node1, node2):
            assert not self._repair_streams(coordinator, 'ks'), 'in sync, repaired from {}'.format(coordinator.name)
        node2.nodetool('repair -full ks2')

        self.fixture_dtest_setup.ignore_log_patterns = tuple(self.fixture_dtest_setup.ignore_log_patterns) + (
            'Incremental repair is refused', 'Got negative replies from endpoints')
        with pytest.raises(ToolError, match=r'Incremental repair is refused .*; run a full repair \(nodetool repair --full\)'):
            node1.nodetool('repair ks')
        mark = node1.mark_log()
        with pytest.raises(ToolError):
            node2.nodetool('repair -inc ks')
        assert node1.grep_log('Rejecting repair .*Incremental repair is refused', from_mark=mark)

        counters = {k: 1 for k in range(10)}
        for coordinator, other, keys in ((node2, node1, range(10, 20)), (node1, node2, range(20, 30))):
            self._write_only_on(node1, node2, node3, keys[:5], counters)
            self._write_only_on(node2, node1, node3, keys[5:], counters)
            latencies = []
            with self._writes_at_all(node2, latencies):
                assert self._repair_streams(coordinator, 'ks'), 'diverged, repaired from {}'.format(coordinator.name)
            assert latencies and max(latencies) < 2, 'writes through {} during the repair: {}'.format(node2.name, latencies)
            assert not self._repair_streams(other, 'ks'), 'repaired from {}, then from {}'.format(coordinator.name, other.name)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t", [[k, k] for k in range(30)], cl=ConsistencyLevel.ALL, ignore_order=True)
        assert_all(session, "SELECT k, n FROM ks.n", [[k, n] for k, n in counters.items()], cl=ConsistencyLevel.ALL, ignore_order=True)
        session.cluster.shutdown()

    @pytest.mark.timeout(3600)
    def test_zero_copy_streams_from_dse_while_mixed(self):
        """
        DSE nodes, which stream with zero copy by default, send a node in the DSE mode an entire sstable whose rows it
        lacks, and the part of an sstable holding the rows it lacks when it has the others. The node then has every row on
        its own, and finds it through an SAI index, also after a major compaction.
        """
        self.prepare()
        cluster = self.cluster
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v text) WITH nodesync = {'enabled': 'false'}")
        session.execute("CREATE CUSTOM INDEX ON ks.t (v) USING 'StorageAttachedIndex'")
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()
        self.upgrade_to_starting_version(nodes=[node1])
        for node in cluster.nodelist():
            node.nodetool('disableautocompaction ks t')

        # rows only the DSE nodes have, in sstables of their own
        rows = {k: ''.join(uuid.uuid4().hex for _ in range(6)) for k in range(1000)}
        self._write_without(node1, (node2, node3), rows)
        node2.flush()
        node3.flush()
        mark = node1.mark_log(filename='debug.log')
        node1.nodetool('repair -full ks t')
        assert node1.grep_log(r'Incoming stream entireSSTable=true components=.*Data', filename='debug.log', from_mark=mark)
        assert not node1.grep_log('partial sstables', filename='debug.log', from_mark=mark)
        self._assert_compacted_rows(node1, node2, node3, rows)

        # rows the DSE nodes have in the same sstables as rows all nodes have
        shared = {k: ''.join(uuid.uuid4().hex for _ in range(6)) for k in range(1000, 2000)}
        session = self.patient_cql_connection(node2, protocol_version=self.protocol_version)
        for k, v in shared.items():
            session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, '{}') USING TIMESTAMP 1000".format(k, v), consistency_level=ConsistencyLevel.ALL))
        session.cluster.shutdown()
        node1.flush()
        lacking = {k: ''.join(uuid.uuid4().hex for _ in range(6)) for k in range(2000, 2050)}
        self._write_without(node1, (node2, node3), lacking)
        node2.flush()
        node3.flush()
        mark = node1.mark_log(filename='debug.log')
        node1.nodetool('repair -full ks t')
        assert node1.grep_log('Received from .* the partial sstables', filename='debug.log', from_mark=mark)
        self._assert_compacted_rows(node1, node2, node3, {**rows, **shared, **lacking})

    def _write_without(self, node, others, rows):
        """
        Writes `rows` to ks.t at ONE through the first of `others` while `node` is down, with no hints for it.
        """
        for other in others:
            other.nodetool('disablehandoff')
        node.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(others[0], protocol_version=self.protocol_version)
        for k, v in rows.items():
            session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, '{}') USING TIMESTAMP 1000".format(k, v), consistency_level=ConsistencyLevel.ONE))
        session.cluster.shutdown()
        node.start(wait_for_binary_proto=True)
        for other in others:
            other.nodetool('enablehandoff')

    def _assert_compacted_rows(self, node, node2, node3, rows):
        """
        `node` has `rows` on its own, and finds each through the index on v, before and after a major compaction.
        """
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        expected = [[k, v] for k, v in rows.items()]
        for compact in (False, True):
            if compact:
                node.nodetool('compact ks t')
            self._assert_rows_at_one(node, expected)
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            for k, v in rows.items():
                assert_one(session, "SELECT k FROM ks.t WHERE v = '{}'".format(v), [k], cl=ConsistencyLevel.ONE)
            session.cluster.shutdown()
        node2.start(wait_for_binary_proto=True)
        node3.start(wait_for_binary_proto=True)

    def _repair_streams(self, coordinator, keyspace):
        """
        Runs a full repair of `keyspace` from `coordinator`, and returns the lines in which a node logged a stream session
        of it.
        """
        nodes = self.cluster.nodelist()
        marks = [node.mark_log() for node in nodes]
        coordinator.nodetool('repair -full {}'.format(keyspace))
        return [line for node, mark in zip(nodes, marks) for line, _ in node.grep_log(r'streaming (plan|session) for Repair', from_mark=mark)]

    @contextmanager
    def _writes_at_all(self, node, latencies):
        """
        Writes rows to ks.w at ALL through `node` until the block ends, and adds the time each took to `latencies`.
        """
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        done = threading.Event()
        errors = []

        def write():
            k = 0
            while not done.is_set():
                start = time.time()
                try:
                    session.execute(SimpleStatement("INSERT INTO ks.w (k, v) VALUES ({}, {})".format(k, k), consistency_level=ConsistencyLevel.ALL))
                except Exception as e:
                    errors.append(e)
                latencies.append(time.time() - start)
                k += 1

        writer = threading.Thread(target=write)
        writer.start()
        try:
            yield
        finally:
            done.set()
            writer.join()
            session.cluster.shutdown()
        assert not errors, 'writes at ALL through {}: {}'.format(node.name, errors)

    def _write_only_on(self, node, missing, other, keys, counters):
        """
        Writes rows of `keys` and adds 10 to their counters at ONE through `node` while `missing` is down, with no hints
        for it, so that only `missing` lacks them.
        """
        for n in (node, other):
            n.nodetool('disablehandoff')
        missing.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        for k in keys:
            session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, {})".format(k, k), consistency_level=ConsistencyLevel.ONE))
            session.execute(SimpleStatement("UPDATE ks.n SET n = n + 10 WHERE k = {}".format(k % 10), consistency_level=ConsistencyLevel.ONE))
            counters[k % 10] += 10
        session.cluster.shutdown()
        missing.start(wait_for_binary_proto=True)
        for n in (node, other):
            n.nodetool('enablehandoff')

    def test_upgrade_refused_with_removed_compaction_strategy(self):
        """
        A node with a table on NoopCompactionStrategy, which converged core 5.0 doesn't have, doesn't start in the DSE
        mode and names the table, and starts on DSE again. Once the table is altered to TimeWindowCompactionStrategy
        on DSE, the node starts in the mode and has the table's rows on its own.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        cluster = self.cluster
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)
        refusal = "ks.t: Unable to find compaction strategy class 'org.apache.cassandra.db.compaction.NoopCompactionStrategy'. " \
                  "ALTER it on DSE before the upgrade"
        self.fixture_dtest_setup.ignore_log_patterns = ("Error while loading schema", "ALTER it on DSE before the upgrade")

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int) WITH compaction = {'class': 'NoopCompactionStrategy'}")
        for k in range(10):
            session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, {})".format(k, k), consistency_level=ConsistencyLevel.ALL))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1], start=False)
        mark = node1.mark_log()
        try:
            node1.start(wait_other_notice=False, wait_for_binary_proto=False)
        except NodeError:
            # the node can exit before ccm sees it running
            pass
        node1.watch_log_for(re.escape(refusal), from_mark=mark, timeout=300)
        assert_not_running(node1)
        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,), killed=True)

        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        session.execute("ALTER TABLE ks.t WITH compaction = {'class': 'TimeWindowCompactionStrategy'}")
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        self._assert_rows_at_one(node1, [[k, k] for k in range(10)])

    def test_upgrade_and_rollback_with_dse_compaction_strategies_and_stand_ins(self):
        """
        A node with tables on DateTieredCompactionStrategy and MemoryOnlyStrategy, a SASI index, a ConfigOnlyIndex and
        DSE Search's SolrAugmentationTrigger starts in the DSE mode, takes writes to each table and compacts them,
        and refuses a query that needs the SASI index. Back on DSE, the node has every table's rows on its own.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        cluster = self.cluster
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)
        tables = ('dtcs', 'mos', 'sasi', 'config', 'trig')
        # DSE 6.9 keeps a SASI index without maintaining it
        self.fixture_dtest_setup.ignore_log_patterns = ('SASI index ks.sasi_v is not supported anymore',)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.dtcs (k int PRIMARY KEY, v int) WITH compaction = "
                        "{'class': 'DateTieredCompactionStrategy', 'max_window_size_seconds': '3600', 'min_threshold': '2'}")
        session.execute("CREATE TABLE ks.mos (k int PRIMARY KEY, v int) WITH compaction = {'class': 'MemoryOnlyStrategy', 'mos_min_threshold': '2'} "
                        "AND caching = {'keys': 'NONE', 'rows_per_partition': 'NONE'}")
        for table in tables[2:]:
            session.execute("CREATE TABLE ks.{} (k int PRIMARY KEY, v int)".format(table))
        session.execute("CREATE CUSTOM INDEX sasi_v ON ks.sasi (v) USING 'org.apache.cassandra.index.sasi.SASIIndex'")
        session.execute("CREATE CUSTOM INDEX config_v ON ks.config (v) USING 'com.datastax.bdp.util.ConfigOnlyIndex'")
        session.execute("CREATE TRIGGER trig_solr ON ks.trig USING 'com.datastax.bdp.search.solr.triggers.SolrAugmentationTrigger'")
        self._write_tables(session, tables, range(10))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        node1.nodetool('disableautocompaction ks dtcs mos')
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        for keys in (range(10, 15), range(15, 20)):
            self._write_tables(session, tables, keys)
            node1.flush()
        before = {}
        for table in ('dtcs', 'mos'):
            directories = [os.path.dirname(f) for f in node1.get_sstables('ks', table)]
            assert len(directories) > len(set(directories)), '{}: {}'.format(table, node1.get_sstables('ks', table))
            before[table] = len(directories)
        node1.compact()
        for table in ('dtcs', 'mos'):
            # one sstable per data directory, once the compacted ones are deleted
            deadline = time.time() + 60
            while True:
                sstables = node1.get_sstables('ks', table)
                directories = [os.path.dirname(f) for f in sstables]
                if (sstables and len(sstables) < before[table] and len(directories) == len(set(directories))) or time.time() > deadline:
                    break
                time.sleep(1)
            assert sstables and len(sstables) < before[table] and len(directories) == len(set(directories)), '{}: {} before, {}'.format(table, before[table], sstables)
        assert_invalid(session, "SELECT k FROM ks.sasi WHERE v = 5", "SASI index ks.sasi_v")
        session.cluster.shutdown()

        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,))
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        for table in tables:
            assert_all(session, "SELECT k, v FROM ks.{}".format(table), [[k, k] for k in range(20)], cl=ConsistencyLevel.ONE, ignore_order=True)
        session.cluster.shutdown()

    def test_upgrade_and_rollback_with_tiered_storage(self):
        """
        A node with a table on TieredCompactionStrategy, whose rows DSE put in two tiers by age, starts in the DSE mode
        with the same tiered_storage_options and has the rows on its own. Its flush, compaction, upgradesstables, scrub
        and garbagecollect write the rows of each age to their tier and nothing to the data directories. Back on DSE,
        which reads only the tiers for that table, the node has every row on its own.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        cluster = self.cluster
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        tiered_storage_options = {}
        for node in cluster.nodelist():
            tiers = [os.path.join(node.get_path(), 'tier{}'.format(i)) for i in range(2)]
            for tier in tiers:
                os.makedirs(tier, exist_ok=True)
            tiered_storage_options[node.name] = {'strategy1': {'tiers': [{'paths': [tier]} for tier in tiers]}}
            node.set_dse_configuration_options({'tiered_storage_options': tiered_storage_options[node.name]})
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int) WITH compaction = {'class': 'TieredCompactionStrategy', "
                        "'tiering_strategy': 'TimeWindowStorageStrategy', 'config': 'strategy1', 'max_tier_ages': '3600'}")
        now = self._write_by_age(session, 'ks.t', range(0, 10), range(10, 20))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()
        node1.flush()
        self._assert_tier_files(node1, 'ks', now, 'on DSE')

        self.upgrade_to_starting_version(nodes=[node1], start=False)
        node1.set_configuration_options({'tiered_storage_options': tiered_storage_options[node1.name]})
        node1.start(wait_other_notice=400, wait_for_binary_proto=True)
        self._assert_alone_tiered_rows(node1, node2, node3, range(20))
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        self._write_by_age(session, 'ks.t', range(20, 30), range(30, 40))
        session.cluster.shutdown()
        node1.flush()
        self._assert_tier_files(node1, 'ks', now, 'after a flush in the mode')
        for command in ('compact ks t', 'upgradesstables -a ks t', 'scrub ks t', 'garbagecollect ks t', 'garbagecollect -g CELL ks t'):
            before = self._tier_files(node1, 'ks')
            node1.nodetool(command)
            self._assert_tier_files(node1, 'ks', now, 'after ' + command)
            assert self._tier_files(node1, 'ks') != before, '{}: nothing was rewritten'.format(command)

        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,))
        self._assert_alone_tiered_rows(node1, node2, node3, range(40))

    def _write_by_age(self, session, table, recent, old):
        """
        Writes rows at ALL, those with keys in `old` with a timestamp of two hours ago, and returns the time of the others.
        """
        now = int(time.time() * 1000000)
        for keys, timestamp in ((recent, now), (old, now - 2 * 3600 * 1000000)):
            for k in keys:
                session.execute(SimpleStatement("INSERT INTO {} (k, v) VALUES ({}, {}) USING TIMESTAMP {}".format(table, k, k, timestamp),
                                                consistency_level=ConsistencyLevel.ALL))
        return now

    def _tier_files(self, node, keyspace):
        return sorted(glob.glob(os.path.join(node.get_path(), 'tier*', keyspace, 't-*', '*-Data.db')))

    def _assert_tier_files(self, node, keyspace, now, what):
        """
        The table's sstables are all in the tiers. On this release, those of tier0 hold only data written within the hour
        before `now`, and those of tier1 only older data.
        """
        files = self._tier_files(node, keyspace)
        data = glob.glob(os.path.join(node.get_path(), 'data*', keyspace, 't-*', '*-Data.db'))
        tiers = {tier for tier in ('tier0', 'tier1') if any('/{}/'.format(tier) in f for f in files)}
        assert tiers == {'tier0', 'tier1'} and not data, '{} {}: tiers {}, data directories {}'.format(node.name, what, files, data)
        # DSE has no sstablemetadata in its tools
        if node.__class__.__name__ == 'DseNode':
            return
        hour_ago = now - 3600 * 1000000
        tool = os.path.join(node.get_install_dir(), 'tools', 'bin', 'sstablemetadata')
        out = subprocess.check_output([tool] + files, env=node.get_env(), universal_newlines=True)
        timestamps = {}
        sstable = None
        for line in out.split('\n'):
            match = re.match(r'SSTable: (.+)', line)
            if match:
                sstable = match.group(1)
            timestamp = re.match(r'(Minimum|Maximum) timestamp: .*\((-?\d+)\)', line)
            if timestamp and sstable:
                timestamps.setdefault(sstable, {})[timestamp.group(1)] = int(timestamp.group(2))
        assert len(timestamps) == len(files) and all(len(t) == 2 for t in timestamps.values()), \
            '{} {}: no timestamps for some of {} in {}'.format(node.name, what, files, out)
        for sstable, t in timestamps.items():
            if '/tier0/' in sstable:
                assert t['Minimum'] >= hour_ago, '{} {}: {} in tier0 has older data'.format(node.name, what, sstable)
            else:
                assert t['Maximum'] < hour_ago, '{} {}: {} in tier1 has newer data'.format(node.name, what, sstable)

    def _assert_alone_tiered_rows(self, node, node2, node3, keys):
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        self._assert_rows_at_one(node, [[k, k] for k in keys])
        node2.start(wait_for_binary_proto=True)
        node3.start(wait_for_binary_proto=True)

    @pytest.mark.timeout(3600)
    def test_upgrade_and_rollback_with_search_index(self):
        """
        A node with a DSE Search index starts in the DSE mode, refuses a Search query, and takes inserts, updates,
        deletes and writes with a TTL without maintaining the index. Back on DSE, once its index is rebuilt with
        deleteAll, Search queries through the node alone return the rows, and none the mode overwrote, deleted or let
        expire.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        # DSE 6.8 runs Search only on Java 8
        start_args = {} if target_meta.family == DSE_6_9 else {'jvm_version': 8}
        cluster = self.cluster
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        for node in cluster.nodelist():
            node.set_workloads(['solr'])
        [node.start(use_jna=True, wait_for_binary_proto=True, **start_args) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v text)")
        session.execute("CREATE SEARCH INDEX ON ks.t", timeout=300)
        for k in range(10):
            session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, 'a{}')".format(k, k), consistency_level=ConsistencyLevel.ALL))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_invalid(session, "SELECT k FROM ks.t WHERE solr_query = 'v:a1'", "DSE Search index ks.ks_t_solr_query_index")
        statements = ["UPDATE ks.t SET v = 'b{0}' WHERE k = {0}".format(k) for k in range(3)] + \
                     ["DELETE FROM ks.t WHERE k = {}".format(k) for k in (3, 4)] + \
                     ["INSERT INTO ks.t (k, v) VALUES ({0}, 'c{0}')".format(k) for k in range(10, 13)] + \
                     ["INSERT INTO ks.t (k, v) VALUES ({0}, 'd{0}') USING TTL 20".format(k) for k in (5, 13)]
        for statement in statements:
            session.execute(SimpleStatement(statement, consistency_level=ConsistencyLevel.ALL))
        session.cluster.shutdown()
        time.sleep(25)
        rows = [[k, 'b{}'.format(k)] for k in range(3)] + [[k, 'a{}'.format(k)] for k in range(6, 10)] + \
               [[k, 'c{}'.format(k)] for k in range(10, 13)]

        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,), start_args=start_args)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("REBUILD SEARCH INDEX ON ks.t WITH OPTIONS { deleteAll : true }", timeout=600)
        session.execute("COMMIT SEARCH INDEX ON ks.t", timeout=300)
        session.cluster.shutdown()
        for node in (node2, node3):
            node.drain()
            node.stop(gently=False, wait_other_notice=False)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t WHERE solr_query = '*:*'", rows, cl=ConsistencyLevel.ONE, ignore_order=True)
        for value in ('a0', 'a3', 'a5', 'd5', 'd13'):
            assert_none(session, "SELECT k FROM ks.t WHERE solr_query = 'v:{}'".format(value), cl=ConsistencyLevel.ONE)
        assert_one(session, "SELECT k FROM ks.t WHERE solr_query = 'v:c11'", [11], cl=ConsistencyLevel.ONE)
        session.cluster.shutdown()

    def _write_tables(self, session, tables, keys):
        for table in tables:
            for k in keys:
                session.execute(SimpleStatement("INSERT INTO ks.{} (k, v) VALUES ({}, {})".format(table, k, k), consistency_level=ConsistencyLevel.ALL))

    def _write_and_kill(self, node, others, keys, deleted, segments, hints):
        """
        Writes rows at ONE through `node` once `others` are down, and kills it once its commit log and hints are synced:
        it leaves commit log segments and hints files named as `segments` and `hints`.
        """
        for other in others:
            other.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        for k in keys:
            session.execute(SimpleStatement("INSERT INTO ks.t (k, c, v) VALUES ({}, 0, 'v{}')".format(k, k), consistency_level=ConsistencyLevel.ONE))
        session.execute(SimpleStatement("DELETE FROM ks.t WHERE k = {}".format(deleted), consistency_level=ConsistencyLevel.ONE))
        session.cluster.shutdown()
        # the periodic commit log sync and the hints flush run every 10 seconds
        time.sleep(15)
        node.stop(gently=False)
        for files in (os.path.join('commitlogs', segments), os.path.join('hints', hints)):
            assert glob.glob(os.path.join(node.get_path(), files)), 'no {} on {} when it was killed'.format(files, node.name)

    def _assert_killed_node_rows(self, node, rows, segments):
        """
        The node started after it was killed has the rows on its own, and no commit log segment of the version it ran
        before.
        """
        self._assert_rows_at_one(node, rows)
        left = glob.glob(os.path.join(node.get_path(), 'commitlogs', segments))
        assert not left, 'segments left on {} after its start: {}'.format(node.name, left)

    def _assert_alone_rows(self, node2, node3, rows):
        """
        With node1 down, node2 and node3 each have the rows on their own.
        """
        node3.stop(wait_other_notice=True)
        self._assert_rows_at_one(node2, rows)
        node3.start(wait_for_binary_proto=True)
        node2.stop(wait_other_notice=True)
        self._assert_rows_at_one(node3, rows)
        node3.stop(wait_other_notice=True)

    def _assert_rows_at_one(self, node, rows):
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t", rows, cl=ConsistencyLevel.ONE, ignore_order=True)
        session.cluster.shutdown()

    def _assert_replica_rows(self, node, vectors):
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t", [[k, k] for k in range(20)], cl=ConsistencyLevel.ONE, ignore_order=True)
        assert_one(session, "SELECT k FROM ks.t WHERE v = 15", [15], cl=ConsistencyLevel.ONE)
        if vectors:
            assert_one(session, "SELECT k FROM ks.t ORDER BY e ANN OF [1.0, 5.0] LIMIT 1", [5])
        session.cluster.shutdown()

    def _assert_lwt_rows(self, session):
        for k in range(10):
            assert_one(session, "SELECT k, v FROM ks.lwt WHERE k = {}".format(k), [k, k + 1], cl=ConsistencyLevel.SERIAL)


def create_downgrade_class(clsname, version_metas, protocol_version, extra_config=None):
    if extra_config is None:
        extra_config = (('partitioner', 'org.apache.cassandra.dht.Murmur3Partitioner'),)

    parent_classes = (TestDowngrade, DseRollbackMixin) if dse_mode_path(version_metas[1], version_metas[0]) else (TestDowngrade,)

    print("Creating downgrade test class {} ".format(clsname))
    print("  for C* versions:\n{} ".format(pprint.pformat(version_metas)))
    print("  using protocol: v{}, and parent classes: {}".format(protocol_version, [cls.__name__ for cls in parent_classes]))

    newcls = type(
            clsname,
            parent_classes,
            {'test_version_metas': version_metas, '__test__': True, 'protocol_version': protocol_version, 'extra_config': extra_config}
        )

    if clsname in globals():
        raise RuntimeError("Class by name already exists!")

    globals()[clsname] = newcls
    return newcls


logger.info("Building downgrade pairs")
for pair in build_downgrade_pairs():
    create_downgrade_class(
        'Test' + pair.name,
        [pair.starting_meta, pair.upgrade_meta],
        protocol_version=min(pair.starting_meta.max_proto_v, pair.upgrade_meta.max_proto_v),
    )
    logger.info("Created downgrade test {} for versions {}, protocol {}".format(
        pair.name,
        [m.name for m in [pair.starting_meta, pair.upgrade_meta]],
        min(pair.starting_meta.max_proto_v, pair.upgrade_meta.max_proto_v)))
