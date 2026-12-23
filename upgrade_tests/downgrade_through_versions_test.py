import glob
import logging
import operator
import os
import pprint
import pytest
import random
import re
import shutil
import time
import uuid

from collections import defaultdict
from multiprocessing import Event, Process, Queue

from cassandra import ConsistencyLevel, InvalidRequest, Unauthorized, WriteFailure, WriteTimeout
from cassandra.cluster import EXEC_PROFILE_GRAPH_DEFAULT, EXEC_PROFILE_GRAPH_SYSTEM_DEFAULT, Cluster, GraphExecutionProfile
from cassandra.concurrent import execute_concurrent
from cassandra.graph import GraphOptions
from cassandra.policies import FallthroughRetryPolicy, WhiteListRoundRobinPolicy
from cassandra.query import BatchStatement, BatchType, SimpleStatement
from ccmlib.node import NodeError, ToolError

from dtest import Runner, Tester, mk_bman_path
from tools.assertions import assert_all, assert_none, assert_not_running, assert_one
from tools.misc import generate_ssl_stores
from .dse_procedure import (DSE_6_9_STALE_VERSION_HINT_ERROR, DSE_JVM_OPTIONS, DSE_START_SCHEMA_READ_ERRORS,
                            FLUSH_OPTIONS, FLUSH_WAIT, GOSSIPING_PROPERTY_FILE_SNITCH,
                            assert_no_transaction_logs, drain_and_stop, dse_snitch_location, prepare_files_for_rollback_to_dse, repair_after_upgrade,
                            restart_after_last_rollback, restart_in_mode, rolling_table_options, set_auth_classes, set_dse_internode_ssl,
                            set_dse_location, set_dse_options, set_jvm_options, start_new_cluster, start_nodes, stop_cluster,
                            stop_dse_nodes_for_upgrade,
                            stop_nodes_for_rollback_to_dse, wait_for_dse_hints_delivered, wait_for_dse_6_hints_files_gone,
                            restore_environment, use_dse_51_jdk, wait_for_hints_delivered, wait_for_hints_files_gone)
from .upgrade_manifest import (build_downgrade_pairs,
                               CASSANDRA_6_0, CC4, CC5, DSE_5_1, DSE_6_8, DSE_6_9, DSE_FAMILIES, HCD_1, HCD_2, dse_mode_path,
                               get_cluster_class, upgrade_options)
from .upgrade_through_versions_test import (UNVERIFIED_ROWS, RollingTraffic, data_writer, data_checker, finish_rolling_writes,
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
    'uuid_sstable_identifiers_enabled',
    'sstable',
]


# why the view tests are skipped
VIEWS_REFUSED = 'the DSE modes refuse to start a node whose schema holds a materialized view'

SCHEMA_TABLES = ('keyspaces', 'tables', 'columns', 'dropped_columns', 'indexes', 'types', 'functions', 'aggregates')

# DSE gives each view its format's hidden and required columns: t_v keys on a regular base column, t_f filters on one it
# doesn't select, t2_k selects only the base key, t3_two keys on two regular base columns
VIEW_SCHEMA = [
    "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}",
    "CREATE TYPE ks.addr (street text, n int)",
    "CREATE TABLE ks.t (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))",
    "CREATE TABLE ks.t2 (k int, c int, s int static, l list<int>, u frozen<addr>, x int, y int, PRIMARY KEY (k, c))",
    "CREATE TABLE ks.t3 (k int, c int, v int, a int, PRIMARY KEY (k, c))",
    "CREATE MATERIALIZED VIEW ks.t_v AS SELECT k, c, v, a FROM ks.t WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c)",
    "CREATE MATERIALIZED VIEW ks.t_f AS SELECT k, c, a FROM ks.t WHERE k IS NOT NULL AND c IS NOT NULL AND b = 1 PRIMARY KEY (c, k)",
    "CREATE MATERIALIZED VIEW ks.t2_k AS SELECT k, c FROM ks.t2 WHERE k IS NOT NULL AND c IS NOT NULL PRIMARY KEY (c, k)",
    "CREATE MATERIALIZED VIEW ks.t3_two AS SELECT * FROM ks.t3 WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a IS NOT NULL PRIMARY KEY (k, c, v, a)",
]
# made on a DSE node started with -Dcassandra.mv.create_legacy_schema=true, as DSE 6.0 and earlier made views: t_lf
# filters on a column outside its primary key
LEGACY_VIEWS = [
    "CREATE MATERIALIZED VIEW ks.t_lt AS SELECT * FROM ks.t WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL PRIMARY KEY (v, k, c)",
    "CREATE MATERIALIZED VIEW ks.t_lf AS SELECT k, c, a FROM ks.t WHERE k IS NOT NULL AND c IS NOT NULL AND b = 1 PRIMARY KEY (c, k)",
]
# a base key's writes, in timestamp order: rows moved between view partitions, into and out of a filter, kept live by a
# hidden column only and deleted
VIEW_WRITES = [
    "INSERT INTO ks.t (k, c, v, a, b) VALUES ({k}, 1, {k}, {k}, 1) USING TIMESTAMP {ts}",
    "INSERT INTO ks.t (k, c, v, a, b) VALUES ({k}, 2, {k}, {k}, 0) USING TIMESTAMP {ts}",
    "INSERT INTO ks.t (k, c, v, a, b) VALUES ({k}, 3, 7, 7, 1) USING TIMESTAMP {ts}",
    "UPDATE ks.t USING TIMESTAMP {ts1} SET v = {moved} WHERE k = {k} AND c = 1",
    "UPDATE ks.t USING TIMESTAMP {ts1} SET b = 1 WHERE k = {k} AND c = 2",
    "DELETE a FROM ks.t USING TIMESTAMP {ts2} WHERE k = {k} AND c = 1",
    "UPDATE ks.t USING TIMESTAMP {ts2} SET b = 0 WHERE k = {k} AND c = 1",
    "UPDATE ks.t USING TTL 36000 AND TIMESTAMP {ts2} SET a = 9 WHERE k = {k} AND c = 2",
    "DELETE FROM ks.t USING TIMESTAMP {ts2} WHERE k = {k} AND c = 3",
    "INSERT INTO ks.t2 (k, c, s, l, u, x) VALUES ({k}, 1, {k}, [1, 2], {{street: 'a', n: 1}}, 1) USING TIMESTAMP {ts}",
    "UPDATE ks.t2 USING TIMESTAMP {ts1} SET l = l + [3] WHERE k = {k} AND c = 1",
    "UPDATE ks.t2 USING TIMESTAMP {ts1} SET x = 2 WHERE k = {k} AND c = 2",
    "UPDATE ks.t2 USING TIMESTAMP {ts1} SET u = {{street: 'b', n: 2}} WHERE k = {k} AND c = 3",
    "UPDATE ks.t2 USING TIMESTAMP {ts2} SET s = {moved} WHERE k = {k}",
    "DELETE l FROM ks.t2 USING TIMESTAMP {ts2} WHERE k = {k} AND c = 1",
    "UPDATE ks.t2 USING TIMESTAMP {ts2} SET x = null WHERE k = {k} AND c = 2",
    "INSERT INTO ks.t3 (k, c, v, a) VALUES ({k}, 1, {k}, {k}) USING TIMESTAMP {ts}",
    "UPDATE ks.t3 USING TIMESTAMP {ts1} SET a = {moved} WHERE k = {k} AND c = 1",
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
    saved_environment = None

    @pytest.fixture(autouse=True)
    def fixture_add_additional_log_patterns(self, fixture_dtest_setup):
        fixture_dtest_setup.ignore_log_patterns = (
            r'Can\'t send migration request: node.*is down',
            r'RejectedExecutionException.*ThreadPoolExecutor has shut down',
            r'Cannot update data center or rack from.*for live host',
            r'Invalid memtable configuration.*Falling back to default',
            r'unexpected exception caught while deserializing.*GOSSIP_SHUTDOWN',
            r'Snitch definitions.*do not define a location',
            # DSE 5.1 at its start
            r'The following nodes seems to be down',
        )
        if any(meta.family in DSE_FAMILIES for meta in self.test_version_metas or ()):
            fixture_dtest_setup.ignore_log_patterns = DSE_START_SCHEMA_READ_ERRORS

    @pytest.fixture(autouse=True)
    def fixture_restore_environment(self):
        yield
        restore_environment(self.saved_environment)

    def reinit_cluster_for_family(self, meta):
        meta_family_class = get_cluster_class(meta.family)
        if self.cluster.__class__ != meta_family_class:
            logger.info("changing cluster type to {} (from {} bc {})".format(meta_family_class, self.cluster.__class__, meta))
            self.cluster.__class__ = meta_family_class
            self.cluster._cassandra_version = self.cluster.dse_username = self.cluster.dse_password = self.cluster.opscenter = None
            set_dse_options(self.cluster, meta.family)
            return True
        return False

    def is_dse_mode_path(self):
        return dse_mode_path(self.test_version_metas[1], self.test_version_metas[0])

    def _restarts_after_last_rollback(self):
        """
        Whether the DSE nodes restart after the last rollback: on DSE 6.9, and from converged core 6.0 on DSE 6.8 too.
        """
        starting_meta, target_meta = self.test_version_metas
        return self.is_dse_mode_path() and (target_meta.family == DSE_6_9 or
                                            target_meta.family == DSE_6_8 and starting_meta.family == CASSANDRA_6_0)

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
        self.saved_environment = use_dse_51_jdk(target_meta)
        cluster.set_install_dir(version=target_meta.version)
        self.install_nodetool_legacy_parsing()
        self.fixture_dtest_setup.reinitialize_cluster_for_different_version()
        if self.is_dse_mode_path():
            cluster.set_configuration_options(FLUSH_OPTIONS)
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

        start_new_cluster(cluster)

        for i, node in enumerate(cluster.nodelist(), 1):
            setattr(self, 'node' + str(i), node)
        self.dse_location = dse_snitch_location(cluster, self.node1) if self.is_dse_mode_path() else None

        if rolling:
            self._create_schema_for_rolling()
        else:
            self._create_schema()

        self.upgrade_to_starting_version(internode_ssl=internode_ssl, writes_in_flight=False)

        self._log_current_ver(self.test_version_metas[0])

        if rolling:
            stop_writes = Event()
            traffic = RollingTraffic(cluster.nodelist())
            write_proc, verify_proc, verification_queue = self._start_continuous_write_and_verify(stop_writes, wait_for_rowcount=UNVERIFIED_ROWS,
                                                                                                  traffic=traffic)

            # downgrade one node at a time
            target_meta = self.test_version_metas[1]
            for num, node in enumerate(self.cluster.nodelist()):
                traffic.wait_for_requests(self)

                self.downgrade_to_version(target_meta, partial=True, nodes=(node,), internode_ssl=internode_ssl)

                logger.debug(str(self.fixture_dtest_setup.subprocs))
                self._check_on_subprocs(self.fixture_dtest_setup.subprocs)
                logger.debug('Successfully downgraded %d of %d nodes to %s' %
                      (num + 1, len(self.cluster.nodelist()), target_meta.version))

            self.cluster.set_install_dir(version=target_meta.version)
            self.install_nodetool_legacy_parsing()
            self.fixture_dtest_setup.reinitialize_cluster_for_different_version()
            if self._restarts_after_last_rollback():
                restart_after_last_rollback(self.cluster, self.cluster.nodelist())
                self._check_on_subprocs(self.fixture_dtest_setup.subprocs)

            traffic.wait_for_requests(self)
            finish_rolling_writes(self, stop_writes, write_proc, verify_proc, verification_queue)
        else:
            # parallel downgrade
            self._write_values()
            self._increment_counters()

            target_meta = self.test_version_metas[1]
            self.downgrade_to_version(target_meta, internode_ssl=internode_ssl)
            self.cluster.set_install_dir(version=target_meta.version)
            self.install_nodetool_legacy_parsing()
            self.fixture_dtest_setup.reinitialize_cluster_for_different_version()
            if self._restarts_after_last_rollback():
                # the data as rolled back, before the repair
                self._check_values()
                self._check_counters()
                restart_after_last_rollback(self.cluster, self.cluster.nodelist(), writes_in_flight=False)

            self._check_values()
            self._check_counters()
            self._check_select_count()

            # write more data on the downgraded version and verify
            self._write_values()
            self._check_values()

        stop_cluster(cluster)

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
                for node in nodes:
                    prepare_files_for_rollback_to_dse(node, version_meta.family)
        elif to_dse:
            logger.debug('Shutting down nodes: ' + ', '.join(node.name for node in nodes))
            stop_nodes_for_rollback_to_dse(nodes, version_meta.family, writes_in_flight=partial, wait_other_notice=False)
        else:
            for node in nodes:
                logger.debug('Flushing node: ' + node.name)
                node.nodetool('flush')
            logger.debug('Shutting down nodes: ' + ', '.join(node.name for node in nodes))
            drain_and_stop(nodes, wait_other_notice=False)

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
        start_nodes(nodes, jvm_args=['-Dcassandra.disable_max_protocol_auto_override=true'], **(start_args or {}))

    def upgrade_to_starting_version(self, internode_ssl=False, nodes=None, killed=False, start=True, writes_in_flight=True):
        """
        Upgrades the nodes (all by default), a node at a time, to the version the cluster is rolled back from. With
        *killed*, the nodes were killed and are started on that version as they are, with no drain and no file moved.
        Without *start*, the nodes are set up on that version and left stopped. Without *writes_in_flight*, no write
        before this can still leave a hint.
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
                else:
                    stop_dse_nodes_for_upgrade([node], dse_mode=True, writes_in_flight=writes_in_flight, wait_other_notice=False)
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
                # the DSE mode listens on ssl_storage_port without the legacy option, which DSE 6.9's configuration sets
                if internode_ssl:
                    node.set_configuration_options({'server_encryption_options': {'enabled': True, 'enable_legacy_ssl_storage_port': False}})
                set_dse_location(node, self.dse_location)
                set_auth_classes(self.cluster, node)
            if start:
                logger.debug('Starting %s on %s' % (node.name, starting_meta.version))
                # with every other node down, a node killed on DSE 5.1 waits 45 seconds for them on converged core 6.0, and
                # as long again for those the commit log replay adds to system.peers
                binary_timeout = 180 if killed and starting_meta.family == CASSANDRA_6_0 else True
                node.start(wait_other_notice=400, wait_for_binary_proto=binary_timeout)

    def _prune_config_for_downgrade(self, node, target_meta):
        """
        Remove config options from node's cassandra.yaml that the target version doesn't understand.
        """
        if self.is_dse_mode_path():
            node.set_configuration_options({opt: None for opt in DSE_ROLLBACK_OPTIONS_TO_PRUNE}, delete_empty=True)
            set_jvm_options([node], *DSE_JVM_OPTIONS)
            set_auth_classes(self.cluster, node)
            return
        for opt in CC5_CONFIG_OPTIONS_TO_PRUNE:
            node.set_configuration_options({opt: None})

    def _check_on_subprocs(self, subprocs):
        subproc_statuses = [s.is_alive() for s in subprocs]
        if not all(subproc_statuses):
            message = "A subprocess has terminated early. Subprocess statuses: "
            for s in subprocs:
                message += "{name} (is_alive: {aliveness}, exitCode: {exitCode}), ".format(name=s.name, aliveness=s.is_alive(), exitCode=s.exitcode)
            message += "attempting to terminate remaining subprocesses now."
            self.fixture_dtest_setup.stop_subprocs()
            raise RuntimeError(message)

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
        session.execute('CREATE TABLE cf ( k uuid PRIMARY KEY, v uuid )' + rolling_table_options(self.test_version_metas[1].family))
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
            session.execute(SimpleStatement("UPDATE cf SET v='%d' WHERE k=%d" % (x, x), consistency_level=ConsistencyLevel.ALL))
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

    def _start_continuous_write_and_verify(self, stop_writes, wait_for_rowcount=0, max_wait_s=600, traffic=None):
        to_verify_queue = Queue(UNVERIFIED_ROWS)
        verification_done_queue = Queue(maxsize=500)

        writer = Process(name="data_writer", target=data_writer, args=(self, to_verify_queue, verification_done_queue, 25, stop_writes, traffic))
        writer.daemon = True
        self.fixture_dtest_setup.subprocs.append(writer)
        writer.start()

        if wait_for_rowcount > 0:
            self._wait_until_queue_condition('rows written (but not verified)', to_verify_queue, operator.ge, wait_for_rowcount, max_wait_s=max_wait_s)

        verifier = Process(name="data_checker", target=data_checker, args=(self, to_verify_queue, verification_done_queue, traffic))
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

        keys = [(random.choice(list(self.expected_counts.keys())), random.randint(1, 10)) for i in range(opcount)]
        queries = ((SimpleStatement(update_counter_query.format(key1=key1, key2=key2), consistency_level=ConsistencyLevel.ALL), None)
                   for key1, key2 in keys)

        fail_count = 0

        for (key1, key2), (success, result) in zip(keys, execute_concurrent(session, queries, concurrency=50, raise_on_first_error=False)):
            if success:
                self.expected_counts[key1][key2] += 1
            elif isinstance(result, WriteTimeout):
                fail_count += 1
            else:
                raise result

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
    # the commit log segments and hints files DSE writes, and those the node writes in the DSE mode
    DSE_SEGMENTS, DSE_HINTS = 'CommitLog-680-*', '*-v1.hints'
    MODE_SEGMENTS, MODE_HINTS = 'CommitLog-6-*', '*-1.hints'
    INDEX_ON_V = "CREATE CUSTOM INDEX ON ks.t (v) USING 'StorageAttachedIndex'"

    def test_rollback_with_paxos_batches_hints_and_indexes(self):
        """
        A node in the DSE mode coordinates LWTs, a logged batch and writes to SAI indexed columns while one DSE replica
        is down, delivers the hints it holds for it, and is rolled back to DSE.
        While it runs in the mode, the DSE nodes take no state change of it after its start, and SAI queries at ALL
        return the rows through every node. Through the DSE nodes after the rollback, reads at ALL, index queries
        and SERIAL reads return the rows; after the ordered restart DSE 6.9 needs, repair succeeds and the queries work
        without DSE's JVM options; the replica that was down has the hinted rows on its own; the rolled back node keeps its
        Paxos state, and its own sstables and index files answer the reads and queries.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        node1, node2, node3 = self._start_dse_nodes()

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.lwt (k int PRIMARY KEY, v int)")
        session.execute("CREATE KEYSPACE repaired WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE repaired.t (k int PRIMARY KEY)")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
        session.execute(self.INDEX_ON_V)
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
        insert = "INSERT INTO ks.t (k, v) VALUES (%s, %s)"
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        for k in range(10):
            batch.add(SimpleStatement(insert), (k, k))
        session.execute(batch)
        for k in range(10, 20):
            session.execute(SimpleStatement(insert, consistency_level=ConsistencyLevel.QUORUM), (k, k))
        session.cluster.shutdown()

        # the replica that was down, alone, before any read through several replicas can repair it
        node3.start(wait_for_binary_proto=True)
        wait_for_hints_delivered(node1)
        # DSE takes every gossiped state as a change, so the node in the DSE mode sends it only newer ones
        assert not node2.grep_log(jump, from_mark=mark)
        node2.stop(wait_other_notice=True)
        node1.stop(wait_other_notice=True)
        self._assert_replica_rows(node3)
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
        self._assert_replica_rows(node1)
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
            self._assert_lwt_rows(session)
            session.cluster.shutdown()

        if self._restarts_after_last_rollback():
            restart_after_last_rollback(self.cluster, [node1])
        elif target_meta.family == DSE_5_1:
            node2.nodetool('repair repaired')
        for node in (node1, node2, node3):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            assert_one(session, "SELECT k FROM ks.t WHERE v = 15", [15], cl=ConsistencyLevel.ALL)
            session.cluster.shutdown()

    def test_upgrade_and_rollback_of_killed_node(self):
        """
        A DSE node holding unflushed writes and hints for the two other replicas, which are down, is killed and started in
        the DSE mode, with no drain and its commit log segments and hints files left in place: it has the writes on its
        own, keeps none of DSE's segments, and delivers DSE's hints. Killed in the same state in the mode and rolled back
        to DSE, it has every write on its own, keeps none of the mode's segments, and DSE delivers the mode's hints. Each
        replica then has every row on its own.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        node1, node2, node3 = self._start_dse_nodes()

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int, c int, v text, PRIMARY KEY (k, c))")
        for k in (100, 200):
            session.execute(SimpleStatement("INSERT INTO ks.t (k, c, v) VALUES ({}, 0, 'deleted')".format(k), consistency_level=ConsistencyLevel.ALL))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        segments = self._write_and_kill(node1, (node2, node3), range(0, 10), 100, self.DSE_SEGMENTS, self.DSE_HINTS)
        self.upgrade_to_starting_version(nodes=[node1], killed=True)
        rows = [[k, 'v{}'.format(k)] for k in range(10)] + [[200, 'deleted']]
        self._assert_killed_node_rows(node1, rows, segments)
        node2.start(wait_for_binary_proto=True)
        node3.start(wait_for_binary_proto=True)
        wait_for_hints_files_gone(node1, self.DSE_HINTS)
        node1.stop(wait_other_notice=True)
        self._assert_alone_rows(node2, node3, rows)

        node1.start(wait_for_binary_proto=True)
        segments = self._write_and_kill(node1, (), range(10, 20), 200, self.MODE_SEGMENTS, self.MODE_HINTS)
        self._roll_back_killed_node(node1, target_meta)
        rows = [[k, 'v{}'.format(k)] for k in range(20)]
        self._assert_killed_node_rows(node1, rows, segments)
        node2.start(wait_for_binary_proto=True)
        node3.start(wait_for_binary_proto=True)
        wait_for_hints_files_gone(node1, self.MODE_HINTS)
        node1.stop(wait_other_notice=True)
        self._assert_alone_rows(node2, node3, rows)

    def test_writes_while_a_dse_node_restarts(self):
        """
        A DSE node restarts next to two nodes in the DSE mode that serve writes at ONE and reads at QUORUM: none of them
        fails, and the DSE node has every write on its own once their hints are delivered, those made while its status
        was hibernate too.
        """
        self.prepare()
        node1, node2, node3 = self._start_dse_nodes()
        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
        session.execute("CREATE TABLE ks.known (k int PRIMARY KEY, v int)")
        session.cluster.control_connection.wait_for_schema_agreement()
        session.execute(SimpleStatement("INSERT INTO ks.known (k, v) VALUES (1, 1)", consistency_level=ConsistencyLevel.ALL))
        session.cluster.shutdown()
        # node2 stays on DSE: on 127.0.0.1 DSE doesn't wait for gossip to settle, and hardly hibernates
        upgraded = [node1, node3]
        self.upgrade_to_starting_version(nodes=upgraded)

        sessions = [self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version,
                                                          retry_policy=FallthroughRetryPolicy(), request_timeout=20)
                    for node in upgraded]
        insert = SimpleStatement("INSERT INTO ks.t (k, v) VALUES (%s, %s)", consistency_level=ConsistencyLevel.ONE)
        written = []

        def write(k):
            sessions[k % 2].execute(insert, (k, k))
            written.append(k)
            assert_one(sessions[k % 2], "SELECT k, v FROM ks.known WHERE k = 1", [1, 1], cl=ConsistencyLevel.QUORUM)
            time.sleep(0.01)

        normal = 'Node /{}:7000 state jump to NORMAL'.format(node2.address())
        if self.test_version_metas[0].family == CASSANDRA_6_0:
            # converged core 6.0 doesn't log the status of a DSE node, but marks it up once it no longer hibernates
            normal = 'InetAddress /{}:7000 is now UP'.format(node2.address())
        writer = Runner(write)
        writer.start()
        try:
            node2.stop(wait_other_notice=True)
            marks = [(node, node.mark_log(), node.mark_log(filename='debug.log')) for node in upgraded]
            mark = node2.mark_log()
            node2.start(wait_other_notice=False, wait_for_binary_proto=False)
            for node, _, debug_mark in marks:
                node.watch_log_for('Not marking /{}:7000 alive due to dead state'.format(node2.address()), from_mark=debug_mark,
                                   filename='debug.log')
            hibernating = len(written)
            time.sleep(5)
            while_hibernating = len(written) - hibernating
            for node, system_mark, _ in marks:
                assert not node.grep_log(normal, from_mark=system_mark), 'node2 hibernated for less than 5 s on ' + node.name
            # the writes alternate between the two nodes, and the first may have started before
            assert while_hibernating > 2, 'no writes through both nodes while node2 was hibernating'
            for node, system_mark, _ in marks:
                node.watch_log_for(normal, from_mark=system_mark)
            node2.wait_for_binary_interface(from_mark=mark)
            # writes the restarted node takes itself
            time.sleep(10)
        finally:
            writer.stop()
        for session in sessions:
            session.cluster.shutdown()
        logger.info('{} writes, {} of them in 5 s while node2 was hibernating'.format(len(written), while_hibernating))

        for node, system_mark, _ in marks:
            node.watch_log_for('Finished hinted handoff of file', from_mark=system_mark, timeout=120)
        # the last hint is on disk after the write timeout (15 s), its check (2.5 s) and the flush of the hints (1 s)
        time.sleep(25)
        for node in upgraded:
            wait_for_hints_files_gone(node, '*.hints')
        for node in upgraded:
            node.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        rows = set((row.k, row.v) for row in session.execute(SimpleStatement("SELECT k, v FROM ks.t", consistency_level=ConsistencyLevel.ONE)))
        session.cluster.shutdown()
        lost = [k for k in written if (k, k) not in rows]
        assert not lost, '{} of {} writes are missing on node2, the first {} and the last {}'.format(len(lost), len(written), lost[0], lost[-1])

    @pytest.mark.skip(reason=VIEWS_REFUSED)
    def test_two_key_view_writes_of_killed_nodes(self):
        """
        An update of a base row without one of the two regular base columns in the key of a view of DSE's format, which
        DSE fails after writing it to its commit log: a DSE node killed with it in its commit log, started in the DSE
        mode, applies it. A node killed in the DSE mode after it applied such an update, started in the mode again and
        drained, keeps it on DSE.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        cluster = self.cluster
        cluster.populate(1)
        node1 = cluster.nodelist()[0]
        set_jvm_options([node1], *DSE_JVM_OPTIONS)
        node1.start(use_jna=True, wait_for_binary_proto=True)
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        session.execute("CREATE TABLE ks.t (k int, c int, v int, a int, b int, PRIMARY KEY (k, c))")
        session.execute("CREATE MATERIALIZED VIEW ks.t_two AS SELECT k, c, v, a FROM ks.t "
                        "WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL AND a IS NOT NULL PRIMARY KEY (k, c, v, a)")
        session.execute("INSERT INTO ks.t (k, c, v, a, b) VALUES (0, 0, 1, 1, 1)")
        session.execute("INSERT INTO ks.t (k, c, v, b) VALUES (1, 0, 1, 1)")
        with pytest.raises(WriteFailure):
            session.execute("UPDATE ks.t SET v = 2 WHERE k = 1 AND c = 0")
        session.cluster.shutdown()
        self._kill_after_commit_log_sync(node1)

        self.upgrade_to_starting_version(nodes=[node1], killed=True)
        self._assert_two_key_rows(node1, [[0, 0, 1, 1], [1, 0, 2, None]])
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("INSERT INTO ks.t (k, c, v, b) VALUES (2, 0, 1, 1)")
        session.execute("UPDATE ks.t SET v = 2 WHERE k = 2 AND c = 0")
        session.cluster.shutdown()
        self._kill_after_commit_log_sync(node1)

        node1.start(wait_for_binary_proto=True)
        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,))
        self._assert_two_key_rows(node1, [[0, 0, 1, 1], [1, 0, 2, None], [2, 0, 2, None]])
        self.fixture_dtest_setup.ignore_log_patterns = tuple(self.fixture_dtest_setup.ignore_log_patterns) + (
            r'Unknown exception caught while attempting to update MaterializedView',
            r'Unexpected error during execution of request WRITES\.WRITE')

    def _roll_back_killed_node(self, node, target_meta):
        """
        Rolls back a node killed in the DSE mode: DSE 6 starts on the files it left.
        """
        self.downgrade_to_version(target_meta, partial=True, nodes=(node,), killed=True)

    def _kill_after_commit_log_sync(self, node):
        # the periodic commit log sync
        time.sleep(FLUSH_WAIT)
        node.stop(gently=False)

    def _assert_two_key_rows(self, node, rows):
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, c, v, a FROM ks.t", rows, ignore_order=True)
        assert_all(session, "SELECT k, c, v, a FROM ks.t_two", [row for row in rows if row[3] is not None], ignore_order=True)
        session.cluster.shutdown()

    @pytest.mark.timeout(3600)
    def test_upgrade_refused_with_search_index(self):
        """
        A node with a DSE Search index doesn't start in the DSE mode, and names the index. Back on DSE, Search queries
        through the node return the rows.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        mode = upgrade_options(target_meta, self.test_version_metas[0])['storage_compatibility_mode']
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
        self.fixture_dtest_setup.ignore_log_patterns = ('refuses starting with DSE features',)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v text)")
        session.execute("CREATE SEARCH INDEX ON ks.t", timeout=300)
        for k in range(10):
            session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, 'a{}')".format(k, k), consistency_level=ConsistencyLevel.ALL))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1], start=False)
        refusal = self._assert_start_refused(node1, "storage_compatibility_mode {} refuses starting with DSE features".format(mode))
        self._assert_traces(refusal, ['search index ks.t.ks_t_solr_query_index'])

        mark = node1.mark_log()
        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,), killed=True, start_args=start_args)
        node1.watch_log_for('DSE startup complete', from_mark=mark, timeout=300)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t WHERE solr_query = '*:*'", [[k, 'a{}'.format(k)] for k in range(10)],
                   cl=ConsistencyLevel.ONE, ignore_order=True)
        session.cluster.shutdown()

    def test_operations_refused_in_dse_mode(self):
        """
        A node in the DSE mode refuses repair, decommission, move, removenode, rebuild, resetlocalschema, the import of
        the sstables of a DSE node, a schema change and sstableloader streams, and a new node in the DSE mode doesn't
        bootstrap or replace a node.
        """
        self.prepare()
        mode = upgrade_options(self.test_version_metas[1], self.test_version_metas[0])['storage_compatibility_mode']
        node1, node2, node3 = self._start_dse_nodes()
        refusal = 'storage_compatibility_mode {} refuses {{}}: it is not available while the upgrade from DSE is in progress'.format(mode)
        self.fixture_dtest_setup.ignore_log_patterns = ('it is not available while the upgrade from DSE is in progress',
                                                        'DSE nodes, or nodes in a DSE storage_compatibility_mode, are in the cluster')

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
        self._write_tables(session, ('t',), range(10))
        session.cluster.shutdown()
        # the sstables of a DSE node
        node2.flush()
        exported = os.path.join(node2.get_path(), 'exported', 'ks', 't')
        os.makedirs(exported)
        for data in node2.get_sstables('ks', 't'):
            for component in glob.glob(data[:-len('Data.db')] + '*'):
                shutil.copy(component, exported)

        self.upgrade_to_starting_version(nodes=[node1])
        refused = [('repair -full ks', 'repair'), ('decommission', 'decommission'), ('move 0', 'move'),
                   ('removenode ' + self._host_id(node3), 'removenode'), ('rebuild', 'rebuild'),
                   ('resetlocalschema', 'resetlocalschema'), ('import ks t ' + exported, 'import')]
        for command, operation in refused:
            with pytest.raises(ToolError, match=re.escape(refusal.format(operation))):
                node1.nodetool(command)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        with pytest.raises(InvalidRequest, match=re.escape(refusal.format('schema change'))):
            session.execute("CREATE TABLE ks.u (k int PRIMARY KEY)")
        session.cluster.shutdown()

        mark = node1.mark_log()
        with pytest.raises(ToolError):
            node1.bulkload(['-v', '-i', '{},{}'.format(node2.address(), node3.address()), exported])
        node1.watch_log_for('Refusing the stream .*' + re.escape(refusal.format('bulk load')), from_mark=mark, timeout=60)

        # converged core 6.0 refuses a new node by the nodes that answer it, before the refusal of the mode
        cc6_refusal = None
        if self.test_version_metas[0].family == CASSANDRA_6_0:
            cc6_refusal = 'no node joins or is replaced until every node runs this release'
        node4 = self._new_node_in_dse_mode(node1, 'node4', '127.0.0.4')
        self._assert_start_refused(node4, cc6_refusal or refusal.format('bootstrapping a new node'))

        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        node5 = self._new_node_in_dse_mode(node1, 'node5', '127.0.0.5')
        self._assert_start_refused(node5, cc6_refusal or refusal.format('replacing a node'),
                                   jvm_args=['-Dcassandra.replace_address_first_boot=' + node3.address()])

    @pytest.mark.timeout(3000)
    def test_upgrade_refused_with_graph_analytics_dsefs_and_advanced_replication(self):
        """
        While a DSE node runs Graph and, from DSE 6, Analytics, DSEFS and Advanced Replication, a node doesn't start in
        the DSE mode with the keyspaces they made, and names them. Back on DSE, the graphs answer.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        mode = upgrade_options(target_meta, self.test_version_metas[0])['storage_compatibility_mode']
        # DSE 6.8 runs Graph and Analytics only on Java 8
        start_args = {} if target_meta.family == DSE_6_9 else {'jvm_version': 8}
        cluster = self.cluster
        # DSE's own snitch names a node's data center after its workloads
        cluster.set_configuration_options({'endpoint_snitch': GOSSIPING_PROPERTY_FILE_SNITCH})
        cluster.populate(3)
        node1, node2, node3 = cluster.nodelist()
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        node2.set_workloads(self.FEATURE_WORKLOADS)
        if self.ADVANCED_REPLICATION:
            # Advanced Replication runs only with CDC on
            node2.set_configuration_options({'cdc_enabled': True})
            node2.set_dse_configuration_options({'advanced_replication_options': {'enabled': True,
                                                                                  'advanced_replication_directory': os.path.join(node2.get_path(), 'advrep')}})
        for node in cluster.nodelist():
            node.start(use_jna=True, wait_for_binary_proto=True, **(start_args if node is node2 else {}))
        node2.watch_log_for('DSE startup complete', timeout=300)
        self.dse_location = dse_snitch_location(cluster, node1)
        # Analytics polls its leases, and its worker its master, on node2 while the other nodes restart
        self.fixture_dtest_setup.ignore_log_patterns = ('refuses starting with DSE features', 'Exception while polling lease',
                                                        'Connection to master failed')

        self._create_graphs(node2)

        self.upgrade_to_starting_version(nodes=[node1], start=False)
        refusal = self._assert_start_refused(node1, "storage_compatibility_mode {} refuses starting with DSE features".format(mode))
        self._assert_traces(refusal, self.FEATURE_TRACES)
        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,), killed=True)
        self._assert_graphs(node2)

    # DSE Graph takes a replication factor up to the number of nodes it counts as available, which can be 1
    GRAPH_REPLICATION = "{'class': 'SimpleStrategy', 'replication_factor': 1}"
    # the graphs the DSE release makes: a classic graph, and a Core graph
    GRAPHS = ('classic', 'core')
    # the workloads node2 runs, with or without Advanced Replication, and the keyspaces they make that a node in the DSE
    # mode names in its refusal to start
    FEATURE_WORKLOADS = ['graph', 'spark', 'dsefs']
    ADVANCED_REPLICATION = True
    FEATURE_TRACES = ['graph keyspace core', 'keyspace dse_analytics', 'keyspace HiveMetaStore', 'keyspace dsefs', 'keyspace dse_advrep']

    @staticmethod
    def _host_id(node):
        return re.search(r'^ID\s*:\s*(\S+)', node.nodetool('info')[0], re.M).group(1)

    def _graph_session(self, node, graph):
        # only the node runs Graph
        only_node = WhiteListRoundRobinPolicy([node.address()])
        profiles = {EXEC_PROFILE_GRAPH_DEFAULT: GraphExecutionProfile(graph_options=GraphOptions(graph_name=graph), load_balancing_policy=only_node,
                                                                      request_timeout=300),
                    EXEC_PROFILE_GRAPH_SYSTEM_DEFAULT: GraphExecutionProfile(load_balancing_policy=only_node, request_timeout=300)}
        cluster = Cluster([node.address()], execution_profiles=profiles, connect_timeout=60, control_connection_timeout=60)
        session = cluster.connect()
        # a new driver can still be connecting to a node that just started, and until then refuses requests to it
        deadline = time.time() + 120
        while not any(host.address == node.address() and host.is_up for host in session.get_pool_state()):
            assert time.time() < deadline, 'the driver has no connection to {}'.format(node.name)
            time.sleep(1)
        return session

    def _create_graphs(self, node):
        """
        Creates, through a DSE node running Graph, the graphs of GRAPHS, each with five vertices.
        """
        session = self._graph_session(node, 'classic')
        # DSE 5.1 has only classic graphs, made with its default replication
        create = ('system.graph("classic").replication("{0}").systemReplication("{0}").engine(Classic).create()'.format(self.GRAPH_REPLICATION)
                  if 'core' in self.GRAPHS else 'system.graph("classic").create()')
        session.execute_graph(create, execution_profile=EXEC_PROFILE_GRAPH_SYSTEM_DEFAULT)
        session.execute_graph("schema.config().option('graph.schema_mode').set('Development')")
        for i in range(5):
            session.execute_graph("g.addV('person').property('name', 'p{}')".format(i))
        session.cluster.shutdown()
        if 'core' not in self.GRAPHS:
            return

        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE core WITH replication = {} AND graph_engine = 'Core'".format(self.GRAPH_REPLICATION))
        session.execute("CREATE TABLE core.person (name text PRIMARY KEY) WITH VERTEX LABEL person")
        for i in range(5):
            session.execute(SimpleStatement("INSERT INTO core.person (name) VALUES ('p{}')".format(i), consistency_level=ConsistencyLevel.ALL))
        session.cluster.shutdown()

    def _assert_graphs(self, node):
        for graph in self.GRAPHS:
            session = self._graph_session(node, graph)
            count = session.execute_graph("g.V().hasLabel('person').count()").one()
            assert getattr(count, 'value', count) == 5, graph
            session.cluster.shutdown()

    def _start_dse_nodes(self):
        """
        Starts three DSE nodes with DSE's JVM options, and returns them.
        """
        cluster = self.cluster
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        start_new_cluster(cluster)
        self.dse_location = dse_snitch_location(cluster, cluster.nodelist()[0])
        return cluster.nodelist()

    def _new_node_in_dse_mode(self, seed, name, address):
        """
        A node of the version the cluster is rolled back from, in the DSE mode, which bootstraps from `seed`.
        """
        starting_meta, target_meta = self.test_version_metas
        node = self.cluster.create_node(name, True, None, (address, 7000), str(7000 + 100 * int(name[4:])), '0', None,
                                        save=False, binary_interface=(address, 9042))
        node.set_install_dir(version=starting_meta.version)
        self.cluster.add(node, False)
        self.install_legacy_parsing(node)
        node.set_configuration_options(upgrade_options(target_meta, starting_meta))
        node.set_configuration_options({'seed_provider': [{'class_name': 'org.apache.cassandra.locator.SimpleSeedProvider',
                                                           'parameters': [{'seeds': seed.address()}]}]})
        set_dse_location(node, self.dse_location)
        set_auth_classes(self.cluster, node)
        return node

    def _assert_start_refused(self, node, refusal, jvm_args=None):
        """
        Starts the node, and checks that it logs `refusal` and stops. Returns the line of the refusal.
        """
        mark = node.mark_log()
        try:
            node.start(wait_other_notice=False, wait_for_binary_proto=False, jvm_args=jvm_args or [])
        except NodeError:
            # the node can exit before ccm sees it running
            pass
        line, _ = node.watch_log_for(re.escape(refusal), from_mark=mark, timeout=300)
        assert_not_running(node)
        return line

    @staticmethod
    def _assert_traces(refusal, traces):
        """
        The list of what a refusal found holds each of `traces`.
        """
        found = refusal[refusal.index('; found: [') + len('; found: '):]
        missing = [trace for trace in traces if not re.search(r'(?:^\[|, ){}(?:, |\])'.format(re.escape(trace)), found)]
        assert not missing, '{} not in {}'.format(missing, refusal)

    def _write_tables(self, session, tables, keys):
        for table in tables:
            for k in keys:
                session.execute(SimpleStatement("INSERT INTO ks.{} (k, v) VALUES ({}, {})".format(table, k, k), consistency_level=ConsistencyLevel.ALL))

    def _write_and_kill(self, node, others, keys, deleted, segments, hints):
        """
        Writes rows at ONE through `node` once `others` are down, and kills it once its commit log and hints are synced:
        it leaves commit log segments and hints files named as `segments` and `hints`. Returns the segments.
        """
        for other in others:
            other.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        for k in keys:
            session.execute(SimpleStatement("INSERT INTO ks.t (k, c, v) VALUES ({}, 0, 'v{}')".format(k, k), consistency_level=ConsistencyLevel.ONE))
        session.execute(SimpleStatement("DELETE FROM ks.t WHERE k = {}".format(deleted), consistency_level=ConsistencyLevel.ONE))
        session.cluster.shutdown()
        # the periodic commit log sync and hints flush: with the other replicas down, each write left its hints at once
        time.sleep(FLUSH_WAIT)
        node.stop(gently=False)
        for files in (os.path.join('commitlogs', segments), os.path.join('hints', hints)):
            assert glob.glob(os.path.join(node.get_path(), files)), 'no {} on {} when it was killed'.format(files, node.name)
        return glob.glob(os.path.join(node.get_path(), 'commitlogs', segments))

    def _assert_killed_node_rows(self, node, rows, segments):
        """
        The node started after it was killed has the rows on its own, and none of the commit log segments it left.
        """
        self._assert_rows_at_one(node, rows)
        left = [segment for segment in segments if os.path.exists(segment)]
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

    def _assert_replica_rows(self, node):
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t", [[k, k] for k in range(20)], cl=ConsistencyLevel.ONE, ignore_order=True)
        assert_one(session, "SELECT k FROM ks.t WHERE v = 15", [15], cl=ConsistencyLevel.ONE)
        session.cluster.shutdown()

    def test_rollback_after_truncate(self):
        """
        A node in the DSE mode keeps a logged batch that a DSE node stored in its batchlog, and misses a write that a DSE
        node hints to it; the tables are truncated through the node in the mode and through a DSE node, and the node is
        rolled back. DSE skips what predates the truncation: the batch's mutation and the hints; the same for tables that
        weren't truncated is applied.
        The batch's other table is in a keyspace whose one replica, a DSE node, is down during the batch and gets no hint,
        so that its row comes only from DSE's replay.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        node1, node2, node3 = self._start_dse_nodes()

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE KEYSPACE ks_one WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        for table in ('ks.batched', 'ks_one.batched_kept', 'ks.hint', 'ks.hint_kept'):
            session.execute("CREATE TABLE {} (k int PRIMARY KEY, v int)".format(table))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        node1.stop(wait_other_notice=True)
        node1.byteman_port = '4100'
        node1.update_startup_byteman_script(mk_bman_path('dse_rollback/keep_batch.btm'))
        node1.start(wait_other_notice=True, wait_for_binary_proto=True)
        kept = next(k for k in range(100) if self._replicas(node2, 'ks_one', 'batched_kept', k) == [node3.address()])

        # node 2 holds its hints, for node 3 here and for node 1 below; with node 3 down, it stores the batch in node 1's
        # batchlog only (a partition in each table: a single partition batch skips the batchlog)
        node2.nodetool('pausehandoff')
        node3.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.ANY)
        batch.add(SimpleStatement("INSERT INTO ks.batched (k, v) VALUES (1, 1)"))
        batch.add(SimpleStatement("INSERT INTO ks_one.batched_kept (k, v) VALUES ({}, 1)".format(kept)))
        session.execute(batch)
        session.cluster.shutdown()
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_one(session, "SELECT count(*) FROM system.batches", [1])
        session.cluster.shutdown()
        node3.start(wait_other_notice=True, wait_for_binary_proto=True)
        session = self.patient_exclusive_cql_connection(node3, protocol_version=self.protocol_version)
        assert_none(session, "SELECT * FROM ks_one.batched_kept")
        session.cluster.shutdown()

        node1.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        for table in ('hint', 'hint_kept'):
            session.execute(SimpleStatement("INSERT INTO ks.{} (k, v) VALUES (1, 1)".format(table), consistency_level=ConsistencyLevel.ONE))
        session.cluster.shutdown()
        node1.start(wait_other_notice=True, wait_for_binary_proto=True)

        for node, tables in ((node1, ('batched',)), (node2, ('hint',))):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            for table in tables:
                session.execute("TRUNCATE ks." + table)
                assert_none(session, "SELECT * FROM ks." + table, cl=ConsistencyLevel.ALL)
            session.cluster.shutdown()

        node1.byteman_port = '0'
        node1.byteman_startup_script = None
        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,))
        node1.nodetool('replaybatchlog')
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_one(session, "SELECT k, v FROM ks_one.batched_kept", [kept, 1])
        assert_none(session, "SELECT * FROM system.batches")
        session.cluster.shutdown()

        # a restart resumes the delivery of hints
        node2.stop(wait_other_notice=True)
        node2.start(wait_other_notice=True, wait_for_binary_proto=True)
        wait_for_dse_hints_delivered(node2)
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        for table in ('ks.batched', 'ks.hint'):
            assert_none(session, "SELECT * FROM " + table, cl=ConsistencyLevel.ONE)
        assert_one(session, "SELECT k, v FROM ks.hint_kept", [1, 1], cl=ConsistencyLevel.ONE)

    def test_rollback_of_killed_node_after_truncate(self):
        """
        A node in the DSE mode logs writes to a table before and after a TRUNCATE, in a commit log segment that writes
        to another table keep, and is killed and started on DSE. DSE replays the segment but for the writes to the
        truncated table from before the truncation.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        node1, node2, node3 = self._start_dse_nodes()

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        for table in ('ks.truncated', 'ks.kept'):
            session.execute("CREATE TABLE {} (k int PRIMARY KEY, v int)".format(table))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1], writes_in_flight=False)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        for k in range(10):
            for table in ('ks.truncated', 'ks.kept'):
                session.execute(SimpleStatement("INSERT INTO {} (k, v) VALUES ({}, {})".format(table, k, k), consistency_level=ConsistencyLevel.ALL))
        session.execute("TRUNCATE ks.truncated")
        for table in ('ks.truncated', 'ks.kept'):
            session.execute(SimpleStatement("INSERT INTO {} (k, v) VALUES (10, 10)".format(table), consistency_level=ConsistencyLevel.ALL))
        session.cluster.shutdown()
        # the periodic commit log sync; every replica has each write, so none leaves a hint
        time.sleep(FLUSH_WAIT)
        node1.stop(gently=False)
        # ks.kept wasn't flushed, so its rows, and the segment with the writes from before the truncation, stay
        flushed = glob.glob(os.path.join(node1.get_path(), 'data*', 'ks', 'kept-*', '*-Data.db'))
        assert not flushed, 'ks.kept flushed on node1: {}'.format(flushed)

        node2.stop(gently=False)
        node3.stop(gently=False)
        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,), killed=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_one(session, "SELECT k, v FROM ks.truncated", [10, 10], cl=ConsistencyLevel.ONE)
        assert_all(session, "SELECT k, v FROM ks.kept", [[k, k] for k in range(11)], cl=ConsistencyLevel.ONE, ignore_order=True)
        session.cluster.shutdown()

    @staticmethod
    def _replicas(node, keyspace, table, key):
        out = node.nodetool('getendpoints {} {} {}'.format(keyspace, table, key))[0]
        return [line.strip().lstrip('/').split(':')[0] for line in out.splitlines() if line.strip()]

    def _assert_lwt_rows(self, session):
        for k in range(10):
            assert_one(session, "SELECT k, v FROM ks.lwt WHERE k = {}".format(k), [k, k + 1], cl=ConsistencyLevel.SERIAL)

    def test_rollback_with_dse_roles_and_grants(self):
        """
        With DSE's internal authentication and authorization, the roles and grants DSE made apply on a node in the DSE
        mode, which refuses role and permission changes, and on DSE after the node is rolled back.
        """
        self.prepare()
        mode = upgrade_options(self.test_version_metas[1], self.test_version_metas[0])['storage_compatibility_mode']
        cluster = self.cluster
        # no auth caches, so that each check reads the grants
        cluster.set_configuration_options({'roles_validity_in_ms': 0, 'permissions_validity_in_ms': 0})
        cluster.set_dse_configuration_options({'authentication_options': {'enabled': True, 'default_scheme': 'internal'},
                                               'authorization_options': {'enabled': True}})
        node1, node2, node3 = self._start_dse_nodes()

        session = self._superuser_session(node1)
        for statement in ["ALTER KEYSPACE system_auth WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}",
                          "CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}",
                          "CREATE TABLE ks.t (k int PRIMARY KEY, v int)",
                          "CREATE TABLE ks.u (k int PRIMARY KEY, v int)",
                          "CREATE ROLE dse_readers",
                          "CREATE ROLE dse_user WITH PASSWORD = 'dse_user' AND LOGIN = true",
                          "GRANT dse_readers TO dse_user",
                          "GRANT SELECT ON ks.t TO dse_readers",
                          "GRANT MODIFY ON ks.u TO dse_user"]:
            session.execute(statement)
        session.cluster.shutdown()
        node1.nodetool('repair -full system_auth')

        self.upgrade_to_starting_version(nodes=[node1])
        session = self._superuser_session(node1)
        for statement in ["CREATE ROLE ml_user WITH PASSWORD = 'ml_user' AND LOGIN = true",
                          "GRANT SELECT ON ks.u TO dse_user",
                          "REVOKE dse_readers FROM dse_user"]:
            with pytest.raises(InvalidRequest, match='storage_compatibility_mode {} refuses role or permission change'.format(mode)):
                session.execute(statement)
        session.cluster.shutdown()
        for node in (node1, node2, node3):
            self._assert_dse_grants(node)

        self.downgrade_to_version(self.test_version_metas[1], partial=True, nodes=(node1,))
        if self._restarts_after_last_rollback():
            restart_after_last_rollback(cluster, [node1])
        for node in (node1, node2, node3):
            self._assert_dse_grants(node)

    def _assert_dse_grants(self, node):
        self._assert_access(node, 'dse_user', allowed=["SELECT * FROM ks.t", "INSERT INTO ks.u (k, v) VALUES (1, 1)"],
                            refused=["SELECT * FROM ks.u", "INSERT INTO ks.t (k, v) VALUES (1, 1)"])

    def _superuser_session(self, node):
        return self.patient_exclusive_cql_connection(node, user='cassandra', password='cassandra', protocol_version=self.protocol_version)

    def _assert_access(self, node, role, allowed=(), refused=()):
        session = self.patient_exclusive_cql_connection(node, user=role, password=role, protocol_version=self.protocol_version)
        for query in allowed:
            session.execute(query)
        for query in refused:
            with pytest.raises(Unauthorized):
                session.execute(query)
        session.cluster.shutdown()

    def _assert_same_schema(self, keyspaces, nodes=None, timeout=120):
        """
        Waits until the nodes, all by default, have the same schema version and the same rows of the keyspaces in their
        schema tables.
        """
        deadline = time.time() + timeout
        while True:
            versions, rows = set(), []
            for node in nodes or self.cluster.nodelist():
                session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
                versions.add(session.execute("SELECT schema_version FROM system.local").one().schema_version)
                # the mode node also has columns DSE doesn't, which stay null
                rows.append({(table, keyspace): sorted(str({k: v for k, v in row._asdict().items() if v is not None}) for row in session.execute(
                                 "SELECT * FROM system_schema.{} WHERE keyspace_name = %s".format(table), [keyspace]))
                             for table in SCHEMA_TABLES for keyspace in keyspaces})
                session.cluster.shutdown()
            if len(versions) == 1 and all(r == rows[0] for r in rows):
                return
            if time.time() > deadline:
                differences = {key: [r[key] for r in rows] for key in rows[0] if any(r[key] != rows[0][key] for r in rows)}
                raise AssertionError('schema versions {}, differing rows {}'.format(versions, differences))
            time.sleep(2)

    @pytest.mark.timeout(3000)
    @pytest.mark.skip(reason=VIEWS_REFUSED)
    def test_rollback_with_views(self):
        """
        Materialized views DSE made, of its legacy format (one filtering on a column outside its primary key) and of DSE
        6.7's format with hidden columns, keep their rows
        while two of four nodes run in the DSE mode and after they go back to DSE: writes through every node move rows
        between view partitions, into and out of a filter, keep them live through a hidden column only and delete them,
        also while a DSE node is down and gets hints, and after the base tables' sstables are compacted on the mode
        nodes and one is truncated through a mode node. Reads at ALL through a DSE node and a mode node return the rows
        the view definitions give from the base tables, with no digest mismatch between DSE and mode replicas, but one a
        read repair resolves in the view partitions of the keys written while the DSE node is down, also after the nodes
        that went back compact the views' sstables they wrote.
        The mode nodes refuse to change the base tables.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        cluster = self.cluster
        cluster.populate(4)
        node1, node2, node3, node4 = cluster.nodelist()
        set_jvm_options([node2, node3, node4], *DSE_JVM_OPTIONS)
        set_jvm_options([node1], *(DSE_JVM_OPTIONS + ('-Dcassandra.mv.create_legacy_schema=true',)))
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        self.dse_location = dse_snitch_location(cluster, node1)
        self._create_views()
        self._write_views(round=0)

        self.upgrade_to_starting_version(nodes=[node2, node4])
        self._write_views(round=1)
        self._assert_views(coordinators=(node1, node2))
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        with pytest.raises(InvalidRequest, match='Refused in'):
            session.execute("ALTER TABLE ks.t2 ADD n int")
        session.cluster.shutdown()

        # a DSE replica misses writes and gets them as hints from DSE and mode nodes
        node3.stop(wait_other_notice=True)
        self._write_views(round=2, nodes=(node1, node2, node4), cl=ConsistencyLevel.ONE)
        node3.start(wait_other_notice=True, wait_for_binary_proto=True)
        for node in (node1, node2, node4):
            (wait_for_dse_hints_delivered if node is node1 else wait_for_hints_delivered)(node)
        # the replica applies the hinted base writes and sends their view updates through its batchlog
        time.sleep(5)
        self._wait_for_empty_batchlog(node3)
        self._assert_views(coordinators=(node3, node4))

        for node in (node2, node4):
            node.flush()
            node.compact()
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        session.execute(SimpleStatement("TRUNCATE ks.t2", consistency_level=ConsistencyLevel.ALL))
        session.cluster.shutdown()
        self._assert_views(coordinators=(node1, node2))
        self._write_views(round=3)
        self._assert_views(coordinators=(node1, node2))

        self.downgrade_to_version(target_meta, partial=True, nodes=(node2, node4))
        self._assert_views(coordinators=(node1, node2))
        for node in (node2, node4):
            node.nodetool('verify ks')
            node.compact()
        self._write_views(round=4)
        self._assert_views(coordinators=(node3, node4))
        if self._restarts_after_last_rollback():
            restart_after_last_rollback(cluster, [node2, node4])
            self._assert_views(coordinators=(node1, node2))

    @pytest.mark.timeout(3000)
    @pytest.mark.skip(reason=VIEWS_REFUSED)
    def test_upgrade_with_views(self):
        """
        Materialized views DSE made, a legacy view filtering on a column outside its primary key included, keep their
        rows through the upgrade from DSE to the DSE mode, UPGRADING and NONE, with writes through every node at each
        step and reads at ALL with no digest mismatch, but one a read repair resolves in NONE in the legacy views'
        partitions rows moved out of. In NONE, a column added to a base table gets a
        hidden column in the view that selects only the base key, which keeps a row live through it; a column no view
        needs for its rows' liveness is dropped from the views too, and dropping a column of a base table with a
        filtered view and a legacy view is refused.
        """
        self.prepare()
        cluster = self.cluster
        cluster.populate(4)
        node1, node2, node3, node4 = cluster.nodelist()
        set_jvm_options([node2, node3, node4], *DSE_JVM_OPTIONS)
        set_jvm_options([node1], *(DSE_JVM_OPTIONS + ('-Dcassandra.mv.create_legacy_schema=true',)))
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        self.dse_location = dse_snitch_location(cluster, node1)
        self._create_views()
        self._write_views(round=0)

        self.upgrade_to_starting_version()
        self._write_views(round=1)
        self._assert_views(coordinators=(node1, node3))
        wait_for_dse_6_hints_files_gone(cluster.nodelist())
        for round, mode in enumerate(('UPGRADING', 'NONE'), start=2):
            for node in cluster.nodelist():
                restart_in_mode([node], mode, dse_mode=True)
            if mode == 'UPGRADING':
                repair_after_upgrade(cluster)
            self._write_views(round=round)
            self._assert_views(coordinators=(node2, node4), in_none=mode == 'NONE')

        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("ALTER TABLE ks.t2 ADD n int")
        assert_one(session, "SELECT column_name FROM system_schema.hidden_columns WHERE keyspace_name = 'ks' AND table_name = 't2_k' AND column_name = '.n'", ['.n'])
        # a row live only through the new column, without a row marker
        session.execute(SimpleStatement("UPDATE ks.t2 SET n = 1 WHERE k = 1000 AND c = 5", consistency_level=ConsistencyLevel.ALL))
        session.execute("ALTER TABLE ks.t2 DROP y")
        assert_none(session, "SELECT column_name FROM system_schema.hidden_columns WHERE keyspace_name = 'ks' AND table_name = 't2_k' AND column_name = '.y'")
        with pytest.raises(InvalidRequest, match='materialized view'):
            session.execute("ALTER TABLE ks.t DROP b")
        session.cluster.shutdown()
        self._assert_same_schema(keyspaces=('ks',))
        time.sleep(5)
        for node in (node2, node3):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            assert_one(session, "SELECT c, k FROM ks.t2_k WHERE c = 5", [5, 1000], cl=ConsistencyLevel.ALL)
            session.cluster.shutdown()
        self._write_views(round=4)
        self._assert_views(coordinators=(node1, node4), in_none=True)

    def _create_views(self):
        node1, node2 = self.cluster.nodelist()[:2]
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        for statement in VIEW_SCHEMA:
            session.execute(statement)
        assert session.cluster.control_connection.wait_for_schema_agreement(wait_time=60)
        session.cluster.shutdown()
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        for statement in LEGACY_VIEWS:
            session.execute(statement)
        assert session.cluster.control_connection.wait_for_schema_agreement(wait_time=60)
        assert_one(session, "SELECT version FROM system_schema.views WHERE keyspace_name = 'ks' AND view_name = 't_v'", [1])
        for view in ('t_lt', 't_lf'):
            assert_one(session, "SELECT version FROM system_schema.views WHERE keyspace_name = 'ks' AND view_name = '{}'".format(view), [0])
        session.cluster.shutdown()
        # the upgrade refuses to start a node with a view it hasn't built
        deadline = time.time() + 120
        for node in self.cluster.nodelist():
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            while len(list(session.execute("SELECT view_name FROM system.built_views WHERE keyspace_name = 'ks'"))) < 6:
                assert time.time() < deadline, 'views not built on {}'.format(node.name)
                time.sleep(1)
            session.cluster.shutdown()

    # the base keys _write_views wrote below ALL
    keys_below_all = frozenset()

    def _write_views(self, round, nodes=None, cl=ConsistencyLevel.ALL):
        """
        Writes VIEW_WRITES of a new base key through each of the nodes, all by default, with timestamps after those of
        the earlier rounds.
        """
        nodes = nodes or self.cluster.nodelist()
        if cl != ConsistencyLevel.ALL:
            self.keys_below_all |= {10 * round + i for i in range(len(nodes))}
        for i, node in enumerate(nodes):
            k = 10 * round + i
            ts = 1000000 * (round + 1)
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            for write in VIEW_WRITES:
                session.execute(SimpleStatement(write.format(k=k, moved=k + 100, ts=ts, ts1=ts + 1, ts2=ts + 2), consistency_level=cl))
            session.cluster.shutdown()
        # view updates reach the view replicas after the base write
        time.sleep(5)

    def _wait_for_empty_batchlog(self, node, timeout=60):
        """
        Waits until the node's batchlog is empty: the writes it sent through it, such as view updates, are acknowledged.
        """
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        deadline = time.time() + timeout
        while list(session.execute("SELECT id FROM system.batches")):
            assert time.time() < deadline, 'batchlog of {} not empty after {} seconds'.format(node.name, timeout)
            time.sleep(1)
        session.cluster.shutdown()

    def _assert_views(self, coordinators, in_none=False):
        """
        Reads each partition of the views at ALL through each coordinator: the rows the view definitions give from the
        base tables, with no digest mismatch that a read repair doesn't resolve in the view partitions holding rows of
        keys written below ALL and, *in_none*, in the legacy views' partitions rows moved out of, and none elsewhere.
        """
        session = self.patient_exclusive_cql_connection(coordinators[0], protocol_version=self.protocol_version)
        all_cl = ConsistencyLevel.ALL
        t = list(session.execute(SimpleStatement("SELECT k, c, v, a, b FROM ks.t", consistency_level=all_cl)))
        t2 = list(session.execute(SimpleStatement("SELECT k, c FROM ks.t2", consistency_level=all_cl)))
        t3 = list(session.execute(SimpleStatement("SELECT k, c, v, a FROM ks.t3", consistency_level=all_cl)))
        session.cluster.shutdown()
        # the keys of VIEW_WRITES' rounds, and the rows they move away from
        keys = [10 * round + i for round in range(5) for i in range(len(self.cluster.nodelist()))]
        # in NONE, each replica of a legacy view gets the deletion of a row moved out of a partition or out of the filter
        # from its own base replica, with that replica's time, which the digest includes: the partition's other rows are
        # read on their own first
        moved = [r.k for r in t if r.c == 1 and r.v == r.k + 100]
        moved_from = {"SELECT v, k, c, a, b FROM ks.t_lt WHERE v = {}".format(k) for k in moved} | {"SELECT c, k, a FROM ks.t_lf WHERE c = 1"} if in_none else set()
        expected = [("SELECT v, k, c, a, b FROM ks.t_lt WHERE v = {} AND k = {} AND c = 2".format(k, k),
                     [[r.v, r.k, r.c, r.a, r.b] for r in t if r.v == k and r.k == k and r.c == 2]) for k in moved]
        for v in set(keys) | {k + 100 for k in keys} | {7}:
            expected.append(("SELECT v, k, c, a FROM ks.t_v WHERE v = {}".format(v), [[r.v, r.k, r.c, r.a] for r in t if r.v == v]))
            expected.append(("SELECT v, k, c, a, b FROM ks.t_lt WHERE v = {}".format(v), [[r.v, r.k, r.c, r.a, r.b] for r in t if r.v == v]))
        for c in (1, 2, 3, 5):
            expected.append(("SELECT c, k, a FROM ks.t_f WHERE c = {}".format(c), [[r.c, r.k, r.a] for r in t if r.c == c and r.b == 1]))
            expected.append(("SELECT c, k, a FROM ks.t_lf WHERE c = {}".format(c), [[r.c, r.k, r.a] for r in t if r.c == c and r.b == 1]))
            expected.append(("SELECT c, k FROM ks.t2_k WHERE c = {}".format(c), [[r.c, r.k] for r in t2 if r.c == c]))
        for k in keys:
            expected.append(("SELECT k, c, v, a FROM ks.t3_two WHERE k = {}".format(k), [[r.k, r.c, r.v, r.a] for r in t3 if r.k == k and r.v is not None and r.a is not None]))

        # the base tables, a partition that was never written included
        for k in keys + [999]:
            expected.append(("SELECT k, c, v, a, b FROM ks.t WHERE k = {}".format(k), [[r.k, r.c, r.v, r.a, r.b] for r in t if r.k == k]))

        # the base replicas of a key written below ALL can apply its writes in different orders, which leaves different
        # tombstones in the view partitions holding its rows
        def holds_key_below_all(query):
            m = re.search(r'FROM ks\.(?:t_v|t_lt|t_f|t_lf|t2_k|t3_two) WHERE (\w) = (\d+)$', query)
            below = self.keys_below_all | {k + 100 for k in self.keys_below_all}
            return bool(m and below) and (m.group(1) == 'c' or int(m.group(2)) in below | {7})

        mismatches = []
        for node in coordinators:
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            for query, rows in expected:
                for _ in range(2):
                    result = session.execute(SimpleStatement(query, consistency_level=all_cl), trace=True)
                    assert sorted(list(row) for row in result) == sorted(rows), '{} through {}'.format(query, node.name)
                    mismatch = any('mismatch' in e.description.lower() for e in result.get_query_trace(max_wait_sec=60).events)
                    if not mismatch or (query not in moved_from and not holds_key_below_all(query)):
                        break
                if mismatch:
                    mismatches.append('{} through {}'.format(query, node.name))
            session.cluster.shutdown()
        assert not mismatches, 'digest mismatches: {}'.format(mismatches)


class Dse51RollbackMixin(DseRollbackMixin):
    """
    DseRollbackMixin for a rollback to DSE 5.1, which writes the hints files of the DSE mode but doesn't read its commit
    log segments, and has legacy secondary indexes but no storage-attached ones.
    """
    DSE_SEGMENTS, DSE_HINTS = DseRollbackMixin.MODE_SEGMENTS, DseRollbackMixin.MODE_HINTS
    MODE_SEGMENTS = 'CommitLog-7-*'
    INDEX_ON_V = "CREATE INDEX ON ks.t (v)"
    GRAPHS = ('classic',)
    # DSE 5.1's Analytics makes tables on a compaction strategy of its own, which fails the start of a node in the mode
    # before its check of DSE features
    FEATURE_WORKLOADS = ['graph']
    ADVANCED_REPLICATION = False
    FEATURE_TRACES = ['graph keyspace classic']

    # DSE 5.1 refuses views keyed on two regular columns, and has no views of DSE 6's format
    # (test_legacy_view_while_mixed checks its own)
    test_two_key_view_writes_of_killed_nodes = None
    test_rollback_with_views = None
    test_upgrade_with_views = None
    # an upgraded node in DSE_5_1 refuses TRUNCATE, and DSE 5.1 doesn't read the commit log a node in the mode writes
    test_rollback_after_truncate = None
    test_rollback_of_killed_node_after_truncate = None

    def _roll_back_killed_node(self, node, target_meta):
        """
        Rolls back a node killed in the DSE mode as the procedure does when DSE 5.1 can't replay what the node left: the
        node starts in the mode again and is drained before its rollback.
        """
        node.start(wait_for_binary_proto=True)
        self.downgrade_to_version(target_meta, partial=True, nodes=(node,))

    @pytest.mark.skip(reason=VIEWS_REFUSED)
    def test_legacy_view_while_mixed(self):
        """
        A view DSE 5.1 made keeps the rows its base table gives while a node runs in the DSE mode, through writes on it and
        on DSE 5.1 nodes that move rows between view partitions and delete them, and after the node goes back to DSE 5.1
        and compacts the view's sstables it wrote, on its own.
        """
        self.prepare()
        node1, node2, node3 = self._start_dse_nodes()
        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int, c int, v int, a int, PRIMARY KEY (k, c))")
        session.execute("CREATE MATERIALIZED VIEW ks.t_v AS SELECT * FROM ks.t WHERE k IS NOT NULL AND c IS NOT NULL AND v IS NOT NULL "
                        "PRIMARY KEY (v, k, c)")
        for k in range(10):
            session.execute(SimpleStatement("INSERT INTO ks.t (k, c, v, a) VALUES ({}, 0, {}, {})".format(k, k, k), consistency_level=ConsistencyLevel.ALL))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()
        # a node in the DSE mode doesn't start while a view isn't built
        for node in (node1, node2, node3):
            self._wait_for_view_built(node)

        self.upgrade_to_starting_version(nodes=[node1])
        for node, keys in ((node1, range(0, 5)), (node2, range(5, 10))):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            for k in keys:
                session.execute(SimpleStatement("UPDATE ks.t SET v = {} WHERE k = {} AND c = 0".format(k + 100, k), consistency_level=ConsistencyLevel.ALL))
                session.execute(SimpleStatement("INSERT INTO ks.t (k, c, v, a) VALUES ({}, 1, {}, {})".format(k, k, k), consistency_level=ConsistencyLevel.ALL))
            session.execute(SimpleStatement("DELETE FROM ks.t WHERE k = {} AND c = 1".format(keys[0]), consistency_level=ConsistencyLevel.ALL))
            session.cluster.shutdown()
        self._assert_legacy_view((node1, node2))

        self.downgrade_to_version(self.test_version_metas[1], partial=True, nodes=(node1,))
        node1.compact()
        self._assert_legacy_view((node1, node2, node3))
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        self._assert_legacy_view((node1,), cl=ConsistencyLevel.ONE)

    @pytest.mark.skip(reason=VIEWS_REFUSED)
    def test_filtered_legacy_view_while_mixed(self):
        """
        A view DSE 5.1 made that filters on a column outside its primary key keeps the rows DSE gives it while a node runs
        in the DSE mode, through writes on it and on a DSE 5.1 node that move rows into and out of its filter while the
        third replica is down, which leaves that replica's view behind; as on DSE, a row moved out of the filter keeps
        its view row through a live cell. After the node goes back to DSE 5.1 and compacts the view's sstables it wrote,
        its own view has the same rows.
        """
        self.prepare()
        cluster = self.cluster
        cluster.populate(3)
        node1, node2, node3 = cluster.nodelist()
        # DSE 5.1 makes such views only with this option
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS, '-Dcassandra.mv.allow_filtering_nonkey_columns_unsafe=true')
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        self.dse_location = dse_snitch_location(cluster, node1)
        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int, c int, a int, b int, PRIMARY KEY (k, c))")
        session.execute("CREATE MATERIALIZED VIEW ks.t_f AS SELECT k, c, a FROM ks.t WHERE k IS NOT NULL AND c IS NOT NULL AND b = 1 "
                        "PRIMARY KEY (c, k)")
        for k in range(10):
            session.execute(SimpleStatement("INSERT INTO ks.t (k, c, a, b) VALUES ({}, 0, {}, {})".format(k, k, 1 if k < 5 else 2),
                                            consistency_level=ConsistencyLevel.ALL))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()
        for node in (node1, node2, node3):
            self._wait_for_view_built(node, view='t_f')

        self.upgrade_to_starting_version(nodes=[node1])
        # the replicas diverge: node 3 gets neither the writes nor their hints
        for node in (node1, node2):
            node.nodetool('disablehandoff')
        node3.stop(wait_other_notice=True)
        for node, keys in ((node1, (0, 1, 5, 6)), (node2, (2, 3, 7, 8))):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            for k in keys:
                session.execute(SimpleStatement("UPDATE ks.t SET b = {} WHERE k = {} AND c = 0".format(2 if k < 5 else 1, k),
                                                consistency_level=ConsistencyLevel.QUORUM))
            session.cluster.shutdown()
        # as on DSE, a row moved out of the filter keeps its view row through its live cell a
        expected = sorted([(0, k, k) for k in range(9)])
        for node in (node1, node2):
            self._assert_filtered_view(node, expected, ConsistencyLevel.QUORUM)

        self.downgrade_to_version(self.test_version_metas[1], partial=True, nodes=(node1,))
        node1.compact()
        node2.stop(wait_other_notice=True)
        self._assert_filtered_view(node1, expected, ConsistencyLevel.ONE)

    def _assert_filtered_view(self, node, expected, cl, timeout=60):
        """
        Through `node`, ks.t has b = 1 for keys 4 to 8, and ks.t_f holds `expected` once the view updates are applied.
        """
        in_filter = sorted([(0, k, k) for k in range(4, 9)])
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        deadline = time.time() + timeout
        while True:
            base = sorted((row.c, row.k, row.a) for row in session.execute(SimpleStatement("SELECT k, c, a, b FROM ks.t", consistency_level=cl)) if row.b == 1)
            view = sorted(tuple(row) for row in session.execute(SimpleStatement("SELECT c, k, a FROM ks.t_f", consistency_level=cl)))
            if (base == in_filter and view == expected) or time.time() > deadline:
                break
            time.sleep(1)
        assert base == in_filter and view == expected, 'through {}: base {}, view {}'.format(node.name, base, view)
        session.cluster.shutdown()

    def _wait_for_view_built(self, node, view='t_v', timeout=60):
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        deadline = time.time() + timeout
        while not list(session.execute("SELECT view_name FROM system.built_views WHERE keyspace_name = 'ks' AND view_name = '{}'".format(view))):
            assert time.time() < deadline, 'ks.{} not built on {} after {} s'.format(view, node.name, timeout)
            time.sleep(1)
        session.cluster.shutdown()

    def _assert_legacy_view(self, coordinators, cl=ConsistencyLevel.ALL, timeout=60):
        """
        The view of ks.t holds the 18 base rows, read through each coordinator, once the view updates are applied.
        """
        for node in coordinators:
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            deadline = time.time() + timeout
            while True:
                base = sorted(tuple(row) for row in session.execute(SimpleStatement("SELECT k, c, v, a FROM ks.t", consistency_level=cl)))
                view = sorted(tuple(row) for row in session.execute(SimpleStatement("SELECT k, c, v, a FROM ks.t_v", consistency_level=cl)))
                if (len(base) == 18 and view == base) or time.time() > deadline:
                    break
                time.sleep(1)
            assert len(base) == 18 and view == base, 'through {}: base {}, view {}'.format(node.name, base, view)
            session.cluster.shutdown()

    def test_repair_refused_while_mixed(self):
        """
        With one node in the DSE mode and two DSE 5.1 nodes, a repair a DSE 5.1 node starts fails at once, as the node in
        the mode refuses DSE 5.1's repair messages. Once the node is back on DSE 5.1, repair succeeds.
        """
        self.prepare()
        node1, node2, node3 = self._start_dse_nodes()
        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        self.fixture_dtest_setup.ignore_log_patterns = tuple(self.fixture_dtest_setup.ignore_log_patterns) + (
            'repair message from a DSE 5.1 peer', 'Got negative replies from endpoints', r'Repair session .* failed',
            r'Repair .* failed', 'RepairException', 'Session completed with the following error')
        start = time.time()
        with pytest.raises(ToolError):
            node2.nodetool('repair -full ks')
        assert time.time() - start < 60, 'the repair DSE 5.1 started failed after {} s'.format(time.time() - start)
        assert 'repair message from a DSE 5.1 peer' in node1.nodetool('compatstatus')[0]

        self.downgrade_to_version(self.test_version_metas[1], partial=True, nodes=(node1,))
        node2.nodetool('repair -full ks')

    def test_peers_after_rollback_and_topology_change(self):
        """
        A node goes back to DSE 5.1, a node leaves the cluster while every node runs DSE 5.1, and the node is upgraded
        again: it starts with the peers DSE 5.1 left, without the node that left, and reads at ALL through it succeed.
        """
        self.prepare()
        node1, node2, node3 = self._start_dse_nodes()
        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 2}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_all(session, "SELECT peer FROM system.peers_v2", [[node2.address()], [node3.address()]], ignore_order=True)
        session.cluster.shutdown()
        self.downgrade_to_version(self.test_version_metas[1], partial=True, nodes=(node1,))
        # system_distributed has RF 3
        node3.decommission(force=True)
        # a node that left isn't marked down
        node3.stop(wait_other_notice=False)
        self.cluster.remove(node3)
        session = self.patient_cql_connection(node2, protocol_version=self.protocol_version)
        for k in range(20):
            session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, {})".format(k, k), consistency_level=ConsistencyLevel.ALL))
        session.cluster.shutdown()

        # node 2, which knows that node 3 left, is down while node 1 starts
        self.upgrade_to_starting_version(nodes=[node1], start=False)
        node2.stop(wait_other_notice=True)
        node1.start(wait_for_binary_proto=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_all(session, "SELECT peer FROM system.peers_v2", [[node2.address()]])
        session.cluster.shutdown()
        node2.start(wait_for_binary_proto=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t", [[k, k] for k in range(20)], cl=ConsistencyLevel.ALL, ignore_order=True)
        session.cluster.shutdown()
        status = node1.nodetool('status')[0]
        assert node3.address() not in status, status


class Cc6RollbackMixin(object):
    """
    Can be mixed into TestDowngrade, before the mixin of the DSE release, for a rollback from converged core 6.0 to DSE.
    """

    def test_rollback_with_open_proposal(self):
        """
        A node in the DSE mode proposes an LWT that it and one DSE node accept while the other DSE node is down, and that
        is never committed. After the node is rolled back, a SERIAL read whose quorum has the proposal from that node only
        finishes it and returns its row.
        """
        self.prepare()
        node1, node2, node3 = self._start_dse_nodes()
        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.lwt (k int PRIMARY KEY, v int)")
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        node1.stop(wait_other_notice=True)
        node1.byteman_port = '4100'
        node1.update_startup_byteman_script(mk_bman_path('dse_rollback/keep_proposal_open.btm'))
        node1.start(wait_other_notice=True, wait_for_binary_proto=True)
        node3.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute(SimpleStatement("INSERT INTO ks.lwt (k, v) VALUES (1, 1) IF NOT EXISTS", consistency_level=ConsistencyLevel.QUORUM))
        assert_none(session, "SELECT * FROM ks.lwt", cl=ConsistencyLevel.QUORUM)
        session.cluster.shutdown()

        node1.byteman_port = '0'
        node1.byteman_startup_script = None
        self.downgrade_to_version(self.test_version_metas[1], partial=True, nodes=(node1,))
        node3.start(wait_other_notice=True, wait_for_binary_proto=True)
        node2.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_one(session, "SELECT k, v FROM ks.lwt WHERE k = 1", [1, 1], cl=ConsistencyLevel.SERIAL)
        session.cluster.shutdown()

    def test_upgrade_again_after_rollback(self):
        """
        A node goes back to DSE, which writes and changes the schema, and is upgraded again: it has the rows and the table
        DSE made in between, on its own.
        """
        self.prepare()
        node1, node2, node3 = self._start_dse_nodes()
        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
        session.cluster.control_connection.wait_for_schema_agreement()
        self._write_tables(session, ('t',), range(0, 10))
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        self._write_tables(session, ('t',), range(10, 20))
        session.cluster.shutdown()
        self.downgrade_to_version(self.test_version_metas[1], partial=True, nodes=(node1,))
        if self._restarts_after_last_rollback():
            restart_after_last_rollback(self.cluster, [node1])
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE TABLE ks.made_on_dse (k int PRIMARY KEY, v int)")
        session.cluster.control_connection.wait_for_schema_agreement()
        self._write_tables(session, ('t', 'made_on_dse'), range(20, 30))
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t", [[k, k] for k in range(30)], cl=ConsistencyLevel.ONE, ignore_order=True)
        assert_all(session, "SELECT k, v FROM ks.made_on_dse", [[k, k] for k in range(20, 30)], cl=ConsistencyLevel.ONE, ignore_order=True)
        session.cluster.shutdown()

    # DSE 5.1 stops and starts slower than DSE 6, and its first start on converged core 6.0 waits up to 90 seconds
    @pytest.mark.timeout(1800)
    def test_upgrade_and_rollback_of_killed_node(self):
        super().test_upgrade_and_rollback_of_killed_node()


def create_downgrade_class(clsname, version_metas, protocol_version, extra_config=None):
    if extra_config is None:
        extra_config = (('partitioner', 'org.apache.cassandra.dht.Murmur3Partitioner'),)

    if not dse_mode_path(version_metas[1], version_metas[0]):
        parent_classes = (TestDowngrade,)
    elif version_metas[1].family == DSE_5_1:
        parent_classes = (TestDowngrade, Dse51RollbackMixin)
    else:
        parent_classes = (TestDowngrade, DseRollbackMixin)
    if dse_mode_path(version_metas[1], version_metas[0]) and version_metas[0].family == CASSANDRA_6_0:
        parent_classes = (TestDowngrade, Cc6RollbackMixin) + parent_classes[1:]

    print("Creating downgrade test class {} ".format(clsname))
    print("  for C* versions:\n{} ".format(pprint.pformat(version_metas)))
    print("  using protocol: v{}, and parent classes: {}".format(protocol_version, [cls.__name__ for cls in parent_classes]))

    attributes = {'test_version_metas': version_metas, '__test__': True, 'protocol_version': protocol_version, 'extra_config': extra_config}
    if version_metas[1].family == DSE_6_8:
        # DSE_6_9 refuses the same operations
        attributes['test_operations_refused_in_dse_mode'] = None
    newcls = type(clsname, parent_classes, attributes)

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
