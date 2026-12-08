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
import time
import uuid

from collections import defaultdict
from contextlib import contextmanager
from multiprocessing import Process, Queue

from cassandra import AuthenticationFailed, ConsistencyLevel, InvalidRequest, Unauthorized, WriteFailure, WriteTimeout
from cassandra.cluster import EXEC_PROFILE_GRAPH_DEFAULT, EXEC_PROFILE_GRAPH_SYSTEM_DEFAULT, Cluster, GraphExecutionProfile, NoHostAvailable
from cassandra.graph import GraphOptions
from cassandra.policies import WhiteListRoundRobinPolicy
from cassandra.query import BatchStatement, BatchType, SimpleStatement
from ccmlib.node import NodeError, ToolError

from dtest import Runner, Tester, mk_bman_path
from tools.assertions import assert_all, assert_invalid, assert_none, assert_not_running, assert_one
from tools.misc import generate_ssl_stores
from .dse_procedure import (DSE_6_9_STALE_VERSION_HINT_ERROR, DSE_JVM_OPTIONS, GOSSIPING_PROPERTY_FILE_SNITCH,
                            assert_no_transaction_logs, dse_snitch_location, mark_from_dse, prepare_files_for_rollback_to_dse, repair_after_upgrade,
                            restart_after_rollback_to_dse_6_9, set_auth_classes, set_dse_internode_ssl,
                            set_dse_location, set_dse_options, set_jvm_options, stop_dse_nodes_for_upgrade,
                            stop_nodes_for_rollback_to_dse, tiered_table_directories, wait_for_dse_hints_delivered,
                            restore_environment, use_dse_51_jdk, wait_for_hints_delivered, wait_for_hints_files_gone)
from .upgrade_manifest import (build_downgrade_pairs,
                               CC4, CC5, DSE_5_1, DSE_6_9, HCD_1, HCD_2, dse_mode_path,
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
    'dse_table_features_enabled',
    'sstable',
]


SCHEMA_TABLES = ('keyspaces', 'tables', 'columns', 'dropped_columns', 'indexes', 'types', 'functions', 'aggregates')

# a change of each kind DSE and the DSE mode both take
SCHEMA_CHANGES = [
    "CREATE KEYSPACE {ks} WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 3}}",
    "CREATE KEYSPACE {ks}_dropped WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 3}}",
    "DROP KEYSPACE {ks}_dropped",
    "CREATE TYPE {ks}.addr (street text, zip int)",
    "ALTER TYPE {ks}.addr ADD city text",
    "CREATE TABLE {ks}.t (k int, c int, v text, n int, a frozen<addr>, m map<text, int>, PRIMARY KEY (k, c))",
    "CREATE TABLE {ks}.opts (k int PRIMARY KEY, v int) WITH compaction = {{'class': 'LeveledCompactionStrategy', 'sstable_size_in_mb': '64'}}"
    " AND compression = {{'class': 'DeflateCompressor'}} AND gc_grace_seconds = 3600 AND speculative_retry = '50ms'",
    "CREATE TABLE {ks}.dropped (k int PRIMARY KEY, v int)",
    "DROP TABLE {ks}.dropped",
    "ALTER TABLE {ks}.t ADD x int",
    "ALTER TABLE {ks}.t ADD y list<int>",
    "ALTER TABLE {ks}.t DROP y",
    "ALTER TABLE {ks}.t WITH comment = 'altered'",
    "CREATE INDEX t_n ON {ks}.t (n)",
    "CREATE INDEX t_m ON {ks}.t (keys(m))",
    "CREATE CUSTOM INDEX t_v ON {ks}.t (v) USING 'StorageAttachedIndex' WITH OPTIONS = {{'case_sensitive': 'false'}}",
    "CREATE FUNCTION {ks}.plus1 (a int) RETURNS NULL ON NULL INPUT RETURNS int LANGUAGE java AS 'return a + 1;'",
    "CREATE FUNCTION {ks}.st (s int, v int) CALLED ON NULL INPUT RETURNS int LANGUAGE java AS 'return (s == null ? 0 : s) + (v == null ? 0 : v);'",
    "CREATE AGGREGATE {ks}.total (int) SFUNC st STYPE int INITCOND 0",
]
# no vector rows are written: a vector index fails to flush with several data directories, as ccm sets them
VECTOR_SCHEMA_CHANGES = [
    "CREATE TABLE {ks}.vec (k int PRIMARY KEY, e vector<float, 2>)",
    "CREATE CUSTOM INDEX vec_e ON {ks}.vec (e) USING 'StorageAttachedIndex'",
]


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

    def reinit_cluster_for_family(self, meta):
        meta_family_class = get_cluster_class(meta.family)
        if self.cluster.__class__ != meta_family_class:
            logger.info("changing cluster type to {} (from {} bc {})".format(meta_family_class, self.cluster.__class__, meta))
            self.cluster.__class__ = meta_family_class
            self.cluster._cassandra_version = self.cluster.dse_username = self.cluster.dse_password = self.cluster.opscenter = None
            if self.is_dse_mode_path():
                set_dse_options(self.cluster, self.test_version_metas[1].family)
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
        self.saved_environment = use_dse_51_jdk(target_meta)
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
                # the DSE mode listens on ssl_storage_port without the legacy option, which DSE 6.9's configuration sets
                if internode_ssl:
                    node.set_configuration_options({'server_encryption_options': {'enabled': True, 'enable_legacy_ssl_storage_port': False}})
                set_dse_location(node, self.dse_location)
                set_auth_classes(self.cluster, node)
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
            set_auth_classes(self.cluster, node)
            return
        for opt in CC5_CONFIG_OPTIONS_TO_PRUNE:
            node.set_configuration_options({opt: None})

    def tearDown(self):
        self._terminate_subprocs()
        restore_environment(self.saved_environment)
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
    # the commit log segments and hints files DSE writes, and those the node writes in the DSE mode
    DSE_SEGMENTS, DSE_HINTS = 'CommitLog-680-*', '*-v1.hints'
    MODE_SEGMENTS, MODE_HINTS = 'CommitLog-6-*', '*-1.hints'
    INDEX_ON_V = "CREATE CUSTOM INDEX ON ks.t (v) USING 'StorageAttachedIndex'"
    SCHEMA_CHANGES = SCHEMA_CHANGES
    REFUSED_SCHEMA_CHANGES = [
        ("CREATE TABLE ddl_mode.ucs (k int PRIMARY KEY) WITH compaction = {'class': 'UnifiedCompactionStrategy'}",
         "doesn't support: table ddl_mode.ucs: compaction strategy org.apache.cassandra.db.compaction.UnifiedCompactionStrategy"),
    ]
    # the index on v of SCHEMA_CHANGES is case insensitive
    INDEXED_V = 'value{}'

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
        node1, node2, node3 = self._start_dse_nodes()

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.lwt (k int PRIMARY KEY, v int)")
        session.execute("CREATE KEYSPACE repaired WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE repaired.t (k int PRIMARY KEY)")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int{})".format(', e vector<float, 2>' if vectors else ''))
        session.execute(self.INDEX_ON_V)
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
            restart_after_rollback_to_dse_6_9(self.cluster, [node1])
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
        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,), killed=True)
        rows = [[k, 'v{}'.format(k)] for k in range(20)]
        self._assert_killed_node_rows(node1, rows, segments)
        node2.start(wait_for_binary_proto=True)
        node3.start(wait_for_binary_proto=True)
        wait_for_hints_files_gone(node1, self.MODE_HINTS)
        node1.stop(wait_other_notice=True)
        self._assert_alone_rows(node2, node3, rows)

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

    def _kill_after_commit_log_sync(self, node):
        # the periodic commit log sync runs every 10 seconds
        time.sleep(15)
        node.stop(gently=False)

    def _assert_two_key_rows(self, node, rows):
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, c, v, a FROM ks.t", rows, ignore_order=True)
        assert_all(session, "SELECT k, c, v, a FROM ks.t_two", [row for row in rows if row[3] is not None], ignore_order=True)
        session.cluster.shutdown()

    @pytest.mark.timeout(3600)
    def test_full_repair_while_mixed(self):
        """
        With one node in the DSE mode and two DSE nodes, a full repair started on either kind of node finds replicas
        that are in sync consistent and streams nothing, and streams the rows and counter updates that only some replicas
        took both ways, after which a repair finds them consistent. A repair a DSE node starts doesn't delay writes at ALL
        that it coordinates, and one of a keyspace whose tables all have NodeSync on, which DSE leaves out, succeeds. The
        node in the DSE mode refuses an incremental repair, also one that a DSE node starts, and then drains without
        waiting on the DSE nodes.
        """
        self.prepare()
        node1, node2, node3 = self._start_dse_nodes()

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
        self.cluster.flush()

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
            assert latencies and max(latencies) < 10, 'writes through {} during the repair: {}'.format(node2.name, latencies)
            assert not self._repair_streams(other, 'ks'), 'repaired from {}, then from {}'.format(coordinator.name, other.name)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t", [[k, k] for k in range(30)], cl=ConsistencyLevel.ALL, ignore_order=True)
        assert_all(session, "SELECT k, n FROM ks.n", [[k, n] for k, n in counters.items()], cl=ConsistencyLevel.ALL, ignore_order=True)
        session.cluster.shutdown()

        mark = node1.mark_log()
        start = time.time()
        node1.drain()
        assert time.time() - start < 30, 'drain took {:.0f} s'.format(time.time() - start)
        assert not node1.grep_log('Messaging service timed out', from_mark=mark)

    @pytest.mark.timeout(3600)
    def test_zero_copy_streams_from_dse_while_mixed(self):
        """
        DSE nodes, which stream with zero copy by default, send a node in the DSE mode an entire sstable whose rows it
        lacks, and the part of an sstable holding the rows it lacks when it has the others. The node then has every row on
        its own, and finds it through an SAI index, also after a major compaction.
        """
        self.prepare()
        node1, node2, node3 = self._start_dse_nodes()

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v text) WITH nodesync = {'enabled': 'false'}")
        session.execute("CREATE CUSTOM INDEX ON ks.t (v) USING 'StorageAttachedIndex'")
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()
        self.upgrade_to_starting_version(nodes=[node1])
        for node in self.cluster.nodelist():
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
        with self._session_while_down(node, others) as session:
            for k, v in rows.items():
                session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, '{}') USING TIMESTAMP 1000".format(k, v), consistency_level=ConsistencyLevel.ONE))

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

        def write(k):
            start = time.time()
            session.execute(SimpleStatement("INSERT INTO ks.w (k, v) VALUES ({}, {})".format(k, k), consistency_level=ConsistencyLevel.ALL))
            latencies.append(time.time() - start)

        writer = Runner(write)
        writer.start()
        try:
            yield
        finally:
            try:
                writer.stop()
                assert not writer.is_alive(), 'a write through {} still running'.format(node.name)
            finally:
                session.cluster.shutdown()

    def _write_only_on(self, node, missing, other, keys, counters):
        """
        Writes rows of `keys` and adds 10 to their counters at ONE through `node` while `missing` is down, with no hints
        for it, so that only `missing` lacks them.
        """
        with self._session_while_down(missing, (node, other)) as session:
            for k in keys:
                session.execute(SimpleStatement("INSERT INTO ks.t (k, v) VALUES ({}, {})".format(k, k), consistency_level=ConsistencyLevel.ONE))
                session.execute(SimpleStatement("UPDATE ks.n SET n = n + 10 WHERE k = {}".format(k % 10), consistency_level=ConsistencyLevel.ONE))
                counters[k % 10] += 10

    @contextmanager
    def _session_while_down(self, missing, live):
        """
        Stops `missing` with hints for it off on `live`, and yields a session through the first of `live`. Starts
        `missing` and turns hints back on when the block ends.
        """
        for node in live:
            node.nodetool('disablehandoff')
        missing.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(live[0], protocol_version=self.protocol_version)
        try:
            yield session
        finally:
            session.cluster.shutdown()
        missing.start(wait_for_binary_proto=True)
        for node in live:
            node.nodetool('enablehandoff')

    def test_upgrade_refused_with_removed_compaction_strategy(self):
        """
        A node with a table on NoopCompactionStrategy, which converged core 5.0 doesn't have, doesn't start in the DSE
        mode and names the table, and starts on DSE again. Once the table is altered to TimeWindowCompactionStrategy
        on DSE, the node starts in the mode and has the table's rows on its own.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        node1, node2, node3 = self._start_dse_nodes()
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
        DSE Search's SolrAugmentationTrigger doesn't start in the DSE mode without dse_table_features_enabled. With it, the
        node starts, takes writes to each table and compacts them, and refuses a query that needs the SASI index. Back on
        DSE, the node has every table's rows on its own.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        node1, node2, node3 = self._start_dse_nodes()
        tables = ('dtcs', 'mos', 'sasi', 'config', 'trig')
        # DSE 6.9 keeps a SASI index without maintaining it
        self.fixture_dtest_setup.ignore_log_patterns = ('SASI index ks.sasi_v is not supported anymore', 'without dse_table_features_enabled')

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

        self.upgrade_to_starting_version(nodes=[node1], start=False)
        self._assert_start_refused(node1, "SASI index ks.sasi_v without dse_table_features_enabled: true")
        node1.set_configuration_options({'dse_table_features_enabled': True})
        node1.start(wait_other_notice=400, wait_for_binary_proto=True)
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
        node1.set_configuration_options({'tiered_storage_options': tiered_storage_options[node1.name], 'dse_table_features_enabled': True})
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

    def test_operations_refused_in_dse_mode(self):
        """
        A node in the DSE mode refuses decommission, move, removenode, rebuild, resetlocalschema (but in DSE_5_1) and
        sstableloader streams, imports the sstables of a DSE node, and a new node in the DSE mode doesn't bootstrap or
        replace a node.
        """
        self.prepare()
        mode = upgrade_options(self.test_version_metas[1], self.test_version_metas[0])['storage_compatibility_mode']
        node1, node2, node3 = self._start_dse_nodes()
        self.fixture_dtest_setup.ignore_log_patterns = ("isn't available in storage_compatibility_mode",)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
        self._write_tables(session, ('t',), range(10))
        session.cluster.shutdown()
        # the sstables of a DSE node, of rows the table no longer has
        node2.flush()
        exported = os.path.join(node2.get_path(), 'exported', 'ks', 't')
        os.makedirs(exported)
        for data in node2.get_sstables('ks', 't'):
            for component in glob.glob(data[:-len('Data.db')] + '*'):
                shutil.copy(component, exported)
        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("TRUNCATE ks.t")
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        host_id3 = self._host_id(node3)
        refused = [('decommission', 'Decommission'), ('move 0', 'Move'), ('removenode ' + host_id3, 'Removing a node'), ('rebuild', 'Rebuild')]
        # DSE 5.1 nodes answer the schema pulls of a node in DSE_5_1
        if mode != 'DSE_5_1':
            refused.append(('resetlocalschema', 'Resetting the local schema'))
        for command, operation in refused:
            with pytest.raises(ToolError, match="{} isn't available in storage_compatibility_mode {}".format(operation, mode)):
                node1.nodetool(command)

        mark = node1.mark_log()
        with pytest.raises(ToolError):
            node1.bulkload(['-v', '-i', '{},{}'.format(node2.address(), node3.address()), exported])
        node1.watch_log_for(re.escape("Loading sstables (sstableloader) from") + ".*isn't available in storage_compatibility_mode " + mode,
                            from_mark=mark, timeout=60)

        node4 = self._new_node_in_dse_mode(node1, 'node4', '127.0.0.4')
        self._assert_start_refused(node4, "Bootstrap isn't available in storage_compatibility_mode " + mode)

        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        node1.nodetool('import ks t ' + exported)
        self._assert_rows_at_one(node1, [[k, k] for k in range(10)])

        node5 = self._new_node_in_dse_mode(node1, 'node5', '127.0.0.5')
        self._assert_start_refused(node5, "Replacing a node isn't available in storage_compatibility_mode " + mode,
                                   jvm_args=['-Dcassandra.replace_address_first_boot=' + node3.address()])
        if mode == 'DSE_5_1':
            # the node pulls the schema from DSE 5.1 node 2, which doesn't have the imported rows
            node2.start(wait_other_notice=True, wait_for_binary_proto=True)
            node1.nodetool('resetlocalschema')
            session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
            deadline = time.time() + 60
            while not list(session.execute("SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'ks' AND table_name = 't'")):
                assert time.time() < deadline, 'ks.t not pulled back after resetlocalschema'
                time.sleep(1)
            session.cluster.shutdown()
            node2.stop(wait_other_notice=True)
            self._assert_rows_at_one(node1, [[k, k] for k in range(10)])

    def test_upgrade_refused_from_another_dse_release(self):
        """
        A node doesn't start in the DSE mode of another DSE release than the one it ran, and starts in its release's
        mode.
        """
        self.prepare()
        mode = upgrade_options(self.test_version_metas[1], self.test_version_metas[0])['storage_compatibility_mode']
        other = 'DSE_6_8' if mode == 'DSE_6_9' else 'DSE_6_9'
        node1, node2, node3 = self._start_dse_nodes()
        self.fixture_dtest_setup.ignore_log_patterns = ("doesn't start, as DSE's",)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
        self._write_tables(session, ('t',), range(10))
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1], start=False)
        # a DSE 6 mode refuses big, which DSE 5.1 needs
        node1.set_configuration_options({'storage_compatibility_mode': other, 'sstable': {'selected_format': 'bti'}})
        self._assert_start_refused(node1, "storage_compatibility_mode {} doesn't start, as DSE's".format(other))
        assert node1.grep_log(re.escape("show that this node ran DSE {}".format(mode[4:].replace('_', '.'))) + r"[^;]*; its mode is " + mode)
        node1.set_configuration_options(upgrade_options(self.test_version_metas[1], self.test_version_metas[0]))
        node1.start(wait_other_notice=400, wait_for_binary_proto=True)
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        self._assert_rows_at_one(node1, [[k, k] for k in range(10)])

    @pytest.mark.timeout(3000)
    def test_upgrade_and_rollback_with_graph_analytics_dsefs_and_advanced_replication(self):
        """
        While a DSE node runs Graph and Analytics, a node doesn't start in the DSE mode and names that node. Once they,
        DSEFS and Advanced Replication are off on every DSE node, a node starts in the mode with the keyspaces they left,
        among them those of a classic graph and, from DSE 6, of a Core graph, and reads every table of these keyspaces.
        Back on DSE, with Graph on again, the graphs answer.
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
        node2.set_workloads(['graph', 'spark', 'dsefs'])
        # Advanced Replication runs only with CDC on
        node2.set_configuration_options({'cdc_enabled': True})
        node2.set_dse_configuration_options({'advanced_replication_options': {'enabled': True,
                                                                              'advanced_replication_directory': os.path.join(node2.get_path(), 'advrep')}})
        for node in cluster.nodelist():
            node.start(use_jna=True, wait_for_binary_proto=True, **(start_args if node is node2 else {}))
        node2.watch_log_for('DSE startup complete', timeout=300)
        self.dse_location = dse_snitch_location(cluster, node1)
        # Analytics polls its leases, and its worker its master, on node2 while the other nodes restart; DSE 5.1's Spark
        # master fails its shutdown when node2 stops
        self.fixture_dtest_setup.ignore_log_patterns = ("doesn't start, as DSE's", 'Exception while polling lease',
                                                        'Connection to master failed', 'SPARK-MASTER caused an exception in state SHUTTING_DOWN')

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        keyspaces = {row.keyspace_name for row in session.execute("SELECT keyspace_name FROM system_schema.keyspaces")}
        session.cluster.shutdown()
        logger.info('Keyspaces before the graphs: {}'.format(sorted(keyspaces)))
        self._create_graphs(node2)
        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        feature_keyspaces = {row.keyspace_name for row in session.execute("SELECT keyspace_name FROM system_schema.keyspaces")} - keyspaces
        tables = [(row.keyspace_name, row.table_name) for row in session.execute("SELECT keyspace_name, table_name FROM system_schema.tables")
                  if row.keyspace_name in feature_keyspaces]
        session.cluster.shutdown()
        logger.info('Keyspaces of DSE features: {}, tables: {}'.format(feature_keyspaces, tables))
        assert {'classic', 'classic_system'} | set(self.GRAPHS) <= feature_keyspaces

        self.upgrade_to_starting_version(nodes=[node1], start=False)
        self._assert_start_refused(node1, "storage_compatibility_mode {} doesn't start, as DSE's".format(mode))
        assert node1.grep_log(re.escape("node {} (host id {}) runs the workloads".format(node2.address(), self._host_id(node2))))
        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,), killed=True)

        node2.stop(wait_other_notice=True)
        node2.set_workloads([])
        node2.set_dse_configuration_options({'dsefs_options': {'enabled': False}, 'advanced_replication_options': {'enabled': False}})
        node2.start(wait_other_notice=True, wait_for_binary_proto=True, **start_args)

        self.upgrade_to_starting_version(nodes=[node1], start=False)
        # DSE 5.1's Analytics makes CFS keyspaces when it starts, on DSE's CFSCompactionStrategy
        if 'cfs' in keyspaces | feature_keyspaces:
            node1.set_configuration_options({'dse_table_features_enabled': True})
        node1.start(wait_other_notice=400, wait_for_binary_proto=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert feature_keyspaces <= {row.keyspace_name for row in session.execute("SELECT keyspace_name FROM system_schema.keyspaces")}
        for keyspace, table in tables:
            session.execute(SimpleStatement('SELECT * FROM "{}"."{}" LIMIT 10'.format(keyspace, table), consistency_level=ConsistencyLevel.ONE))
        if 'core' in self.GRAPHS:
            assert_all(session, "SELECT name FROM core.person", [['p{}'.format(i)] for i in range(5)], cl=ConsistencyLevel.ALL, ignore_order=True)
        session.cluster.shutdown()

        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,))
        node2.stop(wait_other_notice=True)
        node2.set_workloads(['graph'])
        mark = node2.mark_log()
        node2.start(wait_other_notice=True, wait_for_binary_proto=True, **start_args)
        node2.watch_log_for('DSE startup complete', from_mark=mark, timeout=300)
        self._assert_graphs(node2)

    # DSE Graph takes a replication factor up to the number of nodes it counts as available, which can be 1
    GRAPH_REPLICATION = "{'class': 'SimpleStrategy', 'replication_factor': 1}"
    # the graphs the DSE release makes: a classic graph, and a Core graph
    GRAPHS = ('classic', 'core')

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
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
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
        mark = node.mark_log()
        try:
            node.start(wait_other_notice=False, wait_for_binary_proto=False, jvm_args=jvm_args or [])
        except NodeError:
            # the node can exit before ccm sees it running
            pass
        node.watch_log_for(re.escape(refusal), from_mark=mark, timeout=300)
        assert_not_running(node)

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
        # the periodic commit log sync and the hints flush run every 10 seconds
        time.sleep(15)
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

    def _assert_replica_rows(self, node, vectors):
        session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
        assert_all(session, "SELECT k, v FROM ks.t", [[k, k] for k in range(20)], cl=ConsistencyLevel.ONE, ignore_order=True)
        assert_one(session, "SELECT k FROM ks.t WHERE v = 15", [15], cl=ConsistencyLevel.ONE)
        if vectors:
            assert_one(session, "SELECT k FROM ks.t ORDER BY e ANN OF [1.0, 5.0] LIMIT 1", [5])
        session.cluster.shutdown()

    def test_rollback_after_truncate(self):
        """
        A node in the DSE mode keeps a logged batch that a DSE node stored in its batchlog, and misses an LWT and a write
        that a DSE node hints to it; the tables are truncated through the node in the mode and through a DSE node, and
        the node is rolled back. DSE skips what predates the truncation: the batch's mutation, the hints, and the LWT's
        commit that a SERIAL read sends to the rolled back node; the same for tables that weren't truncated is applied.
        The batch's other table is in a keyspace whose one replica, a DSE node, is down during the batch and gets no hint,
        so that its row comes only from DSE's replay.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        cluster = self.cluster
        cluster.populate(3)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE KEYSPACE ks_one WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        for table in ('ks.batched', 'ks_one.batched_kept', 'ks.hint', 'ks.hint_kept', 'ks.lwt', 'ks.lwt_kept'):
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
        for table in ('lwt', 'lwt_kept'):
            assert_one(session, "INSERT INTO ks.{} (k, v) VALUES (1, 1) IF NOT EXISTS".format(table), [True], cl=ConsistencyLevel.QUORUM)
        session.cluster.shutdown()
        node1.start(wait_other_notice=True, wait_for_binary_proto=True)

        for node, tables in ((node1, ('batched', 'lwt')), (node2, ('hint',))):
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

        # node 1 completes the LWTs with node 3, which has the commits, before node 2 delivers the hints
        node2.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_none(session, "SELECT * FROM ks.lwt WHERE k = 1", cl=ConsistencyLevel.SERIAL)
        assert_one(session, "SELECT k, v FROM ks.lwt_kept WHERE k = 1", [1, 1], cl=ConsistencyLevel.SERIAL)
        session.cluster.shutdown()
        node3.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        assert_none(session, "SELECT * FROM ks.lwt", cl=ConsistencyLevel.ONE)
        assert_one(session, "SELECT k, v FROM ks.lwt_kept", [1, 1], cl=ConsistencyLevel.ONE)
        session.cluster.shutdown()

        # a restart resumes the delivery of hints
        node3.start(wait_other_notice=True, wait_for_binary_proto=True)
        node2.start(wait_other_notice=True, wait_for_binary_proto=True)
        wait_for_dse_hints_delivered(node2)
        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        for table in ('ks.batched', 'ks.hint', 'ks.lwt'):
            assert_none(session, "SELECT * FROM " + table, cl=ConsistencyLevel.ONE)
        for table in ('ks.hint_kept', 'ks.lwt_kept'):
            assert_one(session, "SELECT k, v FROM " + table, [1, 1], cl=ConsistencyLevel.ONE)

    def test_rollback_of_killed_node_after_truncate(self):
        """
        A node in the DSE mode logs writes to a table before and after a TRUNCATE, in a commit log segment that writes
        to another table keep, and is killed and started on DSE. DSE replays the segment but for the writes to the
        truncated table from before the truncation.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        cluster = self.cluster
        cluster.populate(3)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self.patient_cql_connection(node1, protocol_version=self.protocol_version)
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        for table in ('ks.truncated', 'ks.kept'):
            session.execute("CREATE TABLE {} (k int PRIMARY KEY, v int)".format(table))
        session.cluster.control_connection.wait_for_schema_agreement()
        session.cluster.shutdown()

        self.upgrade_to_starting_version(nodes=[node1])
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        for k in range(10):
            for table in ('ks.truncated', 'ks.kept'):
                session.execute(SimpleStatement("INSERT INTO {} (k, v) VALUES ({}, {})".format(table, k, k), consistency_level=ConsistencyLevel.ALL))
        session.execute("TRUNCATE ks.truncated")
        for table in ('ks.truncated', 'ks.kept'):
            session.execute(SimpleStatement("INSERT INTO {} (k, v) VALUES (10, 10)".format(table), consistency_level=ConsistencyLevel.ALL))
        session.cluster.shutdown()
        # the periodic commit log sync runs every 10 seconds
        time.sleep(15)
        node1.stop(gently=False)
        # ks.kept wasn't flushed, so its rows, and the segment with the writes from before the truncation, stay
        flushed = glob.glob(os.path.join(node1.get_path(), 'data*', 'ks', 'kept-*', '*-Data.db'))
        assert not flushed, 'ks.kept flushed on node1: {}'.format(flushed)

        node2.stop(wait_other_notice=True)
        node3.stop(wait_other_notice=True)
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

    def test_rollback_with_auth_changes(self):
        """
        With DSE's internal authentication and authorization, roles and grants made on a node in the DSE mode and on DSE
        nodes while they are mixed apply on every node, and stay after the node is rolled back to DSE. A MODIFY granted
        on the node in the DSE mode lets DSE nodes write and truncate; GRANT ALL there grants nothing DSE doesn't read.
        """
        self.prepare()
        cluster = self.cluster
        # no auth caches, so that each change applies at once on every node
        cluster.set_configuration_options({'roles_validity_in_ms': 0, 'permissions_validity_in_ms': 0})
        cluster.set_dse_configuration_options({'authentication_options': {'enabled': True, 'default_scheme': 'internal'},
                                               'authorization_options': {'enabled': True}})
        cluster.populate(3)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        session = self._superuser_session(node1)
        session.execute("ALTER KEYSPACE system_auth WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE KEYSPACE ks WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3}")
        session.execute("CREATE TABLE ks.t (k int PRIMARY KEY, v int)")
        session.execute("CREATE TABLE ks.u (k int PRIMARY KEY, v int)")
        session.execute("CREATE ROLE dse_user WITH PASSWORD = 'dse_user' AND LOGIN = true")
        session.execute("GRANT SELECT ON ks.t TO dse_user")
        session.cluster.shutdown()
        node1.nodetool('repair -full system_auth')

        self.upgrade_to_starting_version(nodes=[node1])

        session = self._superuser_session(node1)
        for statement in ["CREATE ROLE ml_user WITH PASSWORD = 'ml_user' AND LOGIN = true",
                          "CREATE ROLE ml_readers",
                          "GRANT ml_readers TO ml_user",
                          "GRANT SELECT ON ks.t TO ml_readers",
                          "GRANT MODIFY ON ks.t TO ml_user",
                          "GRANT ALL ON ks.u TO ml_user",
                          "GRANT MODIFY ON ks.t TO dse_user",
                          "CREATE ROLE ml_dropped WITH PASSWORD = 'ml_dropped' AND LOGIN = true",
                          "GRANT SELECT ON ks.u TO ml_dropped",
                          "DROP ROLE ml_dropped"]:
            session.execute(statement)
        with pytest.raises(InvalidRequest, match='Granting UNMASK and SELECT_MASKED is refused'):
            session.execute("GRANT UNMASK ON ks.u TO ml_user")
        session.cluster.shutdown()
        session = self._superuser_session(node2)
        session.execute("CREATE ROLE dse_user2 WITH PASSWORD = 'dse_user2' AND LOGIN = true")
        session.execute("GRANT SELECT ON ks.u TO dse_user2")
        session.execute("GRANT MODIFY ON ks.u TO dse_user2")
        session.cluster.shutdown()

        for node in (node1, node2, node3):
            self._assert_access(node, 'ml_user', allowed=["SELECT * FROM ks.t", "INSERT INTO ks.t (k, v) VALUES (1, 1)",
                                                          "SELECT * FROM ks.u", "INSERT INTO ks.u (k, v) VALUES (1, 1)"])
            self._assert_access(node, 'dse_user', allowed=["SELECT * FROM ks.t", "INSERT INTO ks.t (k, v) VALUES (2, 2)"],
                                refused=["SELECT * FROM ks.u"])
            self._assert_access(node, 'dse_user2', allowed=["SELECT * FROM ks.u", "INSERT INTO ks.u (k, v) VALUES (2, 2)"],
                                refused=["SELECT * FROM ks.t"])
            self._assert_login_refused(node, 'ml_dropped')

        session = self._superuser_session(node1)
        session.execute("REVOKE MODIFY ON ks.t FROM ml_user")
        session.execute("REVOKE ml_readers FROM ml_user")
        session.cluster.shutdown()
        session = self._superuser_session(node3)
        session.execute("REVOKE MODIFY ON ks.u FROM dse_user2")
        session.cluster.shutdown()
        for node in (node1, node2, node3):
            self._assert_access(node, 'ml_user', allowed=["SELECT * FROM ks.u"], refused=["SELECT * FROM ks.t", "INSERT INTO ks.t (k, v) VALUES (1, 1)"])
            self._assert_access(node, 'dse_user2', allowed=["SELECT * FROM ks.u"], refused=["INSERT INTO ks.u (k, v) VALUES (3, 3)"])
        self._check_auth_while_mixed(node1, node2)

        self.downgrade_to_version(self.test_version_metas[1], partial=True, nodes=(node1,))
        if self.test_version_metas[1].family == DSE_6_9:
            restart_after_rollback_to_dse_6_9(cluster, [node1])

        for node in (node1, node2, node3):
            self._assert_access(node, 'ml_user', allowed=["SELECT * FROM ks.u", "INSERT INTO ks.u (k, v) VALUES (4, 4)"],
                                refused=["SELECT * FROM ks.t", "INSERT INTO ks.t (k, v) VALUES (4, 4)"])
            self._assert_access(node, 'dse_user', allowed=["INSERT INTO ks.t (k, v) VALUES (5, 5)"], refused=["SELECT * FROM ks.u"])
            self._assert_access(node, 'dse_user2', allowed=["SELECT * FROM ks.u"], refused=["INSERT INTO ks.u (k, v) VALUES (5, 5)"])
            session = self._superuser_session(node)
            permissions = {(row.role, row.resource, row.permission) for row in session.execute("LIST ALL PERMISSIONS")}
            assert ('ml_user', '<table ks.u>', 'MODIFY') in permissions
            assert not [p for p in permissions if p[0] == 'ml_dropped']
            session.cluster.shutdown()
            self._assert_login_refused(node, 'ml_dropped')
        self._assert_access(node1, 'ml_user', allowed=["TRUNCATE ks.u"])
        self._assert_access(node2, 'dse_user', allowed=["TRUNCATE ks.t"])

    def _check_auth_while_mixed(self, node1, node2):
        pass

    def _superuser_session(self, node):
        return self.patient_exclusive_cql_connection(node, user='cassandra', password='cassandra', protocol_version=self.protocol_version)

    def _assert_login_refused(self, node, role):
        with pytest.raises(NoHostAvailable) as e:
            self.patient_exclusive_cql_connection(node, user=role, password=role, timeout=5, protocol_version=self.protocol_version)
        assert e.value.errors and all(isinstance(error, AuthenticationFailed) for error in e.value.errors.values()), e.value.errors

    def _assert_access(self, node, role, allowed=(), refused=()):
        session = self.patient_exclusive_cql_connection(node, user=role, password=role, protocol_version=self.protocol_version)
        for query in allowed:
            session.execute(query)
        for query in refused:
            with pytest.raises(Unauthorized):
                session.execute(query)
        session.cluster.shutdown()

    @pytest.mark.timeout(1800)
    def test_rollback_with_schema_changes(self):
        """
        Schema changes of every kind made on a node in the DSE mode and on a DSE node while they are mixed apply on every
        node, with one schema version: DSE takes the mode node's pushes, the mode node takes DSE's, and a DSE node that
        missed a change pulls it from the mode node. DSE loads the new schema at its restarts, and the mode node starts
        on DSE with it after the rollback. A table created without a compaction gets DSE's default.
        """
        self.prepare()
        target_meta = self.test_version_metas[1]
        vectors = target_meta.family == DSE_6_9
        cluster = self.cluster
        cluster.set_configuration_options({'enable_user_defined_functions': True})
        cluster.populate(3)
        set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        [node.start(use_jna=True, wait_for_binary_proto=True) for node in cluster.nodelist()]
        node1, node2, node3 = cluster.nodelist()
        self.dse_location = dse_snitch_location(cluster, node1)

        self.upgrade_to_starting_version(nodes=[node1])

        for node, keyspace in ((node1, 'ddl_mode'), (node2, 'ddl_dse')):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            for statement in self.SCHEMA_CHANGES + (VECTOR_SCHEMA_CHANGES if vectors else []):
                session.execute(statement.format(ks=keyspace))
            assert session.cluster.control_connection.wait_for_schema_agreement(wait_time=60)
            session.cluster.shutdown()
        self._assert_same_schema(keyspaces=('ddl_mode', 'ddl_dse'))
        session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version)
        for statement, message in self.REFUSED_SCHEMA_CHANGES:
            with pytest.raises(InvalidRequest, match=message):
                session.execute(statement)
        session.cluster.shutdown()
        for node in (node1, node2, node3):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            compaction = session.execute("SELECT compaction FROM system_schema.tables WHERE keyspace_name = 'ddl_mode' AND table_name = 't'").one().compaction
            assert compaction['class'] == 'org.apache.cassandra.db.compaction.SizeTieredCompactionStrategy', compaction
            session.cluster.shutdown()
        self._assert_schema_in_use()

        # a DSE node that missed a change pulls it from the mode node, which took it from the DSE node that made it
        node3.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        # the stopped node keeps its schema version, so the driver wouldn't see agreement
        session.cluster.max_schema_agreement_wait = 0
        session.execute("ALTER TABLE ddl_dse.t ADD z int", timeout=60)
        session.execute("ALTER TABLE ddl_mode.t ADD z int", timeout=60)
        session.cluster.shutdown()
        self._assert_same_schema(keyspaces=('ddl_mode', 'ddl_dse'), nodes=(node1, node2))
        node2.stop(wait_other_notice=True)
        node3.start(wait_for_binary_proto=True)
        self._assert_same_schema(keyspaces=('ddl_mode', 'ddl_dse'), nodes=(node1, node3))
        session = self.patient_exclusive_cql_connection(node3, protocol_version=self.protocol_version)
        for keyspace in ('ddl_mode', 'ddl_dse'):
            assert_one(session, "SELECT column_name FROM system_schema.columns WHERE keyspace_name = '{}' AND table_name = 't' AND column_name = 'z'".format(keyspace), ['z'])
        session.cluster.shutdown()
        node2.start(wait_for_binary_proto=True)
        self._assert_same_schema(keyspaces=('ddl_mode', 'ddl_dse'))
        self._check_schema_pull_from_dse(node1, node2)
        self._assert_schema_in_use()

        self.downgrade_to_version(target_meta, partial=True, nodes=(node1,))
        self._check_schema_after_rollback(node1, node2)
        self._assert_same_schema(keyspaces=('ddl_mode', 'ddl_dse'))
        self._assert_schema_in_use()

    def _check_schema_pull_from_dse(self, node1, node2):
        pass

    def _check_schema_after_rollback(self, node1, node2):
        pass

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

    def _assert_schema_in_use(self):
        """
        Writes through each node into the tables made on the mode node and on DSE, and reads them through every node
        with their indexes, function and aggregate.
        """
        nodes = self.cluster.nodelist()
        for i, node in enumerate(nodes):
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            for keyspace in ('ddl_mode', 'ddl_dse'):
                session.execute(SimpleStatement("INSERT INTO {}.t (k, c, v, n, x, m, a) VALUES (%s, 1, %s, %s, 1, {{'key{}': 1}}, {{street: 'main', zip: 1, city: 'c'}})"
                                                .format(keyspace, i), consistency_level=ConsistencyLevel.ALL),
                                [i, 'Value{}'.format(i), 10 + i])
                session.execute(SimpleStatement("INSERT INTO {}.opts (k, v) VALUES (%s, %s)".format(keyspace), consistency_level=ConsistencyLevel.ALL), [i, i])
            session.cluster.shutdown()
        for node in nodes:
            session = self.patient_exclusive_cql_connection(node, protocol_version=self.protocol_version)
            for keyspace in ('ddl_mode', 'ddl_dse'):
                for i in range(len(nodes)):
                    assert_one(session, "SELECT k FROM {}.t WHERE v = '{}'".format(keyspace, self.INDEXED_V.format(i)), [i], cl=ConsistencyLevel.ALL)
                    assert_one(session, "SELECT k FROM {}.t WHERE n = {}".format(keyspace, 10 + i), [i], cl=ConsistencyLevel.ALL)
                    assert_one(session, "SELECT k FROM {}.t WHERE m CONTAINS KEY 'key{}'".format(keyspace, i), [i], cl=ConsistencyLevel.ALL)
                    assert_one(session, "SELECT {}.plus1(n) FROM {}.t WHERE k = {}".format(keyspace, keyspace, i), [11 + i], cl=ConsistencyLevel.ALL)
                assert_one(session, "SELECT {}.total(v) FROM {}.opts".format(keyspace, keyspace), [sum(range(len(nodes)))], cl=ConsistencyLevel.ALL)
            session.cluster.shutdown()


    @pytest.mark.timeout(3000)
    def test_rollback_with_views(self):
        """
        Materialized views DSE made, of its legacy format (one filtering on a column outside its primary key) and of DSE
        6.7's format with hidden columns, keep their rows
        while two of four nodes run in the DSE mode and after they go back to DSE: writes through every node move rows
        between view partitions, into and out of a filter, keep them live through a hidden column only and delete them,
        also while a DSE node is down and gets hints, and after the base tables' sstables are compacted on the mode
        nodes and one is truncated through a mode node. Reads at ALL through a DSE node and a mode node return the rows
        the view definitions give from the base tables, with no digest mismatch between DSE and mode replicas, but one a
        read repair resolves in the legacy views' partitions rows moved out of and the view partitions of the keys
        written while the DSE node is down, also after the nodes that went back compact the views' sstables they wrote.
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
        if target_meta.family == DSE_6_9:
            restart_after_rollback_to_dse_6_9(cluster, [node2, node4])
            self._assert_views(coordinators=(node1, node2))

    @pytest.mark.timeout(3000)
    def test_upgrade_with_views(self):
        """
        Materialized views DSE made, a legacy view filtering on a column outside its primary key included, keep their
        rows through the upgrade from DSE to the DSE mode, UPGRADING and NONE, with writes through every node at each
        step and reads at ALL with no digest mismatch, but one a read repair resolves in the legacy views' partitions
        rows moved out of. In NONE, a column added to a base table gets a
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
        for round, mode in enumerate(('UPGRADING', 'NONE'), start=2):
            for node in cluster.nodelist():
                node.drain()
                node.stop(wait_other_notice=False)
                node.set_configuration_options({'storage_compatibility_mode': mode})
                node.start(wait_other_notice=400, wait_for_binary_proto=True)
            self._write_views(round=round)
            self._assert_views(coordinators=(node2, node4))
        repair_after_upgrade(cluster)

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
        self._assert_views(coordinators=(node1, node4))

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

    def _assert_views(self, coordinators):
        """
        Reads each partition of the views at ALL through each coordinator: the rows the view definitions give from the
        base tables, with no digest mismatch that a read repair doesn't resolve in the legacy view's partitions rows
        moved out of and the view partitions holding rows of keys written below ALL, and none elsewhere.
        """
        session = self.patient_exclusive_cql_connection(coordinators[0], protocol_version=self.protocol_version)
        all_cl = ConsistencyLevel.ALL
        t = list(session.execute(SimpleStatement("SELECT k, c, v, a, b FROM ks.t", consistency_level=all_cl)))
        t2 = list(session.execute(SimpleStatement("SELECT k, c FROM ks.t2", consistency_level=all_cl)))
        t3 = list(session.execute(SimpleStatement("SELECT k, c, v, a FROM ks.t3", consistency_level=all_cl)))
        session.cluster.shutdown()
        # the keys of VIEW_WRITES' rounds, and the rows they move away from
        keys = [10 * round + i for round in range(5) for i in range(len(self.cluster.nodelist()))]
        # each replica of a legacy view gets the deletion of a row moved out of a partition or out of the filter from its
        # own base replica, with that replica's time, which the digest includes: the partition's other rows are read on
        # their own first
        moved = [r.k for r in t if r.c == 1 and r.v == r.k + 100]
        moved_from = {"SELECT v, k, c, a, b FROM ks.t_lt WHERE v = {}".format(k) for k in moved} | {"SELECT c, k, a FROM ks.t_lf WHERE c = 1"}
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
    DseRollbackMixin for a rollback to DSE 5.1, which writes the commit log segments and hints files of the DSE mode and
    has legacy secondary indexes but no storage-attached ones.
    """
    DSE_SEGMENTS, DSE_HINTS = DseRollbackMixin.MODE_SEGMENTS, DseRollbackMixin.MODE_HINTS
    INDEX_ON_V = "CREATE INDEX ON ks.t (v)"
    SCHEMA_CHANGES = [statement.replace("CREATE CUSTOM INDEX t_v ON {ks}.t (v) USING 'StorageAttachedIndex' WITH OPTIONS = {{'case_sensitive': 'false'}}",
                                        "CREATE INDEX t_v ON {ks}.t (v)") for statement in SCHEMA_CHANGES] + [
        "CREATE TABLE {ks}.more (k int, c int, s int static, v int, PRIMARY KEY (k, c)) WITH speculative_retry = 'NONE'"
        " AND compression = {{'enabled': 'false'}} AND compaction = {{'class': 'TimeWindowCompactionStrategy'}}",
        "ALTER TABLE {ks}.more WITH speculative_retry = 'ALWAYS'",
        "ALTER TABLE {ks}.more RENAME c TO c2",
        "ALTER TABLE {ks}.more DROP s",
    ]
    REFUSED_SCHEMA_CHANGES = DseRollbackMixin.REFUSED_SCHEMA_CHANGES + [
        ("CREATE CUSTOM INDEX t_sai ON ddl_mode.t (x) USING 'StorageAttachedIndex'",
         "doesn't support: table ddl_mode.t index t_sai: index class 'StorageAttachedIndex'"),
        ("CREATE TABLE ddl_mode.{} (k int PRIMARY KEY)".format('n' * 49),
         "doesn't support: table ddl_mode.{}: name longer than 48 characters".format('n' * 49)),
    ]
    INDEXED_V = 'Value{}'
    GRAPHS = ('classic',)

    # DSE 5.1 doesn't repair or stream with a node in the DSE mode, refuses views keyed on two regular columns, and has
    # no views of DSE 6's format (test_legacy_view_while_mixed checks its own), storage-attached indexes,
    # NoopCompactionStrategy or DSE 6's search index options
    test_two_key_view_writes_of_killed_nodes = None
    test_full_repair_while_mixed = None
    test_zero_copy_streams_from_dse_while_mixed = None
    test_upgrade_refused_with_removed_compaction_strategy = None
    test_upgrade_and_rollback_with_search_index = None
    test_rollback_with_views = None
    test_upgrade_with_views = None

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

    def _check_auth_while_mixed(self, node1, node2):
        """
        The node in the DSE mode lists every permission, skipping the PROXY.* ones DSE 5.1 grants, and a table it drops
        loses the grants a DSE 5.1 node made on it, which the mode node's index of grants doesn't hold.
        """
        session = self._superuser_session(node1)
        assert ('ml_user', '<table ks.u>', 'SELECT') in {(row.role, row.resource, row.permission) for row in session.execute("LIST ALL PERMISSIONS")}
        session.execute("CREATE TABLE ks.dropped (k int PRIMARY KEY, v int)")
        session.cluster.shutdown()
        session = self._superuser_session(node2)
        session.execute("GRANT SELECT ON ks.dropped TO dse_user")
        session.cluster.shutdown()
        self._assert_access(node1, 'dse_user', allowed=["SELECT * FROM ks.dropped"])
        session = self._superuser_session(node1)
        session.execute("DROP TABLE ks.dropped")
        session.execute("CREATE TABLE ks.dropped (k int PRIMARY KEY, v int)")
        session.cluster.shutdown()
        for node in (node1, node2):
            self._assert_access(node, 'dse_user', refused=["SELECT * FROM ks.dropped"])

    def _check_schema_pull_from_dse(self, node1, node2):
        """
        The node in the DSE mode, down while a DSE 5.1 node makes a change, pulls it from DSE 5.1 at its start.
        """
        node1.stop(wait_other_notice=True)
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        session.cluster.max_schema_agreement_wait = 0
        session.execute("ALTER TABLE ddl_dse.t ADD pulled int", timeout=60)
        session.cluster.shutdown()
        node1.start(wait_for_binary_proto=True)
        self._assert_same_schema(keyspaces=('ddl_mode', 'ddl_dse'))

    def _check_schema_after_rollback(self, node1, node2):
        """
        DSE 5.1 alters the tables the node made in the DSE mode, which checks their options again, and compacts the
        schema tables the node wrote.
        """
        session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version)
        for table in ('opts', 't'):
            session.execute("ALTER TABLE ddl_mode.{} WITH comment = 'altered on DSE 5.1'".format(table))
        session.cluster.shutdown()
        node1.nodetool('compact system_schema')

    def test_repair_refused_while_mixed(self):
        """
        With one node in the DSE mode and two DSE 5.1 nodes, a repair started on the node in the mode, and one started
        on a DSE 5.1 node, fail. Once the node is back on DSE 5.1, repair succeeds.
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
            "with which this release doesn't repair", 'Got negative replies from endpoints', r'Repair session .* failed',
            # DSE 5.1's PREPARE, which the node answers with a failure
            'Some nodes involved in repair are on an incompatible major version',
            r'Repair .* failed', 'RepairException', 'Session completed with the following error')
        with pytest.raises(ToolError, match="is a DSE 5.1 node, with which this release doesn't repair"):
            node1.nodetool('repair -full ks')
        start = time.time()
        with pytest.raises(ToolError, match='negative replies from endpoints'):
            node2.nodetool('repair -full ks')
        assert time.time() - start < 60, 'the repair DSE 5.1 started failed after {} s'.format(time.time() - start)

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


def create_downgrade_class(clsname, version_metas, protocol_version, extra_config=None):
    if extra_config is None:
        extra_config = (('partitioner', 'org.apache.cassandra.dht.Murmur3Partitioner'),)

    if not dse_mode_path(version_metas[1], version_metas[0]):
        parent_classes = (TestDowngrade,)
    elif version_metas[1].family == DSE_5_1:
        parent_classes = (TestDowngrade, Dse51RollbackMixin)
    else:
        parent_classes = (TestDowngrade, DseRollbackMixin)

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
