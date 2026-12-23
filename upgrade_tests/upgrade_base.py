from ccmlib.version import LooseVersion

import logging
import pytest
import os
import shutil
import sys
import time

from abc import ABCMeta

from ccmlib.common import get_available_jdk_versions, get_jdk_version_int, get_version_from_build, is_win, update_java_version

from .dse_procedure import (DSE_JVM_OPTIONS, DSE_SHARED_CLUSTER_JVM_OPTIONS, DSE_START_SCHEMA_READ_ERRORS, FLUSH_OPTIONS,
                            dse_to_cc4_ignore_log_patterns, restart_dse_nodes_without_peer_tokens, set_dse_options,
                            set_jvm_options, stop_dse_nodes_for_upgrade)
from .shared_cluster import SETTLE_SECONDS, cluster_config
from .upgrade_manifest import (CASSANDRA_4_0, DSE_5_1, DSE_6_8, DSE_6_9, DSE_FAMILIES, HCD_1, dse_mode_path,
                               get_cluster_class, upgrade_options)

from dtest import Tester, create_ks

logger = logging.getLogger(__name__)


@pytest.mark.upgrade_test
@pytest.mark.skipif(sys.platform == 'win32', reason='Skip upgrade tests on Windows')
class UpgradeTester(Tester, metaclass=ABCMeta):
    """
    When run in 'normal' upgrade mode without specifying any version to run,
    this will test different upgrade paths depending on what version of C* you
    are testing. When run on 2.1 or 2.2, this will test the upgrade to 3.0.
    When run on 3.0, this will test the upgrade path to trunk. When run on
    versions above 3.0, this will test the upgrade path from 3.0 to HEAD.
    """
    NODES, RF, __test__, CL, UPGRADE_PATH = 2, 1, False, None, None
    # whether tests of the class run on one cluster with other tests of its upgrade path, see shared_cluster.py
    SHARES_CLUSTER = False
    # the keyspace prepare() creates; a test that needs another one adds a suffix to its name
    keyspace = 'ks'

    @pytest.fixture
    def fixture_dtest_setup(self, request):
        test = request.config.shared_clusters.test_for(request)
        yield test.dtest_setup if test else request.getfixturevalue('fixture_dtest_setup')
        if test:
            request.config.shared_clusters.finish(request, test)

    @pytest.fixture(autouse=True)
    def fixture_add_additional_log_patterns(self, fixture_dtest_setup):
        self.add_log_patterns(fixture_dtest_setup)

    def add_log_patterns(self, fixture_dtest_setup):
        # known non-critical bug during teardown:
        # https://issues.apache.org/jira/browse/CASSANDRA-12340
        if fixture_dtest_setup.dtest_config.cassandra_version_from_build < '2.2':
            _known_teardown_race_error = (
                'ScheduledThreadPoolExecutor$ScheduledFutureTask@[0-9a-f]+ '
                'rejected from org.apache.cassandra.concurrent.DebuggableScheduledThreadPoolExecutor'
            )
            fixture_dtest_setup.ignore_log_patterns = fixture_dtest_setup.ignore_log_patterns \
                                                      + [_known_teardown_race_error]

        fixture_dtest_setup.ignore_log_patterns = fixture_dtest_setup.ignore_log_patterns + [
            r'RejectedExecutionException.*ThreadPoolExecutor has shut down',  # see  CASSANDRA-12364
            r'Collectd is only supported on Linux',
            # DSE 5.1 at its start
            r'The following nodes seems to be down',
        ]
        if self.UPGRADE_PATH:
            fixture_dtest_setup.ignore_log_patterns = dse_to_cc4_ignore_log_patterns(
                [self.UPGRADE_PATH.starting_meta, self.UPGRADE_PATH.upgrade_meta])
        if self.UPGRADE_PATH and self.UPGRADE_PATH.starting_meta.family in DSE_FAMILIES:
            fixture_dtest_setup.ignore_log_patterns = DSE_START_SCHEMA_READ_ERRORS

    @pytest.fixture(autouse=True)
    def around_test(self):
        self.validate_class_config()
        logger.info("Upgrade test beginning, setting CASSANDRA_VERSION to {}, and jdk to {}. (Prior values will be restored after test)."
                    .format(self.UPGRADE_PATH.starting_version, self.UPGRADE_PATH.starting_meta.java_version))

        previous_java_home = os.environ['JAVA_HOME']
        previous_cassandra_version = os.environ['CASSANDRA_VERSION'] if 'CASSANDRA_VERSION' in os.environ else None

        os.environ['CASSANDRA_VERSION'] = self.UPGRADE_PATH.starting_version

        yield

        os.environ['JAVA_HOME'] = previous_java_home
        if previous_cassandra_version:
            os.environ['CASSANDRA_VERSION'] = previous_cassandra_version

        # Ignore errors before upgrade on Windows
        # We ignore errors from 2.1, because windows 2.1
        # support is only beta. There are frequent log errors,
        # related to filesystem interactions that are a direct result
        # of the lack of full functionality on 2.1 Windows, and we dont
        # want these to pollute our results.
        if is_win() and self.cluster.version() <= '2.2':
            self.cluster.nodelist()[1].mark_log_for_errors()

    def prepare(self, ordered=False, create_keyspace=True, use_cache=False, use_thrift=False,
                nodes=None, rf=None, protocol_version=None, cl=None, extra_config_options=None, **kwargs):
        nodes = self.NODES if nodes is None else nodes
        rf = self.RF if rf is None else rf

        cl = self.CL if cl is None else cl
        self.CL = cl  # store for later use in do_upgrade

        assert nodes >= 2, "backwards compatibility tests require at least two nodes"

        self.protocol_version = protocol_version if protocol_version is not None else self.UPGRADE_PATH.starting_meta.max_proto_v

        start_rpc = kwargs.pop('start_rpc', False)

        def start_cluster():
            self._start_cluster(nodes, ordered, use_cache, use_thrift, start_rpc, extra_config_options)

        if self.shared_cluster_test:
            config = 'different options' if use_cache or use_thrift or start_rpc or extra_config_options \
                else cluster_config(self, nodes, ordered)
            self.shared_cluster_test.cluster.start_once(config, start_cluster)
        else:
            start_cluster()

        cluster = self.cluster
        node1 = cluster.nodelist()[0]
        time.sleep(0.2)

        logger.info("nodes started on {}, connecting with protocol_version: {}; cl: ".format(cluster.version(), self.protocol_version, cl))
        if cl:
            session = self.patient_cql_connection(node1, protocol_version=self.protocol_version, consistency_level=cl, **kwargs)
        else:
            session = self.patient_cql_connection(node1, protocol_version=self.protocol_version, **kwargs)
        if create_keyspace:
            create_ks(session, self.keyspace, rf)

        return self._with_own_statements(session)

    def _start_cluster(self, nodes, ordered, use_cache, use_thrift, start_rpc, extra_config_options):
        cluster = self.cluster

        self.reinit_cluster_for_family(self.UPGRADE_PATH.starting_meta)

        # if current jdk is not compatible with starting_version, use the highest available JDK version that is
        if get_jdk_version_int() not in self.UPGRADE_PATH.starting_meta.java_versions:
            available__starting_versions = [v for v in get_available_jdk_versions(os.environ) if v in self.UPGRADE_PATH.starting_meta.java_versions]
            if available__starting_versions:
                update_java_version(jvm_version=available__starting_versions[-1])
            else:
                raise AssertionError("No overlapping versions found between available_versions {} and starting_meta.java_versions {}"
                                 .format(available__starting_versions, self.UPGRADE_PATH.starting_meta.java_versions))

        cluster.set_install_dir(version=self.UPGRADE_PATH.starting_version)

        self.reinit_cluster_for_family(self.UPGRADE_PATH.starting_meta)

        # if current jdk is not compatible with starting_version, use the highest available JDK version that is
        if get_jdk_version_int() not in self.UPGRADE_PATH.starting_meta.java_versions:
            available__starting_versions = [v for v in get_available_jdk_versions(os.environ) if v in self.UPGRADE_PATH.starting_meta.java_versions]
            if available__starting_versions:
                update_java_version(jvm_version=available__starting_versions[-1])
            else:
                raise AssertionError("No overlapping versions found between available_versions {} and starting_meta.java_versions {}"
                                    .format(available__starting_versions, self.UPGRADE_PATH.starting_meta.java_versions))

        self.install_nodetool_legacy_parsing()
        self.fixture_dtest_setup.reinitialize_cluster_for_different_version()

        if ordered:
            cluster.set_partitioner("org.apache.cassandra.dht.ByteOrderedPartitioner")

        if use_cache:
            cluster.set_configuration_options(values={'row_cache_size_in_mb': 100})

        if use_thrift:
            cluster.set_configuration_options(values={'start_rpc': 'true'})

        if start_rpc:
            cluster.set_configuration_options(values={'start_rpc': True})

        cluster.set_configuration_options(values={'internode_compression': 'none', 'endpoint_snitch': 'SimpleSnitch'})

        if self.is_dse_mode_path():
            cluster.set_configuration_options(values=FLUSH_OPTIONS)

        if extra_config_options:
            cluster.set_configuration_options(values=extra_config_options)

        if self.UPGRADE_PATH.starting_meta.family == HCD_1:
            # HCD 1.2 refuses a second index on a table and IN restrictions with more than 25 combinations by default
            cluster.set_configuration_options(values={'guardrails': {'secondary_index_per_table_failure_threshold': -1,
                                                                     'in_select_cartesian_product_failure_threshold': -1}})

        # XXX - improve when upgrade tests using authenticator|authorizer|role_manager are added and need values preserved/transformed
        default_auth_values = {'authenticator': 'AllowAllAuthenticator', 'authorizer': 'AllowAllAuthorizer', 'role_manager': 'CassandraRoleManager'}
        for option, supported_default_value in default_auth_values.items():
            if option not in cluster._config_options or cluster._config_options[option] != supported_default_value:
                logger.info("Setting {} from {} back to supported default of {}".format(option, cluster._config_options.get(option), supported_default_value))
                cluster.set_configuration_options(values={option: supported_default_value})

        cluster.populate(nodes)
        dse_options = DSE_JVM_OPTIONS if self.is_dse_mode_path() else ()
        if self.shared_cluster_test and self.UPGRADE_PATH.starting_meta.family in DSE_FAMILIES:
            dse_options += DSE_SHARED_CLUSTER_JVM_OPTIONS
        if dse_options:
            set_jvm_options(cluster.nodelist(), *dse_options)
        cluster.start()
        if self.is_dse_mode_path():
            restart_dse_nodes_without_peer_tokens(cluster)

    def do_upgrade(self, session, use_thrift=False, return_nodes=False, extra_config_options=None, **kwargs):
        """
        Upgrades the first node in the cluster and returns a list of
        (is_upgraded, Session) tuples.  If `is_upgraded` is true, the
        Session is connected to the upgraded node. If `return_nodes`
        is True, a tuple of (is_upgraded, Session, Node) will be
        returned instead. `extra_config_options` are set on the upgraded node.
        """
        session.cluster.shutdown()
        if self.shared_cluster_test:
            assert not use_thrift and not extra_config_options, 'the test upgrades a node with options: mark it with own_cluster'
            self.shared_cluster_test.wait_for_upgrade()
        else:
            self.upgrade_first_node(use_thrift, extra_config_options)
        node1 = self.cluster.nodelist()[0]
        node2 = self.cluster.nodelist()[1]

        logger.info("node1 started on {}, connecting with protocol_version: {}; cl: ".format(node1.get_cassandra_version(), self.protocol_version, self.CL))
        sessions_and_meta = []
        if self.CL:
            session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version, consistency_level=self.CL, **kwargs)
        else:
            session = self.patient_exclusive_cql_connection(node1, protocol_version=self.protocol_version, **kwargs)
        session.set_keyspace(self.keyspace)
        self._with_own_statements(session)

        if return_nodes:
            sessions_and_meta.append((True, session, node1))
        else:
            sessions_and_meta.append((True, session))

        # open a second session with the node on the old version
        if self.CL:
            session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version, consistency_level=self.CL, **kwargs)
        else:
            session = self.patient_exclusive_cql_connection(node2, protocol_version=self.protocol_version, **kwargs)
        session.set_keyspace(self.keyspace)
        self._with_own_statements(session)

        if return_nodes:
            sessions_and_meta.append((False, session, node2))
        else:
            sessions_and_meta.append((False, session))

        # Let the nodes settle briefly before yielding connections in turn (on the upgraded and non-upgraded alike)
        # CASSANDRA-11396 was the impetus for this change, wherein some apparent perf noise was preventing
        # CL.ALL from being reached. The newly upgraded node needs to settle because it has just barely started, and each
        # non-upgraded node needs a chance to settle as well, because the entire cluster (or isolated nodes) may have been doing resource intensive activities
        # immediately before. The nodes of a shared cluster settle once, after its upgrade.
        for s in sessions_and_meta:
            if not self.shared_cluster_test:
                time.sleep(SETTLE_SECONDS)
            yield s

    def _with_own_statements(self, session):
        """
        Makes the statements a test prepares differ from those of the other tests of its cluster by a comment. A node that
        doesn't know the version of every node identifies an unqualified statement by its text without the keyspace, so
        tests that prepare the same text would write to each other's tables (CASSANDRA-15252).
        """
        if self.shared_cluster_test:
            prepare = session.prepare
            session.prepare = lambda query, *args, **kwargs: prepare('/* {} */ {}'.format(self.keyspace, query), *args, **kwargs)
        return session

    def upgrade_first_node(self, use_thrift=False, extra_config_options=None):
        self.install_nodetool_legacy_parsing()
        self.upgrade_node(self.cluster.nodelist()[0], use_thrift, extra_config_options=extra_config_options)

    def flush(self, *keyspaces):
        """
        Flushes the keyspaces, by default the test's, on every node.
        """
        for keyspace in keyspaces or (self.keyspace,):
            self.cluster.nodetool('flush ' + keyspace)

    def upgrade_node(self, node, use_thrift=False, extra_config_options=None, start=True):
        """
        Stops `node` as the upgrade path's procedure does, sets it up on the upgrade version and, if `start`, starts it.
        Returns the version of its new build.
        """
        # stop the nodes, this can fail due to https://issues.apache.org/jira/browse/CASSANDRA-8220 on MacOS
        # for the tests that run against 2.0. You will need to run those in Linux.
        if self.UPGRADE_PATH.starting_meta.family in DSE_FAMILIES:
            # the tests write at ALL or with one replica
            stop_dse_nodes_for_upgrade([node], dse_mode=self.is_dse_mode_path(), writes_in_flight=False, gently=True)
        else:
            node.drain()
            node.stop(gently=True)

        # Ignore errors before upgrade on Windows
        # We ignore errors from 2.1, because windows 2.1
        # support is only beta. There are frequent log errors,
        # related to filesystem interactions that are a direct result
        # of the lack of full functionality on 2.1 Windows, and we dont
        # want these to pollute our results.
        if is_win() and self.cluster.version() <= '2.2':
            node.mark_log_for_errors()

        logger.debug('upgrading {} to {}'.format(node.name, self.UPGRADE_PATH.upgrade_version))

        self.reinit_cluster_for_family(self.UPGRADE_PATH.upgrade_meta)
        if node.__class__ != self.cluster.getNodeClass():
            old_conf = node.get_conf_dir()
            node.__class__ = self.cluster.getNodeClass()
            shutil.copytree(old_conf, node.get_conf_dir())

        node.set_install_dir(version=self.UPGRADE_PATH.upgrade_version)
        self.install_legacy_parsing(node)
        if self.is_dse_mode_path():
            # DSE_5_1 refuses TRUNCATE, which these tests run between their steps, to keep a rollback to DSE 5.1 safe;
            # they never roll back, so they take the mode's opt-out
            options = ('-Dcassandra.storage_compatibility_mode.allow_ddl=true',) \
                if self.UPGRADE_PATH.starting_meta.family == DSE_5_1 else ()
            set_jvm_options([node], *options)
        elif self.shared_cluster_test and self.UPGRADE_PATH.starting_meta.family in DSE_FAMILIES:
            set_jvm_options([node])

        # this is a bandaid; after refactoring, upgrades should account for protocol version
        new_version_from_build = get_version_from_build(node.get_install_dir())

        # Check if a since annotation with a max_version was set on this test.
        # The since decorator can only check the starting version of the upgrade,
        # so here we check to new version of the upgrade as well.
        if hasattr(self, 'max_version') and self.max_version is not None and new_version_from_build >= self.max_version:
            pytest.skip(reason="Skipping test, new version {} is equal to or higher than "
                               "max version {}".format(new_version_from_build, self.max_version))

        if (new_version_from_build >= '3' and self.protocol_version is not None and self.protocol_version < 3):
            pytest.skip(reason='Protocol version {} incompatible '
                               'with Cassandra version {}'.format(self.protocol_version, new_version_from_build))
        node.set_log_level(logging.getLevelName(logging.root.level))
        node.set_configuration_options(values={'internode_compression': 'none'})
        node.set_configuration_options(values=upgrade_options(self.UPGRADE_PATH.starting_meta, self.UPGRADE_PATH.upgrade_meta))
        if extra_config_options:
            node.set_configuration_options(values=extra_config_options)

        if use_thrift and node.get_cassandra_version() < '4':
            node.set_configuration_options(values={'start_rpc': 'true'})

        if start:
            # a node that refuses to start fails here at once, not after the time its peers have to notice it
            peers = [(peer, peer.mark_log()) for peer in self.cluster.nodelist() if peer is not node and peer.is_live()]
            node.start(wait_other_notice=False, wait_for_binary_proto=True)
            for peer, mark in peers:
                peer.watch_log_for_alive(node, from_mark=mark)
        return new_version_from_build

    def upgrade_remaining_nodes(self, extra_config_options=None):
        """
        Upgrades the nodes that `do_upgrade` left on the starting version, one at a time.
        """
        for node in self.cluster.nodelist()[1:]:
            self.upgrade_node(node, extra_config_options=extra_config_options)

    def is_dse_mode_path(self):
        return dse_mode_path(self.UPGRADE_PATH.starting_meta, self.UPGRADE_PATH.upgrade_meta)

    def skip_from_dse_6(self, reason):
        if self.UPGRADE_PATH.starting_meta.family in (DSE_6_8, DSE_6_9):
            pytest.skip(reason)

    def get_version(self):
        node1 = self.cluster.nodelist()[0]
        return node1.get_cassandra_version()

    def get_node_versions(self):
        return [n.get_cassandra_version() for n in self.cluster.nodelist()]

    def node_version_above(self, version):
        return min(self.get_node_versions()) >= version

    def get_node_version(self, is_upgraded):
        """
        Used in places where is_upgraded was used to determine if the node version was >=2.2.
        """
        node_versions = self.get_node_versions()
        assert len({v.vstring for v in node_versions}) <= 2
        return max(node_versions) if is_upgraded else min(node_versions)

    def validate_class_config(self):
        # check that an upgrade path is specified
        subclasses = self.__class__.__subclasses__()
        no_upgrade_path_error = (
            'No upgrade path specified. {klaus} may not be configured to run as a test.'.format(klaus=self.__class__) +
            (' Did you mean to run one of its subclasses, such as {sub}?'.format(sub=subclasses[0])
             if subclasses else
             '')
        )
        assert self.UPGRADE_PATH is not None, no_upgrade_path_error

    def upgrade_version_family(self):
        """
        Returns a hopefully useful version string that can be compared
        to tune test behavior. For trunk this returns trunk, for an earlier
        version like github:apache/cassandra-3.11 it returns a version number
        as a string
        """
        return self.UPGRADE_PATH.upgrade_meta.family

    def upgrade_is_version_4_or_greater(self):
        upgrade_version = LooseVersion(self.upgrade_version_family())
        return upgrade_version >= CASSANDRA_4_0

    def reinit_cluster_for_family(self, meta):
        meta_family_class = get_cluster_class(meta.family)
        if self.cluster.__class__ != meta_family_class:
            logger.info("changing cluster type to {} (from {} bc {})".format(meta_family_class, self.cluster.__class__, meta))
            self.cluster.__class__ = meta_family_class
            # todo – move to `Cluster.reinit()` (so subclasses can reinit their own fields)
            self.cluster._cassandra_version = self.cluster.dse_username = self.cluster.dse_password = self.cluster.opscenter = None
            set_dse_options(self.cluster, meta.family)
            return True
        return False
