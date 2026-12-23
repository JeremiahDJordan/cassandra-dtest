from ccmlib.version import LooseVersion

import logging
import operator
import os
import pprint
import pytest
import random
import shutil
import signal
import time
import uuid

from collections import defaultdict, namedtuple
from multiprocessing import Array, Event, Process, Queue, Value
from multiprocessing.connection import wait
from queue import Empty, Full

from cassandra import ConsistencyLevel, WriteTimeout, DriverException, OperationTimedOut, Unavailable
from cassandra.concurrent import execute_concurrent
from cassandra.policies import ConstantReconnectionPolicy
from cassandra.query import SimpleStatement

from dtest import Tester, needs_cms_initialize
from tools.misc import generate_ssl_stores, new_node
from . import upgrade_manifest
from .dse_procedure import (DSE_JVM_OPTIONS, DSE_START_SCHEMA_READ_ERRORS, FLUSH_OPTIONS, drain_and_stop, dse_snitch_location,
                            dse_to_cc4_ignore_log_patterns, repair_after_upgrade, restart_in_mode, restore_environment,
                            rolling_table_options, set_dse_internode_ssl, set_dse_location, set_dse_options, set_jvm_options,
                            start_new_cluster, start_nodes, stop_cluster, stop_dse_nodes_for_upgrade, use_dse_51_jdk,
                            wait_for_dse_6_hints_files_gone, wait_for_one_schema_version)
from .upgrade_manifest import (build_upgrade_pairs, jdk_compatible_steps,
                               current_4_0_x, current_4_1_x, current_5_0_x,
                               indev_trunk,
                               CASSANDRA_5_0,
                               CC4, CC5, DSE_FAMILIES, HCD_1, HCD_2, dse_mode_path,
                               get_cluster_class, is_converged_core_6_0, upgrade_options,
                               RUN_STATIC_UPGRADE_MATRIX, CURRENT_JAVA_VERSION)

logger = logging.getLogger(__name__)

CC_FAMILIES = (CC4, CC5, HCD_1, HCD_2)

# how many writes, and verified reads of rows written since the last step, each coordinator completes in each state of a
# rolling upgrade, the last one included
OPERATIONS_IN_EACH_STATE = 1000
# how many rows the writes are ahead of the reads: those written while a node restarts are read once it is back, as many
# by each of three coordinators as they read of the rows written after that
UNVERIFIED_ROWS = 3000


class RollingTraffic(object):
    """
    Counts the writes of data_writer and the reads of data_checker by coordinator, across their processes.
    """
    def __init__(self, nodes):
        self.coordinators = [node.address() for node in nodes]
        self.writes = Array('L', len(nodes), lock=False)
        self.reads = Array('L', len(nodes), lock=False)
        self.step = Value('L', 0, lock=False)

    def count_write(self, result):
        self.writes[self.coordinators.index(result.response_future.coordinator_host.address)] += 1

    def count_read(self, result, step):
        """Counts a verified read of a row written in `step`, if that is the current one."""
        if step == self.step.value:
            self.reads[self.coordinators.index(result.response_future.coordinator_host.address)] += 1

    def wait_for_requests(self, tester, operations=OPERATIONS_IN_EACH_STATE, timeout=60, minimum=100):
        """
        Waits until each node has coordinated `operations` writes, and `operations` reads that returned the value
        written, of rows written since this call: until then the driver may not use every node, and a node that read or
        wrote wrong would not be found. On a slow host the wait ends after `timeout` with at least `minimum` of each.
        """
        self.step.value += 1
        writes, reads = list(self.writes), list(self.reads)
        start = time.time()
        while True:
            tester._check_on_subprocs(tester.fixture_dtest_setup.subprocs)
            done = {node: (w - w0, r - r0) for node, w, w0, r, r0 in zip(self.coordinators, self.writes, writes, self.reads, reads)}
            fewest = min(min(counts) for counts in done.values())
            if fewest >= operations:
                break
            if time.time() - start > timeout:
                assert fewest >= minimum, 'writes and verified reads by coordinator after {} s: {}'.format(timeout, done)
                break
            time.sleep(0.1)
        logger.info('Writes and verified reads by coordinator in {:.1f} s: {}'.format(time.time() - start, done))


def rolling_session(tester):
    """
    A session of data_writer or data_checker, which soon uses a node again after its restart: it retries the connection
    every second, and its driver's few threads don't wait for schema agreement, which nodes in two compatibility modes can
    take a minute to reach.
    """
    session = tester.patient_cql_connection(tester.node1, keyspace="upgrade", protocol_version=tester.protocol_version)
    session.cluster.max_schema_agreement_wait = 0
    session.cluster.reconnection_policy = ConstantReconnectionPolicy(1, max_attempts=None)
    return session


def data_writer(tester, to_verify_queue, verification_done_queue, rewrite_probability=0, stop_writes=None, traffic=None):
    """
    Process for writing/rewriting data continuously.

    Pushes to a queue to be consumed by data_checker.

    Pulls from a queue of already-verified rows written by data_checker that it can overwrite.

    Intended to be run using multiprocessing.
    """
    # 'tester' is a cloned object so we shouldn't be inappropriately sharing anything with another process
    session = rolling_session(tester)

    running = True

    prepared = session.prepare("UPDATE cf SET v=? WHERE k=?")
    prepared.consistency_level = ConsistencyLevel.QUORUM

    def handle_sigterm(signum, frame):
        nonlocal running
        running = False

    def shutdown_gently():
        logger.info("Data writer process terminating, closing queues")
        to_verify_queue.close()
        verification_done_queue.close()
        session.shutdown()

    signal.signal(signal.SIGTERM, handle_sigterm)

    timeout_retries = 0
    retried = None  # the write to retry after a timeout or unavailable error
    while running and (stop_writes is None or not stop_writes.is_set()):
        try:
            if retried:
                key, val = retried
            else:
                key = None

                if (rewrite_probability > 0) and (random.randint(0, 100) <= rewrite_probability):
                    try:
                        key = verification_done_queue.get_nowait()
                    except Empty:
                        # we wanted a re-write but the re-writable queue was empty. oh well.
                        pass

                key = key or uuid.uuid4()

                val = uuid.uuid4()
                retried = (key, val)

            step = traffic.step.value if traffic else None
            result = session.execute(prepared, (val, key))
            retried = None
            timeout_retries = 0
            if traffic:
                traffic.count_write(result)

            to_verify_queue.put((key, val, step))
        except (OperationTimedOut, Unavailable):
            # a node that just started can take requests before it has marked its peers up
            if timeout_retries > 2:
                logger.error("Error in data writer process!", exc_info=True)
                shutdown_gently()
                raise
            timeout_retries += 1
            time.sleep(1)
            continue
        except DriverException as dex:
            if "ID mismatch while trying to reprepare" in str(dex):
                time.sleep(1)  # Pstmnt id mismatch, retry. See CASSANDRA-15252/17140
                continue
            else:
                logger.error("Error in data writer process!", exc_info=True)
                shutdown_gently()
                raise
        except Exception as ex:
            logger.error("Error in data writer process!", exc_info=True)
            shutdown_gently()
            raise

    if stop_writes is not None:
        to_verify_queue.put(None)
    shutdown_gently()


def log_wrong_read(tester, key, expected_val, result, rows):
    """
    Logs the coordinator of a QUORUM read of data_checker that didn't return the expected value, then the row read at ONE
    on each node and once more at QUORUM. The reads at ONE come first, as the one at QUORUM can repair the replicas.
    """
    logger.error("Read of key {} at QUORUM on {} returned {}, expected {}".format(
        key, result.response_future.coordinator_host, rows, expected_val))
    nodes = tester.cluster.nodelist()
    for node, cl in [(node, ConsistencyLevel.ONE) for node in nodes] + [(nodes[0], ConsistencyLevel.QUORUM)]:
        cl_name = ConsistencyLevel.value_to_name[cl]
        try:
            session = tester.exclusive_cql_connection(node, keyspace="upgrade", protocol_version=tester.protocol_version)
            query = SimpleStatement("SELECT v, writetime(v) FROM cf WHERE k={}".format(key), consistency_level=cl)
            logger.error("{} at {}: {}".format(node.name, cl_name, list(session.execute(query, timeout=30))))
        except Exception:
            logger.error("{} at {}: read failed".format(node.name, cl_name), exc_info=True)


def data_checker(tester, to_verify_queue, verification_done_queue, traffic=None):
    """
    Process for checking data continuously.

    Pulls from a queue written to by data_writer to know what to verify.

    Pushes to a queue to tell data_writer what's been verified and could be a candidate for re-writing.

    Intended to be run using multiprocessing.
    """
    # The writer may already have stopped reading optional rewrite candidates when the checker exits.
    verification_done_queue.cancel_join_thread()
    # 'tester' is a cloned object so we shouldn't be inappropriately sharing anything with another process
    session = rolling_session(tester)

    running = True

    prepared = session.prepare("SELECT v FROM cf WHERE k=?")
    prepared.consistency_level = ConsistencyLevel.QUORUM

    def handle_sigterm(signum, frame):
        nonlocal running
        running = False

    def shutdown_gently():
        logger.info("Data checker process terminating, closing queues")
        to_verify_queue.close()
        verification_done_queue.close()
        session.shutdown()

    signal.signal(signal.SIGTERM, handle_sigterm)

    timeout_retries = 0
    retried = None  # the row to read again after a timeout or unavailable error
    while running:
        try:
            # here we could block, but if the writer process terminates early with an empty queue
            # we would end up blocking indefinitely
            row = retried or to_verify_queue.get_nowait()
            if row is None:
                break
            key, expected_val, step = row
            retried = row

            result = session.execute(prepared, (key,), timeout=30)
            rows = list(result)
            if not rows or rows[0][0] != expected_val:
                log_wrong_read(tester, key, expected_val, result, rows)
            actual_val = rows[0][0]
            retried = None
            timeout_retries = 0
        except Empty:
            time.sleep(1)  # let's not eat CPU if the queue is empty
            logger.info("to_verify_queue is empty: %d" % to_verify_queue.qsize())
            continue
        except (OperationTimedOut, Unavailable):
            # a node that just started can take requests before it has marked its peers up
            if timeout_retries > 2:
                logger.error("Error in data checker process!", exc_info=True)
                shutdown_gently()
                raise
            timeout_retries += 1
            time.sleep(1)
            continue
        except DriverException as dex:
            if "ID mismatch while trying to reprepare" in str(dex):
                time.sleep(1)  # Pstmnt id mismatch, retry. See CASSANDRA-15252/17140
                continue
            else:
                logger.error("Error in data checker process!", exc_info=True)
                shutdown_gently()
                raise
        except Exception as ex:
            logger.error("Error in data checker process!", exc_info=True)
            shutdown_gently()
            raise
        else:
            try:
                verification_done_queue.put_nowait(key)
            except Full:
                # the rewritable queue is full, not a big deal. drop this one.
                # we keep the rewritable queue held to a modest max size
                # and allow dropping some rewritables because we don't want to
                # rewrite rows in the same sequence as originally written
                pass
            except Exception as ex:
                logger.error("Failed to put into verification_done_queue", exc_info=True)

        assert expected_val == actual_val, "Data did not match expected value!"
        if traffic:
            traffic.count_read(result, step)

    shutdown_gently()


def finish_rolling_writes(tester, stop_writes, writer, checker, queue):
    timeout_s = 1200
    deadline = time.monotonic() + timeout_s
    tester._check_on_subprocs([writer, checker])
    stop_writes.set()
    # The writer's final queue entry follows all its rows. The checker can still be reading after dequeueing the last row.
    remaining = {worker.sentinel: worker for worker in (writer, checker)}
    while remaining:
        finished = wait(remaining, timeout=max(0, deadline - time.monotonic()))
        if not finished:
            raise RuntimeError("Timed out draining writes with {} still running".format(
                ", ".join(worker.name for worker in remaining.values())))
        for sentinel in finished:
            worker = remaining.pop(sentinel)
            worker.join()
            if worker.exitcode:
                tester.fixture_dtest_setup.stop_subprocs()
    tester._wait_until_queue_condition('writes pending verification', queue, operator.le, 0,
                                       max_wait_s=max(1, deadline - time.monotonic()))
    tester.fixture_dtest_setup.stop_subprocs()


def counter_incrementer(tester, to_verify_queue, verification_done_queue, rewrite_probability=0):
    """
    Process for incrementing counters continuously.

    Pushes to a queue to be consumed by counter_checker.

    Pulls from a queue of already-verified rows written by data_checker that it can increment again.

    Intended to be run using multiprocessing.
    """
    # 'tester' is a cloned object so we shouldn't be inappropriately sharing anything with another process
    session = tester.patient_cql_connection(tester.node1, keyspace="upgrade", protocol_version=tester.protocol_version)

    running = True

    prepared = session.prepare("UPDATE countertable SET c = c + 1 WHERE k1=?")
    prepared.consistency_level = ConsistencyLevel.QUORUM

    def handle_sigterm(signum, frame):
        nonlocal running
        running = False

    def shutdown_gently():
        logger.info("Counter incrementer process terminating, closing queues")
        to_verify_queue.close()
        verification_done_queue.close()
        session.shutdown()

    signal.signal(signal.SIGTERM, handle_sigterm)

    timeout_retries = 0
    while running:
        try:
            key = None
            count = 0  # this will get set to actual last known count if we do a re-write

            if (rewrite_probability > 0) and (random.randint(0, 100) <= rewrite_probability):
                try:
                    key, count = verification_done_queue.get_nowait()
                except Empty:
                    # we wanted a re-write but the re-writable queue was empty. oh well.
                    pass

            key = key or uuid.uuid4()

            session.execute(prepared, (key))

            to_verify_queue.put_nowait((key, count + 1,))
        except DriverException as dex:
            if "ID mismatch while trying to reprepare" in str(dex):
                time.sleep(1)  # Pstmnt id mismatch, retry. See CASSANDRA-15252/17140
                continue
            else:
                logger.error("Error in counter incrementer process!", exc_info=True)
                shutdown_gently()
                raise
        except OperationTimedOut:
            if timeout_retries > 2:
                shutdown_gently()
                raise
            timeout_retries += 1
            time.sleep(1)
            continue
        except Exception as ex:
            logger.error("Error in counter incrementer process!", exc_info=True)
            shutdown_gently()
            raise

    shutdown_gently()


def counter_checker(tester, to_verify_queue, verification_done_queue):
    """
    Process for checking counters continuously.

    Pulls from a queue written to by counter_incrementer to know what to verify.

    Pushes to a queue to tell counter_incrementer what's been verified and could be a candidate for incrementing again.

    Intended to be run using multiprocessing.
    """
    # 'tester' is a cloned object so we shouldn't be inappropriately sharing anything with another process
    session = tester.patient_cql_connection(tester.node1, keyspace="upgrade", protocol_version=tester.protocol_version)

    running = True

    prepared = session.prepare("SELECT c FROM countertable WHERE k1=?")
    prepared.consistency_level = ConsistencyLevel.QUORUM

    def handle_sigterm(signum, frame):
        nonlocal running
        running = False

    def shutdown_gently():
        logger.info("Counter checker process terminating, closing queues")
        to_verify_queue.close()
        verification_done_queue.close()
        session.shutdown()

    signal.signal(signal.SIGTERM, handle_sigterm)

    timeout_retries = 0
    while running:
        try:
            # here we could block, but if the writer process terminates early with an empty queue
            # we would end up blocking indefinitely
            (key, expected_count) = to_verify_queue.get_nowait()

            actual_count = session.execute(prepared, (key,))[0][0]
        except Empty:
            time.sleep(0.1)  # let's not eat CPU if the queue is empty
            continue
        except DriverException as dex:
            if "ID mismatch while trying to reprepare" in str(dex):
                time.sleep(1)  # Pstmnt id mismatch, retry. See CASSANDRA-15252/17140
                continue
            else:
                logger.error("Error in counter verifier process!", exc_info=True)
                shutdown_gently()
                raise
        except OperationTimedOut:
            if timeout_retries > 2:
                shutdown_gently()
                raise
            timeout_retries += 1
            time.sleep(1)
            continue
        except Exception as ex:
            logger.error("Error in counter verifier process!", exc_info=True)
            shutdown_gently()
            raise
        else:
            tester.assertEqual(expected_count, actual_count, "Data did not match expected value!")

            try:
                verification_done_queue.put_nowait((key, actual_count))
            except Full:
                # the rewritable queue is full, not a big deal. drop this one.
                # we keep the rewritable queue held to a modest max size
                # and allow dropping some rewritables because we don't want to
                # rewrite rows in the same sequence as originally written
                pass

    shutdown_gently()


@pytest.mark.upgrade_test
@pytest.mark.resource_intensive
class TestUpgrade(Tester):
    """
    Upgrades a 3-node Murmur3Partitioner cluster through versions specified in test_version_metas.
    """
    test_version_metas = None  # set on init to know which versions to use
    subprocs = None  # holds any subprocesses, for status checking and cleanup
    saved_environment = None
    extra_config = None  # holds a non-mutable structure that can be cast as dict()

    @pytest.fixture(autouse=True)
    def fixture_add_additional_log_patterns(self, fixture_dtest_setup):
        fixture_dtest_setup.ignore_log_patterns = (
            # This one occurs if we do a non-rolling upgrade, the node
            # it's trying to send the migration to hasn't started yet,
            # and when it does, it gets replayed and everything is fine.
            r'Can\'t send migration request: node.*is down',
            r'RejectedExecutionException.*ThreadPoolExecutor has shut down',
            # DSE 5.1 at its start
            r'The following nodes seems to be down',
            # Occurs due to test/ccm writing topo on down nodes
            r'Cannot update data center or rack from.*for live host',
            # Normal occurance. See CASSANDRA-12026. Likely won't be needed after C* 4.0.
            r'Unknown column cdc during deserialization',
            # may occur during 2.2 check for existing roles
            r'Got slice command for nonexistent table system_auth.roles',
            # file may be read while being written; will be read again when done (CASSANDRA-17749)
            r'Snitch definitions at cassandra-topology.properties do not define a location',
            # CC4->CC5 upgrade: CC5 reads CC4 memtable config that doesn't match; falls back to default safely
            r'Invalid memtable configuration.*in schema\. Falling back to default',
            # CC4->CC5 upgrade: gossip shutdown message deserialization mismatch during rolling upgrade
            r'unexpected exception caught while deserializing a message.*GossipShutdown',
        )
        fixture_dtest_setup.ignore_log_patterns = dse_to_cc4_ignore_log_patterns(self.test_version_metas)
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
        return dse_mode_path(self.test_version_metas[0], self.test_version_metas[-1])

    def prepare(self):
        if type(self).__name__ == "TestUpgrade":
            pytest.skip(reason="Skip base class, only generated classes run the tests")

        if len(self.test_version_metas) < 2: # need at least two versions to upgrade through - if it is less, it means that we cannot find needed JDKs for running all versions
            pytest.skip(reason="Skipping upgrade test, not enough versions to upgrade through: {} - see the previous messages for more information".format(metas))

        logger.debug("Upgrade test beginning, setting CASSANDRA_VERSION to {}, and jdk to {}. (Prior values will be restored after test)."
              .format(self.test_version_metas[0].version, self.test_version_metas[0].java_version))
        cluster = self.cluster
        self.reinit_cluster_for_family(self.test_version_metas[0])
        self.saved_environment = use_dse_51_jdk(self.test_version_metas[0])
        cluster.set_install_dir(version=self.test_version_metas[0].version)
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
    def test_parallel_upgrade(self):
        """
        Test upgrading cluster all at once (requires cluster downtime).
        """
        self.upgrade_scenario()

    @pytest.mark.timeout(3000)
    def test_rolling_upgrade(self):
        """
        Test rolling upgrade of the cluster, so we have mixed versions part way through.
        """
        self.upgrade_scenario(rolling=True)

    @pytest.mark.timeout(3000)
    def test_parallel_upgrade_with_internode_ssl(self):
        """
        Test upgrading cluster all at once (requires cluster downtime), with internode ssl.
        """
        self.upgrade_scenario(internode_ssl=True)

    @pytest.mark.timeout(3000)
    def test_rolling_upgrade_with_internode_ssl(self):
        """
        Rolling upgrade test using internode ssl.
        """
        self.upgrade_scenario(rolling=True, internode_ssl=True)

    def upgrade_scenario(self, populate=True, create_schema=True, rolling=False, after_upgrade_call=(), internode_ssl=False):
        # Record the rows we write as we go:
        if populate:
            self.prepare()
        self.row_values = set()
        cluster = self.cluster
        is_cc = self.test_version_metas[0].family in CC_FAMILIES
        if is_cc:
            pass  # CC removed all UDF config options
        elif cluster.cassandra_version() >= '5.0':
            cluster.set_configuration_options({'user_defined_functions_threads_enabled': 'true',
                                               'scripted_user_defined_functions_enabled': 'false'})
        elif cluster.cassandra_version() >= '3.0':
            cluster.set_configuration_options({'enable_user_defined_functions': 'true',
                                               'enable_scripted_user_defined_functions': 'true'})
        elif cluster.cassandra_version() >= '2.2':
            cluster.set_configuration_options({'enable_user_defined_functions': 'true'})

        if internode_ssl and populate:
            self._enable_internode_ssl()

        if populate:
            # Start with 3 node cluster
            logger.debug('Creating cluster (%s)' % self.test_version_metas[0].version)
            cluster.populate(3)
            if self.is_dse_mode_path():
                set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
            start_new_cluster(cluster)
        else:
            logger.debug("Skipping cluster creation (should already be built)")

        # add nodes to self for convenience
        for i, node in enumerate(cluster.nodelist(), 1):
            node_name = 'node' + str(i)
            setattr(self, node_name, node)
        self.dse_location = dse_snitch_location(cluster, self.node1) if self.test_version_metas[0].family in DSE_FAMILIES else None

        if create_schema:
            if rolling:
                self._create_schema_for_rolling()
            else:
                self._create_schema()
        else:
            logger.debug("Skipping schema creation (should already be built)")

        self._log_current_ver(self.test_version_metas[0])

        if rolling:
            # start up processes to write and verify data
            stop_writes = Event()
            traffic = RollingTraffic(cluster.nodelist())
            write_proc, verify_proc, verification_queue = self._start_continuous_write_and_verify(stop_writes, wait_for_rowcount=UNVERIFIED_ROWS,
                                                                                                  traffic=traffic)

            # upgrade through versions
            for version_meta in self.test_version_metas[1:]:

                for num, node in enumerate(self.cluster.nodelist()):
                    # the driver needs extra time to keep up with topo and make quorum possible, and issues of the mixed
                    # versions need traffic through every node to crop up
                    traffic.wait_for_requests(self)

                    self.upgrade_to_version(version_meta, partial=True, nodes=(node,), internode_ssl=internode_ssl)

                    logger.debug(str(self.fixture_dtest_setup.subprocs))
                    self._check_on_subprocs(self.fixture_dtest_setup.subprocs)
                    logger.debug('Successfully upgraded %d of %d nodes to %s' %
                          (num + 1, len(self.cluster.nodelist()), version_meta.version))
                self.cluster.set_install_dir(version=version_meta.version)
                self.install_nodetool_legacy_parsing()
                self.fixture_dtest_setup.reinitialize_cluster_for_different_version()
                self._set_upgrade_options(self.cluster, version_meta)
            self._leave_compatibility_mode(rolling=True, traffic=traffic)
            traffic.wait_for_requests(self)

            finish_rolling_writes(self, stop_writes, write_proc, verify_proc, verification_queue)
        # not a rolling upgrade, do everything in parallel:
        else:
            # upgrade through versions
            for version_meta in self.test_version_metas[1:]:
                self._write_values()
                self._increment_counters()

                self.upgrade_to_version(version_meta, internode_ssl=internode_ssl)
                self.cluster.set_install_dir(version=version_meta.version)
                self.install_nodetool_legacy_parsing()
                self.fixture_dtest_setup.reinitialize_cluster_for_different_version()
                self._set_upgrade_options(self.cluster, version_meta)

                self._check_values()
                self._check_counters()
                self._check_select_count()

            if self._leave_compatibility_mode(rolling=False):
                self._check_values()
                self._check_counters()
                self._check_select_count()

        if needs_cms_initialize(self.cluster):
            self.cluster.nodelist()[0].nodetool("cms initialize")
        # run custom post-upgrade callables
        for call in after_upgrade_call:
            call()

            logger.debug('All nodes successfully upgraded to %s' % version_meta.version)
            self._log_current_ver(version_meta)

        stop_cluster(cluster)

    def _enable_internode_ssl(self):
        logger.debug("***using internode ssl***")
        generate_ssl_stores(self.fixture_dtest_setup.test_path)
        self.cluster.enable_internode_ssl(self.fixture_dtest_setup.test_path)
        if self.test_version_metas[0].family in DSE_FAMILIES:
            set_dse_internode_ssl(self.cluster, self.test_version_metas[0])

    def _check_on_subprocs(self, subprocs):
        """
        Check on given subprocesses.

        If any are not alive, we'll go ahead and terminate any remaining alive subprocesses since this test is going to fail.
        """
        subproc_statuses = [s.is_alive() for s in subprocs]
        if not all(subproc_statuses):
            message = "A subprocess has terminated early. Subprocess statuses: "
            for s in subprocs:
                message += "{name} (is_alive: {aliveness}, exitCode: {exitCode}), ".format(name=s.name, aliveness=s.is_alive(), exitCode=s.exitcode)
            message += "attempting to terminate remaining subprocesses now."
            self.fixture_dtest_setup.stop_subprocs()
            raise RuntimeError(message)

    def upgrade_to_version(self, version_meta, partial=False, nodes=None, internode_ssl=False):
        """
        Upgrade Nodes - if *partial* is True, only upgrade those nodes
        that are specified by *nodes*, otherwise ignore *nodes* specified
        and upgrade all nodes.
        """
        logger.debug('Upgrading {nodes} to {version}'.format(nodes=[n.name for n in nodes] if nodes is not None else 'all nodes', version=version_meta.version))
        logger.debug("JAVA_HOME: " + os.environ.get('JAVA_HOME'))
        if not partial:
            nodes = self.cluster.nodelist()

        self.install_nodetool_legacy_parsing()
        if self.test_version_metas[0].family in DSE_FAMILIES:
            logger.debug('Shutting down nodes: ' + ', '.join(node.name for node in nodes))
            stop_dse_nodes_for_upgrade(nodes, dse_mode=self.is_dse_mode_path(), writes_in_flight=partial,
                                       wait_other_notice=False)
        else:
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
            # ccm writes all of the node's configuration files each time options are set
            options = dict(upgrade_options(self.test_version_metas[0], version_meta))
            if internode_ssl and node.get_cassandra_version() >= '4.0':
                # the DSE mode and UPGRADING after it listen on ssl_storage_port without the legacy option
                options['server_encryption_options'] = {'enabled': True, 'enable_legacy_ssl_storage_port': not self.is_dse_mode_path()}

            if LooseVersion(version_meta.family) >= CASSANDRA_5_0 or node.is_converged_core():
                # only clusters starting from <5.0 will have enable_scripted_user_defined_functions=true
                options['enable_scripted_user_defined_functions'] = 'false'
            node.set_configuration_options(options)
            set_dse_location(node, self.dse_location)

        # hacky? yes. We could probably extend ccm to allow this publicly.
        # the topology file needs to be written before any nodes are started
        # otherwise they won't be grouped into dc's properly for multi-dc tests
        self.cluster._Cluster__update_topology_files()

        # Restart nodes on new version
        for node in nodes:
            logger.debug('Starting %s on new version (%s)' % (node.name, version_meta.version))
            # Setup log4j / logback again (necessary moving from 2.0 -> 2.1):
            node.set_log_level("INFO")
        jvm_args = ['-Dcassandra.disable_max_protocol_auto_override=true']  # prevent protocol capping in mixed version clusters
        if not (partial and is_converged_core_6_0(version_meta)):
            # gossip to construct initial ClusterMetadata will fail on the first node as everything is down
            jvm_args.append('-Dcassandra.shadow_round_timeout_millis=100')
        start_nodes(nodes, jvm_args=jvm_args)
        self.cluster.nodetool_together('upgradesstables -a', nodes)

    def _set_upgrade_options(self, node_or_cluster, version_meta):
        node_or_cluster.set_configuration_options(upgrade_options(self.test_version_metas[0], version_meta))

    def _leave_compatibility_mode(self, rolling, traffic=None):
        """
        Once every node runs converged core 5.0 or 6.0 in the storage_compatibility_mode of the upgrade path, restarts the
        nodes in UPGRADING and then in NONE, as that path ends, a node at a time if `rolling`. From DSE, the hints files
        DSE 6 wrote are delivered first, and the cluster is repaired once every node runs UPGRADING. Returns whether it did.
        """
        if 'storage_compatibility_mode' not in upgrade_options(self.test_version_metas[0], self.test_version_metas[-1]):
            return False
        dse_mode = self.is_dse_mode_path()
        nodes = self.cluster.nodelist()
        if dse_mode:
            wait_for_dse_6_hints_files_gone(nodes)
        for mode in ('UPGRADING', 'NONE'):
            self.cluster.set_configuration_options({'storage_compatibility_mode': mode})
            for group in ([[node] for node in nodes] if rolling else [nodes]):
                if rolling:
                    traffic.wait_for_requests(self)
                restart_in_mode(group, mode, dse_mode, writes_in_flight=rolling)
                if dse_mode and is_converged_core_6_0(self.test_version_metas[-1]):
                    wait_for_one_schema_version(self.cluster)
                if rolling:
                    self._check_on_subprocs(self.fixture_dtest_setup.subprocs)
            if dse_mode and mode == 'UPGRADING':
                repair_after_upgrade(self.cluster)
        return True

    def _log_current_ver(self, current_version_meta):
        """
        Logs where we currently are in the upgrade path, surrounding the current branch/tag, like ***sometag***
        """
        vers = [m.version for m in self.test_version_metas]
        curr_index = vers.index(current_version_meta.version)
        logger.debug(
            "Current upgrade path: {}".format(
                vers[:curr_index] + ['***' + current_version_meta.version + '***'] + vers[curr_index + 1:]))

    def _create_schema_for_rolling(self):
        """
        Slightly different schema variant for testing rolling upgrades with quorum reads/writes.
        """
        session = self.patient_cql_connection(self.node2, protocol_version=self.protocol_version)

        session.execute("CREATE KEYSPACE upgrade WITH replication = {'class':'SimpleStrategy', 'replication_factor':3};")

        session.execute('use upgrade')
        session.execute('CREATE TABLE cf ( k uuid PRIMARY KEY, v uuid )' + rolling_table_options(self.test_version_metas[0].family))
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
        """
        Waits up to max_wait_s for queue size to return True when evaluated against a condition function from the operator module.

        Label is just a string identifier for easier debugging.

        On Mac OS X may not be able to check queue size, in which case it will not block.

        If time runs out, raises RuntimeError.
        """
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
        """
        Starts a writer process, a verifier process, a queue to track writes,
        and a queue to track successful verifications (which are rewrite candidates).

        wait_for_rowcount provides a number of rows to write before unblocking and continuing.

        Returns the writer process, verifier process, and the to_verify_queue.
        """
        # queue of writes to be verified
        to_verify_queue = Queue(UNVERIFIED_ROWS)
        # queue of verified writes, which are update candidates
        verification_done_queue = Queue(maxsize=500)

        writer = Process(name="data_writer", target=data_writer, args=(self, to_verify_queue, verification_done_queue, 25, stop_writes, traffic))
        # daemon subprocesses are killed automagically when the parent process exits
        writer.daemon = True
        self.fixture_dtest_setup.subprocs.append(writer)
        writer.start()

        if wait_for_rowcount > 0:
            self._wait_until_queue_condition('rows written (but not verified)', to_verify_queue, operator.ge, wait_for_rowcount, max_wait_s=max_wait_s)

        verifier = Process(name="data_checker", target=data_checker, args=(self, to_verify_queue, verification_done_queue, traffic))
        # daemon subprocesses are killed automagically when the parent process exits
        verifier.daemon = True
        self.fixture_dtest_setup.subprocs.append(verifier)
        verifier.start()

        return writer, verifier, to_verify_queue

    def _start_continuous_counter_increment_and_verify(self, wait_for_rowcount=0, max_wait_s=600):
        """
        Starts a counter incrementer process, a verifier process, a queue to track writes,
        and a queue to track successful verifications (which are re-increment candidates).

        Returns the writer process, verifier process, and the to_verify_queue.
        """
        # queue of writes to be verified
        to_verify_queue = Queue()
        # queue of verified writes, which are update candidates
        verification_done_queue = Queue(maxsize=500)

        incrementer = Process(target=data_writer, args=(self, to_verify_queue, verification_done_queue, 25))
        # daemon subprocesses are killed automagically when the parent process exits
        incrementer.daemon = True
        self.fixture_dtest_setup.subprocs.append(incrementer)
        incrementer.start()

        if wait_for_rowcount > 0:
            self._wait_until_queue_condition('counters incremented (but not verified)', to_verify_queue, operator.ge, wait_for_rowcount, max_wait_s=max_wait_s)

        count_verifier = Process(target=data_checker, args=(self, to_verify_queue, verification_done_queue))
        # daemon subprocesses are killed automagically when the parent process exits
        count_verifier.daemon = True
        self.fixture_dtest_setup.subprocs.append(count_verifier)
        count_verifier.start()

        return incrementer, count_verifier, to_verify_queue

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
                    # counter wasn't found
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
            pytest.fail(reason="Count query did not return")

class BootstrapMixin(object):
    """
    Can be mixed into UpgradeTester or a subclass thereof to add bootstrap tests.

    Using this class is not currently feasible on lengthy upgrade paths, as each
    version bump adds a node and this will eventually exhaust resources.
    """

    def _bootstrap_new_node(self):
        # Check we can bootstrap a new node on the upgraded cluster:
        logger.debug("Adding a node to the cluster")
        nnode = new_node(self.cluster, remote_debug_port=str(2000 + len(self.cluster.nodes)), data_center=self.cluster.nodelist()[0].data_center)

        if nnode.get_cassandra_version() >= '4.2' or nnode.is_converged_core():
            nnode.set_configuration_options({'enable_scripted_user_defined_functions': 'false'})
        set_dse_location(nnode, self.dse_location)

        nnode.start(use_jna=True, wait_other_notice=240, wait_for_binary_proto=True)
        self._write_values()
        self._increment_counters()
        self._check_values()
        self._check_counters()

    def _bootstrap_new_node_multidc(self):
        # Check we can bootstrap a new node on the upgraded cluster:
        logger.debug("Adding a node to the cluster")
        nnode = new_node(self.cluster, remote_debug_port=str(2000 + len(self.cluster.nodes)), data_center='dc2')

        if nnode.get_cassandra_version() >= '4.2' or nnode.is_converged_core():
            nnode.set_configuration_options({'enable_scripted_user_defined_functions': 'false'})

        nnode.start(use_jna=True, wait_other_notice=240, wait_for_binary_proto=True)
        self._write_values()
        self._increment_counters()
        self._check_values()
        self._check_counters()

    @pytest.mark.timeout(3000)
    def test_bootstrap(self):
        # try and add a new node
        self.upgrade_scenario(after_upgrade_call=(self._bootstrap_new_node,))

    @pytest.mark.timeout(3000)
    def test_bootstrap_multidc(self):
        # try and add a new node
        # multi dc, 2 nodes in each dc
        self.prepare()
        cluster = self.cluster

        is_cc = self.test_version_metas[0].family in CC_FAMILIES
        if is_cc:
            pass  # CC removed all UDF config options
        elif cluster.cassandra_version() >= '5.0':
            cluster.set_configuration_options({'user_defined_functions_threads_enabled': 'true',
                                               'scripted_user_defined_functions_enabled': 'false'})
        elif cluster.cassandra_version() >= '3.0':
            cluster.set_configuration_options({'enable_user_defined_functions': 'true',
                                               'enable_scripted_user_defined_functions': 'true'})
        elif cluster.cassandra_version() >= '2.2':
            cluster.set_configuration_options({'enable_user_defined_functions': 'true'})

        cluster.populate([2, 2])
        if self.is_dse_mode_path():
            set_jvm_options(cluster.nodelist(), *DSE_JVM_OPTIONS)
        start_new_cluster(self.cluster)
        self._multidc_schema_create()
        self.upgrade_scenario(populate=False, create_schema=False, after_upgrade_call=(self._bootstrap_new_node_multidc,))

    def _multidc_schema_create(self):
        session = self.patient_cql_connection(self.cluster.nodelist()[0], protocol_version=self.protocol_version)

        if self.cluster.version() >= '1.2':
            # DDL for C* 1.2+
            session.execute("CREATE KEYSPACE upgrade WITH replication = {'class':'NetworkTopologyStrategy', 'dc1':1, 'dc2':2};")
        else:
            # DDL for C* 1.1
            session.execute("""CREATE KEYSPACE upgrade WITH strategy_class = 'NetworkTopologyStrategy'
            AND strategy_options:'dc1':1
            AND strategy_options:'dc2':2;
            """)

        session.execute('use upgrade')
        session.execute('CREATE TABLE cf ( k int PRIMARY KEY , v text )')
        session.execute('CREATE INDEX vals ON cf (v)')

        session.execute("""
            CREATE TABLE countertable (
                k1 text,
                k2 int,
                c counter,
                PRIMARY KEY (k1, k2)
                );""")


class MultiDcInternodeSslMixin(object):
    """
    Can be mixed into TestUpgrade for a rolling upgrade of two data centers that encrypt and compress only the
    connections between data centers.
    """

    @pytest.mark.timeout(3000)
    def test_rolling_upgrade_multidc_with_internode_ssl(self):
        self.prepare()
        self._enable_internode_ssl()
        self.cluster.set_configuration_options({'server_encryption_options': {'internode_encryption': 'dc'},
                                                'internode_compression': 'dc'})
        self.cluster.populate([2, 2])
        if self.is_dse_mode_path():
            set_jvm_options(self.cluster.nodelist(), *DSE_JVM_OPTIONS)
        start_new_cluster(self.cluster)
        self.upgrade_scenario(populate=False, rolling=True, internode_ssl=True)


def create_upgrade_class(clsname, version_metas, protocol_version,
                         bootstrap_test=False, extra_config=None):
    """
    Dynamically creates a test subclass for testing the given versions.

    'clsname' is the name of the new class.
    'protocol_version' is an int.
    'bootstrap_test' is a boolean, if True bootstrap testing will be included. Default False.
    'version_list' is a list of versions ccm will recognize, to be upgraded in order.
    'extra_config' is tuple of config options that can (eventually) be cast as a dict,
    e.g. (('partitioner', org.apache.cassandra.dht.Murmur3Partitioner''))
    """
    if extra_config is None:
        extra_config = (('partitioner', 'org.apache.cassandra.dht.Murmur3Partitioner'),)

    if bootstrap_test:
        parent_classes = (TestUpgrade, BootstrapMixin)
    else:
        parent_classes = (TestUpgrade,)
    if dse_mode_path(version_metas[0], version_metas[-1]):
        parent_classes += (MultiDcInternodeSslMixin,)

    # short names for debug output
    parent_class_names = [cls.__name__ for cls in parent_classes]

    print("Creating test class {} ".format(clsname))
    print("  for C* versions:\n{} ".format(pprint.pformat(version_metas)))
    print("  using protocol: v{}, and parent classes: {}".format(protocol_version, parent_class_names))
    print("  to run these tests alone, use `nosetests {}.py:{}`".format(__name__, clsname))

    newcls = type(
            clsname,
            parent_classes,
            {'test_version_metas': version_metas, '__test__': True, 'protocol_version': protocol_version, 'extra_config': extra_config}
        )

    if clsname in globals():
        raise RuntimeError("Class by name already exists!")

    globals()[clsname] = newcls
    return newcls


MultiUpgrade = namedtuple('MultiUpgrade', ('name', 'version_metas', 'protocol_version', 'extra_config'))

MULTI_UPGRADES = (
    # Proto v3 upgrades (v3 is supported on 4.0, 4.1, trunk)
    MultiUpgrade(name='TestProtoV3Upgrade_AllVersions_EndsAt_Trunk_HEAD',
                 version_metas=[current_4_0_x, current_4_1_x, current_5_0_x, indev_trunk], protocol_version=3, extra_config=None),
    MultiUpgrade(name='TestProtoV3Upgrade_AllVersions_RandomPartitioner_EndsAt_Trunk_HEAD',
                 version_metas=[current_4_0_x, current_4_1_x, current_5_0_x, indev_trunk], protocol_version=3,
                 extra_config=(
                     ('partitioner', 'org.apache.cassandra.dht.RandomPartitioner'),
                 )),

    # Proto v4 upgrades (v4 is supported on 4.0, 4.1, trunk)
    MultiUpgrade(name='TestProtoV4Upgrade_AllVersions_EndsAt_Trunk_HEAD',
                 version_metas=[current_4_0_x, current_4_1_x, current_5_0_x, indev_trunk], protocol_version=4, extra_config=None),
    MultiUpgrade(name='TestProtoV4Upgrade_AllVersions_RandomPartitioner_EndsAt_Trunk_HEAD',
                 version_metas=[current_4_0_x, current_4_1_x, current_5_0_x, indev_trunk], protocol_version=4,
                 extra_config=(
                     ('partitioner', 'org.apache.cassandra.dht.RandomPartitioner'),
                 )),

    # Proto v5 upgrades (v5 is supported on 4.1, trunk)
    MultiUpgrade(name='TestProtoV5Upgrade_AllVersions_EndsAt_Trunk_HEAD',
                  version_metas=[current_4_1_x, current_5_0_x, indev_trunk], protocol_version=5, extra_config=None),
    MultiUpgrade(name='TestProtoV5Upgrade_AllVersions_RandomPartitioner_EndsAt_Trunk_HEAD',
                  version_metas=[current_4_1_x, current_5_0_x, indev_trunk], protocol_version=5,
                  extra_config=(
                      ('partitioner', 'org.apache.cassandra.dht.RandomPartitioner'),
                  )),

    #Beta versions don't work with this test since it doesn't specify use beta in the client
    # Proto v6 upgrades (v6 is supported on 5.0, trunk)
    # MultiUpgrade(name='TestProtoV6Upgrade_AllVersions_EndsAt_Trunk_HEAD',
    #              version_metas=[current_5_0_x, indev_trunk], protocol_version=6, extra_config=None),
    # MultiUpgrade(name='TestProtoV6Upgrade_AllVersions_RandomPartitioner_EndsAt_Trunk_HEAD',
    #              version_metas=[current_5_0_x, indev_trunk], protocol_version=6,
    #              extra_config=(
    #                  ('partitioner', 'org.apache.cassandra.dht.RandomPartitioner'),
    #              )),
)

for upgrade in MULTI_UPGRADES:
    logger.info("Building upgrade {}".format(upgrade.name))
    # if any version_metas are None, this means they are versions not to be tested currently
    if all(upgrade.version_metas):
        # even for RUN_STATIC_UPGRADE_MATRIX we only test upgrade paths jdk compatible with the end "indev_" version (or any JAVA<jdk_version>_HOME defined)
        metas = jdk_compatible_steps(upgrade.version_metas)

        if len(metas) > 1:
            if not RUN_STATIC_UPGRADE_MATRIX:
                if (upgrade_manifest.CONFIG.getoption("--upgrade-target-version-only")
                        and not any(meta.matches_current_env_version_family for meta in metas)):
                    continue

                # replace matching meta with current version
                for idx, meta in enumerate(metas):
                    if meta.matches_current_env_version_family:
                        assert CURRENT_JAVA_VERSION in meta.java_versions, "Incompatible JDK {} for version {}".format(CURRENT_JAVA_VERSION, meta.family)
                        newmeta = meta.clone_with_local_env_version()
                        logger.debug("{} appears applicable to current env. Overriding version from {} to {}".format(upgrade.name, meta.version, newmeta.version))
                        metas[idx] = newmeta
                        break

            create_upgrade_class(upgrade.name, [m for m in metas], protocol_version=upgrade.protocol_version, extra_config=upgrade.extra_config)
            logger.info("Created upgrade test {} for versions {}, protocol {}, and extra config {}".format(upgrade.name, [m.name for m in metas], upgrade.protocol_version, upgrade.extra_config))


logger.info("Building upgrade pairs")
for pair in build_upgrade_pairs():
    create_upgrade_class(
        'Test' + pair.name,
        [pair.starting_meta, pair.upgrade_meta],
        protocol_version=pair.starting_meta.max_proto_v,
        bootstrap_test=True
    )
    logger.info("Created upgrade test {} for versions {}, protocol {}".format(pair.name, [m.name for m in [pair.starting_meta, pair.upgrade_meta]], pair.starting_meta.max_proto_v))
