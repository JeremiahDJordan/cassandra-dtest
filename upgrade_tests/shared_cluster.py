# Copyright IBM Corp.
"""
Runs the generated upgrade tests that need the same cluster on one cluster, with one upgrade.

Each test runs in a thread of its own up to its do_upgrade(), where it waits. Once all of them wait, the first node is
upgraded, and each test runs the rest when pytest gets to it, one test at a time. Each test has its own keyspace,
connections and ignored log errors.
"""
import logging
import os
import threading
import time

import pytest

from ccmlib.node import _grep_log_for_errors

from conftest import _filter_errors, copy_logs, reset_environment_vars, version_skip_reason
from dtest import cleanup_docker_environment_before_test_execution, running_in_docker
from dtest_setup import DTestSetup
from dtest_setup_overrides import DTestSetupOverrides

logger = logging.getLogger(__name__)

# how long failed tests, reruns and the clusters that are only needed because of a failure can take in a pytest session: with the
# tests that pass, a CI split stays below its limit of an hour, after which it would have no results
RECOVERY_SECONDS = 15 * 60
# the least time limit of a test after a failure
MIN_TIME_LIMIT = 300
# how long the nodes settle after an upgrade, see do_upgrade()
SETTLE_SECONDS = 5
MAX_KEYSPACE_NAME = 48


def shares_cluster(item):
    return getattr(item.cls, 'SHARES_CLUSTER', False) and not item.config.getoption('--upgrade-cluster-per-test')


def cluster_key(item):
    """
    What the cluster of a test depends on, equal for the tests that can share one, or None for a test that needs a cluster
    of its own.
    """
    if not shares_cluster(item) or item.get_closest_marker('own_cluster') or item.get_closest_marker('skip'):
        return None
    marker = item.get_closest_marker('shared_cluster')
    return item.cls.UPGRADE_PATH, item.cls.RF, item.cls.CL, cluster_config(item.cls, **(marker.kwargs if marker else {}))


def cluster_config(cls, nodes=None, ordered=False):
    return cls.NODES if nodes is None else nodes, ordered


def group_by_cluster(items):
    """
    Moves the tests that share a cluster next to the first of them.
    """
    first = {}
    position = {item: first.setdefault(cluster_key(item) or item, i) for i, item in enumerate(items)}
    items.sort(key=position.get)


class OutOfTime(pytest.fail.Exception):
    """
    Fails a test when RECOVERY_SECONDS are spent.
    """


class ClusterGone(BaseException):
    """
    Ends a test that waits in do_upgrade() on a cluster that is removed.
    """


class SharedClusterTest(threading.Thread):
    """
    A test on a shared cluster.
    """
    def __init__(self, cluster, item, dtest_config, keyspace):
        super().__init__(name=item.name, daemon=True)
        self.cluster = cluster
        self.item = item
        self.error = None
        self.log_errors = []
        self.finished = False
        self._gone = False
        self._resumed = threading.Semaphore(0)
        self._stopped = threading.Semaphore(0)

        self.dtest_setup = DTestSetup(dtest_config, DTestSetupOverrides(), 'test')
        os.rmdir(self.dtest_setup.test_path)
        self.dtest_setup.test_path = cluster.dtest_setup.test_path
        self.dtest_setup.cluster = cluster.dtest_setup.cluster
        self.dtest_setup.shared_cluster_test = self

        self.test = item.cls()
        self.test.fixture_dtest_setup = self.dtest_setup
        self.test.dtest_config = dtest_config
        self.test.keyspace = keyspace
        self.test.add_log_patterns(self.dtest_setup)

    def run(self):
        try:
            getattr(self.test, self.item.function.__name__)()
        except ClusterGone:
            pass
        except BaseException as e:
            self.error = e
        finally:
            self.finished = True
            self._stopped.release()

    def run_to_upgrade(self):
        self.start()
        self._stopped.acquire()

    def wait_for_upgrade(self):
        """
        Called by the test, in its thread.
        """
        self._stopped.release()
        self._resumed.acquire()
        if self._gone:
            raise ClusterGone()

    def run_to_end(self):
        if not self.finished:
            self._resumed.release()
            self._stopped.acquire()
        if self.error:
            raise self.error

    def abandon(self):
        self._gone = True
        self._resumed.release()
        self.dtest_setup.cleanup_connections()
        self.join(timeout=10)


class SharedCluster:

    def __init__(self, items, dtest_config):
        self.config = cluster_key(items[0])[-1]
        if running_in_docker():
            cleanup_docker_environment_before_test_execution()
        self.dtest_setup = DTestSetup(dtest_config, DTestSetupOverrides(), 'test')
        self.dtest_setup.initialize_cluster(DTestSetup.create_ccm_cluster)
        self.start_attempted = self.started = False
        self.step = None
        self.start_seconds = 0
        self.failed = False
        # the test that ran last
        self.previous = None
        self.tests = {}
        for i, item in enumerate(items):
            keyspace = 'ks_{}_{}'.format(i, item.function.__name__[len('test_'):])[:MAX_KEYSPACE_NAME - 1].lower()
            self.tests[item] = SharedClusterTest(self, item, dtest_config, keyspace)

    def start_once(self, config, start):
        """
        Starts the cluster for the first test that calls prepare().
        """
        assert config == self.config, \
            'the test needs another cluster than those it shares one with: mark it with own_cluster or shared_cluster'
        if not self.started:
            self.start_attempted = True
            start()
            self.started = True

    def upgrade(self, before_step, preparation_failed):
        """
        Runs every test up to its do_upgrade(), then upgrades the first node. Calls `before_step` before each of these steps, and
        `preparation_failed` with each test that fails before the upgrade and the time it took.
        """
        environment = dict(os.environ)
        try:
            for test in self.tests.values():
                before_step()
                self.step = 'preparing {}'.format(test.name)
                logger.info(self.step)
                started = time.time()
                test.run_to_upgrade()
                if test.error:
                    preparation_failed(test, time.time() - started)
                if self.start_attempted and not self.started:
                    raise test.error
                test.log_errors = self.new_log_errors(test)
                if self.stopped_nodes():
                    raise RuntimeError('{} stopped'.format(self.stopped_nodes()))
            waiting = [test for test in self.tests.values() if not test.finished]
            if waiting:
                before_step()
                self.step = 'upgrading the first node for {} tests'.format(len(waiting))
                logger.info(self.step)
                waiting[0].test.upgrade_first_node()
                # let the nodes settle, as do_upgrade() does for a test with a cluster of its own
                time.sleep(SETTLE_SECONDS)
                self.previous = None
                errors = self.new_log_errors(waiting[0])
                if errors:
                    raise RuntimeError('unexpected errors in the node logs: {}'.format(', '.join(errors)))
        finally:
            reset_environment_vars(environment)

    def new_log_errors(self, test):
        """
        The errors logged since the last call that `test` doesn't ignore, with the tests that can have caused them.
        """
        errors = []
        for node in self.dtest_setup.cluster.nodelist():
            if not os.path.exists(node.logfilename()):
                continue
            mark = getattr(node, 'error_mark', 0)
            with open(node.logfilename(), 'rb') as f:
                # a log shorter than the mark is a new one, after a rollover
                mark = f.seek(mark if mark <= os.fstat(f.fileno()).st_size else 0)
                log = f.read()
            # the rest of a line that is being written is read next time
            log = log[:log.rfind(b'\n') + 1]
            node.error_mark = mark + len(log)
            found = ['\n'.join(error) for error in _grep_log_for_errors(log.decode('utf-8', 'replace'))]
            errors += ['[{}] {}'.format(node.name, error) for error in _filter_errors(test.dtest_setup, found)]
        previous, self.previous = self.previous, test
        if not errors or test.dtest_setup.allow_log_errors:
            return []
        when = 'logged during {}'.format(test.name)
        if previous and previous is not test:
            when += ' or just after {}'.format(previous.name)
        return ['{}: {}'.format(when, ', '.join(errors))]

    def stopped_nodes(self):
        return ', '.join(node.name for node in self.dtest_setup.cluster.nodelist() if not node.is_running())

    def unusable(self, test):
        """
        Why the cluster can't be used after a failed test, or None.
        """
        if not test.finished:
            return '{} still runs'.format(test.name)
        if self.stopped_nodes():
            return '{} stopped'.format(self.stopped_nodes())
        try:
            for node in self.dtest_setup.cluster.nodelist():
                status = node.nodetool('status')[0]
                if status.count('\nUN ') != len(self.dtest_setup.cluster.nodelist()):
                    return 'the status of the nodes on {} is:\n{}'.format(node.name, status)
        except Exception as e:
            return repr(e)

    def save_logs(self, request, failed):
        self.failed = self.failed or bool(failed)
        try:
            copy_logs(request, self.dtest_setup.cluster)
        except Exception as e:
            logger.error('Error saving log: %s', str(e))

    def close(self):
        """
        Removes the cluster and returns the names of the tests that still run.
        """
        for test in self.tests.values():
            if test.is_alive():
                test.abandon()
        self.dtest_setup.cleanup_cluster(failure=self.failed)
        return [test.name for test in self.tests.values() if test.is_alive()]


def failed(item):
    """
    Whether the last run of a test failed.
    """
    return any(getattr(item, 'rep_' + when).failed for when in ('setup', 'call', 'teardown') if hasattr(item, 'rep_' + when))


class SharedClusters:
    """
    The shared clusters of a pytest session, one at a time, as a pytest plugin.

    After a failed upgrade the next test has a cluster of its own, then two tests share one, then four and so on, until an
    upgrade fails again: a test that makes it fail gets to a cluster of its own and fails there. Once RECOVERY_SECONDS are
    spent on failures, the tests left fail.
    """
    def __init__(self, config):
        self.config = config
        self.cluster = None
        self.done = set()
        # by cluster_key(): how many tests share a cluster after a failed upgrade
        self.group_sizes = {}
        # [item, failure, the last test with a cluster of its own after it]
        self.failed_upgrades = []
        self.failures = []
        self.recovery_seconds = 0
        # the test that runs, whether it's a rerun or has a cluster of its own, and when it or its last step that counts by itself
        # started
        self.item, self.rerun, self.alone, self.started = None, False, False, 0

    def test_for(self, request):
        """
        The test of the shared cluster for a pytest item, or None if it has a cluster of its own.
        """
        item, key = request.node, cluster_key(request.node)
        if not shares_cluster(item):
            self.close()
            return None
        if version_skip_reason(item):
            pytest.skip(version_skip_reason(item))
        self.item, self.rerun, self.alone, self.started = item, item in self.done, False, time.time()
        if self.cluster:
            self.report_late_errors(request)
            if item not in self.cluster.tests or self.rerun or self.cluster.stopped_nodes() or self.recovery_seconds >= RECOVERY_SECONDS:
                self.close()
        self.check_time(item)
        if self.cluster:
            return self.cluster.tests[item]
        if key and not self.rerun:
            items = request.session.items
            group = [i for i in items[items.index(item):] if cluster_key(i) == key and not version_skip_reason(i)]
            group = group[:self.group_sizes.get(key)]
            if len(group) > 1 and self.upgrade(request, key, group):
                return self.cluster.tests[item]
        self.done.add(item)
        self.alone = True
        return None

    def upgrade(self, request, key, group):
        """
        Starts and upgrades a cluster for the tests of `group`, and returns whether that worked.
        """
        self.cluster = SharedCluster(group, request.getfixturevalue('dtest_config'))
        try:
            self.cluster.upgrade(lambda: self.check_time(request.node), self.preparation_failed)
        except BaseException as e:
            failure = 'the shared upgrade of {} tests failed while {}: {}'.format(len(group), self.cluster.step, e)
            self.cluster.save_logs(request, failed=True)
            self.close()
            if isinstance(e, OutOfTime) or not isinstance(e, (Exception, pytest.fail.Exception)):
                raise
            logger.exception(failure)
            if not self.unexplained(key):
                self.failed_upgrades.append([request.node, failure, None])
                self.failures.append(failure[:500])
            self.group_sizes[key] = 1
            self.recovery_seconds += time.time() - self.started
            self.started = time.time()
            self.check_time(request.node)
            return False
        self.cluster.start_seconds, self.started = time.time() - self.started, time.time()
        if key in self.group_sizes:
            self.recovery_seconds += self.cluster.start_seconds
            self.cluster.start_seconds = 0
        self.grow_group(key)
        self.check_time(request.node)
        return True

    def preparation_failed(self, test, seconds):
        self.failures.append('{} failed before the upgrade'.format(test.name))
        self.recovery_seconds += seconds
        # not counted again with the upgrade
        self.started += seconds

    def grow_group(self, key):
        if key in self.group_sizes:
            self.group_sizes[key] *= 2

    def finish(self, request, test):
        """
        Ends a test on a shared cluster, with the cluster if it's the last one on it, and fails it for the errors it left in the
        logs.
        """
        item, cluster, call = request.node, test.cluster, getattr(request.node, 'rep_call', None)
        self.done.add(item)
        errors = test.log_errors + cluster.new_log_errors(test) if call else []
        if cluster.stopped_nodes():
            errors.append('{} stopped'.format(cluster.stopped_nodes()))
        test_failed = errors or call and call.failed
        unusable = test_failed and cluster.unusable(test)
        last = self.done.issuperset(cluster.tests)
        if test_failed or last and not test.dtest_setup.dtest_config.delete_logs:
            cluster.save_logs(request, test_failed)
        if unusable and not last:
            self.failures.append('the cluster is lost after {}: {}'.format(item.name, unusable)[:500])
        if last or unusable:
            self.close()
        if errors:
            pytest.fail('Unexpected error found in node logs (see stdout for full details). Errors: [{}]'
                        .format(', '.join(errors)), pytrace=False)

    def pytest_runtest_logfinish(self):
        """
        Called after each run of a test, with its teardown.
        """
        item, self.item = self.item, None
        if not item:
            return
        key = cluster_key(item)
        if failed(item) or self.rerun or self.alone and key in self.group_sizes:
            if failed(item) and self.recovery_seconds < RECOVERY_SECONDS:
                self.failures.append('{} failed'.format(item.name))
            self.recovery_seconds += time.time() - self.started
        if self.alone and key:
            for failed_upgrade in self.unexplained(key):
                failed_upgrade[2] = item
            if item.rep_setup.passed and item.rep_call.passed and not failed(item):
                self.grow_group(key)

    def unexplained(self, key=None):
        """
        The failed upgrades, of the tests with `key` if given, after which no test failed with a cluster of its own.
        """
        return [f for f in self.failed_upgrades if (key is None or cluster_key(f[0]) == key) and not (f[2] and failed(f[2]))]

    def check_time(self, item):
        """
        Fails `item` if the time for failures is spent. Otherwise gives it the whole time limit of a test again, after a failure
        no more than the time left.
        """
        left = RECOVERY_SECONDS
        if self.recovery_seconds:
            left -= self.recovery_seconds + time.time() - self.started
        if left <= 0:
            raise OutOfTime('The {} minutes for failures are spent. Failures: {}'
                            .format(RECOVERY_SECONDS // 60, '; '.join(self.failures) or 'reruns'), pytrace=False)
        settings = getattr(item, 'timeout_settings', None)
        if settings:
            if self.recovery_seconds:
                settings = settings._replace(timeout=min(settings.timeout, max(MIN_TIME_LIMIT, left)))
            item.config.hook.pytest_timeout_cancel_timer(item=item)
            item.config.hook.pytest_timeout_set_timer(item=item, settings=settings)

    def report_late_errors(self, request):
        previous = self.cluster.previous
        errors = self.cluster.new_log_errors(previous) if previous else []
        if self.cluster.stopped_nodes():
            errors.append('{} stopped'.format(self.cluster.stopped_nodes()))
        if errors:
            self.cluster.save_logs(request, failed=True)
            previous = previous or next(iter(self.cluster.tests.values()))
            self.report_failure(previous.item, previous.item.name + ' (after the test)', ', '.join(errors))

    def report_failure(self, item, name, message):
        """
        Reports a failure that isn't one of a test as `name`, next to the tests of the class of `item`.
        """
        self.config.hook.pytest_runtest_logreport(report=pytest.TestReport(
            nodeid='{}::{}'.format(item.nodeid.rsplit('::', 1)[0], name), location=(item.location[0], None, name), keywords={},
            outcome='failed', longrepr=message, when='call', duration=0))

    @pytest.hookimpl(tryfirst=True)
    def pytest_sessionfinish(self, session):
        self.close()
        for item, failure, _ in self.unexplained():
            self.report_failure(item, 'shared_upgrade', failure)
            session.exitstatus = pytest.ExitCode.TESTS_FAILED

    def close(self):
        if self.cluster:
            cluster, self.cluster = self.cluster, None
            if not self.done.issuperset(cluster.tests):
                self.recovery_seconds += cluster.start_seconds
            running = cluster.close()
            if running:
                # another cluster would have the same addresses
                self.failures.append('{} still runs'.format(', '.join(running)))
                self.recovery_seconds = RECOVERY_SECONDS
