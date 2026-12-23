# Copyright IBM Corp.
import os
import subprocess
import sys

from pathlib import Path
from xml.etree import ElementTree

import pytest

TESTS = ['test_{}'.format(i) for i in range(1, 8)]
RERUN = {'rerun': 'test_3', 'rerun_hides_failure': 'test_1', 'rerun_of_last': 'test_7'}
FAILED_UPGRADE = 'the shared upgrade of 6 tests failed while upgrading the first node for 6 tests: '


@pytest.mark.parametrize('scenario, failures', [
    ('none', {}),
    ('failure', {'test_3': 'wrong result'}),
    ('skip', {}),
    ('rerun', {}),
    ('rerun_hides_failure', {'shared_upgrade': FAILED_UPGRADE + 'only once'}),
    ('rerun_of_last', {'shared_upgrade': FAILED_UPGRADE + 'only once'}),
    ('other_failure', {'shared_upgrade': FAILED_UPGRADE + 'only once', 'test_7': 'another failure'}),
    ('test_hangs', {'test_3': 'Timeout'}),
    ('upgrade_hangs', {'shared_upgrade': FAILED_UPGRADE + 'Timeout'}),
    ('node_left_down', {'test_3': 'node2 stopped'}),
    ('log_error', {'test_3': 'logged during test_3 or just after test_2'}),
    ('late_error', {'test_3 (after the test)': 'after test_3'}),
    ('refused_schema', {'test_3': 'refused to start'}),
    ('only_together', {'shared_upgrade': FAILED_UPGRADE + 'too many'}),
    ('error_at_every_upgrade', dict.fromkeys(TESTS, 'at every upgrade')),
    ('time_spent', dict(dict.fromkeys(TESTS, 'are spent. Failures: ' + FAILED_UPGRADE), shared_upgrade='at every upgrade')),
])
def test_shared_clusters(tmp_path, scenario, failures):
    """
    Each test is in the result file once, with a failure if it's in `failures`, or twice if it was rerun: flaky doesn't report the
    result of the first run. The tests check that they run after an upgrade.
    """
    outcomes = run_scenario(tmp_path, scenario)
    expected = dict.fromkeys(TESTS, 'passed')
    expected.update(dict.fromkeys(failures, 'failed'), test_0_excluded='skipped')
    if scenario == 'skip':
        expected['test_3'] = 'skipped'
    rerun = [(name, 'passed') for name in [RERUN.get(scenario)] if name]
    assert sorted((name, outcome) for name, outcome, _ in outcomes) == sorted(list(expected.items()) + rerun)
    for name, outcome, message in outcomes:
        assert outcome != 'failed' or failures[name] in message
    # CI archives the node logs in the directories of the clusters that failed
    assert not failures or list(tmp_path.glob('dtest-*'))


def run_scenario(tmp_path, scenario):
    """
    Runs the tests of fixtures/shared_clusters.py and returns (name, outcome, message) of each case in the result file.
    """
    fixture = Path(__file__).resolve().parent / 'fixtures' / 'shared_clusters.py'
    repo = fixture.parents[2]
    report = tmp_path / 'results.xml'
    env = dict(os.environ, TMPDIR=str(tmp_path), PYTEST_ADDOPTS='', SCENARIO=scenario)
    result = subprocess.run([sys.executable, '-m', 'pytest', '-p', 'upgrade_tests.conftest', '--timeout=2', '--execute-upgrade-tests',
                             '--keep-failed-test-dir', '--cassandra-dir', str(repo / 'meta_tests' / 'cassandra-dir-4.0-beta'),
                             '--junitxml', str(report), str(fixture)],
                            cwd=str(repo), env=env, timeout=120, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    outcomes = []
    for case in ElementTree.parse(str(report)).iter('testcase'):
        results = [r for r in case if r.tag in ('failure', 'error', 'skipped')]
        outcome = 'passed' if not results else 'skipped' if results[0].tag == 'skipped' else 'failed'
        outcomes.append((case.get('name'), outcome, ' '.join(r.get('message') + (r.text or '') for r in results)))
    failed = any(outcome == 'failed' for _, outcome, _ in outcomes)
    assert result.returncode == (pytest.ExitCode.TESTS_FAILED if failed else pytest.ExitCode.OK), result.stdout.decode()
    return outcomes
