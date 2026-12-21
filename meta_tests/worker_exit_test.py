# Copyright IBM Corp.
import os
import signal
import subprocess
import sys
from multiprocessing import get_start_method
from pathlib import Path
from xml.etree import ElementTree

import pytest


@pytest.mark.skipif(get_start_method() != 'fork', reason='rolling workers inherit the configured tester through fork')
def test_rolling_worker_exit(tmp_path):
    fixture = Path(__file__).resolve().parent / 'fixtures' / 'rolling_worker.py'
    report = tmp_path / 'workers.xml'
    repo = fixture.parents[2]
    env = dict(os.environ, TMPDIR=str(tmp_path), PYTEST_ADDOPTS='')
    cmd = [sys.executable, '-m', 'pytest', '--metatests', '--cassandra-dir',
           str(repo / 'meta_tests' / 'cassandra-dir-4.0-beta'),
           '--junitxml', str(report), str(fixture)]
    proc = subprocess.Popen(cmd, cwd=repo, env=env, start_new_session=True)
    try:
        rc = proc.wait(timeout=30)
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGKILL)
            proc.wait()
    assert rc == pytest.ExitCode.TESTS_FAILED

    cases = ElementTree.parse(report).findall('.//testcase')
    failures = [c for case in cases for c in case if c.tag in ('failure', 'error')]
    assert len(failures) == 3
    assert any('rolling upgrade failed before drain' in c.get('message', '') for c in failures)
    assert any('data_writer exited with 17' in c.get('message', '') for c in failures)
    assert any('data_checker exited with 1' in c.get('message', '') for c in failures)
