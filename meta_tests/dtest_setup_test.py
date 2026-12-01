import os
import tempfile
from unittest import TestCase

from ccmlib.version import LooseVersion
from mock import Mock, patch

from dtest_setup import DTestSetup


def _default_storage_compatibility_mode(install_dir, mode='HCD_2'):
    cluster = Mock()
    cluster.cassandra_version.return_value = LooseVersion('6.0')
    cluster.get_install_dir.return_value = install_dir
    cluster.nodelist.return_value = []
    dtest_setup = Mock(cluster=cluster, cluster_options=None, setup_overrides=None)
    dtest_setup.dtest_config.use_vnodes = False
    dtest_setup.dtest_config.use_off_heap_memtables = False
    dtest_setup.dtest_config.configuration_yaml = None
    with patch.dict(os.environ, {'TEST_STORAGE_COMPATIBILITY_MODE': mode}):
        DTestSetup.init_default_config(dtest_setup)
    if mode == 'NONE':
        cluster.get_install_dir.assert_not_called()
    return cluster.set_configuration_options.call_args_list[-1][0][0]['storage_compatibility_mode']


class DTestSetupTest(TestCase):

    def test_apache_cluster_without_nodes_runs_in_none(self):
        with tempfile.TemporaryDirectory() as install_dir:
            assert _default_storage_compatibility_mode(install_dir) == 'NONE'

    def test_converged_core_cluster_without_nodes_keeps_mode(self):
        with tempfile.TemporaryDirectory() as install_dir:
            os.makedirs(os.path.join(install_dir, 'build'))
            open(os.path.join(install_dir, 'build', 'dse-db-6.0.0.0-SNAPSHOT.jar'), 'w').close()
            assert _default_storage_compatibility_mode(install_dir) == 'HCD_2'

    def test_none_does_not_search_the_installation(self):
        assert _default_storage_compatibility_mode(None, mode='NONE') == 'NONE'
