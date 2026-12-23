import pytest

from .shared_cluster import SharedClusters, group_by_cluster
from .upgrade_manifest import set_config

def pytest_configure(config):
    set_config(config)
    config.shared_clusters = SharedClusters(config)
    config.pluginmanager.register(config.shared_clusters, 'shared_clusters')


@pytest.hookimpl(trylast=True)
def pytest_collection_modifyitems(items):
    group_by_cluster(items)


@pytest.hookimpl(tryfirst=True, optionalhook=True)
def pytest_timeout_set_timer(item, settings):
    # the first settings of an item are its own, SharedClusters shortens later ones
    item.timeout_settings = getattr(item, 'timeout_settings', settings)


@pytest.hookimpl(tryfirst=True)
def pytest_pyfunc_call(pyfuncitem):
    test = getattr(pyfuncitem.funcargs.get('fixture_dtest_setup'), 'shared_cluster_test', None)
    if test:
        test.run_to_end()
        return True
