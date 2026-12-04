import glob
import logging
import os
import re
import shutil
import time
import yaml

from ccmlib import common
from ccmlib.dse.dse_cluster import DseCluster
from ccmlib.dse.dse_node import DseNode

from .upgrade_manifest import DSE_6_9

logger = logging.getLogger(__name__)

GOSSIPING_PROPERTY_FILE_SNITCH = 'org.apache.cassandra.locator.GossipingPropertyFileSnitch'
DSE_MODES = ('DSE_6_8', 'DSE_6_9')


def _wait_for_hints_delivered(node, command, none_left, timeout=300):
    deadline = time.time() + timeout
    while True:
        out = node.nodetool(command)[0]
        if none_left in out:
            return
        if time.time() > deadline:
            raise AssertionError('{} still has hints to deliver after {} s:\n{}'.format(node.name, timeout, out))
        time.sleep(1)


def _node_files(node, *patterns):
    return [f for p in patterns for f in glob.glob(os.path.join(node.get_path(), p), recursive=True) if os.path.isfile(f)]


def _drain_and_stop(node, stop_args):
    mark = node.mark_log()
    node.drain()
    node.watch_log_for('DRAINED', from_mark=mark)
    node.stop(**stop_args)
    hints = _node_files(node, 'hints/*.hints')
    assert not hints, 'hints left on {} after the drain: {}'.format(node.name, hints)


def stop_dse_node_for_upgrade(node, **stop_args):
    """
    Stops a DSE node to start it on converged core 5.0, as the upgrade from DSE does: client requests off, its stored
    batches replayed and its hints delivered, drained, and its commit log segments moved aside.
    """
    node.nodetool('disablebinary')
    node.nodetool('replaybatchlog')
    _wait_for_hints_delivered(node, 'listendpointspendinghints', 'This node does not have hints for other endpoints')
    _drain_and_stop(node, stop_args)
    moved = _moved_dse_commit_log(node)
    os.makedirs(moved, exist_ok=True)
    for segment in _node_files(node, 'commitlogs/*'):
        shutil.move(segment, moved)


def stop_node_for_rollback_to_dse(node, **stop_args):
    """
    Stops a converged core 5.0 node in a DSE compatibility mode to start it on the DSE release it came from, as the
    rollback does: client requests off, its hints delivered, drained, and the files DSE doesn't read deleted (commit log
    segments, hints files, compaction controller configurations and saved caches).
    """
    node.nodetool('disablebinary')
    _wait_for_hints_delivered(node, 'listpendinghints', 'This node does not have any pending hints')
    _drain_and_stop(node, stop_args)
    txn_logs = _node_files(node, 'data*/**/*_txn_*.log')
    assert not txn_logs, 'transaction logs left on {} after the drain: {}'.format(node.name, txn_logs)
    for f in _node_files(node, 'commitlogs/*', 'hints/*', 'metadata/*-controller-config.JSON', 'saved_caches/*'):
        os.remove(f)


def dse_snitch_location(cluster, node):
    """
    The data center and rack of a DSE node on DSE's own snitch, or None if the test set the cluster's snitch, which the
    converged core 5.0 nodes keep.
    """
    if 'endpoint_snitch' in cluster._config_options:
        return None
    info = node.nodetool('info')[0]
    return (re.search(r'^Data Center\s*:\s*(\S+)', info, re.M).group(1),
            re.search(r'^Rack\s*:\s*(\S+)', info, re.M).group(1))


def set_dse_location(node, location):
    """
    Runs a converged core 5.0 node from a DSE cluster on GossipingPropertyFileSnitch with DSE's data center and rack.
    The properties file is outside the configuration directory, which ccm rewrites from the install.
    """
    if location is None:
        return
    properties = os.path.join(node.get_path(), 'dse-location.properties')
    with open(properties, 'w') as f:
        f.write('dc={}\nrack={}\n'.format(*location))
    node.set_configuration_options({'endpoint_snitch': GOSSIPING_PROPERTY_FILE_SNITCH})
    node.set_environment_variable('JVM_EXTRA_OPTS', '-Dcassandra-rackdc.properties=file://' + properties)


def set_dse_internode_ssl(cluster, meta):
    """
    Makes the internode encryption options ccm sets valid for DSE, which has no `enabled` option. DSE 6.9 also listens
    for encrypted connections on ssl_storage_port, as the upgrade needs.
    """
    options = cluster._config_options['server_encryption_options']
    options.pop('enabled', None)
    if meta.family == DSE_6_9:
        options['enable_legacy_ssl_storage_port'] = True
    cluster._update_config()


def set_dse_nodesync(cluster):
    """
    Turns DSE's NodeSync service off while the cluster is a DSE cluster, as the upgrade procedure does: it sends DSE's
    own messages to the other nodes. Converged core 5.0 doesn't take the option. Called on a change of the cluster's
    class, before its install is set, so the option isn't persisted here.
    """
    if isinstance(cluster, DseCluster):
        cluster._config_options['nodesync'] = {'enabled': False}
    else:
        cluster._config_options.pop('nodesync', None)


def _moved_dse_commit_log(node):
    return os.path.join(node.get_path(), 'dse-commitlogs')


def changes_refused(cluster):
    """
    Whether the upgrade from DSE forbids schema changes and TRUNCATE in the cluster: while DSE nodes and upgraded nodes
    are mixed, and while a node runs in DSE_6_8 or DSE_6_9, or in UPGRADING after one (it keeps DSE's commit log segments
    the upgrade moved aside).
    """
    nodes = cluster.nodelist()
    if any(isinstance(node, DseNode) for node in nodes):
        return not all(isinstance(node, DseNode) for node in nodes)
    for node in nodes:
        with open(os.path.join(node.get_conf_dir(), common.CASSANDRA_CONF)) as f:
            mode = (yaml.safe_load(f) or {}).get('storage_compatibility_mode')
        if mode in DSE_MODES or (mode == 'UPGRADING' and os.path.isdir(_moved_dse_commit_log(node))):
            return True
    return False
