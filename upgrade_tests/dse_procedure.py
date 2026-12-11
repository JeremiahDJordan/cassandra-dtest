import glob
import os
import re
import shutil
import time

from ccmlib.dse.dse_cluster import DseCluster

from .upgrade_manifest import CC4, DSE_5_1, DSE_6_8, DSE_6_9

GOSSIPING_PROPERTY_FILE_SNITCH = 'org.apache.cassandra.locator.GossipingPropertyFileSnitch'
# converged core 4.0 opens its first connection to a DSE peer at messaging version 102, which DSE refuses with this
# error before the node retries at DSE's version
DSE_CC4_FIRST_HANDSHAKE_ERROR = r'Peer /?[0-9.]+(:\d+)? has a version \(102\) that is incompatible with the version this node can handle'


def stop_dse_nodes_for_upgrade(nodes, **stop_args):
    """
    Stops DSE nodes to start them on converged core, as the upgrade from DSE does: client requests off, their stored
    batches replayed and their hints delivered while they are all up, then each drained and its commit log segments moved
    aside.
    """
    for node in nodes:
        node.nodetool('disablebinary')
        node.nodetool('replaybatchlog')
    for node in nodes:
        deadline = time.time() + 300
        while 'This node does not have hints for other endpoints' not in node.nodetool('listendpointspendinghints')[0]:
            assert time.time() < deadline, '{} still has hints to deliver after 300 s'.format(node.name)
            time.sleep(1)
    for node in nodes:
        mark = node.mark_log()
        node.drain()
        node.watch_log_for('DRAINED', from_mark=mark)
        node.stop(**stop_args)
        moved = os.path.join(node.get_path(), 'dse-commitlogs')
        os.makedirs(moved, exist_ok=True)
        for segment in glob.glob(os.path.join(node.get_path(), 'commitlogs', '*')):
            shutil.move(segment, moved)


def dse_snitch_location(cluster, node):
    """
    The data center and rack of a DSE node on DSE's own snitch, or None if the test set the cluster's snitch, which the
    converged core nodes keep.
    """
    if 'endpoint_snitch' in cluster._config_options:
        return None
    info = node.nodetool('info')[0]
    return (re.search(r'^Data Center\s*:\s*(\S+)', info, re.M).group(1),
            re.search(r'^Rack\s*:\s*(\S+)', info, re.M).group(1))


def set_dse_location(node, location):
    """
    Runs a converged core node from a DSE cluster on GossipingPropertyFileSnitch with DSE's data center and rack. The
    properties file is outside the configuration directory, which ccm rewrites from the install.
    """
    if location is None:
        return
    properties = os.path.join(node.get_path(), 'dse-location.properties')
    with open(properties, 'w') as f:
        f.write('dc={}\nrack={}\n'.format(*location))
    node.set_configuration_options({'endpoint_snitch': GOSSIPING_PROPERTY_FILE_SNITCH})
    node.set_environment_variable('JVM_EXTRA_OPTS', '{} -Dcassandra-rackdc.properties=file://{}'.format(os.environ.get('JVM_EXTRA_OPTS', ''), properties).strip())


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


def set_dse_nodesync(cluster, family):
    """
    Turns DSE's NodeSync service off while the cluster is a DSE cluster of `family`, as the upgrade procedure does: it
    sends DSE's own messages to the other nodes. DSE 5.1 has no NodeSync and converged core 5.0 doesn't take the option.
    Called on a change of the cluster's class, before its install is set, so the option isn't persisted here.
    """
    if isinstance(cluster, DseCluster) and family != DSE_5_1:
        cluster._config_options['nodesync'] = {'enabled': False}
    else:
        cluster._config_options.pop('nodesync', None)


def dse_to_cc4_ignore_log_patterns(metas):
    """The log patterns an upgrade from DSE to converged core 4.0 through `metas` ignores."""
    if metas and metas[0].family in (DSE_5_1, DSE_6_8, DSE_6_9) and any(m.family == CC4 for m in metas[1:]):
        return [DSE_CC4_FIRST_HANDSHAKE_ERROR]
    return []
