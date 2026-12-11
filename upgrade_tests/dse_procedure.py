from ccmlib.dse.dse_cluster import DseCluster

from .upgrade_manifest import CC4, DSE_5_1, DSE_6_8, DSE_6_9

# converged core 4.0 opens its first connection to a DSE peer at messaging version 102, which DSE refuses with this
# error before the node retries at DSE's version
DSE_CC4_FIRST_HANDSHAKE_ERROR = r'Peer /?[0-9.]+(:\d+)? has a version \(102\) that is incompatible with the version this node can handle'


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
