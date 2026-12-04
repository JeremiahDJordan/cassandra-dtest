from ccmlib.dse.dse_cluster import DseCluster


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
