import glob
import logging
import os
import re
import shutil
import time
import zipfile

from ccmlib.common import get_available_jdk_versions, get_jdk_version_int, update_java_version
from ccmlib.dse.dse_cluster import DseCluster
from ccmlib.dse.dse_node import DseNode

from .upgrade_manifest import CC4, DSE_5_1, DSE_6_8, DSE_6_9

logger = logging.getLogger(__name__)

GOSSIPING_PROPERTY_FILE_SNITCH = 'org.apache.cassandra.locator.GossipingPropertyFileSnitch'
# converged core 4.0 opens its first connection to a DSE peer at messaging version 102, which DSE refuses with this
# error before the node retries at DSE's version
DSE_CC4_FIRST_HANDSHAKE_ERROR = r'Peer /?[0-9.]+(:\d+)? has a version \(102\) that is incompatible with the version this node can handle'
# DSE counts an upgraded node as the DSE release it ran and sends it the SAI multi-range reads it sends only to DSE
# nodes, unless the procedure turns them off
DSE_JVM_OPTIONS = ('-Ddse.disable_endpoint_group_range_reads=true',)
# a DSE node that has been up for 10 minutes takes a peer for the batchlog only 5 minutes after the peer connected to it,
# and refuses logged batches when there is no other. A cluster with one test never gets that old
DSE_SHARED_CLUSTER_JVM_OPTIONS = ('-Ddse.batchlog.min_connection_age_seconds=0',)
# until a DSE 6.9 node restarts after a rollback, delivering the hints it holds for a node that went back, or that
# restarted before it, fails in its non-DSE messaging version for that node; the node delivers them after its restart.
# The log check matches the repr of the error, with the stack trace's line breaks escaped
DSE_6_9_STALE_VERSION_HINT_ERROR = (r'IllegalArgumentException: serializedSize\(\) called with non-matching version OSS_\d+'
                                    r'(?:\s|\\[nt])+at org\.apache\.cassandra\.hints\.HintMessage\$Encoded\.serializedSize')
# at its start, a DSE node can read the schema of a table of its own dse_* keyspaces while a schema push writes it, and
# log the table's columns as missing: DSE 6 in SchemaManager, DSE 5.1 in SchemaKeyspace (its log time has no 'T'). A
# DSE 5.1 node can also get DSE's insights table from another starting node before the table's type; its log has two
# spaces before the file name, that of converged core 4.0 one. The log check matches the repr of the error
DSE_START_SCHEMA_READ_ERRORS = (r'Error reading the schema of table dse_\w+\.\w+ in system_schema\.columns',
                                r'MissingColumns: No partition key columns found in schema table for dse_\w+\.\w+'
                                r'.*org\.apache\.cassandra\.schema\.SchemaManager\.',
                                r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d+ +SchemaKeyspace\.java:\d+ - No partition columns found for '
                                r'table dse_\w+\.\w+ in system_schema\.columns',
                                r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d+  CassandraDaemon\.java:\d+ - Exception in thread '
                                r'Thread\[MigrationStage:\d+,5,main\](?:\s|\\n)+org\.apache\.cassandra\.schema\.SchemaKeyspace\$MissingColumns: '
                                r'No partition key columns found in schema table for dse_\w+\.\w+',
                                r'\d{4}-\d\d-\d\d \d\d:\d\d:\d\d,\d+  CassandraDaemon\.java:\d+ - Exception in thread '
                                r'Thread\[MigrationStage:\d+,5,main\](?:\s|\\n)+org\.apache\.cassandra\.exceptions\.InvalidRequestException: '
                                r'Unknown type dse_insights(?:_local)?\.insights_config_type')
# a handshake line of DSE's debug.log: its time, the peer's address and the messaging version
HANDSHAKE = re.compile(r'(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d),\d+ .*Starting handshake with peer \([^,]*,/([0-9.]+)[^)]*\)'
                       r'.*handshake version: ([^,\s]+)')
DSE_AUTH_CLASSES = {'authenticator': 'com.datastax.bdp.cassandra.auth.DseAuthenticator',
                    'authorizer': 'com.datastax.bdp.cassandra.auth.DseAuthorizer',
                    'role_manager': 'com.datastax.bdp.cassandra.auth.DseRoleManager'}
CASSANDRA_AUTH_CLASSES = {'authenticator': 'PasswordAuthenticator',
                          'authorizer': 'CassandraAuthorizer',
                          'role_manager': 'CassandraRoleManager'}
# the address of a node a DSE node holds hints for, in a row of `nodetool listendpointspendinghints`: its IP, or Unknown
PENDING_HINTS_ADDRESS = re.compile(r'^[0-9a-f-]{36}\s+(?:\S*/)?(\S+)\s', re.M)
# a node's address and host id in a row of `nodetool status`
STATUS_HOST_ID = re.compile(r'^[UD?][A-Z]\s+(\S+)\s.*?\s([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\s', re.M)
# the tests from and to DSE sync the commit log and flush the hints every second, by default both every 10 s, and wait
# this long for either
FLUSH_OPTIONS = {'commitlog_sync_period_in_ms': 1000, 'hints_flush_period_in_ms': 1000}
FLUSH_WAIT = 3
# how long the procedure waits after a node stops taking client requests before its hints are checked and it is
# drained: the requests in flight finish, and the hints they wrote are flushed to their files. A write's hint for a slow
# replica is written when the write times out, after 15 s in the tests; once every replica acknowledged each write of a
# test, there is none to come and the tests wait only FLUSH_WAIT
CLIENTS_STOPPED_WAIT = 15
# the marker converged core 5.0 writes at its first start in a DSE compatibility mode, which refuses its start outside
# the DSE modes until it is deleted
DSE_UPGRADE_MARKER = os.path.join('metadata', 'dse-upgrade-in-progress')
# the tables of system and system_schema that converged core 5.0 has and DSE 5.1 doesn't, whose files the rollback to
# DSE 5.1 removes
DSE_5_1_UNKNOWN_TABLES = {'system': ('paxos_repair_history', '_paxos_repair_state', 'peers_v2', 'peer_events_v2',
                                     'sstable_activity_v2', 'table_estimates', 'available_ranges_v2',
                                     'transferred_ranges_v2', 'view_builds_in_progress', 'repairs', 'top_partitions'),
                          'system_schema': ('column_masks',)}
# the tables of system that converged core 6.0 alone has
CC6_SYSTEM_TABLES = ('local_metadata_log', 'metadata_snapshots', 'consensus_migration_state')


def _wait_for_hints_delivered(node, command, none_left, timeout=300, undeliverable={}):
    deadline = time.time() + timeout
    waiting = False
    while True:
        out = node.nodetool(command)[0]
        if none_left in out:
            return
        targets = set(PENDING_HINTS_ADDRESS.findall(out))
        if targets and targets <= undeliverable.keys():
            logger.info('Not waiting for {} to deliver its hints for {}: it cannot deliver them before its upgrade'
                        .format(node.name, ', '.join(undeliverable[address] for address in sorted(targets))))
            return
        if time.time() > deadline:
            raise AssertionError('{} still has hints to deliver after {} s:\n{}'.format(node.name, timeout, out))
        if not waiting:
            logger.info('Waiting for {} to deliver its hints:\n{}'.format(node.name, out))
            waiting = True
        time.sleep(1)


def _node_files(node, *patterns):
    return [f for p in patterns for f in glob.glob(os.path.join(node.get_path(), p), recursive=True) if os.path.isfile(f)]


def drain_and_stop(nodes, **stop_args):
    """
    Drains the nodes, at the same time if there are several, then stops them one after the other.
    """
    marks = [node.mark_log() for node in nodes]
    nodes[0].cluster.nodetool_together('drain', nodes)
    for node, mark in zip(nodes, marks):
        node.watch_log_for('DRAINED', from_mark=mark)
    for node in nodes:
        node.stop(**stop_args)


def start_nodes(nodes, jvm_args=(), timeout=400, **start_args):
    """
    Starts the nodes, at the same time if they are all the nodes of their cluster, and waits until they see each other
    and take client requests.
    """
    if len(nodes) == 1 or len(nodes) < len(nodes[0].cluster.nodelist()):
        for node in nodes:
            node.start(wait_other_notice=timeout, wait_for_binary_proto=True, jvm_args=list(jvm_args), **start_args)
        return
    # ccm's Cluster.start starts nodes it generated no tokens for one at a time, which these have from an earlier start
    for node in nodes:
        node.start(wait_other_notice=False, wait_for_binary_proto=False, jvm_args=list(jvm_args), **start_args)
    for node in nodes:
        node.wait_for_binary_interface(from_mark=node.mark, timeout=timeout)
        node.watch_log_for_alive([peer for peer in nodes if peer is not node], from_mark=node.mark, timeout=timeout)


def start_new_cluster(cluster):
    """
    Starts the nodes of a new cluster: a DSE cluster's one at a time, without the waits for a ring that holds nothing
    yet, which take a DSE node most of its start.
    """
    if not isinstance(cluster, DseCluster):
        cluster.start(wait_for_binary_proto=True)
        return
    for node in cluster.nodelist():
        node.start(use_jna=True, wait_for_binary_proto=True,
                   jvm_args=['-Dcassandra.skip_wait_for_gossip_to_settle=0', '-Dcassandra.ring_delay_ms=2000'])


def stop_cluster(cluster, timeout=120):
    """
    Stops the nodes of the cluster at the same time, each cleanly.
    """
    cluster.stop(wait=False)
    deadline = time.time() + timeout
    while any(node.is_running() for node in cluster.nodelist()):
        assert time.time() < deadline, 'nodes still running {} s after they were stopped'.format(timeout)
        time.sleep(0.1)


def _drain_and_stop(nodes, stop_args, kept_hints):
    """
    Drains and stops the nodes, and checks that each left no hints files but those for the host ids `kept_hints` has for
    its name, unless `kept_hints` has none for it.
    """
    drain_and_stop(nodes, **stop_args)
    for node in nodes:
        if node.name in kept_hints:
            hints = [f for f in _node_files(node, 'hints/*.hints') if os.path.basename(f)[:36] not in kept_hints[node.name]]
            assert not hints, 'hints left on {} after the drain: {}'.format(node.name, hints)


def _host_ids(node):
    """The host id of each node of `nodetool status` on `node`, by address."""
    return dict(STATUS_HOST_ID.findall(node.nodetool('status')[0]))


def _wait_for_requests_in_flight(writes_in_flight):
    time.sleep(CLIENTS_STOPPED_WAIT if writes_in_flight else FLUSH_WAIT)


def stop_dse_nodes_for_upgrade(nodes, dse_mode, writes_in_flight=True, **stop_args):
    """
    Stops DSE nodes to start them on converged core, as the upgrade from DSE does: client requests off, their stored
    batches replayed and their hints for DSE nodes delivered while they are all up, then each drained. Converged core
    5.0 in a DSE compatibility mode (`dse_mode`) replays and deletes DSE's commit log segments, so they stay, and
    delivers the hints a DSE node keeps for nodes already upgraded, which are the only hints the drain leaves; otherwise
    the segments are moved aside. DSE 5.1 delivers hints only to nodes of its schema version, which a node upgraded to
    converged core 4.0 never has, so a DSE 5.1 node keeps its hints for those nodes.
    """
    for node in nodes:
        node.nodetool('disablebinary')
        node.nodetool('replaybatchlog')
    if dse_mode:
        _wait_for_requests_in_flight(writes_in_flight)
    kept_hints = {}
    for node in nodes:
        upgraded = {peer.address(): peer.name for peer in node.cluster.nodelist() if not isinstance(peer, DseNode)}
        if dse_mode:
            kept_hints[node.name] = [host_id for address, host_id in _host_ids(node).items() if address in upgraded]
            wait_for_dse_hints_delivered(node, undeliverable=upgraded)
        elif node.get_cassandra_version() < '4.0':
            wait_for_dse_hints_delivered(node, undeliverable=upgraded)
        else:
            wait_for_dse_hints_delivered(node)
    _drain_and_stop(nodes, stop_args, kept_hints)
    if not dse_mode:
        for node in nodes:
            moved = os.path.join(node.get_path(), 'dse-commitlogs')
            os.makedirs(moved, exist_ok=True)
            for segment in _node_files(node, 'commitlogs/*'):
                shutil.move(segment, moved)


def transaction_logs(node):
    """
    The transaction logs in the data directories of a node.
    """
    return _node_files(node, 'data*/**/*_txn_*.log')


def assert_no_transaction_logs(node):
    """
    Checks that a stopped node left no transaction log in its data directories, as the procedure does before the node
    starts on another release or in another mode.
    """
    txn_logs = transaction_logs(node)
    assert not txn_logs, 'transaction logs left on {}: {}'.format(node.name, txn_logs)


def wait_for_hints_files_gone(node, pattern, timeout=300):
    """
    Waits until the hints files of a node matching `pattern` are gone: delivered and deleted.
    """
    deadline = time.time() + timeout
    while True:
        left = _node_files(node, os.path.join('hints', pattern))
        if not left:
            return
        if time.time() > deadline:
            raise AssertionError('hints files left on {} after {} s: {}'.format(node.name, timeout, left))
        time.sleep(1)


def wait_for_dse_hints_delivered(node, undeliverable={}):
    """
    Waits until a DSE node holds no hints for any node, or only for nodes of `undeliverable`, a dict of node names by
    address.
    """
    _wait_for_hints_delivered(node, 'listendpointspendinghints', 'This node does not have hints for other endpoints',
                              undeliverable=undeliverable)


def wait_for_hints_delivered(node):
    """
    Waits until a converged core 5.0 node holds no hints for any node.
    """
    _wait_for_hints_delivered(node, 'listpendinghints', 'This node does not have any pending hints')


def restart_in_mode(nodes, mode, dse_mode, writes_in_flight=True):
    """
    Restarts the nodes together in `mode`, UPGRADING or NONE, as the switch out of a compatibility mode does: each
    drained and stopped, then started. From a DSE compatibility mode (`dse_mode`), client requests are turned off before
    the drain, and the switch to UPGRADING checks that a node left no transaction log, deletes its DSE upgrade marker and
    turns off streams of entire sstables, which nodes still in the mode refuse, until the switch to NONE.
    """
    if dse_mode:
        for node in nodes:
            node.nodetool('disablebinary')
        _wait_for_requests_in_flight(writes_in_flight)
    drain_and_stop(nodes, wait_other_notice=False)
    for node in nodes:
        if dse_mode and mode == 'UPGRADING':
            assert_no_transaction_logs(node)
            os.remove(os.path.join(node.get_path(), DSE_UPGRADE_MARKER))
            node.set_configuration_options({'stream_entire_sstables': False})
        elif dse_mode:
            node.set_configuration_options({'stream_entire_sstables': None}, delete_empty=True)
        logger.debug('Starting %s in storage_compatibility_mode %s' % (node.name, mode))
        node.set_configuration_options({'storage_compatibility_mode': mode})
    start_nodes(nodes)


def wait_for_dse_6_hints_files_gone(nodes):
    """
    Waits until no node holds a hints file DSE 6 wrote, as the switch to UPGRADING does before its first restart: a node
    outside the DSE 6 modes doesn't load them.
    """
    for node in nodes:
        wait_for_hints_files_gone(node, '*-v1.hints')


def wait_for_one_schema_version(cluster, timeout=120):
    """
    Waits until every node is up and has the same schema version.
    """
    nodes = cluster.nodelist()
    deadline = time.time() + timeout
    while True:
        out = nodes[0].nodetool('describecluster')[0]
        versions = re.findall(r'^\s+[0-9a-f-]{36}: \[(.*)\]', out, re.M)
        if len(versions) == 1 and 'UNREACHABLE' not in out and len(versions[0].split(',')) == len(nodes):
            break
        if time.time() > deadline:
            raise AssertionError('no single schema version on every node after {} s:\n{}'.format(timeout, out))
        time.sleep(1)


def repair_after_upgrade(cluster):
    """
    Repairs the cluster once every node runs in UPGRADING and they agree on one schema version, as the switch to
    UPGRADING ends: a full repair of each node's primary ranges, then of system_distributed's.
    """
    wait_for_one_schema_version(cluster)
    for node in cluster.nodelist():
        node.nodetool('repair -full -pr')
        node.nodetool('repair -full -pr system_distributed')


def restart_after_last_rollback(cluster, rolled_back, writes_in_flight=True):
    """
    Restarts the nodes one at a time once every node runs DSE 6 again, each with client requests off and drained, those
    that stayed on DSE first and those that went back last, without DSE's JVM options, as the last rollback to DSE 6.9
    does, and from converged core 6.0 the last one to DSE 6.8 too: until then DSE can keep a non-DSE messaging version
    for a node that went back. Then checks that each node's last handshake with every other node is
    in DSE's version, and repairs as the procedure does then: a full repair of each node's primary ranges, then of
    system_distributed's.
    """
    nodes = cluster.nodelist()
    since = time.time()
    set_jvm_options(nodes)
    for node in [node for node in nodes if node not in rolled_back] + [node for node in nodes if node in rolled_back]:
        node.nodetool('disablebinary')
        _wait_for_requests_in_flight(writes_in_flight)
        # the other DSE nodes don't log a drained node as DOWN
        drain_and_stop([node], wait_other_notice=False)
        node.start(wait_other_notice=True, wait_for_binary_proto=True)
    for node in nodes:
        _wait_for_dse_handshakes(node, [peer for peer in nodes if peer is not node], since)
    for node in nodes:
        node.nodetool('repair -full -pr')
        node.nodetool('repair -full -pr system_distributed')


def _handshake_versions(node, since):
    """
    The messaging version of the node's last handshake with each peer address logged since `since`, in the debug.log
    files DSE rotated since then too.
    """
    log = os.path.join(node.log_directory(), 'debug.log')
    rotated = [f for f in glob.glob(log + '.*.zip') if os.path.getmtime(f) >= since]
    texts = []
    for rotated_log in sorted(rotated, key=lambda f: int(f.split('.')[-2]), reverse=True):
        with zipfile.ZipFile(rotated_log) as z:
            texts.extend(z.read(name).decode(errors='replace') for name in z.namelist())
    with open(log, errors='replace') as f:
        texts.append(f.read())
    start = time.strftime('%Y-%m-%d %H:%M:%S', time.localtime(since))
    return {address: version for text in texts for date, address, version in HANDSHAKE.findall(text) if date >= start}


def _wait_for_dse_handshakes(node, peers, since, timeout=60):
    deadline = time.time() + timeout
    while True:
        versions = _handshake_versions(node, since)
        others = {peer.name: versions.get(peer.address()) for peer in peers
                  if not versions.get(peer.address(), '').startswith('dse(')}
        if not others:
            return
        if time.time() > deadline:
            raise AssertionError('{} last handshook with {} in another version than DSE\'s after {} s'.format(node.name, others, timeout))
        time.sleep(1)


def stop_nodes_for_rollback_to_dse(nodes, family, writes_in_flight=True, **stop_args):
    """
    Stops converged core 5.0 nodes in the DSE compatibility mode of `family` to start them on that DSE release, as the
    rollback in place does: their stored batches replayed, client requests off and their hints for the nodes on
    converged core delivered, which DSE doesn't deliver, then each drained and the files DSE doesn't load removed. The
    hints files for DSE nodes stay, as DSE delivers them.
    """
    for node in nodes:
        node.nodetool('replaybatchlog')
        node.nodetool('disablebinary')
    _wait_for_requests_in_flight(writes_in_flight)
    dse_hosts = {}
    for node in nodes:
        peers = {peer.address(): peer for peer in node.cluster.nodelist() if peer is not node}
        dse_hosts[node.name] = []
        for address, host_id in _host_ids(node).items():
            if isinstance(peers.get(address), DseNode):
                dse_hosts[node.name].append(host_id)
            elif address in peers:
                wait_for_hints_files_gone(node, host_id + '-*')
    _drain_and_stop(nodes, stop_args, dse_hosts)
    for node in nodes:
        prepare_files_for_rollback_to_dse(node, family)


def prepare_files_for_rollback_to_dse(node, family):
    """
    Checks that a stopped node in a DSE compatibility mode left no transaction log, and removes the files that DSE of
    `family` doesn't load, as the rollback in place does: the saved caches, and for DSE 6 the files of the import of its
    node metadata and the Paxos repair state, for DSE 5.1 the commit log segments of the mode, which it doesn't read, and
    the files of the tables of system and system_schema it doesn't have.

    From converged core 6.0, its own tables and its record of the mode the node upgraded from are removed too. The files of
    peers_v2 stay for DSE 5.1: the node doesn't read them at its next upgrade.
    """
    assert_no_transaction_logs(node)
    cc6 = node.get_cassandra_version() >= '6.0'
    removed = ['saved_caches/*']
    removed_directories = []
    if family == DSE_5_1:
        removed.append(os.path.join('commitlogs', 'CommitLog-7-*.log'))
        for keyspace, tables in DSE_5_1_UNKNOWN_TABLES.items():
            if cc6 and keyspace == 'system':
                tables = tuple(table for table in tables if table != 'peers_v2') + CC6_SYSTEM_TABLES
            removed.extend(os.path.join(d, '*') for d in glob.glob(os.path.join(node.get_path(), 'data*', keyspace, '*'))
                           if os.path.basename(d).split('-')[0] in tables)
    else:
        removed.extend(os.path.join('metadata', 'nodes', name) for name in ('.imported-by-hcd', '.hcd-import-marker.tmp', 'local.txn'))
        removed_directories.append(os.path.join('data*', 'system', '_paxos_repair_state'))
        if cc6:
            removed_directories.extend(os.path.join('data*', 'system', table + '-*') for table in CC6_SYSTEM_TABLES)
    if cc6:
        removed.append(os.path.join('metadata', 'upgrade_source_mode'))
    for f in _node_files(node, *removed):
        os.remove(f)
    for pattern in removed_directories:
        for directory in glob.glob(os.path.join(node.get_path(), pattern)):
            shutil.rmtree(directory)
    if cc6:
        # empty, and only there with accord enabled
        for pattern in ('system_accord/*', 'system_accord'):
            for directory in glob.glob(os.path.join(node.get_path(), 'data*', pattern)):
                os.rmdir(directory)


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


def use_dse_51_jdk(meta):
    """
    Makes a JDK that DSE 5.1 runs on the current one when `meta` is DSE 5.1: ccm learns DSE's version by running
    `bin/dse cassandra -v` with the current JDK, which DSE 5.1 refuses on any but Java 8. Returns the environment to
    give `restore_environment` at the end of the test, None if unchanged.
    """
    if meta.family != DSE_5_1 or get_jdk_version_int() in meta.java_versions:
        return None
    available = [v for v in get_available_jdk_versions(os.environ) if v in meta.java_versions]
    assert available, 'no JDK of {} among {}'.format(meta.java_versions, get_available_jdk_versions(os.environ))
    saved = {name: os.environ.get(name) for name in ('JAVA_HOME', 'PATH', 'CASSANDRA_USE_JDK11')}
    update_java_version(jvm_version=available[-1])
    return saved


def restore_environment(saved):
    for name, value in (saved or {}).items():
        if value is None:
            os.environ.pop(name, None)
        else:
            os.environ[name] = value


def set_jvm_options(nodes, *options):
    """
    Starts the nodes with `options` on top of the JVM options of the test run.
    """
    for node in nodes:
        node.set_environment_variable('JVM_EXTRA_OPTS', ' '.join(o for o in (os.environ.get('JVM_EXTRA_OPTS', ''),) + options if o))


def restart_dse_nodes_without_peer_tokens(cluster):
    """
    Restarts the DSE nodes that took another node for a member without tokens when the nodes started at once. Later gossip
    doesn't bring such a node the tokens, and it sends the other node's reads and writes to the wrong replicas.
    """
    for node in cluster.nodelist():
        if node.grep_log('is in state normal but it has no tokens'):
            logger.info("Restarting {}, which started without the tokens of another node".format(node.name))
            node.stop()
            node.mark_log_for_errors()
            node.start(wait_other_notice=True, wait_for_binary_proto=True)


def set_dse_location(node, location):
    """
    Runs a converged core node from a DSE cluster on GossipingPropertyFileSnitch with DSE's data center and rack, when
    the cluster runs on DSE's own snitch, and without DSE's JVM options. The properties file is outside the configuration
    directory, which ccm rewrites from the install.
    """
    if location is None:
        set_jvm_options([node])
        return
    properties = os.path.join(node.get_path(), 'dse-location.properties')
    with open(properties, 'w') as f:
        f.write('dc={}\nrack={}\n'.format(*location))
    node.set_configuration_options({'endpoint_snitch': GOSSIPING_PROPERTY_FILE_SNITCH})
    set_jvm_options([node], '-Dcassandra-rackdc.properties=file://' + properties)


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


def rolling_table_options(family):
    """
    The options of the table the rolling tests read at QUORUM while nodes restart, created on `family`: on DSE a read
    contacts only as many replicas as QUORUM needs.
    """
    if family == DSE_5_1:
        return " WITH dclocal_read_repair_chance = 0 AND speculative_retry = 'NONE'"
    # DSE 6 ignores dclocal_read_repair_chance
    return " WITH speculative_retry = 'NONE'" if family in (DSE_6_8, DSE_6_9) else ''


def set_dse_options(cluster, family):
    """
    Sets the options the upgrade procedure gives DSE nodes of `family` while the cluster is a DSE cluster: DSE 6's
    NodeSync service off, as it sends DSE's own messages to the other nodes, and DSE 5.1's Thrift server off. Converged
    core takes neither option. Called on a change of the cluster's class, before its install is set, so the options
    aren't persisted here.
    """
    if isinstance(cluster, DseCluster):
        option, value = ('start_rpc', False) if family == DSE_5_1 else ('nodesync', {'enabled': False})
        cluster._config_options[option] = value
    else:
        cluster._config_options.pop('nodesync', None)
        cluster._config_options.pop('start_rpc', None)


def dse_to_cc4_ignore_log_patterns(metas):
    """The log patterns an upgrade from DSE to converged core 4.0 through `metas` ignores."""
    if metas and metas[0].family in (DSE_5_1, DSE_6_8, DSE_6_9) and any(m.family == CC4 for m in metas[1:]):
        return [DSE_CC4_FIRST_HANDSHAKE_ERROR]
    return []


def set_auth_classes(cluster, node):
    """
    Runs a node of a cluster whose dse.yaml enables authentication on DSE's authentication classes on DSE, and on
    PasswordAuthenticator, CassandraAuthorizer and CassandraRoleManager on converged core 5.0, as the upgrade from DSE
    does.
    """
    if not cluster._dse_config_options.get('authentication_options', {}).get('enabled'):
        return
    node.set_configuration_options(DSE_AUTH_CLASSES if isinstance(node, DseNode) else CASSANDRA_AUTH_CLASSES)
