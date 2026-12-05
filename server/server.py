"""
TCP server: starts a separate thread for every client connection.

Flow:  read line -> parse (protocol.py) -> apply to Store -> send response line

Roles (Level 2):
    standalone  no --role: Level 1 behaviour
    primary     accepts SET, replicates every write (REPL), serves SYNC to backups
    backup      rejects client SET (ERR NOT_PRIMARY <port>), applies REPL, pulls SYNC at start-up

Sharding (Level 3, --cluster): every key belongs to exactly one server (common/ring.py).
A SET/GET for a key this server does not own is answered with ERR WRONG_NODE <port of the owner>.

Sharding + replication (Level 4, --cluster with replicas >= 2): every key lives on its first
`replicas` different servers on the ring (make_owners). Either owner accepts a write and sends
it to the other owner(s) with REPL before answering OK. With replicas = 1 the code path is
exactly the Level 3 one.

Self-healing (Level 5, cluster file with "self_healing": true, or --self-healing): every server
PINGs the others (server/heartbeat.py), the servers elect a leader (server/election.py) and the
leader announces which servers are alive (VIEW, server/repair.py). Ownership then follows the
view. The Level 5 messages (PING, VOTE, LEAD, VIEW, LEADER) are handled before the ownership
check. Without self-healing none of this exists and the server behaves exactly like Level 4.

Run (from the repository root):
    python -m server.server --port 5000                                   # standalone (Level 1)
    python -m server.server --port 5000 --role primary --peers 127.0.0.1:5001,127.0.0.1:5002
    python -m server.server --port 5001 --role backup --primary 127.0.0.1:5000
    python -m server.server --port 5000 --cluster servers_level3.json [--placement ring|modn] [--vnodes 50]
    python -m server.server --port 5000 --cluster servers_level4.json [--replicas 2]
    python -m server.server --port 5000 --cluster servers_level5.json [--self-healing]
"""

import argparse
import importlib
import logging
import queue
import socket
import threading
import time

from common.protocol import (
    CMD_GET, CMD_LEAD, CMD_LEADER, CMD_PING, CMD_REPL, CMD_SET, CMD_STATS, CMD_SYNC, CMD_VIEW, CMD_VOTE,
    ENCODING, ERR_FULL, ERR_SYNCING, ERR_UNKNOWN, ERR_VALUE, RESP_NOT_FOUND, RESP_OK, RESP_PONG,
    LineTooLongError, encode_line, format_not_primary, format_stats, format_value,
    format_wrong_node, parse_line, read_line,
)
from common.config import ConfigError, load_shard_config
from common.ring import MAX_NODES, make_owners, make_placement, node_id
from server.election import Election
from server.heartbeat import FailureDetector
from server.replication import Replicator
from server.store import Store
from server.sync import pull_sync, recover_from_peers, serve_sync

# Level 5 messages: no key, handled before the ownership check (plan 3.7)
L5_COMMANDS = (CMD_PING, CMD_VOTE, CMD_LEAD, CMD_VIEW, CMD_LEADER)


def _optional(module, name):
    """The class `name` from `module`, or None while that module does not exist yet.

    Level 5 is built by three people: repair.py (Öğrenci3) arrives later. Until then the server
    uses the stand-in below. Only a MISSING module is tolerated;
    an error inside an existing module is raised as usual.
    """
    try:
        return getattr(importlib.import_module(module), name)
    except ModuleNotFoundError as e:
        if e.name != module:
            raise
        return None


ViewManager = _optional("server.repair", "ViewManager")

log = logging.getLogger("server")

ROLE_PRIMARY = "primary"
ROLE_BACKUP = "backup"


class Node:
    """Everything one server process knows about itself.

    role        None (standalone, Level 1 behaviour), "primary" or "backup"
    replicator  Replicator of a primary; None otherwise
    primary     (host, port) of the primary, known to a backup; None otherwise
    placement   Level 3 only: function key -> node_id of the owner; None when not in a cluster
    self_id     Level 3/4: this server's node_id, e.g. "127.0.0.1:5000"
    ports       Level 3/4: node_id -> port, for the port in ERR WRONG_NODE
    owners      Level 4 only: function key -> [owner, backup, ...]; None unless replicas >= 2
    addrs       Level 4 only: node_id -> (host, port), the REPL target of another owner
    ready       Level 4 only: False while recovering (SET/GET -> ERR SYNCING); True otherwise
    healing     Level 5 only: True when self-healing is on (then election and views are set)
    election    Level 5 only: answers VOTE, LEAD and LEADER (server/election.py)
    views       Level 5 only: answers VIEW and decides ownership (server/repair.py)
    """

    def __init__(self, store, role=None, replicator=None, primary=None,
                 placement=None, self_id=None, ports=None, owners=None, addrs=None):
        self.store = store
        self.role = role
        self.replicator = replicator
        self.primary = primary
        self.placement = placement
        self.self_id = self_id
        self.ports = ports or {}
        self.owners = owners
        self.addrs = addrs or {}
        # Level 4: False while the server is recovering after a (re)start (plan 3.6).
        # Meanwhile SET/GET get ERR SYNCING (the client asks the other copy); REPL and STATS
        # are served normally: the other servers send REPL as soon as they marked us alive.
        self.ready = True
        # Level 5: set by SelfHealing; without self-healing the server is exactly Level 4
        self.healing = False
        self.election = None
        self.views = None


def cluster_settings(config, host, port, placement=None, vnodes=None):
    """Turn a loaded servers_level3.json into what a sharded Node needs.

    placement / vnodes override the values from the file (used by the measurement scripts).
    Returns (placement_function, self_id, ports, mode, vnodes).
    Raises ValueError if this server is not in the list: it could never own a key.
    """
    mode = placement or config["placement"]
    vnodes = config["vnodes"] if vnodes is None else vnodes
    nodes = [node_id(s["host"], s["port"]) for s in config["servers"]]
    self_id = node_id(host, port)
    if self_id not in nodes:
        raise ValueError(f"this server ({self_id}) is not in the cluster list: {', '.join(nodes)}")
    ports = {node_id(s["host"], s["port"]): s["port"] for s in config["servers"]}
    return make_placement(mode, nodes, vnodes), self_id, ports, mode, vnodes


def replica_settings(config, host, port, replicas, placement=None, vnodes=None):
    """Level 4: what a server with replicas >= 2 needs, from a loaded cluster file.

    Returns a dict:
        owners      function key -> [owner, backup, ...] (make_owners)
        self_id     this server's node_id
        node_index  this server's position in the server list: the Store numbers its writes
                    with it (seq = clock * 16 + node_index), so two servers never share a seq
        ports       node_id -> port (for ERR WRONG_NODE)
        addrs       node_id -> (host, port) of every server
        peers       (host, port) of every OTHER server, for the Replicator
    Raises ValueError for a bad replicas value, more than MAX_NODES servers, or if this
    server is not in the list.
    """
    servers = config["servers"]
    if replicas < 2 or replicas > len(servers):
        raise ValueError(f"replicas must be between 2 and the number of servers ({len(servers)}), got {replicas}")
    if len(servers) > MAX_NODES:
        raise ValueError(f"at most {MAX_NODES} servers are supported with replicas >= 2, got {len(servers)}")
    _placement, self_id, ports, mode, vnodes = cluster_settings(config, host, port, placement, vnodes)
    nodes = [node_id(s["host"], s["port"]) for s in servers]
    addrs = {node_id(s["host"], s["port"]): (s["host"], s["port"]) for s in servers}
    return {
        "owners": make_owners(mode, nodes, replicas, vnodes),
        "self_id": self_id,
        "node_index": nodes.index(self_id),
        "ports": ports,
        "addrs": addrs,
        "peers": [addrs[n] for n in nodes if n != self_id],
        "mode": mode,
        "vnodes": vnodes,
    }


def parse_addr(text):
    """Turn "127.0.0.1:5001" into ("127.0.0.1", 5001). Raises ValueError if malformed."""
    host, port = text.rsplit(":", 1)        # split at the LAST colon
    return host, int(port)                  # port as int: the Replicator keys use ints


def parse_peers(text):
    """Turn "h1:p1,h2:p2" into [(h1, p1), (h2, p2)]. Empty text gives an empty list."""
    peers = []
    for part in text.split(","):
        if part.strip():                    # skip empty pieces, e.g. from a trailing comma
            peers.append(parse_addr(part.strip()))
    return peers


def execute(node, line):
    """Process a single request line and return the response line (without trailing \\n).

    Independent of the network, so it can be tested without a socket.
    SYNC is not handled here: its answer has many lines, see handle_client().
    """
    return execute_request(node, parse_line(line))


def execute_request(node, req):
    """Process an already parsed request (see execute)."""
    if not req.ok:
        return req.error                 # ERR KEY / ERR VALUE / ERR UNKNOWN

    if node.healing and req.cmd in L5_COMMANDS:
        # Level 5 hook (plan 3.7): no key, so before the ownership check; answered also while
        # SYNCING, otherwise a recovering server would look dead to the failure detectors
        return execute_l5(node, req)

    if node.owners is not None:
        # Level 4 (replicas >= 2): only the key's owners store, read or accept a REPL for it
        if req.cmd in (CMD_SET, CMD_GET, CMD_REPL):
            owners = node.owners(req.key)
            if node.self_id not in owners:
                return format_wrong_node(node.ports[owners[0]])
            if not node.ready and req.cmd in (CMD_SET, CMD_GET):
                # Still recovering: a GET could answer NOT_FOUND for a key that exists on the
                # other copy, a SET could be overwritten by an older ENTRY. Send the client away.
                return ERR_SYNCING
            if req.cmd == CMD_SET:
                return replicated_set(node, req.key, req.value, owners)
            if req.cmd == CMD_REPL:
                err = node.store.apply_replicated(req.key, req.value, req.seq)
                return err if err else RESP_OK   # ERR FULL tells the writer to roll back

    elif node.placement is not None and req.cmd in (CMD_SET, CMD_GET):
        # Level 3: only the owner stores or reads a key; STATS is not checked (own count only)
        owner = node.placement(req.key)
        if owner != node.self_id:
            return format_wrong_node(node.ports[owner])

    if req.cmd == CMD_SET:
        if node.role == ROLE_BACKUP:
            # Only the primary accepts writes; the client follows this answer to the primary
            return format_not_primary(node.primary[1])
        err, seq = node.store.set(req.key, req.value)
        if err:
            return err                   # nothing was written, so nothing is replicated
        if node.role == ROLE_PRIMARY:
            # The store lock is already released here: replicate() does network I/O.
            # Synchronous replication: the client gets OK only after the reachable backups answered.
            node.replicator.replicate(seq, req.key, req.value)
        return RESP_OK

    if req.cmd == CMD_GET:
        value = node.store.get(req.key)
        return RESP_NOT_FOUND if value is None else format_value(value)

    if req.cmd == CMD_STATS:
        return format_stats(node.store.count())

    if req.cmd == CMD_REPL:
        if node.role != ROLE_BACKUP:
            return ERR_UNKNOWN           # only a backup accepts REPL
        # Applied only if seq is newer than the stored one; an old or repeated REPL still gets OK
        err = node.store.apply_replicated(req.key, req.value, req.seq)
        return err if err else RESP_OK   # ERR FULL makes the primary mark this backup behind

    # SYNC reaches this point only on a server that is not the primary (see handle_client)
    return ERR_UNKNOWN


def execute_l5(node, req):
    """Level 5 messages. server.py only forwards them; the modules own the logic."""
    if req.cmd == CMD_PING:
        return RESP_PONG                 # being able to answer is the whole point of a PING
    if req.cmd == CMD_VIEW:
        return node.views.handle_view(req)
    return node.election.handle(req)     # VOTE, LEAD, LEADER


class PendingViews:
    """Stand-in for server/repair.py (Öğrenci3) until it exists: the view never changes.

    Ownership stays the Level 4 one (all servers), so a self-healing server without the real
    modules behaves like Level 4 apart from answering PING.
    TODO(Level 5): delete once server/repair.py is on main.
    """

    def __init__(self, node, my_port, all_ports, mode, vnodes, replicator):
        self._owners = node.owners       # the static Level 4 ownership (all servers)
        self._ports = list(all_ports)

    def owners(self, key):
        return self._owners(key)

    def handle_view(self, req):
        return ERR_UNKNOWN

    def propose(self, alive_ports, term):
        log.info("view change not available yet (alive: %s, term %s)", alive_ports, term)

    def repair_push(self, old_view, new_view):
        return {"sent": 0, "full": 0, "down": 0}

    def rejoin(self):
        pass

    def view(self):
        return 0, list(self._ports)


class SelfHealing:
    """Creates, connects, starts and stops the three Level 5 modules of one server (plan 3.7).

    - FailureDetector reports a peer going down or coming back -> if we are the leader,
      propose a new view with the peers that are alive now (plus ourselves).
    - Election reports a new leader -> if it is us, propose once right away.
    Both callbacks only put work into a queue; one worker thread runs it. So the detector's
    PING threads never wait for network I/O of propose(), and views are proposed in the
    order the events happened.

    The factories exist for the tests; normally the real modules are used (PendingViews until repair.py exists).
    """

    def __init__(self, node, my_port, peers, mode, vnodes,
                 detector_factory=FailureDetector, election_factory=None, views_factory=None):
        self.node = node
        self.my_port = my_port
        all_ports = sorted([my_port] + [p for _, p in peers])
        views_factory = views_factory or ViewManager or PendingViews
        election_factory = election_factory or Election
        # The view manager reads node.owners (the Level 4 ownership) before it is replaced
        self.views = views_factory(node, my_port, all_ports, mode, vnodes, node.replicator)
        self.election = election_factory(my_port, peers, self._on_leader_change)
        self.detector = detector_factory(my_port, peers, self._on_peer_change)
        self._tasks = queue.Queue()
        self._worker = None
        node.views = self.views
        node.election = self.election
        node.owners = self.views.owners  # ownership (and the SYNC filter) now follow the view
        node.healing = True

    def alive_ports(self):
        """Ports of the servers that count as alive: the detector's view plus this server."""
        return sorted([self.my_port] + [port for _, port in self.detector.alive()])

    def _on_peer_change(self, peer, up):
        self._tasks.put(self._propose_if_leader)

    def _on_leader_change(self, leader_port, term):
        if leader_port == self.my_port:
            # A new leader announces the view once, even if nothing changed meanwhile
            self._tasks.put(lambda: self.views.propose(self.alive_ports(), term))

    def _propose_if_leader(self):
        if self.election.is_leader():
            self.views.propose(self.alive_ports(), self.election.term())

    def _work(self):
        while True:
            task = self._tasks.get()
            try:
                if task is None:
                    return
                task()
            except Exception:            # a failed propose must not stop later ones
                log.exception("self-healing task failed")
            finally:
                self._tasks.task_done()

    def wait_idle(self, limit=5.0):
        """Wait until every queued task has run (tests). Raises TimeoutError after `limit` s."""
        end = time.monotonic() + limit
        while self._tasks.unfinished_tasks:
            if time.monotonic() > end:
                raise TimeoutError("self-healing tasks did not finish")
            time.sleep(0.005)

    def start(self):
        self._worker = threading.Thread(target=self._work, daemon=True, name="self-healing")
        self._worker.start()
        self.detector.start()
        self.election.start()

    def stop(self):
        self.election.stop()
        self.detector.stop()
        if self._worker is not None:
            self._tasks.put(None)
            self._worker.join(timeout=5)


def replicated_set(node, key, value, owners):
    """Level 4 write path (section 3.6): write here, copy to the other owner(s), roll back if full.

    1. Write locally (set_ex). On error (ERR KEY / ERR VALUE / ERR FULL) answer it; nothing to copy.
    2. Send REPL to the other owner(s). The store lock is already released: this is network I/O.
    3. If another owner is full and the key is NEW here, roll back (remove_if_seq) and answer
       ERR FULL: otherwise the key would silently live on one copy only.
    4. Otherwise OK. "down"/"skipped" means the key is on one copy for now; the other owner
       gets it with SYNC when it comes back.
    """
    err, seq, created = node.store.set_ex(key, value)
    if err:
        return err
    targets = [node.addrs[owner] for owner in owners if owner != node.self_id]
    result = node.replicator.replicate(seq, key, value, targets=targets)
    if created and "full" in result.values():
        # remove_if_seq: if a newer write reached the key meanwhile, it is kept
        node.store.remove_if_seq(key, seq)
        return ERR_FULL
    return RESP_OK


def handle_client(conn, addr, node):
    """Serve one client connection. Runs in its own thread, one per connection."""
    log.info("baglandi: %s:%s", addr[0], addr[1])
    try:
        # Wrap the socket like a file: readline() extracts complete lines from the TCP byte stream (framing).
        # newline="\n": lines are split only at \n, \r is not translated.
        reader = conn.makefile("r", encoding=ENCODING, newline="\n")
        while True:
            try:
                line = read_line(reader)
            except LineTooLongError:
                # Protocol: on an over-long line send ERR VALUE and close the connection
                conn.sendall(encode_line(ERR_VALUE))
                break
            except UnicodeDecodeError:
                # Bytes that are not valid UTF-8: the stream can no longer be trusted, close it
                conn.sendall(encode_line(ERR_UNKNOWN))
                break

            if line is None:             # client closed the connection
                break

            req = parse_line(line)
            if req.ok and req.cmd == CMD_SYNC and node.owners is not None:
                # Level 4: EVERY server answers SYNC, but sends only the keys the asking server
                # owns (want). node_id from host + LISTENING port, spelled exactly as in the ring;
                # the host must be written the same way in the cluster file (127.0.0.1, not localhost).
                asker = node_id(addr[0], req.port)
                serve_sync(conn, node.store, node.replicator, addr[0], req.port,
                           want=lambda key: asker in node.owners(key))
                continue
            if req.ok and req.cmd == CMD_SYNC and node.role == ROLE_PRIMARY:
                # Multi-line answer (ENTRY ... END), written to the socket by serve_sync.
                # addr[0] is the backup's host; the port is the one it LISTENS on (from the request).
                serve_sync(conn, node.store, node.replicator, addr[0], req.port)
                continue

            try:
                response = execute_request(node, req)
            except Exception:            # an unexpected error must not bring the server down
                log.exception("istek islenirken hata")
                response = ERR_UNKNOWN

            # send() may transmit only part of the data; sendall() sends all of it
            conn.sendall(encode_line(response))
    except (ConnectionError, OSError) as e:
        # Client disconnected abruptly (e.g. Ctrl+C): only this thread ends, the server keeps running
        log.info("baglanti koptu: %s:%s (%s)", addr[0], addr[1], e)
    finally:
        conn.close()
        log.info("ayrildi: %s:%s", addr[0], addr[1])


def sync_from_primary(node, my_port):
    """Backup start-up: fetch the whole store from the primary. Runs in its own thread.

    Must run while the server is ALREADY accepting connections: the primary marks this
    backup alive at the start of the SYNC and may send REPL immediately. If the backup
    were not listening yet, the primary would time out and mark it behind again.
    """
    host, port = node.primary
    try:
        count = pull_sync(host, port, my_port, node.store)
        log.info("SYNC finished: %s entries received from %s:%s", count, host, port)
    except Exception:                    # pull_sync should not raise; a failed SYNC must not stop the backup
        log.exception("SYNC with %s:%s failed", host, port)


def serve(host, port, node, on_ready=None, stop_event=None):
    """Open the listening socket and accept connections until Ctrl+C (or stop_event is set).

    on_ready    optional function, started in its own thread as soon as the socket is
                listening, so it runs while connections are already being accepted
                (a backup uses it for its start-up SYNC)
    stop_event  optional threading.Event; setting it ends the loop within about 1 s
                (used by tests; a normal server is stopped with Ctrl+C)
    """
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # Avoid "Address already in use" when the server is restarted (must be set BEFORE bind)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((host, port))
    srv.listen(512)                      # backlog: lets 300 clients connect at the same time
    # accept() returns after 1 s at the latest; on Windows this is the only way Ctrl+C is noticed
    srv.settimeout(1.0)
    log.info("dinleniyor: %s:%s", host, port)

    if on_ready is not None:
        # From here on connections are queued by the OS and accepted by the loop below,
        # so on_ready may already cause other servers to connect to us
        threading.Thread(target=on_ready, daemon=True).start()

    try:
        while stop_event is None or not stop_event.is_set():
            try:
                conn, addr = srv.accept()
            except socket.timeout:
                continue                 # nobody connected, keep looping
            conn.settimeout(None)        # no timeout on the client socket (a shell may sit idle)
            # daemon=True: open connections do not keep the program alive at shutdown
            t = threading.Thread(target=handle_client, args=(conn, addr, node), daemon=True)
            t.start()
    except KeyboardInterrupt:
        log.info("kapatiliyor (Ctrl+C)")
    finally:
        srv.close()


def main():
    parser = argparse.ArgumentParser(description="Key-Value-Store sunucusu")
    parser.add_argument("--host", default="127.0.0.1", help="dinlenecek adres (varsayılan: 127.0.0.1)")
    parser.add_argument("--port", type=int, required=True, help="dinlenecek port")
    parser.add_argument("--role", choices=[ROLE_PRIMARY, ROLE_BACKUP], default=None,
                        help="replication role; omit for a standalone server (Level 1 behaviour)")
    parser.add_argument("--peers", default="",
                        help="primary only: backups as host:port,host:port")
    parser.add_argument("--primary", default=None,
                        help="backup only: address of the primary as host:port")
    parser.add_argument("--cluster", default=None, metavar="FILE",
                        help="Level 3: cluster file (servers_level3.json); this server only accepts its own keys")
    parser.add_argument("--placement", choices=["ring", "modn"], default=None,
                        help="with --cluster: overrides the placement from the file")
    parser.add_argument("--vnodes", type=int, default=None,
                        help="with --cluster: overrides the number of virtual nodes from the file")
    parser.add_argument("--replicas", type=int, default=None,
                        help="Level 4, with --cluster: copies per key; overrides the file (1 = Level 3)")
    parser.add_argument("--self-healing", action="store_true", default=None,
                        help="Level 5, with --cluster and replicas >= 2: heartbeat, leader election, "
                             "self-repair; overrides the file")
    args = parser.parse_args()

    # Level 3 options: sharding and replication are combined only in Level 4
    if args.cluster and args.role:
        parser.error("--cluster cannot be combined with --role (sharding + replication is Level 4)")
    if not args.cluster and (args.placement is not None or args.vnodes is not None
                             or args.replicas is not None or args.self_healing):
        parser.error("--placement, --vnodes, --replicas and --self-healing are only valid with --cluster")
    if args.vnodes is not None and args.vnodes < 1:
        parser.error("--vnodes must be at least 1")
    if args.replicas is not None and args.replicas < 1:
        parser.error("--replicas must be at least 1")
    sharding = None
    replication = None
    healing = False
    if args.cluster:
        try:
            config = load_shard_config(args.cluster)
            # "replicas" in the file (Öğrenci2, config 1.3); missing = 1; --replicas overrides
            replicas = args.replicas if args.replicas is not None else config.get("replicas", 1)
            if replicas >= 2:
                replication = replica_settings(config, args.host, args.port, replicas,
                                               args.placement, args.vnodes)
            else:
                sharding = cluster_settings(config, args.host, args.port, args.placement, args.vnodes)
            # "self_healing" in the file (Öğrenci2, config 1.4); missing = off; --self-healing overrides
            healing = bool(args.self_healing or config.get("self_healing", False))
            if healing and not replication:
                raise ValueError("self-healing needs replicas >= 2 (two copies to heal from)")
        except (ConfigError, ValueError) as e:
            parser.error(str(e))

    # Turn the address texts into (host, port) tuples; reject bad input before opening any socket
    try:
        peers = parse_peers(args.peers)
        primary = parse_addr(args.primary) if args.primary else None
    except ValueError:
        parser.error("addresses must look like host:port, e.g. 127.0.0.1:5001")
    if args.role == ROLE_BACKUP and primary is None:
        parser.error("--role backup requires --primary host:port")
    if args.role != ROLE_BACKUP and primary is not None:
        parser.error("--primary is only valid with --role backup")
    if args.role != ROLE_PRIMARY and peers:
        parser.error("--peers is only valid with --role primary")

    # Each log line starts with the port so the output of several servers can be told apart
    logging.basicConfig(level=logging.INFO, format=f"%(asctime)s [{args.port}] %(message)s", datefmt="%H:%M:%S")

    if replication:
        # Level 4: Lamport numbering with this server's index; every other server is a REPL peer
        replicator = Replicator(replication["peers"])
        node = Node(Store(node_index=replication["node_index"], stride=MAX_NODES),
                    replicator=replicator, self_id=replication["self_id"], ports=replication["ports"],
                    owners=replication["owners"], addrs=replication["addrs"])
        log.info("cluster: %s, placement %s, vnodes %s, replicas %s, %d servers, this server %s (index %s)",
                 args.cluster, replication["mode"], replication["vnodes"], replicas,
                 len(node.ports), node.self_id, replication["node_index"])
    else:
        # Only a primary replicates; a primary without --peers simply has no backups
        replicator = Replicator(peers) if args.role == ROLE_PRIMARY else None
        node = Node(Store(), role=args.role, replicator=replicator, primary=primary)
    if args.role:
        log.info("role: %s, peers: %s, primary: %s", args.role, peers, primary)
    if sharding:
        node.placement, node.self_id, node.ports, mode, vnodes = sharding
        log.info("cluster: %s, placement %s, vnodes %s, %d servers, this server %s",
                 args.cluster, mode, vnodes, len(node.ports), node.self_id)

    # A backup fetches the store from the primary right after it started listening
    on_ready = None
    if replication:
        # Level 4: the store is in memory, so a (re)started server is empty. It listens first
        # (the others connect back with REPL), pulls its keys from ALL other servers, then
        # becomes ready. An unreachable server is skipped: with N = 2 the other copy is elsewhere.
        node.ready = False

        def on_ready():
            result = recover_from_peers(replication["peers"], args.port, node.store)
            node.ready = True
            log.info("READY: %s entries from %s/%s servers", node.store.count(),
                     sum(1 for c in result.values() if c is not None), len(result))
    elif args.role == ROLE_BACKUP:
        def on_ready():
            sync_from_primary(node, args.port)

    healer = None
    if healing:
        # Level 5: PING the others, take part in the election, follow the leader's view.
        # Started before listening: our own PINGs need no open socket, and the others' PINGs
        # are queued by the OS until the accept loop runs.
        healer = SelfHealing(node, args.port, replication["peers"],
                             replication["mode"], replication["vnodes"])
        healer.start()
        log.info("self-healing on (election: %s, views: %s)",
                 type(healer.election).__name__, type(healer.views).__name__)

    try:
        serve(args.host, args.port, node, on_ready=on_ready)
    except OSError as e:
        # E.g. the port is already in use by another program
        log.error("sunucu baslatilamadi: %s", e)  # TODO: translate log and help texts from Turkish
        raise SystemExit(1)
    finally:
        if healer is not None:
            healer.stop()
        if replicator is not None:
            replicator.close()


if __name__ == "__main__":
    main()