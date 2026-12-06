"""
Client for the key-value store.

Modes:
    Single command: python -m client.client --port 5000 SET k1 hello world
                    python -m client.client --port 5000 GET k1
    Shell:          python -m client.client --port 5000        (when no command is given)
    Cluster (L2):   python -m client.client --servers servers.json SET k1 hello
    Shard (L3):     python -m client.client --cluster servers_level3.json SET k1 hello
                    python -m client.client --cluster servers_level3.json --placement modn GET k1
    Shard (L4):     python -m client.client --cluster servers_level4.json SET k1 hello
                    ("replicas": 2 in the file: every key has two copies; if the owner is down, the backup is used)
    Level 5:        python -m client.client --cluster servers_level5.json LEADER
                    (every server is asked "who is the leader?"; a summary + one line per server is printed)

The client sends the line to the server as it is; the server has the final say on validation.
In cluster mode the client only checks "is the command a SET?" (for routing).
"""

import argparse
import socket
import sys

from common.config import VALID_PLACEMENTS, ConfigError, load_servers, load_shard_config, primary_of
from common.protocol import (
    CMD_GET, CMD_LEADER, CMD_SET, CMD_STATS, ENCODING, ERR_SYNCING, RESP_STATS, encode_line,
    format_leader, format_stats, parse_leader, parse_not_primary, parse_wrong_node, read_line,
)
from common.ring import DEFAULT_VNODES, make_owners, node_id

TIMEOUT = 3.0   # seconds; for connecting and for waiting for an answer (docs/protokol.md)


class KVError(Exception):
    """The server could not be reached or the connection broke."""


class KVTimeout(KVError):
    """The server did not answer in time (the connection was open but no answer came).

    Subclass of KVError: old code that catches `except KVError` keeps working unchanged.
    It is a separate class because of the retry rule in send_command() (below).
    """


class KVClient:
    """Talks to a server over a single TCP connection.

    The connection is opened with the first command and kept open (several commands in shell mode).
    Used by the load test and the Replicator. NOT thread-safe: if several threads use the same
    object, locking is the caller's job (the Replicator does this with a separate lock per backup).
    """

    def __init__(self, host, port, timeout=TIMEOUT):
        self.host = host
        self.port = port
        self.timeout = timeout
        self._sock = None
        self._reader = None

    def describe(self):
        """Short name shown to the user: 'host:port'."""
        return f"{self.host}:{self.port}"

    def connect(self):
        try:
            self._sock = socket.create_connection((self.host, self.port), timeout=self.timeout)
        except OSError as e:
            self._sock = None
            raise KVError(f"Cannot reach server ({self.host}:{self.port}): {e}") from e
        # Same framing as on the server: lines are split only at \n
        self._reader = self._sock.makefile("r", encoding=ENCODING, newline="\n")

    def close(self):
        # The reader made by makefile() holds its OWN reference to the socket: socket.close()
        # alone only marks the socket closed, the file descriptor stays open until the reader is
        # closed too (or garbage collected, which raises a ResourceWarning). So close both.
        for resource in (self._reader, self._sock):
            if resource is not None:
                try:
                    resource.close()
                except OSError:
                    pass
        self._sock = None
        self._reader = None

    def send_command(self, line):
        """Sends one command line and returns the server's answer line.

        If the open connection has broken (e.g. the server was restarted), it reconnects once and
        sends the command again. This is safe because SET and GET give the same result when
        repeated. If it fails again, KVError is raised.

        NO RETRY ON TIMEOUT (KVTimeout): the server is not "disconnected" but "not answering".
        Retrying would double the waiting time (2 s instead of 1 s in the Replicator) and would
        send the same command a second time to a server that is stuck. Failing fast is better.
        """
        retry = self._sock is not None   # only if an old connection has broken
        try:
            return self._send_once(line)
        except KVTimeout:
            raise                                # timeout: no retry
        except KVError:
            if not retry:
                raise
        return self._send_once(line)

    def _send_once(self, line):
        if self._sock is None:
            self.connect()
        try:
            self._sock.sendall(encode_line(line))
            response = read_line(self._reader)
        except socket.timeout as e:
            self.close()
            raise KVTimeout(f"Server did not answer within {self.timeout:g} s") from e
        except (OSError, ValueError) as e:
            self.close()
            raise KVError(f"Connection broken: {e}") from e

        if response is None:              # the server closed the connection
            self.close()
            raise KVError("Server closed the connection")
        return response

    # for use as:  with KVClient(...) as c:
    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


class ClusterClient:
    """Level 2: routes commands to the servers in servers.json.

    Rules (Level 2 plan, section 5):
      SET                        -> to the primary
      GET, STATS (and others)    -> to the first REACHABLE server in the list
      ERR NOT_PRIMARY <port>     -> connects to that port (same host as the server that answered)
                                    and repeats the command ONCE
      connection error (read)    -> the next server in the list is tried
      none reachable             -> KVError

    The routing decision is made in the client (the servers work without knowing each other) and
    looks only at the first word: protocol rules (key/value validation) are NOT repeated here,
    the server still has the final say.

    If the primary cannot be reached, SET fails: there is NO failover, no new primary is chosen.
    This is the known limit of Level 2 (the reason for Level 5). GET is answered by a backup.

    Like KVClient, NOT thread-safe.
    """

    def __init__(self, servers, timeout=TIMEOUT):
        # servers: output of load_servers(). The order matters (reads are tried in this order).
        self._addresses = [(s["host"], s["port"]) for s in servers]
        primary = primary_of(servers)                    # no primary -> ConfigError right away
        self._primary_addr = (primary["host"], primary["port"])
        self._timeout = timeout
        # Address -> KVClient. Connections are opened lazily and reused.
        # If a redirect points to a port that is not in the list, it is added here too.
        self._clients = {}

    def describe(self):
        """Short name shown to the user: 'N servers (host:port, ...)'."""
        return f"{len(self._addresses)} servers ({self._format_addresses(self._addresses)})"

    def connect(self):
        """Checks that at least one server can be reached (early check when the shell starts)."""
        for addr in self._addresses:
            try:
                self._client_for(addr).connect()
                return
            except KVError:
                continue
        raise KVError("No server can be reached: " + self._format_addresses(self._addresses))

    def send_command(self, line):
        """Routes the command and returns the answer line; raises KVError if nothing is reachable."""
        if self._is_write(line):
            response, answered_by = self._send_to_primary(line), self._primary_addr
        else:
            response, answered_by = self._send_to_first_reachable(line)

        # If the answer is "ERR NOT_PRIMARY <port>", redirect to that port exactly ONCE.
        # No loop: if the second answer is NOT_PRIMARY again, it is returned as it is. If two servers
        # point at each other (wrong configuration), there is no endless back and forth.
        port = parse_not_primary(response)
        if port is not None:
            redirect_addr = (answered_by[0], port)
            response = self._ask(redirect_addr, line)
        return response

    def close(self):
        for client in self._clients.values():
            client.close()
        self._clients.clear()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # --- internal helpers -------------------------------------------------------

    @staticmethod
    def _is_write(line):
        """Is the line a SET? Looks only at the first word; same rule as the parsing on the server
        (split at the space, case-insensitive), but no key/value validation."""
        return line.split(" ", 1)[0].upper() == CMD_SET

    @staticmethod
    def _format_addresses(addresses):
        return ", ".join(f"{host}:{port}" for host, port in addresses)

    def _client_for(self, addr):
        if addr not in self._clients:
            self._clients[addr] = KVClient(addr[0], addr[1], timeout=self._timeout)
        return self._clients[addr]

    def _ask(self, addr, line):
        return self._client_for(addr).send_command(line)

    def _send_to_primary(self, line):
        try:
            return self._ask(self._primary_addr, line)
        except KVError as e:
            host, port = self._primary_addr
            raise KVError(f"Primary not reachable ({host}:{port}); writing is not possible: {e}") from e

    def _send_to_first_reachable(self, line):
        """Tries the servers in order; returns the (answer, address) pair of the first one that answers."""
        for addr in self._addresses:
            try:
                return self._ask(addr, line), addr
            except KVError:
                continue                  # this server did not answer: go on to the next one
        raise KVError("No server can be reached: " + self._format_addresses(self._addresses))


class KVRoutingError(KVError):
    """The servers disagree about who holds a key (two ERR WRONG_NODE in a row).

    This is a CONFIGURATION bug (servers and client use different files, i.e. different rings),
    not a dead server. Failover must NOT hide it: trying the next copy would only make the
    wrong config harder to notice. So ShardedClient raises this at once, even with replicas >= 2.
    A subclass of KVError: `except KVError` code (run_once, the shell) keeps working.
    """


class ShardedClient:
    """Level 3/4: sends every command to a server that HOLDS the key.

    Rules:
      SET / GET <key>      -> the key's copy holders, from make_owners(...)(key) = [owner, backup, ...]
                              replicas = 1 (Level 3): only the owner; if it is down -> KVError (no failover)
                              replicas >= 2 (Level 4): tried IN ORDER; the next one is tried when a holder
                                is unreachable, times out or answers ERR SYNCING (it is still recovering)
      ERR WRONG_NODE <port>-> the same host, that port; the command is repeated ONCE (Level 3 rule)
      STATS                -> asked from EVERY server; the answer is "STATS <total>" (copies included,
                              so with replicas = 2 the number of different keys is about total / 2)
      LEADER               -> Level 5: asked from EVERY server; the answer is the view of the server
                              with the HIGHEST term (see _agreed_leader); leaders() gives every answer
      anything else        -> the FIRST server in the list (no key, nothing to route by:
                              the server's own validation gives the ERR answer)

    Placement and failover are decided here, in the client (like Level 2's routing). The servers
    never forward requests to each other; that keeps them simple (plan 3.1).

    What does NOT cause failover: any normal answer, including ERR FULL, ERR KEY or NOT_FOUND.
    Those are the server's real answer for that key; asking the other copy would hide it.

    Known limit (plan 11): if the owner applied a SET but its answer timed out, the SET is sent to
    the backup again. The value is the same, only the seq advances twice: harmless.

    The routing code never validates keys or values: the last word belongs to the server.
    Like KVClient, this class is NOT thread-safe.
    """

    def __init__(self, servers, placement="ring", vnodes=DEFAULT_VNODES, replicas=1, timeout=TIMEOUT):
        # servers: the "servers" list of load_shard_config(); the ORDER is kept.
        # node_id() is the only place that spells a node ("127.0.0.1:5000"): ring and client agree.
        self._addresses = {}                              # node id -> (host, port), in config order
        for server in servers:
            self._addresses[node_id(server["host"], server["port"])] = (server["host"], server["port"])
        if len(self._addresses) != len(servers):
            raise ValueError("the same server is listed twice")
        # make_owners raises ValueError for: no servers, an unknown mode, bad vnodes,
        # replicas < 1 or replicas > number of servers. With replicas = 1 its first element is
        # exactly make_placement(...)(key), so Level 3 routing is unchanged (ring.py contract).
        self._owners = make_owners(placement, list(self._addresses), replicas, vnodes)
        self._placement = placement
        self._replicas = replicas
        self._timeout = timeout
        self._clients = {}                                # (host, port) -> KVClient, opened lazily
        self._last_server = None                          # node id that gave the last answer

    def describe(self):
        """Short name for the user: 'N servers, ring, 2 copies (host:port, ...)'."""
        copies = f", {self._replicas} copies" if self._replicas > 1 else ""
        return f"{len(self._addresses)} servers, {self._placement}{copies} ({', '.join(self._addresses)})"

    def connect(self):
        """Check that at least one server is reachable (the early check when the shell opens)."""
        for addr in self._addresses.values():
            try:
                self._client_for(addr).connect()
                return
            except KVError:
                continue
        raise KVError("No server can be reached: " + ", ".join(self._addresses))

    def send_command(self, line):
        """Route the command and return the answer line; raise KVError if it cannot be done."""
        self._last_server = None          # reset first: after a failed command there is no "last server"
        parts = line.split(" ", 2)                        # same split as common.protocol.parse_line
        cmd = parts[0].upper()

        if cmd == CMD_STATS and len(parts) == 1:
            return self._total_stats()                    # every server answered: no single last_server

        if cmd == CMD_LEADER and len(parts) == 1:
            return self._agreed_leader()                  # Level 5: every server is asked

        if cmd in (CMD_SET, CMD_GET) and len(parts) >= 2 and parts[1]:
            holders = [self._addresses[nid] for nid in self._owners(parts[1])]
            if len(holders) == 1:
                response, answered_by = self._send_to_owner(holders[0], line)    # Level 3: no failover
            else:
                response, answered_by = self._send_with_failover(holders, line)  # Level 4
            self._last_server = node_id(*answered_by)
            return response

        # No key to route by (or a command that is not routed): any server gives the right ERR
        first = next(iter(self._addresses.values()))
        response = self._ask(first, line)
        self._last_server = node_id(*first)
        return response

    def last_server(self):
        """Node id ("127.0.0.1:5001") of the server that answered the last command, or None.

        None before the first command, after STATS (all servers answered) and after a command
        that failed. The Level 4 demo and the latency measurement use this to show WHO answered:
        the owner normally, the backup when the owner is down.
        """
        return self._last_server

    def leaders(self):
        """Level 5: {"127.0.0.1:5000": (term, leader_port | None) | None, ...} in config order.

        Every server is asked LEADER. Value:
          (term, port)   according to this server, port is the leader of term
          (term, None)   this server knows no leader (election running or none yet: "LEADER NONE")
          None           server not reachable, or the answer is not in LEADER format (e.g. the
                         "ERR UNKNOWN" of a Level 4 server)
        """
        result = {}
        for nid, addr in self._addresses.items():
            try:
                result[nid] = parse_leader(self._ask(addr, CMD_LEADER))
            except KVError:
                result[nid] = None
        return result

    def stats_per_server(self):
        """{"127.0.0.1:5000": 87, ...} in config order; None for a server with no usable answer."""
        counts = {}
        for nid, addr in self._addresses.items():
            try:
                counts[nid] = self._parse_stats(self._ask(addr, CMD_STATS))
            except KVError:
                counts[nid] = None
        return counts

    def close(self):
        for client in self._clients.values():
            client.close()
        self._clients.clear()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    # --- internal helpers ----------------------------------------------------------

    def _client_for(self, addr):
        if addr not in self._clients:
            self._clients[addr] = KVClient(addr[0], addr[1], timeout=self._timeout)
        return self._clients[addr]

    def _ask(self, addr, line):
        return self._client_for(addr).send_command(line)

    def _send_to_owner(self, owner, line, unreachable_note=" (no failover)"):
        """Ask ONE copy holder, following ERR WRONG_NODE once. Returns (answer, address that answered).

        Raises KVError if the holder (or the redirect target) cannot be reached, and KVRoutingError
        if the redirect target ALSO answers WRONG_NODE (no loop: two servers that point at each
        other would bounce the command forever).
        unreachable_note ends the "cannot reach" message: Level 3 says there is no failover;
        the failover path passes "" because it will try the next copy anyway.
        """
        try:
            response = self._ask(owner, line)
        except KVError as e:
            raise KVError(f"Cannot reach {node_id(*owner)}, the owner of the key"
                          f"{unreachable_note}: {e}") from e

        port = parse_wrong_node(response)
        if port is None:
            return response, owner                        # the normal case: no redirect

        # The server says another port holds the key: ask THAT one, exactly once.
        redirect = (owner[0], port)
        try:
            response = self._ask(redirect, line)
        except KVError as e:
            raise KVError(f"{node_id(*owner)} said the key is on {node_id(*redirect)} "
                          f"said it is, but it cannot be reached: {e}") from e
        if parse_wrong_node(response) is not None:
            # It also means the servers and this client use DIFFERENT configs (a different ring).
            raise KVRoutingError(f"The servers disagree about the owner of the key ({node_id(*owner)} and "
                                 f"{node_id(*redirect)} point at each other): the configuration files "
                                 f"may differ")
        return response, redirect

    def _send_with_failover(self, holders, line):
        """Level 4: try the copy holders in order (owner first); return the first real answer.

        Reasons to move on to the next holder:
          - KVError (connection refused, connection dropped, timeout): the server is down or hung
          - ERR SYNCING: the server restarted and is still pulling its data; its answer would be
            wrong (an empty store says NOT_FOUND), so the other copy must answer
        Every other answer is returned as it is. KVRoutingError is NOT a reason to move on
        (see KVRoutingError). If no holder answers, KVError names every address that was tried.
        """
        failures = []
        for addr in holders:
            try:
                response, answered_by = self._send_to_owner(addr, line, unreachable_note="")
            except KVRoutingError:
                raise                                     # a config bug, not a dead server
            except KVError as e:
                failures.append(str(e))
                continue
            if response == ERR_SYNCING:
                failures.append(f"{node_id(*answered_by)} is recovering ({ERR_SYNCING})")
                continue
            return response, answered_by
        raise KVError(f"No copy of the key answered ({len(holders)} copies tried): "
                      + " | ".join(failures))

    @staticmethod
    def _parse_stats(response):
        """'STATS <n>' -> n (0 is valid!); anything else -> None."""
        word, _, number = response.partition(" ")
        if word == RESP_STATS and number.isascii() and number.isdigit():
            return int(number)
        return None

    def _agreed_leader(self):
        """One-line LEADER answer: the one seen by the server reporting the HIGHEST term (summarize_leaders).
        If no server gives a LEADER answer: KVError (as for STATS: an error instead of a guess)."""
        summary = summarize_leaders(self.leaders())
        if summary is None:
            raise KVError("LEADER: no answer from any server (servers down or self_healing off)")
        return format_leader(*summary)

    def _total_stats(self):
        counts = self.stats_per_server()
        missing = [nid for nid, count in counts.items() if count is None]
        if missing:
            # A total that silently skips a server would look like data was lost.
            raise KVError("STATS incomplete, no count from these servers: " + ", ".join(missing))
        return format_stats(sum(counts.values()))


def format_stats_report(counts):
    """Text for the shell's STATS: the total, then one line per server (a dict from stats_per_server)."""
    known = [count for count in counts.values() if count is not None]
    missing = len(counts) - len(known)
    total = f"STATS {sum(known)}"
    if missing:
        total += f" (INCOMPLETE: {missing} servers not reachable)"
    lines = [total]
    for nid, count in counts.items():
        lines.append(f"  {nid}: {'not reachable' if count is None else count}")
    return "\n".join(lines)


def summarize_leaders(leaders):
    """leaders() dict -> one (term, leader_port | None); None if there is no answer at all.

    Rule: what the servers reporting the HIGHEST term see. Why: right after a leader fails, some
    servers keep naming the old leader (with the old term) for a few hundred ms. In Raft a higher
    term is always newer information; there cannot be two different leaders in the same term
    (election safety), so the leader of that term is unique. If one of the servers that know that
    term names a leader, that is it; if none does, None (election running).
    """
    answers = [a for a in leaders.values() if a is not None]
    if not answers:
        return None
    top = max(term for term, _port in answers)
    named = [port for term, port in answers if term == top and port is not None]
    return top, (named[0] if named else None)


def format_leader_report(leaders):
    """Shell text for LEADER: first the summary line (summarize_leaders), then one line per server."""
    summary = summarize_leaders(leaders)
    lines = [format_leader(*summary) if summary else "LEADER ? (no answer from any server)"]
    for nid, answer in leaders.items():
        if answer is None:
            text = "not reachable / knows no LEADER"
        elif answer[1] is None:
            text = f"term {answer[0]}, no leader (election running)"
        else:
            text = f"term {answer[0]}, leader {answer[1]}"
        lines.append(f"  {nid}: {text}")
    return "\n".join(lines)


def _is_leader_command(client, line):
    """LEADER is shown with a per-server report in the sharding client (single command and shell)."""
    return line.strip().upper() == CMD_LEADER and hasattr(client, "leaders")


def run_once(client, line):
    """Single command mode. Exit code: 0 success, 1 the server returned ERR, 2 connection error."""
    if _is_leader_command(client, line):
        # Level 5: a per-server report instead of one line (more useful for the demo and debugging)
        leaders = client.leaders()
        print(format_leader_report(leaders))
        return 0 if summarize_leaders(leaders) else 2
    try:
        response = client.send_command(line)
    except KVError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 2
    print(response)
    return 1 if response.startswith("ERR") else 0


def run_shell(client):
    """Interactive mode: leave with 'exit' or 'quit'."""
    print(f"Connecting to {client.describe()}. Commands: SET <key> <value>, GET <key>, STATS, "
          f"LEADER (Level 5), exit")
    try:
        client.connect()
    except KVError as e:
        print(f"Error: {e}", file=sys.stderr)
        return 2

    while True:
        try:
            line = input("kvs> ")
        except (EOFError, KeyboardInterrupt):   # Ctrl+Z / Ctrl+D / Ctrl+C
            print()
            break

        if line.strip().lower() in ("exit", "quit"):
            break
        if not line.strip():                    # no need to send an empty line
            continue

        try:
            if line.strip().upper() == CMD_STATS and hasattr(client, "stats_per_server"):
                print(format_stats_report(client.stats_per_server()))   # sharded: total + per server
            elif _is_leader_command(client, line):
                print(format_leader_report(client.leaders()))           # Level 5: summary + per server
            else:
                print(client.send_command(line))
        except KVError as e:
            # Connection closed; it will try to reconnect with the next command
            print(f"Error: {e}", file=sys.stderr)
    return 0


def build_client(args):
    """Create the client the command line asks for. Raises ConfigError for a bad config file."""
    if args.cluster:
        config = load_shard_config(args.cluster)
        # --placement overrides the file (the measurement scripts compare both modes).
        # replicas comes ONLY from the file (plan 3.7): client and servers must agree on it, and
        # the file is the one thing they share. A client-side --replicas could only disagree.
        return ShardedClient(config["servers"], placement=args.placement or config["placement"],
                             vnodes=config["vnodes"], replicas=config["replicas"])
    if args.servers:
        return ClusterClient(load_servers(args.servers))
    return KVClient(args.host, args.port)


def main():
    parser = argparse.ArgumentParser(description="Client for the key-value store")
    parser.add_argument("--host", default="127.0.0.1", help="server address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, help="server port (single server mode)")
    parser.add_argument("--servers", help="path to servers.json (Level 2 cluster mode; not together with --port)")
    parser.add_argument("--cluster", help="path to servers_level3/4/5.json (sharding; the number of copies is "
                                          "\"replicas\" in the file; not together with --port or --servers)")
    parser.add_argument("--placement", choices=VALID_PLACEMENTS,
                        help="override the placement in the file (only with --cluster)")
    parser.add_argument("command", nargs=argparse.REMAINDER,
                        help="a single command, e.g. SET k1 hello; without one the shell opens")
    args = parser.parse_args()

    # Exactly one is required: --port (Level 1), --servers (Level 2) or --cluster (Level 3)
    chosen = [name for name, given in (("--port", args.port is not None),
                                       ("--servers", bool(args.servers)),
                                       ("--cluster", bool(args.cluster))) if given]
    if len(chosen) > 1:
        parser.error(" and ".join(chosen) + " cannot be used together")
    if not chosen:
        parser.error("--port, --servers or --cluster is required")
    if args.placement and not args.cluster:
        parser.error("--placement can only be used with --cluster")

    try:
        client = build_client(args)
    except ConfigError as e:
        print(f"Error: {e}", file=sys.stderr)           # a clear message, not a traceback
        raise SystemExit(2)

    with client:
        if args.command:
            # The value arrives as several arguments; they are joined with single spaces
            code = run_once(client, " ".join(args.command))
        else:
            code = run_shell(client)
    raise SystemExit(code)


if __name__ == "__main__":
    main()