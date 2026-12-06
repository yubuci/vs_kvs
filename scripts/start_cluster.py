"""
Starts the cluster with a single command.

The mode follows from the configuration file:
  - Level 2 (replication): the servers in the file have a "role" field -> 1 primary + N backups
  - Level 3 (sharding):    no "role" field -> every server starts with "--cluster <file>",
                           the keys are split across the servers (see docs/level3_gorevler.md, 3.6)
  - Level 4 (sharding + replication): the same file format, with "replicas": 2
                           (see the Level 4 plan, 3.8). The server reads replicas from the file;
                           --replicas overrides the value in the file.

Run (from the repository root):
    python -m scripts.start_cluster                       # servers.json or the default cluster
    python -m scripts.start_cluster --config servers.json
    python -m scripts.start_cluster --replication off     # no roles at all (Level 1 behaviour)
    python -m scripts.start_cluster --log-dir logs        # every server's output in its own file
    python -m scripts.start_cluster --config servers_level3.json                  # sharding
    python -m scripts.start_cluster --config servers_level3.json --vnodes 10      # override the file
    python -m scripts.start_cluster --config servers_level3.json --placement modn
    python -m scripts.start_cluster --config servers_level4.json                  # Level 4
    python -m scripts.start_cluster --config servers_level3.json --replicas 2     # the same, without changing the file

Ctrl+C stops all servers.

Other scripts (e.g. tests/test_cluster.py) can use the functions start_cluster() and
stop_cluster() directly. For the Level 4 tests and measurements there are also:
    stop_server(running, port)       stops a single server (simulated crash)
    restart_server(running, port)    restarts it with the same command line
    wait_synced(host, port)          waits until the server stops answering ERR SYNCING
"""

import argparse
import json
import os
import subprocess
import sys
import time

from client.client import KVClient, KVError

from common.config import ConfigError, load_servers, load_shard_config
from common.protocol import ERR_SYNCING

# Repository root: the servers are started from here, wherever the script is called from
REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Cluster used when there is no servers.json (same as docs/level2_gorevler.md, section 2.2)
DEFAULT_SERVERS = [
    {"host": "127.0.0.1", "port": 5000, "role": "primary"},
    {"host": "127.0.0.1", "port": 5001, "role": "backup"},
    {"host": "127.0.0.1", "port": 5002, "role": "backup"},
]

READY_TIMEOUT = 5.0   # seconds; for a server to start accepting connections
SYNC_TIMEOUT = 15.0   # seconds; for a restarting server to pull data from the others


class ClusterError(Exception):
    """The cluster could not be started (port in use, wrong configuration, server not answering)."""


# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

def load_config(path):
    """Reads the Level 2 server list (validated with common.config.load_servers).

    If the file does not exist, returns the default cluster. Returns: (servers, from_file).
    """
    if not os.path.exists(path):
        return [dict(s) for s in DEFAULT_SERVERS], False
    try:
        return load_servers(path), True
    except ConfigError as e:
        raise ClusterError(str(e)) from e


def check_config(servers, replication):
    """Checks that the list can be started; ClusterError if there is a problem."""
    if not servers:
        raise ClusterError("the server list is empty")
    ports = [s["port"] for s in servers]
    if len(set(ports)) != len(ports):
        raise ClusterError(f"the same port is used more than once: {ports}")
    if replication:
        primaries = [s for s in servers if s.get("role") == "primary"]
        if len(primaries) != 1:
            raise ClusterError(f"there must be exactly 1 primary, found {len(primaries)}")


def addr(server):
    return f"{server['host']}:{server['port']}"


def is_shard_file(path):
    """Is the file a Level 3 (sharding) configuration? Yes if the servers have no "role" field."""
    try:
        with open(path, encoding="utf-8") as f:
            data = json.load(f)
        servers = data["servers"]
    except (OSError, ValueError, KeyError, TypeError):
        return False                                 # if it cannot be read, the Level 2 path reports the error clearly
    return bool(servers) and all(isinstance(s, dict) and "role" not in s for s in servers)


def load_shard_servers(path):
    """Reads a Level 3 file: (servers, placement, vnodes). ClusterError on errors."""
    try:
        config = load_shard_config(path)
    except ConfigError as e:
        raise ClusterError(str(e)) from e
    return config["servers"], config["placement"], config["vnodes"]


def write_shard_config(path, servers, placement="ring", vnodes=50, replicas=None):
    """Writes a temporary Level 3/4 configuration file (for test and measurement scripts).

    servers: [{"host", "port"}, ...]. The servers read this file with --cluster.
    replicas: if None, the field is not written (Level 3 file); 2 means Level 4.
    """
    data = {"placement": placement, "vnodes": vnodes}
    if replicas is not None:
        data["replicas"] = replicas
    data["servers"] = [{"host": s["host"], "port": s["port"]} for s in servers]
    with open(path, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)


def build_command(server, servers, replication, cluster_file=None, placement=None, vnodes=None,
                  replicas=None):
    """Builds the command line that starts a server.

    Level 2: docs/level2_gorevler.md, section 2.1. Level 3/4 (if cluster_file is given):
    docs/level3_gorevler.md 3.4 and the Level 4 plan 3.6; placement / vnodes / replicas
    override the values in the file.
    """
    cmd = [sys.executable, "-m", "server.server", "--host", server["host"], "--port", str(server["port"])]
    if cluster_file:
        cmd += ["--cluster", cluster_file]
        if placement:
            cmd += ["--placement", placement]
        if vnodes is not None:
            cmd += ["--vnodes", str(vnodes)]
        if replicas is not None:
            cmd += ["--replicas", str(replicas)]
        return cmd                                   # sharding: no role
    if not replication:
        return cmd                                   # no role: Level 1 behaviour

    primary = next(s for s in servers if s.get("role") == "primary")
    if server is primary:
        backups = [addr(s) for s in servers if s is not primary]
        cmd += ["--role", "primary"]
        if backups:
            cmd += ["--peers", ",".join(backups)]
    else:
        cmd += ["--role", "backup", "--primary", addr(primary)]
    return cmd


# ---------------------------------------------------------------------------
# Starting and stopping
# ---------------------------------------------------------------------------

def port_in_use(host, port):
    """Is a program answering on the port right now?

    Needed because wait_ready() only checks "does someone on this port answer STATS".
    If the port were already taken by another server, it would get that server's answer
    and think ours is "ready" before it has started.
    """
    try:
        with KVClient(host, port, timeout=0.5) as c:
            c.connect()
        return True
    except KVError:
        return False


def wait_ready(proc, host, port, timeout=READY_TIMEOUT):
    """Waits until the server answers STATS. ClusterError if the process dies or the time runs out."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise ClusterError(f"{host}:{port} exited at once (exit code {proc.returncode}); the port may be in use")
        try:
            with KVClient(host, port, timeout=0.5) as c:
                c.send_command("STATS")
            return
        except KVError:
            time.sleep(0.1)                          # not listening yet, try again a little later
    raise ClusterError(f"{host}:{port} was not ready within {timeout:g} s")


def start_cluster(servers, replication=True, log_dir=None, quiet=False,
                  cluster_file=None, placement=None, vnodes=None, replicas=None):
    """Starts the servers and returns [(server, proc), ...] when all are ready.

    Level 2: the primary first, then the backups. A backup pulls SYNC from the primary
    while it starts, so the primary must already be listening.
    Level 3: if cluster_file is given, every server starts with "--cluster cluster_file"
    (replication is ignored). servers must be the same as the servers in that file.
    If a server does not start, the ones started so far are stopped and ClusterError is raised.
    """
    if cluster_file:
        replication = False
        # The servers start in the repository root; a relative path could point somewhere else there
        cluster_file = os.path.abspath(cluster_file)
    check_config(servers, replication)
    if replication:
        ordered = sorted(servers, key=lambda s: s.get("role") != "primary")   # primary first
    else:
        ordered = list(servers)
    if log_dir:
        os.makedirs(log_dir, exist_ok=True)

    running = []
    try:
        for server in ordered:
            if port_in_use(server["host"], server["port"]):
                raise ClusterError(f"{addr(server)} is already in use (is another server running?)")
            if log_dir:
                out = open(os.path.join(log_dir, f"{server['port']}.log"), "w", encoding="utf-8")
            elif quiet:
                out = subprocess.DEVNULL
            else:
                out = None                           # the server log goes to this terminal (with a [port] prefix)
            cmd = build_command(server, servers, replication, cluster_file, placement, vnodes, replicas)
            proc = subprocess.Popen(cmd, cwd=REPO_ROOT, stdout=out, stderr=out)
            if log_dir:
                out.close()                          # the child process keeps its own copy; ours is not needed
            running.append((server, proc))
            wait_ready(proc, server["host"], server["port"])
    except BaseException:
        stop_cluster(running)                        # do not leave a half-started cluster behind
        raise
    return running


def stop_cluster(running, timeout=5.0):
    """Stops all servers: politely first (terminate), forcibly if they do not respond (kill)."""
    for _server, proc in running:
        if proc.poll() is None:
            proc.terminate()
    for _server, proc in running:
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


# ---------------------------------------------------------------------------
# Level 4: stopping a single server, restarting it, waiting for recovery
# ---------------------------------------------------------------------------

def _find(running, port):
    """Index of the server with the given port in running. ClusterError if there is none."""
    for i, (server, _proc) in enumerate(running):
        if server["port"] == port:
            return i
    raise ClusterError(f"no server was started on port {port}")


def stop_server(running, port, timeout=5.0):
    """Stops a single server (simulated crash). The running list does not change.

    kill is used, not terminate: in a real crash the server cannot do any shutdown work.
    Since the store is in memory, both have the same result (the data is gone); on Windows
    both do the same thing anyway. Does nothing if the process has already exited.
    """
    _server, proc = running[_find(running, port)]
    if proc.poll() is None:
        proc.kill()
    try:
        proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        raise ClusterError(f"{port} did not stop within {timeout:g} s")


def restart_server(running, port, log_dir=None, quiet=False):
    """Restarts a stopped server with the command line it was first started with.

    The server's process in the running list is replaced by the new one (so that stop_cluster
    stops the new one too). Waits until the server accepts connections; does not wait for the
    recovery (ERR SYNCING) to finish, use wait_synced for that.

    If log_dir is given, the output is APPENDED to <port>.log, so the log of the first run
    (the part before the crash) is not lost.
    """
    i = _find(running, port)
    server, old = running[i]
    if old.poll() is None:
        raise ClusterError(f"{addr(server)} is still running; call stop_server first")
    if port_in_use(server["host"], port):
        raise ClusterError(f"{addr(server)} is used by another program")
    if log_dir:
        out = open(os.path.join(log_dir, f"{port}.log"), "a", encoding="utf-8")
    elif quiet:
        out = subprocess.DEVNULL
    else:
        out = None
    # old.args: the command line given to the first Popen; restarts with the same --cluster / --replicas / --vnodes
    proc = subprocess.Popen(old.args, cwd=REPO_ROOT, stdout=out, stderr=out)
    if log_dir:
        out.close()                                  # the child process keeps its own copy
    running[i] = (server, proc)
    try:
        wait_ready(proc, server["host"], port)
    except BaseException:
        if proc.poll() is None:
            proc.kill()
            proc.wait()
        raise
    return proc


def wait_synced(host, port, timeout=SYNC_TIMEOUT, probes=64):
    """Waits until the server has finished its recovery. True when done, False on timeout.

    While recovering, the server answers ERR SYNCING to SET/GET for keys it OWNS (and ERR
    WRONG_NODE at once for keys it does not own). So "probe0", "probe1", ... are tried until
    a key it owns is found; no knowledge of the ring is needed.
    With N = 2 and 3 servers every server owns ~2/3 of the keys, so the first few tries are enough.

    The recovery is finished when the server answers something other than ERR SYNCING
    (NOT_FOUND, VALUE ...) for a key it owns. If it owns none of the probe keys (a very large
    cluster) or it is a Level 1-3 server, ERR SYNCING is never seen, so True.
    """
    deadline = time.monotonic() + timeout
    n = 0
    while time.monotonic() < deadline:
        try:
            with KVClient(host, port, timeout=0.5) as c:
                while n < probes:
                    response = c.send_command(f"GET probe{n}")
                    if response == ERR_SYNCING:
                        break                        # a key it owns, not ready yet
                    if response.startswith("ERR WRONG_NODE"):
                        n += 1                       # it does not own this key, try the next one
                        continue
                    return True                      # it owns it and answered: recovery finished
                else:
                    return True                      # ERR SYNCING was never seen
        except KVError:
            pass                                     # not listening yet, or the connection broke
        time.sleep(0.1)
    return False


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Starts the key-value store cluster")
    parser.add_argument("--config", default=os.path.join(REPO_ROOT, "servers.json"),
                        help="server list (default: servers.json in the repository root; otherwise 5000/5001/5002)")
    parser.add_argument("--replication", choices=["on", "off"], default="on",
                        help="off: all servers start without a role (Level 1 behaviour)")
    parser.add_argument("--log-dir", default=None,
                        help="write every server's output to <port>.log in this folder")
    parser.add_argument("--placement", choices=["ring", "modn"], default=None,
                        help="only with a Level 3 file: override the placement in the file")
    parser.add_argument("--vnodes", type=int, default=None,
                        help="only with a Level 3 file: override the number of virtual nodes in the file")
    parser.add_argument("--replicas", type=int, default=None,
                        help="only with a Level 3/4 file: number of copies of every key (Level 4: 2)")
    args = parser.parse_args()
    replication = args.replication == "on"
    sharding = os.path.exists(args.config) and is_shard_file(args.config)
    if not sharding and (args.placement or args.vnodes is not None or args.replicas is not None):
        parser.error("--placement / --vnodes / --replicas can only be used with a Level 3/4 configuration file "
                     "(without a role field)")
    if args.replicas is not None and args.replicas < 1:
        parser.error("--replicas must be at least 1")
    if args.vnodes is not None and args.vnodes < 1:
        parser.error("--vnodes must be at least 1")

    try:
        if sharding:
            servers, placement, vnodes = load_shard_servers(args.config)
            placement = args.placement or placement
            vnodes = vnodes if args.vnodes is None else args.vnodes
            print(f"Configuration: {args.config} (sharding: {placement}"
                  + (f", {vnodes} virtual nodes" if placement == "ring" else "")
                  + (f", {args.replicas} copies" if args.replicas is not None else "") + ")")
            running = start_cluster(servers, log_dir=args.log_dir, cluster_file=args.config,
                                    placement=args.placement, vnodes=args.vnodes,
                                    replicas=args.replicas)
            replication = False
        else:
            servers, from_file = load_config(args.config)
            source = args.config if from_file else "default cluster (no servers.json)"
            print(f"Configuration: {source}")
            running = start_cluster(servers, replication=replication, log_dir=args.log_dir)
    except ClusterError as e:
        print(f"Error: {e}", file=sys.stderr)
        raise SystemExit(1)
    except KeyboardInterrupt:
        raise SystemExit(130)

    print("\nCluster ready:")
    for server, proc in running:
        role = "shard" if sharding else (server.get("role", "-") if replication else "no role")
        print(f"  {addr(server):<17} {role:<8} pid {proc.pid}")
    print("Stop with Ctrl+C.\n")

    try:
        while True:
            time.sleep(0.5)
            # Report it if a server exits unexpectedly (e.g. stopped by hand or crashed)
            for server, proc in running:
                if proc.poll() is not None and not server.get("_reported"):
                    print(f"Warning: {addr(server)} exited (exit code {proc.returncode})", file=sys.stderr)
                    server["_reported"] = True
    except KeyboardInterrupt:
        print("\nStopping the cluster...")
    finally:
        stop_cluster(running)
        print("All servers stopped.")


if __name__ == "__main__":
    main()
