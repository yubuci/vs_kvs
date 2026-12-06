"""
Cluster configuration: reads servers.json (Level 2).

File format (see servers.json in the repository root):

    {"servers": [
        {"host": "127.0.0.1", "port": 5000, "role": "primary"},
        {"host": "127.0.0.1", "port": 5001, "role": "backup"}
    ]}

Design: ALL validation lives in load_servers(), in one place. A list that
load_servers() returned is therefore known to be valid, and primary_of() and
backups_of() can stay trivial. The alternative (checking again in every
function) would spread the same rules over three places.

Note: the default path "servers.json" is relative to the CURRENT directory,
so the client must be started from the repository root (like every other
command in the README). From another directory, pass --servers with a path.
"""

import json

from common.ring import DEFAULT_VNODES, MAX_NODES

ROLE_PRIMARY = "primary"
ROLE_BACKUP = "backup"
VALID_ROLES = (ROLE_PRIMARY, ROLE_BACKUP)

MAX_PORT = 65535

# Level 3 placement modes. common/ring.py (make_placement) is the one that implements them;
# config.py must not decide how placement works, only which names are allowed in the file.
# tests/test_config.py checks that every name listed here is accepted by make_placement.
VALID_PLACEMENTS = ("ring", "modn")


class ConfigError(Exception):
    """servers.json is missing or invalid. The client prints this message, not a traceback."""


def _read_json(path):
    """Read a JSON file and return the parsed data. Raises ConfigError for every problem.

    Shared by load_servers (Level 2) and load_shard_config (Level 3): both files fail in the
    same ways (missing, unreadable, not UTF-8, not JSON) and must report them the same way.
    """
    try:
        with open(path, encoding="utf-8") as f:
            return json.load(f)
    except FileNotFoundError:
        # "from None": hide the technical FileNotFoundError, the message is enough
        raise ConfigError(f"Config file not found: {path}") from None
    except OSError as e:                              # e.g. a directory, no permission
        raise ConfigError(f"Cannot read config file {path}: {e}") from e
    except (json.JSONDecodeError, UnicodeDecodeError) as e:
        # JSONDecodeError: not valid JSON. UnicodeDecodeError: not UTF-8 at all.
        raise ConfigError(f"Config file {path} is not valid JSON: {e}") from e


def _check_address(entry, where, seen):
    """Validate "host" and "port" of one server entry; return them as (host, port).

    `where` is the human-friendly position for error messages ("server #2").
    `seen` is a set of the (host, port) pairs already accepted; this function checks the new
    pair against it and ADDS it, so the caller only has to create the empty set once.
    The "role" field and the missing-field check stay with the callers: they differ per level.
    """
    host, port = entry["host"], entry["port"]
    if not isinstance(host, str) or not host:
        raise ConfigError(f'{where}: "host" must be a non-empty string')
    # bool is a subclass of int in Python: isinstance(True, int) is True, so exclude it explicitly
    if isinstance(port, bool) or not isinstance(port, int) or not 1 <= port <= MAX_PORT:
        raise ConfigError(f'{where}: "port" must be an integer from 1 to {MAX_PORT}, got {port!r}')
    if (host, port) in seen:
        raise ConfigError(f"{where}: {host}:{port} is listed twice")
    seen.add((host, port))
    return host, port


def load_servers(path="servers.json"):
    """Read and validate the cluster file.

    Returns a list of {"host": str, "port": int, "role": "primary" | "backup"} dicts
    in file order (the order matters: the client asks servers in this order).
    Raises ConfigError (with a message that says what is wrong) for every problem.
    """
    # --- 1. Read the file ---------------------------------------------------
    data = _read_json(path)

    # --- 2. Check the structure ----------------------------------------------
    if not isinstance(data, dict) or not isinstance(data.get("servers"), list):
        raise ConfigError(f'Config file {path} must contain {{"servers": [...]}}')
    if not data["servers"]:
        raise ConfigError(f"Config file {path}: the servers list is empty")

    # --- 3. Check every entry and build clean copies ---------------------------
    servers = []
    seen = set()                                      # (host, port) pairs, to find duplicates
    for index, entry in enumerate(data["servers"]):
        where = f"server #{index + 1}"                # human-friendly position in error messages
        if not isinstance(entry, dict):
            raise ConfigError(f"{where}: must be an object with host, port and role")
        for field in ("host", "port", "role"):
            if field not in entry:
                raise ConfigError(f'{where}: missing field "{field}"')

        host, port = _check_address(entry, where, seen)
        role = entry["role"]
        if role not in VALID_ROLES:
            raise ConfigError(f'{where}: "role" must be "primary" or "backup", got {role!r}')

        # A fresh dict with exactly the three known fields: unknown extra fields are dropped,
        # and the caller cannot change our parsed data by accident.
        servers.append({"host": host, "port": port, "role": role})

    # --- 4. The cluster as a whole: exactly one primary ----------------------------
    primaries = [s for s in servers if s["role"] == ROLE_PRIMARY]
    if len(primaries) != 1:
        raise ConfigError(f"Config file {path}: exactly one primary is required, found {len(primaries)}")
    return servers


def load_shard_config(path="servers_level3.json"):
    """Level 3/4/5: read and validate a sharding cluster file (servers_level3/4/5.json).

    File format:
        {"placement": "ring", "vnodes": 50, "replicas": 2,
         "servers": [{"host": "127.0.0.1", "port": 5000}, ...]}

    Returns {"placement": "ring" | "modn", "vnodes": int, "replicas": int, "self_healing": bool,
             "servers": [{"host", "port"}, ...]}.
    "placement" defaults to "ring", "vnodes" to DEFAULT_VNODES and "replicas" to 1 when missing.
    replicas = 1 is exactly Level 3 (one copy per key); that is why servers_level3.json, which has
    no "replicas" field, keeps working unchanged. Level 4 uses replicas = 2 (owner + backup).
    replicas must be an int from 1 to the number of servers (a key cannot have more copies than
    there are servers), and at most MAX_NODES servers are allowed (Level 4's seq format, see ring.py).
    Level 5: "self_healing" (default False) switches on heartbeat, leader election and the view
    (docs/level5_gorevler.md, 3.3). It must be a real bool and needs replicas >= 2: with one copy
    per key there is nothing to repair after a failure, so a file asking for it is a mistake.
    The server order is kept (modn depends on it; the ring does not, but a stable order
    is still useful for messages and for the client's STATS listing).
    Raises ConfigError for every problem, in the same style as load_servers.

    A "role" field means someone passed the Level 2 file (servers.json): that file describes
    a primary/backup cluster, not a sharded one, so it is rejected with a message that says so.
    """
    data = _read_json(path)

    if not isinstance(data, dict) or not isinstance(data.get("servers"), list):
        raise ConfigError(f'Config file {path} must contain {{"servers": [...]}}')
    if not data["servers"]:
        raise ConfigError(f"Config file {path}: the servers list is empty")

    placement = data.get("placement", "ring")
    if placement not in VALID_PLACEMENTS:
        raise ConfigError(f'{path}: "placement" must be "ring" or "modn", got {placement!r}')

    vnodes = data.get("vnodes", DEFAULT_VNODES)
    if isinstance(vnodes, bool) or not isinstance(vnodes, int) or vnodes < 1:   # bool: same trap as port
        raise ConfigError(f'{path}: "vnodes" must be an integer >= 1, got {vnodes!r}')

    servers = []
    seen = set()
    for index, entry in enumerate(data["servers"]):
        where = f"server #{index + 1}"
        if not isinstance(entry, dict):
            raise ConfigError(f"{where}: must be an object with host and port")
        if "role" in entry:                           # checked FIRST: the most helpful message
            raise ConfigError(f'{where}: has a "role" field; this looks like a Level 2 file '
                              f"(servers.json), not a sharding file")
        for field in ("host", "port"):
            if field not in entry:
                raise ConfigError(f'{where}: missing field "{field}"')
        host, port = _check_address(entry, where, seen)
        servers.append({"host": host, "port": port})

    # Checked AFTER the server list: both limits below need to know how many servers there are.
    if len(servers) > MAX_NODES:
        raise ConfigError(f"{path}: at most {MAX_NODES} servers are supported, got {len(servers)}")

    replicas = data.get("replicas", 1)
    # bool first: True would otherwise pass as replicas = 1 (the same trap as port and vnodes)
    if isinstance(replicas, bool) or not isinstance(replicas, int) or not 1 <= replicas <= len(servers):
        raise ConfigError(f'{path}: "replicas" must be an integer from 1 to the number of servers '
                          f"({len(servers)}), got {replicas!r}")

    # Level 5. Missing -> False, so every Level 3/4 file keeps its exact old behaviour.
    # Missing field -> False: Level 3/4 files keep working exactly as before.
    self_healing = data.get("self_healing", False)
    if not isinstance(self_healing, bool):       # "true" (text) or 1 is not accepted: there is exactly one correct spelling
        raise ConfigError(f'{path}: "self_healing" must be true or false, got {self_healing!r}')
    if self_healing and replicas < 2:
        raise ConfigError(f'{path}: "self_healing" needs "replicas" >= 2 (with one copy per key '
                          f"there is nothing to repair), got replicas = {replicas}")

    return {"placement": placement, "vnodes": vnodes, "replicas": replicas,
            "self_healing": self_healing, "servers": servers}


def primary_of(servers):
    """Return the entry whose role is "primary" (the list must come from load_servers)."""
    for server in servers:
        if server["role"] == ROLE_PRIMARY:
            return server
    raise ConfigError("No primary in the server list")   # only reachable with a hand-made list


def backups_of(servers):
    """Return the entries whose role is "backup", in file order."""
    return [server for server in servers if server["role"] == ROLE_BACKUP]