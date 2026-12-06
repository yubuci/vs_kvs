# Protocol: Distributed Key-Value Store (INF511, WS 2026)

> This document defines all messages between client and server and between the servers themselves.
> It is the only precondition for working in parallel: whoever writes the client and whoever writes the server must be able to work from this document alone, without waiting for each other.
> Changes are made only through a pull request approved by all three team members. Every change is recorded in the **Change history** section below.

**Version:** 1.4 (04.12.2026)

---

## 1. General rules

| Topic | Rule |
|---|---|
| Transport | TCP |
| Encoding | **UTF-8**. The encoding is set explicitly on both sides (the Windows default encoding is cp1254). |
| Framing | Every message is a single line ending with `\n`. The reader removes a trailing `\r` (telnet and Windows send `\r\n`). |
| Connection | Several commands can be sent one after another over the same connection. Every command gets **exactly one** answer line. The only exception is `SYNC` (see 5.2). |
| Case | Command names are case-insensitive (`set` = `SET`). Key and value are case-sensitive. |
| Parsing | The line is split at single space characters into **at most 3 parts**: `command`, `key`, `value`. Everything after the third split (including spaces) belongs to the value. In Python: `line.split(" ", 2)`. |
| Maximum line length | 4,200 characters (SET + key + value + spaces = about 4,101, plus a margin). If a longer line arrives, the server returns `ERR VALUE` and **closes the connection**. |
| Whitespace removal | Only line-ending characters are removed (`rstrip("\r\n")`). Leading and trailing spaces of the value are **kept**. |

### Line parsing examples

| Incoming line | command | key | value |
|---|---|---|---|
| `SET k1 hello world\n` | `SET` | `k1` | `hello world` |
| `set k1 hello\r\n` | `SET` | `k1` | `hello` |
| `SET k1  two spaces\n` | `SET` | `k1` | ` two spaces` (with a leading space) |
| `GET k1\n` | `GET` | `k1` | — |
| `STATS\n` | `STATS` | — | — |

---

## 2. Key and value rules

| Field | Rule | If violated |
|---|---|---|
| Key | 1–16 characters. Must not contain space, tab, `\r` or `\n`. | `ERR KEY` |
| Value | 1–4,080 characters. May contain spaces. Must not contain `\n` (it would end the line anyway). | `ERR VALUE` |
| Capacity | A server holds at most **256** different keys. Updating an existing key is not limited. | `ERR FULL` |

> **Implementation note:** These limits and the validation functions are defined only in `common/protocol.py`. Server, client and tests use the same functions. If the lecturer says "bytes" or "exactly 16 characters", only that place changes.

Constants:

```
MAX_KEYS      = 256
MAX_KEY_LEN   = 16
MAX_VALUE_LEN = 4080
MAX_LINE_LEN  = 4200
ENCODING      = "utf-8"
```

---

## 3. Client commands (Level 1)

| Request | Successful answer | Possible errors | Description |
|---|---|---|---|
| `SET <key> <value>` | `OK` | `ERR KEY`, `ERR VALUE`, `ERR FULL` | Adds a new key or updates an existing one. |
| `GET <key>` | `VALUE <value>` | `NOT_FOUND`, `ERR KEY` | `NOT_FOUND` is not an error but a normal answer. |
| `STATS` | `STATS <number of entries>` | — | For test scripts and the demo. |
| unknown command / empty line | — | `ERR UNKNOWN` | The connection stays open. |

### Missing and extra arguments

| Request | Answer | Reason |
|---|---|---|
| `GET` | `ERR KEY` | No key. |
| `GET k1 extra` | `ERR KEY` | A key cannot contain spaces. |
| `SET` | `ERR KEY` | No key. |
| `SET k1` | `ERR VALUE` | No value. |
| `STATS extra` | `ERR UNKNOWN` | STATS takes no argument. |

### Order of checks (server)

1. Line length → `ERR VALUE` + close the connection
2. Command name → `ERR UNKNOWN`
3. Key → `ERR KEY`
4. Value (SET only) → `ERR VALUE`
5. Capacity (SET only, and only for a new key) → `ERR FULL`

### Example session

```
> SET city1 Istanbul
OK
> SET city2 Bursa and surroundings
OK
> GET city2
VALUE Bursa and surroundings
> GET missing
NOT_FOUND
> SET this_key_17_chars x
ERR KEY
> STATS
STATS 2
> HELLO
ERR UNKNOWN
```

### Client command line

```
# Single command mode: runs the command, prints the answer, exits
python -m client.client --host 127.0.0.1 --port 5000 SET k1 hello world
python -m client.client --port 5000 GET k1

# Shell mode: when no command is given
python -m client.client --port 5000
kvs> SET k1 hello
OK
kvs> exit
```

- The timeout for connecting and reading is 3 seconds.
- If the server cannot be reached, the client prints a clear error message instead of a traceback and exits with a non-zero exit code.

### Cluster mode (Level 2)

```
python -m client.client --servers servers.json SET k1 hello
python -m client.client --servers servers.json GET k1
```

- `--servers` and `--port` cannot be used together; exactly one of them is required. With `--port` the Level 1 behaviour stays unchanged.
- `SET` goes to the primary. `GET`, `STATS` and other commands go to the first **reachable** server in the list (tried in list order).
- If the answer is `ERR NOT_PRIMARY <port>`, the client connects to that port on the same host as the server that answered and repeats the command **once**. If the second answer is `ERR NOT_PRIMARY` again, it is returned as it is (no loop).
- If the primary cannot be reached, `SET` fails (exit code 2); no new primary is chosen (Level 5). `GET` is still read from a backup.
- If `servers.json` is faulty (file missing, broken JSON, no primary or two of them, ...), the client prints a clear error instead of a traceback and exits with 2.
- On a timeout (the server is connected but does not answer) there is no retry; on a broken connection the client reconnects once.

---

## 4. Error codes (complete list)

| Code | When | Level |
|---|---|---|
| `ERR KEY` | Key missing, empty, longer than 16 characters or containing a space | 1 |
| `ERR VALUE` | Value missing, longer than 4,080 characters, or the line is too long | 1 |
| `ERR FULL` | The server holds 256 keys and the incoming key is new | 1 |
| `ERR UNKNOWN` | Unknown command, empty line or unexpected server error | 1 |
| `ERR NOT_PRIMARY <port>` | A backup received a `SET` from a client; `<port>` is the primary's port | 2 |
| `ERR WRONG_NODE <port>` | The server is not one of the key's owners; `<port>` is the port of the key's first owner | 3 |
| `ERR SYNCING` | The server has restarted and is pulling data from the other servers; the client goes to the other copy | 4 |
| `ERR STALE <number>` | Between servers: a `LEAD` with an old term or a `VIEW` with an old view_id; the number is the current value of the server that answers | 5 |

---

## 5. Server → server messages (Level 2+)

> Not implemented in Level 1. Defined in advance so that the store and the server are designed for it.

### 5.1 Sequence number (seq)

- The primary (the coordinator in Level 4) gives every successful `SET` an increasing integer (`seq`).
- Every server stores, for every key, the last `seq` it applied.
- A copy applies a value that arrives with `REPL` or `SYNC` **only** if its `seq` is greater than the one stored for that key. Otherwise it ignores the value; the answer is still `OK`.
- Why: an old snapshot arriving with `SYNC` must not overwrite a newer `REPL` that arrived in between.

### 5.2 Messages

| Message | Answer | Description | Level |
|---|---|---|---|
| `REPL <seq> <key> <value>` | `OK` / `ERR FULL` | Copy from the primary to a backup. For this message the line is split into 4 parts: `split(" ", 3)`. | 2 |
| `SYNC <port>` | `ENTRY <seq> <key> <value>` lines, then `END` | A restarting backup pulls the whole store. `<port>`: the port the requesting backup listens on; the primary counts this backup as "alive" again (version 1.1; in version 1.0 `SYNC` had no argument). | 2 |
| `PING <port>`, `VOTE`, `LEAD`, `VIEW`, `LEADER` | | Level 5: details in the **Version 1.4** section at the end (`VOTE_OK`/`VOTE_NO` instead of `GRANT`/`DENY` from the draft) | 5 |

### 5.2.1 Number fields, order of checks and line length (version 1.1)

| Field | Rule | If violated |
|---|---|---|
| `seq` | ASCII digits only, value ≥ 1. A sign (`+7`, `-1`), whitespace, underscores (`1_000`), decimals (`7.0`) and non-ASCII digits (`٧`) are invalid. Leading zeros are accepted (`007` = 7). | `ERR UNKNOWN` |
| `port` | The same rule as `seq`; in addition the value is ≤ 65535. | `ERR UNKNOWN` |

> Why so strict? In Python `int("+7")`, `int("1_000")` and `int("٧")` all work, and `"٧".isdigit()` returns `True` as well. A message from the network should have exactly one valid spelling.

**Order of checks for `REPL`:** command → `seq` → `key` → `value`. Missing fields:

| Request | Answer |
|---|---|
| `REPL` | `ERR UNKNOWN` (no seq) |
| `REPL 7` | `ERR KEY` |
| `REPL 7 k1` | `ERR VALUE` |

**`SYNC`:** exactly `SYNC <port>`. `SYNC` without an argument, extra arguments and a trailing space return `ERR UNKNOWN` (a deliberate break with version 1.0).

**`ENTRY` line:** parsed with `split(" ", 3)`; `key` and `value` are validated again (a broken primary must not be able to write an invalid record into a backup's store). `END` and a broken line give the same result (`None`) for `parse_entry`; so the receiver checks for `END` first.

**Line length:** the longest `REPL` line = 5 (`REPL `) + 19 (seq ≤ 2⁶³−1) + 1 + 16 + 1 + 4080 = **4122**; the `ENTRY` line **4123**. Both are below the 4200 limit (test: `TestLineLength`).

**Answer `ERR NOT_PRIMARY <port>`:** given to a client `SET` that reaches a backup; `<port>` is the primary's port (1–65535).

### 5.3 Replication rule (Level 2)

1. The primary validates the `SET`, applies it under the lock and assigns a `seq`.
2. The primary **releases** the lock, then sends `REPL` to all reachable backups.
3. An unreachable backup is skipped and marked as "behind". It gets no more `REPL`.
4. `OK` is returned to the client after the primary and all reachable backups have written.
5. A backup that is behind or restarts must run `SYNC` before it gets `REPL` again.

> This is a deliberate choice: availability over consistency (CAP). The reasoning is given in the report, sections 2.3 and 2.5.

### 5.4 Write rule (Level 4, N = 2)

Details in the **Version 1.3** section at the end. In short: **either** of the key's two owners (the first
two different servers clockwise on the ring) accepts a write, sends a synchronous `REPL` to the other
owner and only then returns `OK`. If the other owner answers `ERR FULL` for a new key, the write is
rolled back and the client gets `ERR FULL`; if the other owner is down, the key has a single copy for now.

> The old draft of 26.11 (reservation + `ERR UNAVAILABLE`) was not implemented; it was replaced by the
> Level 4 decisions of the 14.11 plan (version 1.3).

---

## 6. Open questions (for the lecturer)

| # | Question | Current assumption | Answer |
|---|---|---|---|
| 1 | Is the key exactly 16 characters or at most 16? | 1–16 characters, no spaces | _pending_ |
| 2 | Is the 4,080 limit in characters or in bytes? (16 + 4,080 = 4,096 suggests a 4 KiB byte limit; in UTF-8, Turkish characters take 2 bytes.) | Characters | _pending_ |
| 3 | May the assignment be done in a group of 3? | Yes | _pending_ |

---

## 7. Change history

| Date | Version | Change |
|---|---|---|
| 13.11.2026 | 1.0 | First version |
| 18.11.2026 | 1.1 | `SYNC <port>` (`SYNC` without an argument is now invalid); parsing rules for `REPL`/`ENTRY`/`END`; `seq` and `port` ASCII digits only, ≥ 1, `port` ≤ 65535; `REPL` order of checks (command, seq, key, value); line length calculation (4122/4123); format of `ERR NOT_PRIMARY <port>`; client `--servers` routing rules |
| 26.11.2026 | 1.2 | `ERR WRONG_NODE <port>`; sharding rules (every key only on its owner, placement by `make_placement` in `common/ring.py`, node identity `host:port`); server `--cluster` / `--placement` / `--vnodes` |
| 01.12.2026 | 1.3 | `ERR SYNCING`; every key on two owners (`make_owners`, `replicas`), both owners accept writes; `seq` is now a Lamport clock (`clock × 16 + server index`); for WRONG_NODE/REPL/SYNC, ownership means "one of the owners"; `replicas` field in the configuration and at most 16 servers; client failover rules; `ERR UNAVAILABLE` from the draft removed (never implemented) |
| 04.12.2026 | 1.4 | Level 5: `PING <port>` / `PONG`; `VOTE <term> <port>` / `VOTE_OK`/`VOTE_NO <term>` (instead of `GRANT`/`DENY` from the draft); `LEAD <term> <port>` / `OK <term>` / `ERR STALE <term>`; `VIEW <view_id> <port,...>` / `OK` / `ERR STALE <view_id>`; `LEADER` / `LEADER <term> <port>` / `LEADER NONE <term>`; `self_healing` in the configuration |
| 06.12.2026 | 1.4 | Document translated into English (no change to the protocol) |


## Version 1.2 (Level 3): sharding

In Level 3 the keys are split across the servers: every key lives on **one** server only (its owner).
The owner is determined by `make_placement(...)` in `common/ring.py`. Client, server and measurement
scripts do placement only with this function. The node identity is written as `host:port` everywhere
(`127.0.0.1:5000`; `localhost` and `127.0.0.1` are two different nodes).

### New answer

| Answer | When | Level |
|---|---|---|
| `ERR WRONG_NODE <port>` | The server received a SET or GET for a key it does not own. `<port>` is the port of the server that owns the key (same host as the server that answered). | 3 |

Example:
```
client -> 127.0.0.1:5000:  GET k1
5000   -> client:          ERR WRONG_NODE 5001
client -> 127.0.0.1:5001:  GET k1
5001   -> client:          VALUE hello
```

### Rules

1. **Which commands are checked:** only `SET` and `GET`. `STATS` is not checked: every server returns
   its own number of records.
2. **Order of checks (server):** the command itself is validated first (`ERR KEY`, `ERR VALUE`,
   `ERR UNKNOWN`), then ownership. So every server gives the same `ERR KEY` for an invalid key.
3. **Format of the answer:** `ERR WRONG_NODE`, a single space, the port (ASCII digits only, 1–65535).
   Anything else (no port, letters, 0, 65536, extra text) does not count as WRONG_NODE.
   It is **not confused** with `ERR NOT_PRIMARY <port>` (Level 2).
4. **Client rule:** a client that gets WRONG_NODE repeats the command **once** on that port. If the
   second answer is WRONG_NODE as well, the client reports an error (no endless redirects): it means
   that the servers and the client use different configurations, i.e. a different ring.
5. **No failover:** if the key's owner is down, the command fails; it is not written to another server.
   This is the known limit of Level 3 (the reason for Level 4).
6. **The client's STATS:** `ShardedClient` asks every server for `STATS` and returns `STATS <total>`.
   If a server cannot be reached, no total is given (an incomplete total would look like data loss);
   instead it reports an error. For the per-server counts, `stats_per_server()` is used.
   This is a feature of the client, not of the protocol: the line sent to the server is still just `STATS`.
7. **Lines without a key:** a line without a key, or one that is not SET/GET/STATS (e.g. `SET`, `FOO x`),
   cannot be routed; the client sends it to the first server in the list and the server gives the
   `ERR ...` answer. The client does no key or value validation: the server has the final say.

### Configuration file: `servers_level3.json`

```json
{
  "placement": "ring",
  "vnodes": 50,
  "servers": [
    {"host": "127.0.0.1", "port": 5000},
    {"host": "127.0.0.1", "port": 5001},
    {"host": "127.0.0.1", "port": 5002}
  ]
}
```

- `placement`: `"ring"` (consistent hashing) or `"modn"` (hash mod N, for comparison). Default `"ring"`.
- `vnodes`: number of virtual points per server on the ring, an integer ≥ 1. Default 50. `modn` does not use it.
- `servers`: a non-empty list; `host` a non-empty text, `port` an integer from 1 to 65535; the same address cannot appear twice.
- **The `role` field is not allowed.** If it is present, the file belongs to Level 2 (`servers.json`) and is rejected.
- The same file must be used **on every server and in the client**. Different files mean a different ring.
  The server's WRONG_NODE check notices this but cannot fix it.

### Command line

```
python -m server.server --port 5000 --cluster servers_level3.json [--placement ring|modn] [--vnodes 50]
python -m client.client --cluster servers_level3.json SET k1 hello
python -m client.client --cluster servers_level3.json            # shell: STATS total + per-server counts
python -m client.client --cluster servers_level3.json --placement modn GET k1
```

`--cluster` cannot be used together with `--port` or `--servers`. `--placement` can only be used with
`--cluster` and overrides the value in the file.

## Version 1.3 (Level 4): sharding + replication (N = 2)

In Level 3 every key was on one server only; when that server went down, about a third of the keys
could not be read. In Level 4 every key is stored on the **first two different servers** clockwise on
the ring (`make_owners(mode, nodes, 2, vnodes)` in `common/ring.py`). The first is the **owner**, the
second the **backup**. When one server goes down, at least one copy of every key survives.

### New answer

| Answer | When | Level |
|---|---|---|
| `ERR SYNCING` | The server has restarted and is pulling data from the other servers (`SYNC`). It gives this answer to the client's `SET` and `GET` requests; `REPL` and `STATS` are handled as usual. It has no argument. | 4 |

Why it is needed: the store is in memory, so a restarting server is empty. Answering `NOT_FOUND` to a
`GET` before the recovery is finished would be wrong (the key exists, it just has not arrived yet).
`ERR SYNCING` tells the client "do not ask me, go to the other copy".

### Changed meanings (same formats)

| Message | Meaning in Level 4 |
|---|---|
| `ERR WRONG_NODE <port>` | Returned if the server is **not one** of the key's owners. `<port>` is the port of the key's first owner. |
| `REPL <seq> <key> <value>` | The sender is the key's **other** owner. If the receiving server is not one of the key's owners: `ERR WRONG_NODE`. |
| `SYNC <port>` | **Every** server answers and sends only the keys the requesting server owns. |
| `STATS` | Unchanged: every server returns its own number of records, **including copies**. |

### Rules

1. **Who accepts writes:** either of the key's two owners. The accepting server sends a synchronous
   `REPL` to the other owner; `OK` is returned to the client only after that.
2. **Capacity:** if the other owner returns `ERR FULL` for a new key, the write is rolled back and the
   client gets `ERR FULL`. So every accepted key has two copies. If the other owner is down, the key
   has a single copy for now; it is completed with `SYNC` when the other owner comes back.
3. **Which write is newer (`seq`):** since both servers can accept writes, `seq` is now a
   **Lamport clock**: `seq = clock × 16 + server_index` (server index: its position in the file, 0..15).
   Every incoming `REPL`/`ENTRY` sets the local clock to `max(clock, seq // 16)`. Two servers never
   produce the same `seq`; the larger `seq` wins.
4. **Restarting server:** it first starts accepting connections (state `SYNCING`), then pulls `SYNC`
   from **all** other servers, then becomes ready.
5. **Limit:** with `replicas = 1` everything is the same as in Level 3 (bit for bit). At most 16 servers
   (because of the `seq` format).

### Client rules (`ShardedClient`, `replicas` ≥ 2)

1. For `SET` and `GET` the key's owners are tried **in order**: first the owner, then the backup.
2. Reasons to move on to the next copy: could not connect, the connection broke, timeout, or `ERR SYNCING`.
3. **Every** other answer (`OK`, `VALUE`, `NOT_FOUND`, `ERR FULL`, `ERR KEY` ...) is returned as it is;
   the other copy is not asked. These are the server's real answers for that key.
4. `ERR WRONG_NODE` → same host, that port, **once** (Level 3 rule). A second WRONG_NODE is a
   configuration error (`KVRoutingError`): failover does not hide it, the other copy is not tried.
5. If no copy answers: `KVError`; the message lists all addresses tried and the reasons.
6. The failover decision is made again for every command: when the owner comes back, the next command goes to it again.
7. Reads use one copy (R = 1): if the backup is behind, an old value can be read. A deliberate
   choice (CAP: availability); listed among the known limits in the report.

Example (owner 5000 down):
```
client -> 127.0.0.1:5000:  GET k1          (connection refused)
client -> 127.0.0.1:5001:  GET k1
5001   -> client:          VALUE hello
```

Example (owner 5000 just restarted, recovering):
```
client -> 127.0.0.1:5000:  GET k1
5000   -> client:          ERR SYNCING
client -> 127.0.0.1:5001:  GET k1
5001   -> client:          VALUE hello
```

### Configuration file: `servers_level4.json`

```json
{
  "placement": "ring",
  "vnodes": 50,
  "replicas": 2,
  "servers": [
    {"host": "127.0.0.1", "port": 5000},
    {"host": "127.0.0.1", "port": 5001},
    {"host": "127.0.0.1", "port": 5002}
  ]
}
```

- `replicas`: number of copies per key, an integer between 1 and the number of servers (`true`/`false` are invalid).
  Default 1, so `servers_level3.json` stays a Level 3 file without changes.
- At most 16 servers (for every sharding file).
- The other fields as in version 1.2. The client has **no** `--replicas` option: the number of copies is
  read only from the file, because the file is the only thing client and servers share.

### Command line

```
python -m server.server --port 5000 --cluster servers_level4.json [--replicas 2]
python -m client.client --cluster servers_level4.json SET k1 hello
python -m client.client --cluster servers_level4.json            # shell; STATS: total (including copies) + per server
```

`--replicas` on the server overrides the value in the file (only for the measurement scripts).


## Version 1.4 (Level 5): heartbeat, leader election, view

In Level 5 the servers notice each other's failures themselves (heartbeat), elect a leader among
themselves (only the election part of Raft), and the leader announces who is in the cluster (the
**view**). All messages in this section are **between servers**; the client only uses `LEADER`
(demo, tests, measurements). For the design decisions see the Level 5 plan, section 3.1.

### Messages

| Request | Answer | When |
|---|---|---|
| `PING <port>` | `PONG` | Heartbeat, every 500 ms. `<port>`: the port the sender listens on. |
| `VOTE <term> <port>` | `VOTE_OK <term>` / `VOTE_NO <term>` | Candidate `<port>` asks for a vote for `<term>`. The term in the answer is the **current** term of the server that answers. |
| `LEAD <term> <port>` | `OK <term>` / `ERR STALE <term>` | Leader heartbeat. A smaller term → `ERR STALE` (an old leader that sees this becomes a follower). |
| `VIEW <view_id> <port,port,...>` | `OK` / `ERR STALE <view_id>` | The leader's membership decision. An old `view_id` → `ERR STALE` with the current view_id of the server that answers. |
| `LEADER` | `LEADER <term> <port>` / `LEADER NONE <term>` | Who is the leader now according to this server. Before any election: `LEADER NONE 0`. |

Example (5001 is a candidate in term 3, asks 5000 for a vote, then sends heartbeats as leader):
```
5001 -> 5000:  VOTE 3 5001
5000 -> 5001:  VOTE_OK 3
5001 -> 5000:  LEAD 3 5001
5000 -> 5001:  OK 3
5001 -> 5000:  VIEW 3001 5000,5001
5000 -> 5001:  OK
client -> 5000: LEADER
5000 -> client: LEADER 3 5001
```

### Parsing rules

1. These messages have no value: the line is split with `split(" ")` and the number of parts must be
   **exact**. Extra or missing arguments, double spaces and a trailing space are invalid (the same
   strictness as for `SYNC`).
2. `term`, `view_id` and port are read with the same rule as `seq` (section 5.2.1): ASCII digits only,
   value ≥ 1, port ≤ 65535. **Term 0 and view_id 0 are never sent**: the initial term and the initial
   view are 0, but a candidate sends its term after incrementing it (≥ 1), and the leader sends a new view_id.
3. Order of checks: command → number (term / view_id) → port / member list. Every error is `ERR UNKNOWN`
   (these are not client commands; a wrong format is a programming error).
4. Member list: at least one port, separated by commas, no spaces next to the commas, no empty element,
   no port twice. The order is kept (the receiving side decides what it means).
5. Command names are case-insensitive (`ping` = `PING`). `LEAD` and `LEADER` are different commands.
6. `ERR STALE` is **always sent with a number**. It is not a redirect: `parse_wrong_node` /
   `parse_not_primary` do not recognize it.
7. Reading answers (`parse_vote_reply`, `parse_lead_reply`, `parse_leader`, `parse_stale`): `None` if
   it is not an exact match. For a candidate, `None` means **no vote**; a broken answer is never counted as a vote.
8. The term in the `LEADER` answer can be 0 (if asked before any election); so 0 is valid there.

### Additional rules implemented by the servers (06.12)

- **Order:** `PING`, `VOTE`, `LEAD`, `VIEW`, `LEADER` are handled BEFORE the ownership check (they have
  no key) and are not affected by the `ERR SYNCING` state: a recovering server also takes part in the
  election and the heartbeat.
- **`VIEW` answers:** an old `view_id` → `ERR STALE <current id>`; the same `view_id` and the same members → `OK`
  (the leader sent it twice, no change); the same `view_id` but different members → `ERR STALE <current id>`
  (should not happen with a single leader); a port that is not in the configuration file → `ERR UNKNOWN`.
  The members are sorted on the server (the order has no meaning), so `5002,5000` and `5000,5002` are the same view.
- **`view_id`:** the leader uses `max(term × 1000, old id) + 1`; so the id only grows and the view of a
  new term is always larger than that of an old term. The initial view (0, all servers) is not announced.
- **`LEADER` in the client:** the sharding client (`--cluster`) asks every server and summarizes what the
  server that knows the highest term sees (README, Level 5). If a single server is asked (`--port`), its answer is returned as it is.

### A Level 4 server

A server with `self_healing` off handles none of these messages and answers all of them with `ERR UNKNOWN`
(an unknown command, as in Level 1–4). So version 1.4 messages sent to an old cluster do no harm.

### Configuration file: `servers_level5.json`

The same as `servers_level4.json`, the only difference is `"self_healing": true`:

```json
{
  "placement": "ring",
  "vnodes": 50,
  "replicas": 2,
  "self_healing": true,
  "servers": [
    {"host": "127.0.0.1", "port": 5000},
    {"host": "127.0.0.1", "port": 5001},
    {"host": "127.0.0.1", "port": 5002}
  ]
}
```

- `self_healing`: `true` or `false` (a JSON bool; `1` or `"true"` are invalid). Default `false`, so
  Level 3 and 4 files keep their old meaning without changes.
- `self_healing: true` is only valid with `replicas` ≥ 2: with a single copy there is nothing to repair.
