"""
Protocol layer: constants, validation, line reading and parsing.

This module is completely independent of the network and of threads (pure functions).
Server, client and tests all use the same rules from here, so if a rule changes
(e.g. the lecturer says "4080 bytes"), only this file changes.

For the rules see docs/protokol.md (version 1.4).
Version 1.1 (Level 2): REPL, SYNC <port>, ENTRY/END and ERR NOT_PRIMARY added.
Version 1.2 (Level 3): ERR WRONG_NODE <port> added (sharding).
Version 1.3 (Level 4): ERR SYNCING added (sharding with replication, restarting server).
Version 1.4 (Level 5): PING, VOTE, LEAD, VIEW, LEADER and their answers (heartbeat, leader election,
                       view); ERR STALE added.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, TextIO

# ---------------------------------------------------------------------------
# Sabitler
# ---------------------------------------------------------------------------

MAX_KEYS = 256          # maximum number of different keys on one server
MAX_KEY_LEN = 16        # assumption: 1-16 characters (to be confirmed with the lecturer)
MAX_VALUE_LEN = 4080    # assumption: characters, not bytes (to be confirmed with the lecturer)
MAX_LINE_LEN = 4200     # without the line ending; "SET " + 16 + " " + 4080 = 4101, plus a margin
MAX_PORT = 65535        # the largest value a TCP port can have
ENCODING = "utf-8"      # must be used explicitly on both sides (the Windows default is cp1254)

# Command names
CMD_SET = "SET"
CMD_GET = "GET"
CMD_STATS = "STATS"
CMD_REPL = "REPL"       # Level 2: primary -> backup (copying)
CMD_SYNC = "SYNC"       # Level 2: backup -> primary (ask for the whole store)
CMD_PING = "PING"       # Level 5: heartbeat, "PING <port>"
CMD_VOTE = "VOTE"       # Level 5: a candidate asks for a vote, "VOTE <term> <port>"
CMD_LEAD = "LEAD"       # Level 5: leader heartbeat, "LEAD <term> <port>"
CMD_VIEW = "VIEW"       # Level 5: the leader's membership decision, "VIEW <view_id> <port,port,...>"
CMD_LEADER = "LEADER"   # Level 5: "who is the leader now?" (demo, tests, measurements)

# Answers
RESP_OK = "OK"
RESP_NOT_FOUND = "NOT_FOUND"
RESP_VALUE = "VALUE"
RESP_STATS = "STATS"
RESP_ENTRY = "ENTRY"    # Level 2: every record line in the SYNC answer
RESP_END = "END"        # Level 2: last line of the SYNC answer
RESP_PONG = "PONG"          # Level 5: answer to PING
RESP_VOTE_OK = "VOTE_OK"    # Level 5: "VOTE_OK <term>" (vote granted)
RESP_VOTE_NO = "VOTE_NO"    # Level 5: "VOTE_NO <term>" (vote not granted)
RESP_LEADER = "LEADER"      # Level 5: "LEADER <term> <port>" or "LEADER NONE <term>"
LEADER_NONE = "NONE"        # Level 5: "leader unknown" in the LEADER answer

# Error codes (sent in the answer line with the prefix "ERR ")
ERR_KEY = "ERR KEY"
ERR_VALUE = "ERR VALUE"
ERR_FULL = "ERR FULL"
ERR_UNKNOWN = "ERR UNKNOWN"
ERR_NOT_PRIMARY = "ERR NOT_PRIMARY"   # Level 2: sent as "ERR NOT_PRIMARY <port>"
ERR_WRONG_NODE = "ERR WRONG_NODE"     # Level 3: sent as "ERR WRONG_NODE <port>"
# Level 4: a restarting server gives this answer to a client's SET/GET while it pulls data from
# the other servers (SYNC). It has NO argument (exactly this text): the client goes to the key's other copy.
# Why is it needed? The server starts empty; answering NOT_FOUND to a GET before recovery is finished
# would be a lie (the key exists, it just has not arrived yet).
ERR_SYNCING = "ERR SYNCING"

# Level 5 (protocol 1.4): a LEAD with an old term or a VIEW with an old view_id.
# Always sent with a number: "ERR STALE <term>" or "ERR STALE <view_id>".
# The number is the current value of the server that answers; so the sender learns that it is behind
# and by how much (in Raft an old leader sees the higher term and becomes a follower).
ERR_STALE = "ERR STALE"


class LineTooLongError(Exception):
    """The line read exceeds MAX_LINE_LEN. The server sends ERR VALUE and closes the connection."""


# ---------------------------------------------------------------------------
# Validation
# ---------------------------------------------------------------------------

def validate_key(key: Optional[str]) -> Optional[str]:
    """Returns None if the key is valid, otherwise the error code (ERR_KEY)."""
    if not key:                          # None or empty string
        return ERR_KEY
    if len(key) > MAX_KEY_LEN:
        return ERR_KEY
    # isspace() covers space, tab, \r, \n and Unicode whitespace characters
    if any(ch.isspace() for ch in key):
        return ERR_KEY
    return None


def validate_value(value: Optional[str]) -> Optional[str]:
    """Returns None if the value is valid, otherwise the error code (ERR_VALUE)."""
    if not value:                        # None or empty string
        return ERR_VALUE
    if len(value) > MAX_VALUE_LEN:
        return ERR_VALUE
    if "\n" in value:                    # normally impossible (it ends the line), but a defensive check
        return ERR_VALUE
    return None


def _parse_positive_int(text: str, upper: Optional[int] = None) -> Optional[int]:
    """Strict integer parser: the ONE place for seq and port fields (Level 2).

    Valid: only ASCII digits, value >= 1 (and <= upper if upper is given).
    Invalid (all return None): empty text, sign ("+7", "-1"), whitespace (" 7"),
    underscore ("1_000"), decimal ("7.0"), non-ASCII digits ("٧").
    Leading zeros are accepted ("007" -> 7); this is a deliberate tolerance.

    Why is int() not enough? int("+7"), int(" 7 "), int("1_000") and int("٧") all work
    in Python. At the protocol boundary (data from the network) we do not want to be
    that lax: a message should have exactly one valid spelling.

    Why is isdigit() not enough? "٧".isdigit() is True as well. The check that works
    is isascii() and isdigit() together.
    """
    if not (text.isascii() and text.isdigit()):   # isdigit() returns False for the empty text
        return None
    number = int(text)                   # safe now: only ASCII digits
    if number < 1:
        return None
    if upper is not None and number > upper:
        return None
    return number


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class Request:
    """A parsed client request.

    If error is set, the request is invalid and error is sent directly as the answer;
    the other fields are then ignored.

    seq (REPL) and port (SYNC) were added in Level 2. Their defaults are None, so the
    Request(...) calls from Level 1 work unchanged. New fields were added at the end
    so that positional use does not break.
    """
    cmd: Optional[str] = None
    key: Optional[str] = None
    value: Optional[str] = None
    error: Optional[str] = None
    seq: Optional[int] = None
    port: Optional[int] = None
    # Level 5 (protocol 1.4). Again at the end and with defaults: old calls work unchanged.
    term: Optional[int] = None                  # VOTE, LEAD
    view_id: Optional[int] = None               # VIEW
    members: Optional[tuple] = None             # VIEW: ports in the order given (tuple: immutable in a frozen class)

    @property
    def ok(self) -> bool:
        return self.error is None


def parse_line(line: str) -> Request:
    """Parses one protocol line. Never raises, always returns a Request.

    Order of checks (docs/protokol.md, sections 3 and 5.2.1):
        SET:  command -> key -> value
        REPL: command -> seq -> key -> value
        SYNC: command -> port
        PING: command -> port                     (Level 5)
        VOTE, LEAD: command -> term -> port       (Level 5)
        VIEW: command -> view_id -> member list   (Level 5)
        LEADER: no arguments                      (Level 5)
    The line length is checked in read_line(), not here.
    The capacity check (ERR FULL) is the Store's job.
    """
    # Only line-ending characters are removed; whitespace in the value is kept
    line = line.rstrip("\r\n")
    if not line:
        return Request(error=ERR_UNKNOWN) # an empty line is invalid

    # At most 3 parts: the first two are single words (command and key), everything else is the value
    parts = line.split(" ", 2)
    cmd = parts[0].upper()

    if cmd == CMD_STATS:
        # STATS takes no argument, so it must be a single part after splitting; extra arguments -> ERR UNKNOWN
        if len(parts) != 1:
            return Request(error=ERR_UNKNOWN)
        return Request(cmd=CMD_STATS)

    if cmd == CMD_GET:
        # "GET" -> no key; "GET k1 extra" -> a key cannot contain spaces; both are ERR KEY
        if len(parts) != 2:
            return Request(error=ERR_KEY)
        key = parts[1]
        err = validate_key(key)
        if err:
            return Request(error=err)
        return Request(cmd=CMD_GET, key=key)

    if cmd == CMD_SET:
        key = parts[1] if len(parts) >= 2 else None
        value = parts[2] if len(parts) == 3 else None
        # The key is checked first, then the value
        err = validate_key(key) or validate_value(value)
        if err:
            return Request(error=err)
        return Request(cmd=CMD_SET, key=key, value=value)

    if cmd == CMD_REPL:
        # "REPL <seq> <key> <value>": split into 4 parts here (the value may contain spaces).
        # The split(" ", 2) above would leave the value inside "seq key value", so we split again.
        rparts = line.split(" ", 3)
        seq = _parse_positive_int(rparts[1]) if len(rparts) >= 2 else None
        if seq is None:
            # seq missing or not a number: ERR UNKNOWN in the protocol (docs/protokol.md 5.2.1)
            return Request(error=ERR_UNKNOWN)
        key = rparts[2] if len(rparts) >= 3 else None
        value = rparts[3] if len(rparts) == 4 else None
        # Data from the network is validated before it enters the store: validate_* is reused, the rule is not copied
        err = validate_key(key) or validate_value(value)
        if err:
            return Request(error=err)
        return Request(cmd=CMD_REPL, seq=seq, key=key, value=value)

    if cmd == CMD_SYNC:
        # Exactly "SYNC <port>": SYNC without an argument (version 1.0) and extra arguments are invalid.
        # "SYNC 5001 " (trailing space) also gives 3 parts and is rejected: deliberate strictness.
        if len(parts) != 2:
            return Request(error=ERR_UNKNOWN)
        port = _parse_positive_int(parts[1], upper=MAX_PORT)
        if port is None:
            return Request(error=ERR_UNKNOWN)
        return Request(cmd=CMD_SYNC, port=port)

    if cmd in _LEVEL5_COMMANDS:
        return _parse_level5(cmd, line)

    return Request(error=ERR_UNKNOWN)


# ---------------------------------------------------------------------------
# Level 5 (protocol 1.4): heartbeat, election and view messages between servers
# ---------------------------------------------------------------------------

_LEVEL5_COMMANDS = (CMD_PING, CMD_VOTE, CMD_LEAD, CMD_VIEW, CMD_LEADER)


def _parse_level5(cmd: str, line: str) -> Request:
    """Parses PING / VOTE / LEAD / VIEW / LEADER lines.

    These messages have no value, so every part is a single word. The line is therefore split
    with split(" ") (unlimited) and the number of parts must be EXACTLY as expected: extra
    arguments, missing arguments, double spaces and trailing spaces are invalid (the same
    deliberate strictness as for SYNC).
    Every error is ERR UNKNOWN: these are messages between servers, not client commands; a wrong
    format is a programming error and needs no detailed code like KEY/VALUE.
    Numbers (term, view_id, port) are read with _parse_positive_int, i.e. with the same rule as
    the port in SYNC.
    """
    parts = line.split(" ")

    if cmd == CMD_LEADER:
        if len(parts) != 1:
            return Request(error=ERR_UNKNOWN)
        return Request(cmd=CMD_LEADER)

    if cmd == CMD_PING:
        if len(parts) != 2:
            return Request(error=ERR_UNKNOWN)
        port = _parse_positive_int(parts[1], upper=MAX_PORT)
        if port is None:
            return Request(error=ERR_UNKNOWN)
        return Request(cmd=CMD_PING, port=port)

    if cmd in (CMD_VOTE, CMD_LEAD):
        # Order of checks: term, then port (the "number first, then the rest" logic of REPL)
        if len(parts) != 3:
            return Request(error=ERR_UNKNOWN)
        term = _parse_positive_int(parts[1])    # term >= 1: the initial 0 is never sent
        port = _parse_positive_int(parts[2], upper=MAX_PORT)
        if term is None or port is None:
            return Request(error=ERR_UNKNOWN)
        return Request(cmd=cmd, term=term, port=port)

    # CMD_VIEW
    if len(parts) != 3:
        return Request(error=ERR_UNKNOWN)
    view_id = _parse_positive_int(parts[1])     # view_id >= 1: the initial view (0) is never sent
    members = _parse_members(parts[2])
    if view_id is None or members is None:
        return Request(error=ERR_UNKNOWN)
    return Request(cmd=CMD_VIEW, view_id=view_id, members=members)


def _parse_members(text: str) -> Optional[tuple]:
    """'5000,5001,5002' -> (5000, 5001, 5002); None if invalid.

    Rules: at least one port; separated by commas, no spaces next to the commas; no empty
    element ("5000,,5001", "5000," are invalid); every element is a valid port (1..65535);
    no port twice (a server cannot be in a view twice; the ring would raise ValueError too).
    The order is kept: returned in the order it was sent (even though the meaning is an
    unordered set, the side that compares and logs decides).
    """
    items = text.split(",")
    ports = []
    for item in items:
        port = _parse_positive_int(item, upper=MAX_PORT)
        if port is None:                        # an empty element is caught here as well ("" -> None)
            return None
        ports.append(port)
    if len(set(ports)) != len(ports):
        return None
    return tuple(ports)


# ---------------------------------------------------------------------------
# Framing
# ---------------------------------------------------------------------------

def read_line(stream: TextIO) -> Optional[str]:
    """Reads one line from the stream and removes the line-ending characters.

    The stream is obtained from the socket like this:
        conn.makefile("r", encoding=ENCODING, newline="\\n")
    Thanks to newline="\\n", \\r is not translated and lines are split only at \\n.

    Returns:
        str  -> the line read (without \\r\\n at the end)
        None -> the other side closed the connection (EOF)
    Raises:
        LineTooLongError -> the line exceeds MAX_LINE_LEN

    TCP carries a byte stream, not messages: a single recv() can return half a line or
    several lines. readline() solves this by buffering.
    """
    # +2: leave room for a possible \r\n at the end of the line
    limit = MAX_LINE_LEN + 2
    raw = stream.readline(limit)
    if raw == "":
        return None                       # EOF

    if not raw.endswith("\n") and len(raw) >= limit:
        # The limit is reached but the line has not ended: the line is too long
        raise LineTooLongError()

    line = raw.rstrip("\r\n")
    if len(line) > MAX_LINE_LEN:
        raise LineTooLongError()
    # Note: a last line that ends without \n (the other side closed without sending \n) is accepted
    return line


def encode_line(text: str) -> bytes:
    """Turns an answer/request line into the bytes to send (\\n is appended).

    Use socket.sendall(), not socket.send(), for sending.
    """
    return (text + "\n").encode(ENCODING)


# ---------------------------------------------------------------------------
# Formatting answers (helpers)
# ---------------------------------------------------------------------------

def format_value(value: str) -> str:
    """Successful GET answer: 'VALUE <value>'."""
    return f"{RESP_VALUE} {value}"


def format_stats(count: int) -> str:
    """STATS answer: 'STATS <number>'."""
    return f"{RESP_STATS} {count}"


# ---------------------------------------------------------------------------
# Level 2: copy and SYNC messages (docs/protokol.md, section 5)
# The format_* and parse_* pairs are inverses of each other; round-trip tests check this.
# ---------------------------------------------------------------------------

def format_repl(seq: int, key: str, value: str) -> str:
    """Copy line primary -> backup: 'REPL 7 k1 hello world'."""
    return f"{CMD_REPL} {seq} {key} {value}"


def format_sync(port: int) -> str:
    """SYNC request backup -> primary: 'SYNC 5001' (port: the port the requesting backup listens on)."""
    return f"{CMD_SYNC} {port}"


def format_entry(seq: int, key: str, value: str) -> str:
    """A record line in the SYNC answer: 'ENTRY 7 k1 hello world'."""
    return f"{RESP_ENTRY} {seq} {key} {value}"


def parse_entry(line: str) -> Optional[tuple]:
    """Turns an 'ENTRY <seq> <key> <value>' line into a (seq, key, value) triple.

    Returns:
        (seq, key, value)  a valid ENTRY line
        None               if the line is "END" OR broken

    CAUTION: "END" and "broken line" both return None, so this function cannot tell them
    apart. The caller (pull_sync) must first check `line == RESP_END`, then call
    parse_entry and treat None as "broken line".

    Since the data comes from the network, key and value are validated with validate_* again:
    a broken primary must not be able to write an invalid record into the backup's store.
    """
    parts = line.split(" ", 3)           # ENTRY, seq, key, value (the value may contain spaces)
    if len(parts) != 4 or parts[0] != RESP_ENTRY:
        return None
    seq = _parse_positive_int(parts[1])
    if seq is None:
        return None
    key, value = parts[2], parts[3]
    if validate_key(key) or validate_value(value):
        return None
    return seq, key, value


def format_not_primary(port: int) -> str:
    """A backup's answer to a client SET: 'ERR NOT_PRIMARY 5000'."""
    return f"{ERR_NOT_PRIMARY} {port}"


def _parse_err_port(response: str, code: str) -> Optional[int]:
    """Shared by parse_not_primary and parse_wrong_node: '<code> <port>' -> port, else None.

    Both redirect messages have the same shape ("ERR <NAME> <port>"), so the strict rules
    live here, once. The match is exact: the code, ONE space, then only ASCII digits
    (_parse_positive_int), and the number must be a valid TCP port (1..MAX_PORT).
    Anything else returns None: a client must never be sent to a wrong or made-up port.
    """
    prefix = code + " "
    if not response.startswith(prefix):
        return None
    return _parse_positive_int(response[len(prefix):], upper=MAX_PORT)


def parse_not_primary(response: str) -> Optional[int]:
    """Extracts the port from an 'ERR NOT_PRIMARY <port>' answer; None for any other answer.

    "ERR NOT_PRIMARY" (no port), "ERR NOT_PRIMARY abc" and answers with a port outside
    1..65535 also return None: the client must not be redirected to a wrong port.
    """
    return _parse_err_port(response, ERR_NOT_PRIMARY)


def format_wrong_node(port: int) -> str:
    """Level 3: a server's answer to a SET/GET for a key it does not own: 'ERR WRONG_NODE 5001'.

    <port> is the port of the server that DOES own the key (same host as the answering server).
    """
    return f"{ERR_WRONG_NODE} {port}"


def parse_wrong_node(response: str) -> Optional[int]:
    """'ERR WRONG_NODE <port>' -> the port (5001); None for any other response.

    Also None for a missing port, a non-numeric port, a port outside 1..65535 and extra text
    after the port. ERR NOT_PRIMARY is NOT a WRONG_NODE: the two redirects mean different
    things (Level 2 role vs Level 3 ownership) and must never be mixed up.
    """
    return _parse_err_port(response, ERR_WRONG_NODE)


# ---------------------------------------------------------------------------
# Level 5 (protocol 1.4): message and answer formats
# ---------------------------------------------------------------------------
# Rule: the output of every format_* function can be read back exactly by parse_line (requests)
# or the matching parse_* function (answers); the tests check this as a round trip.

def format_ping(port: int) -> str:
    """Heartbeat request: 'PING 5000' (<port>: the port the sender listens on)."""
    return f"{CMD_PING} {port}"


def format_vote(term: int, port: int) -> str:
    """Vote request: 'VOTE 3 5001' (candidate 5001 asks for a vote for term 3)."""
    return f"{CMD_VOTE} {term} {port}"


def format_lead(term: int, port: int) -> str:
    """Leader heartbeat: 'LEAD 3 5001' (5001 is the leader of term 3)."""
    return f"{CMD_LEAD} {term} {port}"


def format_view(view_id: int, members) -> str:
    """Membership decision: 'VIEW 3001 5000,5002'. members: list of ports (must not be empty)."""
    if not members:
        raise ValueError("a view needs at least one member")
    return f"{CMD_VIEW} {view_id} " + ",".join(str(p) for p in members)


def format_vote_reply(granted: bool, term: int) -> str:
    """VOTE answer: 'VOTE_OK 3' or 'VOTE_NO 4' (term: the CURRENT term of the server that answers)."""
    return f"{RESP_VOTE_OK if granted else RESP_VOTE_NO} {term}"


def parse_vote_reply(response: str) -> Optional[tuple]:
    """'VOTE_OK 3' -> (True, 3); 'VOTE_NO 4' -> (False, 4); anything else -> None.

    None means the candidate counts "no vote": a broken or unexpected answer is never counted as a vote.
    """
    for word, granted in ((RESP_VOTE_OK, True), (RESP_VOTE_NO, False)):
        term = _parse_word_number(response, word)
        if term is not None:
            return granted, term
    return None


def format_lead_reply(accepted: bool, term: int) -> str:
    """LEAD answer: 'OK 3' (accepted) or 'ERR STALE 4' (the sender's term is old; 4 is the current term)."""
    return f"{RESP_OK} {term}" if accepted else format_stale(term)


def parse_lead_reply(response: str) -> Optional[tuple]:
    """'OK 3' -> (True, 3); 'ERR STALE 4' -> (False, 4); anything else -> None."""
    term = _parse_word_number(response, RESP_OK)
    if term is not None:
        return True, term
    term = parse_stale(response)
    if term is not None:
        return False, term
    return None


def format_stale(number: int) -> str:
    """'ERR STALE 4': answer to LEAD (number = current term) or to VIEW (number = current view_id)."""
    return f"{ERR_STALE} {number}"


def parse_stale(response: str) -> Optional[int]:
    """'ERR STALE <number>' -> number; anything else -> None.

    The same strict rule as ERR NOT_PRIMARY / ERR WRONG_NODE (like _parse_err_port), but the number
    is not a port, so there is no upper limit.
    """
    prefix = ERR_STALE + " "
    if not response.startswith(prefix):
        return None
    return _parse_positive_int(response[len(prefix):])


def format_leader(term: int, port: Optional[int]) -> str:
    """LEADER answer: 'LEADER 3 5001', or 'LEADER NONE 3' if the leader is unknown.

    term can be 0 (if asked right away before any election); so >= 0 is accepted here.
    """
    if port is None:
        return f"{RESP_LEADER} {LEADER_NONE} {term}"
    return f"{RESP_LEADER} {term} {port}"


def parse_leader(response: str) -> Optional[tuple]:
    """'LEADER 3 5001' -> (3, 5001); 'LEADER NONE 3' -> (3, None); anything else -> None."""
    parts = response.split(" ")
    if len(parts) != 3 or parts[0] != RESP_LEADER:
        return None
    if parts[1] == LEADER_NONE:
        term = _parse_non_negative_int(parts[2])
        return None if term is None else (term, None)
    term = _parse_non_negative_int(parts[1])
    port = _parse_positive_int(parts[2], upper=MAX_PORT)
    if term is None or port is None:
        return None
    return term, port


def _parse_word_number(response: str, word: str) -> Optional[int]:
    """'<word> <number>' -> number (>= 1); None if it does not match exactly. 'OK' alone returns None."""
    prefix = word + " "
    if not response.startswith(prefix):
        return None
    return _parse_positive_int(response[len(prefix):])


def _parse_non_negative_int(text: str) -> Optional[int]:
    """Same strictness as _parse_positive_int, but 0 is valid too (for the term in the LEADER answer)."""
    if text == "0":
        return 0
    return _parse_positive_int(text)
