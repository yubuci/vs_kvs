"""
SYNC: a backup that fell behind or restarted pulls the whole store from the primary.

Two sides:
    serve_sync()          primary side; server.py calls it when "SYNC <port>" arrives
    pull_sync()           backup side; server.py calls it once when the backup starts
    recover_from_peers()  Level 4: a restarting server pulls from ALL other servers

In Level 4 (Level 4 plan, 3.8) there is no primary: every key has two owners and the keys of a
restarting server are spread over two different servers. So every server answers SYNC, but only
sends the keys the requesting server owns (the want parameter of serve_sync). This way the
requesting server does not fill up with other servers' keys.

Message flow (docs/protokol.md, section 5):
    backup  -> primary : SYNC 5001
    primary -> backup  : ENTRY <seq> <key> <value>   (one line per record)
                         ...
                         END

Why the seq is sent along: the backup applies every record with store.apply_replicated(), and
that function only writes a newer seq. So a newer value for the same key that arrived with REPL
during the SYNC is not overwritten by the older snapshot.
"""

import logging
import socket
import threading

from common.protocol import (
    ENCODING, RESP_END,
    LineTooLongError, encode_line, format_entry, format_sync, parse_entry, read_line,
)

log = logging.getLogger("sync")

PULL_TIMEOUT = 5.0   # seconds; timeout for connecting and for every line (plenty for 256 records)


# ---------------------------------------------------------------------------
# Primary side
# ---------------------------------------------------------------------------

def serve_sync(conn, store, replicator, backup_host, backup_port, want=None):
    """Sends the whole store (or the part selected by want) to a backup.
    Returns the number of records sent.

    conn         the backup's connection (the socket in handle_client)
    store        the primary's Store
    replicator   the primary's Replicator; can be None on a server without a role
    backup_host  the backup's address (where the connection came from, e.g. "127.0.0.1")
    backup_port  the port the backup LISTENS on (the number in the SYNC line; not the source port of the connection)
    want         Level 4: key -> bool. Only keys for which it returns True are sent
                 (is the requesting server one of the owners of that key?). None: all (Level 2).

    THE ORDER MATTERS:
      1) mark_alive  -> every SET from now on also goes to the backup with REPL
      2) snapshot    -> every SET before this moment is in the snapshot
    So no SET can slip through between the two. In the opposite order, SETs between snapshot
    and mark_alive would be neither in the snapshot nor sent with REPL.
    With this order some records may arrive twice (both in the snapshot and with REPL);
    this is harmless because apply_replicated does not apply the same seq a second time.

    Network errors (the backup broke the connection) are passed up; handle_client already
    catches them and closes the connection.
    """
    if replicator is not None:
        replicator.mark_alive(backup_host, backup_port)
        # mark_alive silently ignores a backup it does not know. The backup then never gets
        # a REPL and falls behind unnoticed; at least make it visible in the log.
        if (backup_host, backup_port) not in replicator.status():
            log.warning("SYNC: %s:%s is not in the --peers list; it will not get REPL "
                        "(the address may be written differently, e.g. localhost / 127.0.0.1)",
                        backup_host, backup_port)

    entries = store.snapshot()            # a copy: can be iterated without holding the lock
    if want is not None:
        # The filter comes AFTER the snapshot: the order rule (mark_alive first, then snapshot) is unchanged
        entries = [(seq, key, value) for seq, key, value in entries if want(key)]

    # All lines are sent at once: 256 records x at most ~4 KB = ~1 MB.
    # sendall line by line would work too; one piece means fewer system calls.
    payload = b"".join(encode_line(format_entry(seq, key, value)) for seq, key, value in entries)
    payload += encode_line(RESP_END)
    conn.sendall(payload)

    log.info("SYNC: %s records sent -> %s:%s", len(entries), backup_host, backup_port)
    return len(entries)


# ---------------------------------------------------------------------------
# Backup side
# ---------------------------------------------------------------------------

def pull_sync(primary_host, primary_port, my_port, store, timeout=PULL_TIMEOUT):
    """Pulls the whole store from the primary and applies it to store. Returns the number of records received.

    my_port  the port this backup listens on; the primary recognizes it by this port and marks it "alive" again

    Never raises: if the primary cannot be reached, the connection breaks halfway or an unexpected
    answer comes, it logs a warning and returns the number of records applied so far.
    The backup must keep starting in that case too (sync_from_primary in server.py).

    Records are applied as they arrive (not all awaited). If the connection breaks halfway, the
    applied records stay; this is safe because each one is a real write on the primary, and the
    next SYNC fills in what is missing.
    """
    applied = _pull(primary_host, primary_port, my_port, store, timeout)
    return 0 if applied is None else applied


def _pull(primary_host, primary_port, my_port, store, timeout):
    """The actual work of pull_sync. One difference: returns None instead of 0 if the other side cannot be reached at all.

    So that recover_from_peers can tell "that peer was down" from "that peer had no keys of mine"
    (0 records arrive in both cases, but they mean different things).
    """
    applied = 0       # a valid record that was written to the store or skipped because it is newer
    skipped = 0       # a record that could not be applied because of a broken line or ERR FULL

    try:
        sock = socket.create_connection((primary_host, primary_port), timeout=timeout)
    except OSError as e:
        log.warning("SYNC: %s:%s not reachable (%s)", primary_host, primary_port, e)
        return None

    try:
        reader = sock.makefile("r", encoding=ENCODING, newline="\n")
        sock.sendall(encode_line(format_sync(my_port)))

        while True:
            line = read_line(reader)
            if line is None:
                log.warning("SYNC: the primary closed the connection without sending END (%s records received)", applied)
                break
            if line == RESP_END:
                break                                   # normal end
            if line.startswith("ERR"):
                # E.g. "ERR UNKNOWN": the other server does not know SYNC or is not the primary
                log.warning("SYNC: the primary returned an error: %r", line)
                break

            # CAUTION: parse_entry returns None both for "END" and for a broken line;
            # END was handled above, so None here only means "broken line".
            entry = parse_entry(line)
            if entry is None:
                log.warning("SYNC: broken line skipped: %r", line[:80])
                skipped += 1
                continue

            seq, key, value = entry
            err = store.apply_replicated(key, value, seq)
            if err:
                # Only ERR FULL is possible: the backup has keys the primary does not have
                log.warning("SYNC: %s could not be applied (%s)", key, err)
                skipped += 1
                continue
            applied += 1

    except socket.timeout:
        log.warning("SYNC: the primary did not answer within %g s (%s records received)", timeout, applied)
    except (OSError, LineTooLongError, UnicodeDecodeError) as e:
        log.warning("SYNC: connection error (%s); %s records received", e, applied)
    finally:
        sock.close()

    if skipped:
        log.warning("SYNC: %s records could not be applied", skipped)
    return applied


# ---------------------------------------------------------------------------
# Level 4: recovery from several sources
# ---------------------------------------------------------------------------

def recover_from_peers(peers, my_port, store, timeout=PULL_TIMEOUT):
    """A restarting server pulls its own keys from all other servers.

    peers    list of (host, port): all servers in the cluster EXCEPT itself
    my_port  the port this server listens on (with this port from the SYNC line, every peer
             computes which keys the requesting server owns)

    Returns: {(host, port): number of records received, or None (that peer was not reachable)}

    Never raises. An unreachable peer is skipped: it may be down at that moment, and with N = 2
    the other copy of every key is on another peer after a single failure.

    The peers are asked IN PARALLEL: on Windows connecting to a closed port takes ~2 s; asked one
    after another, every dead peer would make the recovery (and the ERR SYNCING time) that much longer.
    The Store is thread-safe, so records arriving from two peers at once are no problem; if the same
    key comes from two peers, apply_replicated keeps the larger seq (thanks to the Lamport clock this
    is the write that is really newer).
    """
    results = {}
    lock = threading.Lock()

    def worker(host, port):
        try:
            count = _pull(host, port, my_port, store, timeout)
        except Exception:                 # _pull should not raise; still, recovery must not stop because of a single peer
            log.exception("SYNC: unexpected error with %s:%s", host, port)
            count = None
        with lock:
            results[(host, port)] = count

    threads = [threading.Thread(target=worker, args=peer, daemon=True) for peer in peers]
    for th in threads:
        th.start()
    for th in threads:
        th.join()

    reached = sum(1 for c in results.values() if c is not None)
    total = sum(c for c in results.values() if c is not None)
    log.info("recovery: %s/%s peers reached, %s records received", reached, len(peers), total)
    return results
