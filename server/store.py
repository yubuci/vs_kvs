import threading

from common.protocol import MAX_KEYS, validate_key, validate_value, ERR_FULL


class Store:
    """In-memory key-value store, safe to share between threads.

    Each key maps to a (value, seq) pair. seq numbers the writes; replicas use it to
    tell which write is newer (a REPL or SYNC entry is applied only if its seq is larger).

    Numbering (Level 4): a Lamport clock. Every local write does clock += 1 and gets
        seq = clock * stride + node_index
    and every seq seen in apply_replicated() moves the clock forward to at least seq // stride.
    So a write made after seeing another server's write always gets a larger seq, and two
    servers with different node_index never produce the same seq.

    stride=1, node_index=0 (the default) gives 1, 2, 3, ...: exactly the Level 1-3 behaviour.
    Level 4 uses stride=16 and node_index = the server's position in the server list (0..15).
    """

    def __init__(self, node_index=0, stride=1):
        if stride < 1 or not 0 <= node_index < stride:
            raise ValueError(f"need stride >= 1 and 0 <= node_index < stride, got {node_index}, {stride}")
        self._data = {}                  # key -> (value, seq)
        self._lock = threading.Lock()    # protects _data and _clock
        self._max_keys = MAX_KEYS
        self._clock = 0                  # Lamport clock: last value used or seen
        self._node_index = node_index
        self._stride = stride

    def _next_seq(self):
        """Advance the clock and return the next seq of this server. Call only under the lock."""
        self._clock += 1
        return self._clock * self._stride + self._node_index

    def set(self, key, value):
        """Store value under key and assign it a new sequence number.

        Returns (err, seq):
            (None, seq)     success; seq is the number assigned to this write
            (ERR_..., None) failure (ERR KEY, ERR VALUE or ERR FULL); nothing was written
        """
        err, seq, _created = self.set_ex(key, value)
        return err, seq

    def set_ex(self, key, value):
        """Like set(), but also says whether this write created the key (Level 4 needs it for rollback).

        Returns (err, seq, created):
            (None, seq, True)       success, the key is new
            (None, seq, False)      success, an existing key was updated
            (ERR_..., None, False)  failure; nothing was written
        """
        # Validation does not touch shared state, so it runs outside the lock
        err = validate_key(key) or validate_value(value)
        if err:
            return err, None, False

        with self._lock:
            created = key not in self._data
            # The limit applies to NEW keys only; an existing key can be updated when full
            if created and len(self._data) >= self._max_keys:
                return ERR_FULL, None, False
            # Check, numbering and write happen under one lock: no two writes share a seq
            seq = self._next_seq()
            self._data[key] = (value, seq)
            return None, seq, created

    def apply_replicated(self, key, value, seq):
        """Apply a write that was numbered by another server (REPL or SYNC).

        Unlike set(), this does not generate a sequence number; it stores the
        one it is given. The write is applied only if seq is greater than the
        seq already stored for this key, so an old or duplicated message can
        never overwrite newer data.

        In every case the Lamport clock moves forward to at least seq // stride:
        this server has now seen that write, so its own next write must be newer.

        Returns:
            None      applied, or ignored because it was not newer
            ERR_FULL  the key is new and the store is full; nothing was written
        """
        with self._lock:
            # Lamport rule: clock = max(clock, the clock part of the seq we just saw)
            self._clock = max(self._clock, seq // self._stride)

            entry = self._data.get(key)
            if entry is not None:
                _value, stored_seq = entry
                # >= (not >): the same message may arrive twice (REPL and SYNC,
                # or a retried REPL); applying it again must change nothing
                if stored_seq >= seq:
                    return None
            # The limit applies to NEW keys only, same rule as in set()
            if key not in self._data and len(self._data) >= self._max_keys:
                return ERR_FULL

            self._data[key] = (value, seq)
            return None

    def remove_if_seq(self, key, seq):
        """Delete the key only if it still carries exactly this seq (Level 4 rollback).

        Returns True if it was deleted. If another, newer write reached the key in the
        meantime, its seq differs and nothing is deleted: a rollback must never undo
        somebody else's write.
        """
        with self._lock:
            entry = self._data.get(key)
            if entry is None or entry[1] != seq:
                return False
            del self._data[key]
            return True

    def get(self, key):
        """Return the value stored under key, or None if the key does not exist."""
        with self._lock:
            entry = self._data.get(key)
            if entry is None:
                return None
            value, _seq = entry
            return value

    def count(self):
        """Return the number of stored keys."""
        with self._lock:
            return len(self._data)

    def snapshot(self):
        """Return a copy of the store as a list of (seq, key, value), ordered by seq.

        A copy is returned so the caller can iterate without holding the lock
        (used by SYNC and, later, for saving to disk).
        """
        with self._lock:
            entries = [(seq, key, value) for key, (value, seq) in self._data.items()]
        entries.sort()
        return entries