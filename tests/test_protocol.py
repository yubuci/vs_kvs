"""Unit tests for common/protocol.py.

Run (from the repository root):
    python -m unittest tests.test_protocol -v
"""

import io
import unittest

from common.protocol import (
    CMD_GET, CMD_SET, CMD_STATS, ERR_KEY, ERR_UNKNOWN, ERR_VALUE,
    MAX_KEY_LEN, MAX_LINE_LEN, MAX_VALUE_LEN,
    LineTooLongError, encode_line, format_stats, format_value,
    parse_line, read_line, validate_key, validate_value,
    # Level 2
    CMD_REPL, CMD_SYNC, ERR_NOT_PRIMARY, MAX_PORT, RESP_END,
    _parse_positive_int, format_entry, format_not_primary, format_repl, format_sync,
    parse_entry, parse_not_primary,
    # Level 3
    ERR_WRONG_NODE, format_wrong_node, parse_wrong_node,
    # Level 4
    ERR_FULL, ERR_SYNCING,
    # Level 5
    CMD_LEAD, CMD_LEADER, CMD_PING, CMD_VIEW, CMD_VOTE, ERR_STALE, RESP_OK, RESP_PONG,
    format_lead, format_lead_reply, format_leader, format_ping, format_stale, format_view,
    format_vote, format_vote_reply, parse_lead_reply, parse_leader, parse_stale, parse_vote_reply,
)


class TestValidateKey(unittest.TestCase):
    def test_valid(self):
        self.assertIsNone(validate_key("k1"))
        self.assertIsNone(validate_key("a" * MAX_KEY_LEN))   # exactly 16
        self.assertIsNone(validate_key("şehirçğü"))           # non-ASCII (Turkish) characters

    def test_invalid(self):
        self.assertEqual(validate_key(None), ERR_KEY)
        self.assertEqual(validate_key(""), ERR_KEY)
        self.assertEqual(validate_key("a" * (MAX_KEY_LEN + 1)), ERR_KEY)  # 17
        for k in ["a b", "a\tb", "a\rb", "a\nb"]:
            self.assertEqual(validate_key(k), ERR_KEY, repr(k))


class TestValidateValue(unittest.TestCase):
    def test_valid(self):
        self.assertIsNone(validate_value("x"))
        self.assertIsNone(validate_value("x" * MAX_VALUE_LEN))  # exactly 4080
        self.assertIsNone(validate_value("hello world "))      # spaces are allowed

    def test_invalid(self):
        self.assertEqual(validate_value(None), ERR_VALUE)
        self.assertEqual(validate_value(""), ERR_VALUE)
        self.assertEqual(validate_value("x" * (MAX_VALUE_LEN + 1)), ERR_VALUE)  # 4081
        self.assertEqual(validate_value("a\nb"), ERR_VALUE)


class TestParseLine(unittest.TestCase):
    def test_set_simple(self):
        r = parse_line("SET k1 hello\n")
        self.assertTrue(r.ok)
        self.assertEqual((r.cmd, r.key, r.value), (CMD_SET, "k1", "hello"))

    def test_set_value_with_spaces(self):
        r = parse_line("SET k1 hello beautiful world")
        self.assertEqual(r.value, "hello beautiful world")

    def test_value_spaces_are_kept(self):
        # The extra space after the separator and the trailing space belong to the value
        r = parse_line("SET k1  two spaces \r\n")
        self.assertEqual(r.value, " two spaces ")

    def test_crlf_is_removed(self):
        r = parse_line("GET k1\r\n")
        self.assertEqual((r.cmd, r.key), (CMD_GET, "k1"))

    def test_lowercase_command_name(self):
        r = parse_line("set k1 v")
        self.assertEqual(r.cmd, CMD_SET)
        r = parse_line("stats")
        self.assertEqual(r.cmd, CMD_STATS)

    def test_key_case_is_kept(self):
        self.assertEqual(parse_line("GET Key1").key, "Key1")

    def test_get(self):
        r = parse_line("GET k1")
        self.assertEqual((r.cmd, r.key, r.value), (CMD_GET, "k1", None))

    def test_stats(self):
        r = parse_line("STATS")
        self.assertTrue(r.ok)
        self.assertEqual(r.cmd, CMD_STATS)

    def test_errors(self):
        # docs/protokol.md, section 3 "missing and extra arguments" + example session
        states = {
            "": ERR_UNKNOWN,
            "\r\n": ERR_UNKNOWN,
            "HELLO": ERR_UNKNOWN,
            "STATS extra": ERR_UNKNOWN,
            "GET": ERR_KEY,
            "GET ": ERR_KEY,
            "GET k1 extra": ERR_KEY,
            "SET": ERR_KEY,
            "SET k1": ERR_VALUE,
            "SET k1 ": ERR_VALUE,                       # empty value
            "SET  k1 v": ERR_KEY,                       # double space -> empty key
            "SET this_key_17_chars x": ERR_KEY,         # 17 characters (from the example session)
            "SET " + "a" * 17: ERR_KEY,                 # no value, but the key is checked first
            "SET k1 " + "x" * (MAX_VALUE_LEN + 1): ERR_VALUE,
        }
        for line, expected in states.items():
            with self.subTest(line=line[:40]):
                r = parse_line(line)
                self.assertFalse(r.ok)
                self.assertEqual(r.error, expected)

    def test_valid_at_the_limit(self):
        r = parse_line("SET " + "a" * MAX_KEY_LEN + " " + "x" * MAX_VALUE_LEN)
        self.assertTrue(r.ok)



class TestReadLine(unittest.TestCase):
    @staticmethod
    def flow(text: str) -> io.StringIO:
        # Same behaviour as the socket's makefile(newline="\n"): \r is not translated
        return io.StringIO(text, newline="\n")

    def test_several_lines(self):
        s = self.flow("SET a 1\nGET a\r\n")
        self.assertEqual(read_line(s), "SET a 1")
        self.assertEqual(read_line(s), "GET a")
        self.assertIsNone(read_line(s))   # EOF

    def test_last_line_without_newline(self):
        self.assertEqual(read_line(self.flow("STATS")), "STATS")

    def test_at_the_limit(self):
        line = "x" * MAX_LINE_LEN
        self.assertEqual(read_line(self.flow(line + "\n")), line)
        self.assertEqual(read_line(self.flow(line + "\r\n")), line)

    def test_too_long(self):
        with self.assertRaises(LineTooLongError):
            read_line(self.flow("x" * (MAX_LINE_LEN + 1) + "\n"))
        with self.assertRaises(LineTooLongError):
            read_line(self.flow("x" * (MAX_LINE_LEN + 50) + "\n"))


class TestFormat(unittest.TestCase):
    def test_encode(self):
        self.assertEqual(encode_line("VALUE çğ"), "VALUE çğ\n".encode("utf-8"))

    def test_format(self):
        self.assertEqual(format_value("a b"), "VALUE a b")
        self.assertEqual(format_stats(3), "STATS 3")


# ---------------------------------------------------------------------------
# Level 2 (protocol version 1.1)
# Decisions: seq = ASCII digits only, >= 1; port = the same rule, <= 65535;
#            REPL order of checks = command, seq, key, value; "SYNC" without argument -> ERR UNKNOWN
# ---------------------------------------------------------------------------

class TestParsePositiveInt(unittest.TestCase):
    """The common parser for seq and port. We test a private (_) function directly because all
    the strict-number rules are collected here: one place, one test class."""

    def test_valid(self):
        self.assertEqual(_parse_positive_int("1"), 1)
        self.assertEqual(_parse_positive_int("42"), 42)
        self.assertEqual(_parse_positive_int("007"), 7)                      # leading zero: deliberate tolerance
        self.assertEqual(_parse_positive_int(str(2**63 - 1)), 2**63 - 1)    # a very large seq is no problem

    def test_invalid(self):
        # int() accepts all of these (or isdigit() returns True); our rule rejects them
        for text in ["", "0", "-1", "+7", " 7", "7 ", "1_000", "abc", "7.0", "٧", "١٢", "²"]:
            with self.subTest(text=text):
                self.assertIsNone(_parse_positive_int(text))

    def test_upper_bound(self):
        self.assertEqual(_parse_positive_int("65535", upper=MAX_PORT), 65535)
        self.assertIsNone(_parse_positive_int("65536", upper=MAX_PORT))


class TestParseLineRepl(unittest.TestCase):
    def test_valid_with_spaced_value(self):
        r = parse_line("REPL 7 k1 hello beautiful world")
        self.assertTrue(r.ok)
        self.assertEqual((r.cmd, r.seq, r.key, r.value), (CMD_REPL, 7, "k1", "hello beautiful world"))
        self.assertIsNone(r.port)

    def test_value_spaces_preserved_and_crlf_removed(self):
        r = parse_line("REPL 7 k1  two spaces \r\n")
        self.assertEqual(r.value, " two spaces ")

    def test_lowercase_command(self):
        self.assertEqual(parse_line("repl 7 k1 v").cmd, CMD_REPL)

    def test_valid_at_limits(self):
        r = parse_line(format_repl(2**63 - 1, "a" * MAX_KEY_LEN, "x" * MAX_VALUE_LEN))
        self.assertTrue(r.ok)
        self.assertEqual(len(r.key), MAX_KEY_LEN)
        self.assertEqual(len(r.value), MAX_VALUE_LEN)

    def test_invalid_seq(self):
        for line in ["REPL 0 k1 v", "REPL -1 k1 v", "REPL abc k1 v", "REPL +7 k1 v",
                     "REPL 1_000 k1 v", "REPL ٧ k1 v", "REPL  k1 v"]:   # last: empty seq
            with self.subTest(line=line):
                r = parse_line(line)
                self.assertFalse(r.ok)
                self.assertEqual(r.error, ERR_UNKNOWN)

    def test_missing_fields(self):
        states = {
            "REPL": ERR_UNKNOWN,         # no seq
            "REPL 7": ERR_KEY,           # no key
            "REPL 7 k1": ERR_VALUE,      # no value
            "REPL 7 k1 ": ERR_VALUE,     # empty value
        }
        for line, expected in states.items():
            with self.subTest(line=line):
                self.assertEqual(parse_line(line).error, expected)

    def test_bad_key(self):
        self.assertEqual(parse_line("REPL 7 " + "a" * (MAX_KEY_LEN + 1) + " v").error, ERR_KEY)

    def test_bad_value(self):
        self.assertEqual(parse_line("REPL 7 k1 " + "x" * (MAX_VALUE_LEN + 1)).error, ERR_VALUE)

    def test_check_order_is_seq_then_key_then_value(self):
        long_key = "a" * (MAX_KEY_LEN + 1)
        self.assertEqual(parse_line("REPL abc " + long_key + " ").error, ERR_UNKNOWN)   # seq before key
        self.assertEqual(parse_line("REPL 7 " + long_key).error, ERR_KEY)               # key before value


class TestParseLineSync(unittest.TestCase):
    def test_valid(self):
        r = parse_line("SYNC 5001")
        self.assertTrue(r.ok)
        self.assertEqual((r.cmd, r.port), (CMD_SYNC, 5001))
        self.assertIsNone(r.seq)

    def test_lowercase_and_port_limits(self):
        self.assertEqual(parse_line("sync 1").port, 1)
        self.assertEqual(parse_line("SYNC 65535").port, 65535)

    def test_invalid_port(self):
        for line in ["SYNC 0", "SYNC 65536", "SYNC abc", "SYNC -1", "SYNC ", "SYNC ٧"]:
            with self.subTest(line=line):
                self.assertEqual(parse_line(line).error, ERR_UNKNOWN)

    def test_bare_sync_and_extra_arguments(self):
        # In version 1.0 "SYNC" was valid; in 1.1 the port is required (deliberate break, documented in protokol.md)
        for line in ["SYNC", "SYNC 5001 extra", "SYNC 5001 "]:
            with self.subTest(line=line):
                self.assertEqual(parse_line(line).error, ERR_UNKNOWN)


class TestLineLength(unittest.TestCase):
    def test_longest_repl_and_entry_fit_in_max_line_len(self):
        # Worst case: 19-digit seq (2**63 - 1), 16-character key, 4080-character value
        seq, key, value = 2**63 - 1, "k" * MAX_KEY_LEN, "v" * MAX_VALUE_LEN
        repl = format_repl(seq, key, value)
        entry = format_entry(seq, key, value)
        self.assertEqual(len(repl), 5 + 19 + 1 + 16 + 1 + 4080)     # "REPL " + seq + " " + key + " " + value
        self.assertEqual(len(entry), 6 + 19 + 1 + 16 + 1 + 4080)    # "ENTRY " is a bit longer
        self.assertLessEqual(len(repl), MAX_LINE_LEN)
        self.assertLessEqual(len(entry), MAX_LINE_LEN)
        self.assertTrue(parse_line(repl).ok)                        # and the server really accepts this line
        self.assertIsNotNone(parse_entry(entry))


class TestRoundTrips(unittest.TestCase):
    def test_format_strings_match_the_spec(self):
        self.assertEqual(format_repl(7, "k1", "hello world"), "REPL 7 k1 hello world")
        self.assertEqual(format_sync(5001), "SYNC 5001")
        self.assertEqual(format_entry(7, "k1", "hello world"), "ENTRY 7 k1 hello world")
        self.assertEqual(format_not_primary(5000), "ERR NOT_PRIMARY 5000")
        self.assertEqual(format_wrong_node(5001), "ERR WRONG_NODE 5001")   # Level 3

    def test_repl_round_trip(self):
        for value in ["hello", "hello beautiful world", " leading and trailing spaces ", "şğüçöı İ"]:
            with self.subTest(value=value):
                r = parse_line(format_repl(7, "k1", value))
                self.assertEqual((r.seq, r.key, r.value), (7, "k1", value))

    def test_entry_round_trip(self):
        for value in ["hello", "two  spaces", " leading and trailing spaces ", "şğüçöı İ"]:
            with self.subTest(value=value):
                self.assertEqual(parse_entry(format_entry(9, "k2", value)), (9, "k2", value))

    def test_sync_and_not_primary_round_trip(self):
        self.assertEqual(parse_line(format_sync(5001)).port, 5001)
        self.assertEqual(parse_not_primary(format_not_primary(5000)), 5000)


class TestParseEntry(unittest.TestCase):
    def test_valid_line(self):
        self.assertEqual(parse_entry("ENTRY 7 k1 hello world"), (7, "k1", "hello world"))

    def test_end_returns_none(self):
        # parse_entry cannot tell "END" from a broken line: the caller checks RESP_END first
        self.assertEqual(RESP_END, "END")
        self.assertIsNone(parse_entry("END"))

    def test_broken_lines_return_none(self):
        broken_answers = ["", "ENTRY", "ENTRY 7 k1", "ENTRY 7 k1 ", "ENTRY x k1 v", "ENTRY 0 k1 v",
                    "REPL 7 k1 v", "ENTRY 7 " + "a" * (MAX_KEY_LEN + 1) + " v",
                    "ENTRY 7 k1 " + "x" * (MAX_VALUE_LEN + 1)]
        for line in broken_answers:
            with self.subTest(line=line[:40]):
                self.assertIsNone(parse_entry(line))


class TestParseNotPrimary(unittest.TestCase):
    def test_valid(self):
        self.assertEqual(parse_not_primary("ERR NOT_PRIMARY 5000"), 5000)
        self.assertEqual(parse_not_primary(ERR_NOT_PRIMARY + " 65535"), 65535)

    def test_other_responses_return_none(self):
        for response in ["OK", "ERR KEY", "VALUE x", "", "ERR NOT_PRIMARY", "ERR NOT_PRIMARY ",
                         "ERR NOT_PRIMARY5000"]:
            with self.subTest(response=response):
                self.assertIsNone(parse_not_primary(response))

    def test_bad_port(self):
        for response in ["ERR NOT_PRIMARY abc", "ERR NOT_PRIMARY 0", "ERR NOT_PRIMARY 70000",
                         "ERR NOT_PRIMARY -5", "ERR NOT_PRIMARY 5000 extra"]:
            with self.subTest(response=response):
                self.assertIsNone(parse_not_primary(response))


class TestParseWrongNode(unittest.TestCase):
    """Level 3: 'ERR WRONG_NODE <port>'. Same strictness as parse_not_primary (shared helper)."""

    def test_valid(self):
        self.assertEqual(parse_wrong_node("ERR WRONG_NODE 5001"), 5001)
        self.assertEqual(parse_wrong_node(ERR_WRONG_NODE + " 1"), 1)            # lowest valid port
        self.assertEqual(parse_wrong_node(ERR_WRONG_NODE + " 65535"), 65535)    # highest valid port

    def test_round_trip(self):
        for port in (1, 5000, 5002, 65535):
            with self.subTest(port=port):
                self.assertEqual(parse_wrong_node(format_wrong_node(port)), port)

    def test_other_responses_return_none(self):
        # Normal answers must pass through the parser untouched: the client calls it on EVERY response
        for response in ["OK", "NOT_FOUND", "VALUE x", "STATS 3", "ERR KEY", "ERR FULL", "ERR UNKNOWN", ""]:
            with self.subTest(response=response):
                self.assertIsNone(parse_wrong_node(response))

    def test_missing_or_misspelled_port_part(self):
        for response in ["ERR WRONG_NODE", "ERR WRONG_NODE ", "ERR WRONG_NODE5001", "ERR WRONG_NODE  5001",
                         "ERR WRONG_NODE_X 5001", "err wrong_node 5001", " ERR WRONG_NODE 5001"]:
            with self.subTest(response=response):
                self.assertIsNone(parse_wrong_node(response))

    def test_bad_port(self):
        for response in ["ERR WRONG_NODE abc", "ERR WRONG_NODE 0", "ERR WRONG_NODE 65536", "ERR WRONG_NODE -5",
                         "ERR WRONG_NODE +5001", "ERR WRONG_NODE 50.01", "ERR WRONG_NODE 5001 extra",
                         "ERR WRONG_NODE 5001 ", "ERR WRONG_NODE \u0665\u0660\u0660\u0661"]:   # last: Arabic-Indic digits
            with self.subTest(response=response):
                self.assertIsNone(parse_wrong_node(response))

    def test_not_primary_is_not_wrong_node(self):
        # The two redirects must never be confused with each other, in either direction
        self.assertIsNone(parse_wrong_node(format_not_primary(5000)))
        self.assertIsNone(parse_not_primary(format_wrong_node(5001)))


class TestErrSyncing(unittest.TestCase):
    """Level 4 (protocol 1.3): 'ERR SYNCING', sent by a restarted server that is still recovering."""

    def test_exact_text(self):
        # The text is part of the contract: server and client compare it with ==, so it must not drift
        self.assertEqual(ERR_SYNCING, "ERR SYNCING")

    def test_is_an_error_answer(self):
        # run_once() decides the exit code with startswith("ERR"): a SYNCING answer must count as an error
        self.assertTrue(ERR_SYNCING.startswith("ERR "))

    def test_differs_from_every_other_error_code(self):
        others = {ERR_KEY, ERR_VALUE, ERR_FULL, ERR_UNKNOWN, ERR_NOT_PRIMARY, ERR_WRONG_NODE}
        self.assertNotIn(ERR_SYNCING, others)

    def test_is_not_mistaken_for_a_redirect(self):
        # The client calls parse_wrong_node on EVERY answer: SYNCING must pass through it as "no redirect"
        self.assertIsNone(parse_wrong_node(ERR_SYNCING))
        self.assertIsNone(parse_not_primary(ERR_SYNCING))

    def test_is_not_a_valid_request(self):
        # It is an answer, never a command: a server that receives it as a line says ERR UNKNOWN
        self.assertEqual(parse_line(ERR_SYNCING).error, ERR_UNKNOWN)


# ---------------------------------------------------------------------------
# Level 5 (protocol 1.4): PING, VOTE, LEAD, VIEW, LEADER
# ---------------------------------------------------------------------------

# Common broken formats for every Level 5 request: all must be ERR UNKNOWN
BAD_NUMBERS = ["0", "-1", "+7", "7.0", "1_000", "\u0667", " 7", "", "abc"]


class TestParsePing(unittest.TestCase):

    def test_valid(self):
        req = parse_line("PING 5001")
        self.assertTrue(req.ok)
        self.assertEqual((req.cmd, req.port), (CMD_PING, 5001))

    def test_case_insensitive(self):
        # General rule (protocol 1.0): command names are case-insensitive
        self.assertEqual(parse_line("ping 5001").cmd, CMD_PING)

    def test_with_crlf(self):
        self.assertEqual(parse_line("PING 5001\r\n").port, 5001)

    def test_missing_and_extra_arguments(self):
        for line in ("PING", "PING 5001 5002", "PING 5001 ", "PING  5001"):
            with self.subTest(line=line):
                self.assertEqual(parse_line(line).error, ERR_UNKNOWN)

    def test_invalid_port(self):
        for port in BAD_NUMBERS + ["65536", "99999"]:
            with self.subTest(port=port):
                self.assertEqual(parse_line(f"PING {port}").error, ERR_UNKNOWN)

    def test_port_limits(self):
        self.assertEqual(parse_line("PING 1").port, 1)
        self.assertEqual(parse_line(f"PING {MAX_PORT}").port, MAX_PORT)


class TestParseVoteLead(unittest.TestCase):
    """VOTE and LEAD have the same format: '<COMMAND> <term> <port>'."""

    def test_valid(self):
        for cmd in (CMD_VOTE, CMD_LEAD):
            with self.subTest(cmd=cmd):
                req = parse_line(f"{cmd} 3 5001")
                self.assertTrue(req.ok)
                self.assertEqual((req.cmd, req.term, req.port), (cmd, 3, 5001))

    def test_large_term(self):
        # the term grows over time; it has no upper limit
        self.assertEqual(parse_line("LEAD 123456789 5000").term, 123456789)

    def test_term_zero_invalid(self):
        # The initial term is 0; a candidate sends its term after incrementing it (>= 1). 0 is never sent.
        for cmd in (CMD_VOTE, CMD_LEAD):
            with self.subTest(cmd=cmd):
                self.assertEqual(parse_line(f"{cmd} 0 5000").error, ERR_UNKNOWN)

    def test_invalid_numbers(self):
        for cmd in (CMD_VOTE, CMD_LEAD):
            for bad in BAD_NUMBERS:
                with self.subTest(cmd=cmd, term=bad):
                    self.assertEqual(parse_line(f"{cmd} {bad} 5000").error, ERR_UNKNOWN)
                with self.subTest(cmd=cmd, port=bad):
                    self.assertEqual(parse_line(f"{cmd} 3 {bad}").error, ERR_UNKNOWN)

    def test_port_upper_limit(self):
        self.assertEqual(parse_line("VOTE 3 65536").error, ERR_UNKNOWN)

    def test_missing_and_extra_arguments(self):
        for line in ("VOTE", "VOTE 3", "VOTE 3 5000 x", "LEAD 3 5000 ", "LEAD  3 5000"):
            with self.subTest(line=line):
                self.assertEqual(parse_line(line).error, ERR_UNKNOWN)


class TestParseView(unittest.TestCase):

    def test_valid(self):
        req = parse_line("VIEW 3001 5000,5002")
        self.assertTrue(req.ok)
        self.assertEqual((req.cmd, req.view_id, req.members), (CMD_VIEW, 3001, (5000, 5002)))

    def test_single_member(self):
        self.assertEqual(parse_line("VIEW 7 5000").members, (5000,))

    def test_order_is_kept(self):
        # The parser does not sort; interpreting the order is the job of the receiving side (ViewManager)
        self.assertEqual(parse_line("VIEW 7 5002,5000,5001").members, (5002, 5000, 5001))

    def test_members_tuple(self):
        # Request is frozen: the member list cannot be changed afterwards either
        self.assertIsInstance(parse_line("VIEW 7 5000,5001").members, tuple)

    def test_invalid_member_list(self):
        for members in ("", ",", "5000,", ",5000", "5000,,5001", "5000, 5001", "5000;5001",
                        "5000,5000", "5000,abc", "5000,0", "5000,65536", "5000,+5001"):
            with self.subTest(members=members):
                self.assertEqual(parse_line(f"VIEW 7 {members}").error, ERR_UNKNOWN)

    def test_invalid_view_id(self):
        for bad in BAD_NUMBERS:
            with self.subTest(view_id=bad):
                self.assertEqual(parse_line(f"VIEW {bad} 5000").error, ERR_UNKNOWN)

    def test_missing_and_extra_arguments(self):
        for line in ("VIEW", "VIEW 7", "VIEW 7 5000 5001", "VIEW 7 5000 "):
            with self.subTest(line=line):
                self.assertEqual(parse_line(line).error, ERR_UNKNOWN)


class TestParseLeader(unittest.TestCase):

    def test_valid(self):
        req = parse_line("LEADER")
        self.assertTrue(req.ok)
        self.assertEqual(req.cmd, CMD_LEADER)

    def test_takes_no_argument(self):
        for line in ("LEADER 5000", "LEADER ", "LEADER x"):
            with self.subTest(line=line):
                self.assertEqual(parse_line(line).error, ERR_UNKNOWN)

    def test_not_confused_with_lead(self):
        # "LEAD" and "LEADER" are different commands: one being a prefix of the other must not confuse them
        self.assertEqual(parse_line("LEADER").cmd, CMD_LEADER)
        self.assertEqual(parse_line("LEAD 1 5000").cmd, CMD_LEAD)
        self.assertEqual(parse_line("LEADE 1 5000").error, ERR_UNKNOWN)


class TestLevel5KeepsOldRequests(unittest.TestCase):
    """The new fields (term, view_id, members) are at the end and have defaults: old requests stay the same."""

    def test_new_fields_none_in_old_requests(self):
        for line in ("SET k v", "GET k", "STATS", "REPL 1 k v", "SYNC 5001"):
            with self.subTest(line=line):
                req = parse_line(line)
                self.assertTrue(req.ok)
                self.assertEqual((req.term, req.view_id, req.members), (None, None, None))

    def test_level5_requests_have_no_key(self):
        for line in ("PING 5000", "VOTE 1 5000", "LEAD 1 5000", "VIEW 1 5000", "LEADER"):
            with self.subTest(line=line):
                req = parse_line(line)
                self.assertEqual((req.key, req.value, req.seq), (None, None, None))

    def test_answers_are_not_requests(self):
        # If a server receives an answer line by mistake: ERR UNKNOWN (as in the ERR SYNCING test)
        for line in ("PONG", "VOTE_OK 3", "VOTE_NO 3", "OK 3", "ERR STALE 3", "LEADER 3 5000",
                     "LEADER NONE 3"):
            with self.subTest(line=line):
                self.assertEqual(parse_line(line).error, ERR_UNKNOWN)


class TestLevel5Answers(unittest.TestCase):

    def test_fixed_texts(self):
        # The texts are part of the contract: both sides compare with ==
        self.assertEqual(RESP_PONG, "PONG")
        self.assertEqual(ERR_STALE, "ERR STALE")
        self.assertEqual(format_vote_reply(True, 3), "VOTE_OK 3")
        self.assertEqual(format_vote_reply(False, 4), "VOTE_NO 4")
        self.assertEqual(format_lead_reply(True, 3), "OK 3")
        self.assertEqual(format_lead_reply(False, 4), "ERR STALE 4")
        self.assertEqual(format_leader(3, 5001), "LEADER 3 5001")
        self.assertEqual(format_leader(0, None), "LEADER NONE 0")

    def test_vote_answer(self):
        self.assertEqual(parse_vote_reply("VOTE_OK 3"), (True, 3))
        self.assertEqual(parse_vote_reply("VOTE_NO 4"), (False, 4))

    def test_broken_vote_answer_is_not_a_vote(self):
        # None = no vote. A candidate must never count a broken answer as "yes"
        for resp in ("VOTE_OK", "VOTE_OK 0", "VOTE_OK x", "VOTE_OK 3 x", "VOTE_OK  3", "vote_ok 3",
                     "OK 3", "ERR UNKNOWN", "", "VOTE_YES 3"):
            with self.subTest(resp=resp):
                self.assertIsNone(parse_vote_reply(resp))

    def test_lead_answer(self):
        self.assertEqual(parse_lead_reply("OK 3"), (True, 3))
        self.assertEqual(parse_lead_reply("ERR STALE 4"), (False, 4))
        for resp in ("OK", "OK 0", "ERR STALE", "ERR STALE x", "ERR UNKNOWN", "PONG"):
            with self.subTest(resp=resp):
                self.assertIsNone(parse_lead_reply(resp))

    def test_plain_ok_is_not_a_lead_answer(self):
        # The "OK" of SET carries no term; it must not count as a LEAD acceptance
        self.assertEqual(RESP_OK, "OK")
        self.assertIsNone(parse_lead_reply(RESP_OK))

    def test_stale(self):
        self.assertEqual(format_stale(3001), "ERR STALE 3001")
        self.assertEqual(parse_stale("ERR STALE 3001"), 3001)
        for resp in ("ERR STALE", "ERR STALE 0", "ERR STALE -1", "ERR STALE 3 x", "ERR SYNCING"):
            with self.subTest(resp=resp):
                self.assertIsNone(parse_stale(resp))

    def test_stale_is_not_taken_as_redirect(self):
        # The client calls parse_wrong_node on every answer: STALE is not a redirect
        self.assertIsNone(parse_wrong_node("ERR STALE 5001"))
        self.assertIsNone(parse_not_primary("ERR STALE 5001"))

    def test_stale_differs_from_other_errors(self):
        self.assertNotIn(ERR_STALE, {ERR_KEY, ERR_VALUE, ERR_FULL, ERR_UNKNOWN, ERR_NOT_PRIMARY,
                                     ERR_WRONG_NODE, ERR_SYNCING})

    def test_leader_answer(self):
        self.assertEqual(parse_leader("LEADER 3 5001"), (3, 5001))
        self.assertEqual(parse_leader("LEADER NONE 3"), (3, None))
        self.assertEqual(parse_leader("LEADER NONE 0"), (0, None))     # no election yet
        self.assertEqual(parse_leader("LEADER 0 5001"), (0, 5001))

    def test_broken_leader_answer(self):
        for resp in ("LEADER", "LEADER 3", "LEADER 3 5001 x", "LEADER NONE", "LEADER NONE x",
                     "LEADER x 5001", "LEADER 3 65536", "LEADER -1 5001", "LEADER 3 none", "PONG"):
            with self.subTest(resp=resp):
                self.assertIsNone(parse_leader(resp))


class TestLevel5RoundTrip(unittest.TestCase):
    """Whatever format_* writes, parse_* must read back the same (proof that both ends use the same rule)."""

    def test_requests(self):
        cases = [
            (format_ping(5000), (CMD_PING, None, None, 5000, None)),
            (format_vote(3, 5001), (CMD_VOTE, 3, None, 5001, None)),
            (format_lead(9, 5002), (CMD_LEAD, 9, None, 5002, None)),
            (format_view(3001, [5000, 5002]), (CMD_VIEW, None, 3001, None, (5000, 5002))),
        ]
        for line, expected in cases:
            with self.subTest(line=line):
                req = parse_line(line)
                self.assertTrue(req.ok)
                self.assertEqual((req.cmd, req.term, req.view_id, req.port, req.members), expected)

    def test_answers(self):
        for granted in (True, False):
            self.assertEqual(parse_vote_reply(format_vote_reply(granted, 7)), (granted, 7))
            self.assertEqual(parse_lead_reply(format_lead_reply(granted, 7)), (granted, 7))
        self.assertEqual(parse_leader(format_leader(7, 5001)), (7, 5001))
        self.assertEqual(parse_leader(format_leader(7, None)), (7, None))
        self.assertEqual(parse_stale(format_stale(42)), 42)

    def test_empty_view_cannot_be_written(self):
        # A view without members is invalid in parse_line; the writing side must never produce it
        with self.assertRaises(ValueError):
            format_view(1, [])

    def test_16_member_view_fits_in_a_line(self):
        # Even the largest cluster (16 servers, 5-digit ports) is far below MAX_LINE_LEN
        line = format_view(999999, list(range(60000, 60016)))
        self.assertLess(len(line), MAX_LINE_LEN)
        self.assertEqual(len(parse_line(line).members), 16)


if __name__ == "__main__":
    unittest.main()