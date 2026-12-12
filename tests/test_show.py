"""`blackbox show`: one step's raw record — the same record the
blackbox://session/record/{seq} template serves, readable without
an MCP client. The report form carries the transcript line plus the
hash chain, and --json prints the record itself; an unknown step is
an error, never an invented record. The summary record is a record
in the log, so it can be shown too — unlike a span or a transcript
line, which it has none of."""

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout

from blackbox import Recorder
from blackbox.__main__ import main
from blackbox.mcp_server import MCPServer
from blackbox.replay import (format_record, load_records, session_record,
                             show_window)


def _request(msg_id, method, params=None):
    msg = {"jsonrpc": "2.0", "id": msg_id, "method": method}
    if params is not None:
        msg["params"] = params
    return msg


class ShowCliTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        with Recorder(self.path, task="t", model="gpt-5") as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                       tokens={"input": 1200, "output": 340})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "mcp"}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "3 results"})
        self.records = load_records(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    def _run(self, *argv, path=None):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(["show", path or self.path]
                        + [str(a) for a in argv])
        return code, out.getvalue(), err.getvalue()

    def test_report_is_the_replay_line_plus_the_hash_chain(self):
        code, out, err = self._run(1)
        self.assertEqual(code, 0)
        self.assertEqual(err, "")
        record = session_record(self.records, 1)
        lines = out.splitlines()
        self.assertEqual(lines[0], format_record(record))
        self.assertEqual(lines[1], "    hash: %s" % record["hash"])
        self.assertEqual(lines[2], "    prev_hash: %s"
                         % record["prev_hash"])
        self.assertIn("tool_call", out)
        self.assertIn("search(query=mcp)", out)

    def test_json_is_the_raw_record(self):
        code, out, err = self._run(1, "--json")
        self.assertEqual(code, 0)
        self.assertEqual(err, "")
        self.assertEqual(json.loads(out),
                         session_record(self.records, 1))
        data = json.loads(out)
        self.assertEqual(data["seq"], 1)
        self.assertEqual(data["type"], "tool_call")
        self.assertEqual(data["payload"],
                         {"tool": "search", "args": {"query": "mcp"}})
        self.assertIn("hash", data)
        self.assertIn("prev_hash", data)

    def test_json_agrees_with_the_record_template(self):
        # The same record the blackbox://session/record/{seq}
        # template serves, byte for byte: the CLI and the template
        # always agree.
        server = MCPServer(self.path, task="t")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            response = server.handle_message(_request(
                2, "resources/read",
                {"uri": "blackbox://session/record/1"}))
        finally:
            server.close()
        template_text = response["result"]["contents"][0]["text"]
        code, out, err = self._run(1, "--json")
        self.assertEqual(code, 0)
        self.assertEqual(out, template_text + "\n")

    def test_summary_record_can_be_shown(self):
        # The summary is bookkeeping, not a step, so it has no span
        # and no transcript line — but it is a record in the log,
        # and the template serves it, so show does too.
        with Recorder(self.path, task="t", model="gpt-5"):
            pass  # closing writes the summary record (seq 3)
        code, out, err = self._run(3, "--json")
        self.assertEqual(code, 0)
        self.assertEqual(err, "")
        data = json.loads(out)
        self.assertEqual(data["seq"], 3)
        self.assertEqual(data["type"], "summary")
        code, out, err = self._run(3)
        self.assertEqual(code, 0)
        self.assertIn("summary", out)
        self.assertIn("hash:", out)

    def test_unknown_seq_is_an_error(self):
        code, out, err = self._run(99)
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("no step 99", err)
        code, out, err = self._run(99, "--json")
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("no step 99", err)

    def test_window_around_seq_is_in_log_order(self):
        code, out, err = self._run(1, "--before", "1", "--after", "1")
        self.assertEqual(code, 0)
        self.assertEqual(err, "")
        # One three-line block per record, in log order, with a
        # blank line between blocks (a model_call's transcript
        # line is two lines, so a block can be four lines).
        blocks = out.split("\n\n")
        self.assertEqual(len(blocks), 3)
        for seq, block in zip((0, 1, 2), blocks):
            record = session_record(self.records, seq)
            expected = ("%s\n    hash: %s\n    prev_hash: %s"
                        % (format_record(record), record["hash"],
                           record["prev_hash"]))
            self.assertEqual(block.rstrip("\n"), expected)

    def test_window_clamps_at_the_session_ends(self):
        code, out, err = self._run(0, "--before", "5")
        self.assertEqual(code, 0)
        self.assertIn("[0]", out)
        self.assertNotIn("[1]", out)
        code, out, err = self._run(2, "--after", "5")
        self.assertEqual(code, 0)
        self.assertIn("[2]", out)
        self.assertNotIn("[1]", out)

    def test_window_json_matches_show_window(self):
        code, out, err = self._run(1, "--before", "1", "--after", "1",
                                   "--json")
        self.assertEqual(code, 0)
        self.assertEqual(err, "")
        self.assertEqual(json.loads(out),
                         show_window(self.records, 1,
                                     before=1, after=1))
        data = json.loads(out)
        self.assertEqual(data["seq"], 1)
        self.assertEqual((data["before"], data["after"]), (1, 1))
        self.assertEqual(data["count"], 3)
        self.assertEqual(data["total"], 4)  # 3 steps + the summary
        self.assertEqual([r["seq"] for r in data["records"]],
                         [0, 1, 2])

    def test_window_can_include_the_summary_record(self):
        # The summary is a record in the log, so a window around
        # it carries the step before it too.
        with Recorder(self.path, task="t", model="gpt-5"):
            pass  # closing writes the summary record (seq 3)
        code, out, err = self._run(3, "--before", "1", "--json")
        self.assertEqual(code, 0)
        data = json.loads(out)
        self.assertEqual([r["seq"] for r in data["records"]], [2, 3])
        self.assertEqual(data["total"], 4)

    def test_window_narrows_the_session(self):
        # Every step was recorded just now, so a window starting in
        # 2020 keeps the whole session and one ending in 2020 keeps
        # none of it — the step is not in the session.
        code, out, err = self._run(0, "--since", "2020-01-01T00:00:00Z")
        self.assertEqual(code, 0)
        self.assertIn("[0]", out)
        code, out, err = self._run(0, "--until", "2020-01-01T00:00:00Z")
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("no step 0", err)
        code, out, err = self._run(2, "--last", "1h")
        self.assertEqual(code, 0)
        self.assertIn("[2]", out)

    def test_window_errors_are_exit_code_2(self):
        for argv in (("--before", "-1"), ("--after", "-1"),
                     ("--before", "100"),
                     ("--since", "not-a-timestamp"),
                     ("--last", "not-a-duration"),
                     ("--since", "2026-11-24T02:00:00Z",
                      "--until", "2026-11-24T01:00:00Z"),
                     ("--last", "1h",
                      "--since", "2020-01-01T00:00:00Z")):
            code, out, err = self._run(1, *argv)
            self.assertEqual(code, 2, argv)
            self.assertEqual(out, "")

    def test_show_window_rejects_a_window_over_100_records(self):
        with self.assertRaises(ValueError):
            show_window(self.records, 1, before=50, after=50)

    def test_non_integer_seq_is_an_error(self):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            with self.assertRaises(SystemExit) as caught:
                main(["show", self.path, "abc"])
        self.assertEqual(caught.exception.code, 2)

    def test_missing_file_is_an_error(self):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(["show",
                         os.path.join(self.tmp.name, "nope.jsonl"), "0"])
        self.assertEqual(code, 1)
        self.assertEqual(out.getvalue(), "")
        self.assertIn("file not found", err.getvalue())

    def test_works_on_a_sqlite_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        with Recorder(db_path, task="t", model="gpt-5") as rec:
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "mcp"}})
        code, out, err = self._run(0, "--json", path=db_path)
        self.assertEqual(code, 0)
        self.assertEqual(err, "")
        data = json.loads(out)
        self.assertEqual(data["seq"], 0)
        self.assertEqual(data["type"], "tool_call")
        code, out, err = self._run(0, path=db_path)
        self.assertEqual(code, 0)
        self.assertIn("tool_call", out)
        self.assertIn("hash:", out)


class ShowFilterCliTest(unittest.TestCase):
    """`blackbox show --type / --model / --tool`: the record and
    its window read within only that slice's steps — the same
    slice the record/{seq} template's ?type= / ?model= / ?tool=
    filters serve, through the shared show_window /
    filter_trace_records, so the command and the template always
    agree."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        # The session model names no step: only the summary
        # carries it, so --model must not count it.
        with Recorder(self.path, task="t",
                      model="session-only-model") as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                       tokens={"input": 1200, "output": 340})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "one"}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "first"})
            rec.record("model_call",
                       {"model": "gpt-5-mini", "prompt": "again"},
                       tokens={"input": 100, "output": 50})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "two"}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "second"})
        self.records = load_records(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    def _run(self, *argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(["show", self.path]
                        + [str(a) for a in argv])
        return code, out.getvalue(), err.getvalue()

    @staticmethod
    def _seqs(window):
        return [record["seq"] for record in window["records"]]

    def test_type_filter_counts_neighbours_in_slice(self):
        # tool_result steps are seqs 2 and 5: --before/--after
        # count within that slice, not the whole log.
        code, out, err = self._run(2, "--type", "tool_result",
                                   "--before", 1, "--after", 1,
                                   "--json")
        self.assertEqual(code, 0)
        self.assertEqual(err, "")
        window = json.loads(out)
        self.assertEqual(window["type"], "tool_result")
        self.assertEqual(window["total"], 2)
        self.assertEqual(window["count"], 2)
        self.assertEqual(self._seqs(window), [2, 5])

    def test_tool_filter_window_and_unfiltered_records(self):
        code, out, err = self._run(4, "--tool", "search",
                                   "--before", 1, "--after", 1,
                                   "--json")
        self.assertEqual(code, 0)
        window = json.loads(out)
        self.assertEqual(window["tool"], "search")
        self.assertEqual(window["total"], 4)
        self.assertEqual(self._seqs(window), [2, 4, 5])
        self.assertEqual(window, show_window(
            self.records, 4, before=1, after=1, tool="search"))
        # The filter only selects steps: each record is the
        # unfiltered raw record, hash chain included.
        for record in window["records"]:
            self.assertEqual(
                record, session_record(self.records, record["seq"]))

    def test_model_filter_single_record_is_window_dict(self):
        # A filtered read returns the window dict even with no
        # --before / --after, like the template.
        code, out, err = self._run(3, "--model", "gpt-5-mini",
                                   "--json")
        self.assertEqual(code, 0)
        window = json.loads(out)
        self.assertEqual(window["model"], "gpt-5-mini")
        self.assertEqual(window["total"], 1)
        self.assertEqual(self._seqs(window), [3])
        # Report form prints just the slice's record.
        code, out, err = self._run(0, "--model", "gpt-5")
        self.assertEqual(code, 0)
        self.assertIn("model_call", out)
        self.assertIn("prompt: hi", out)
        self.assertIn("hash:", out)
        self.assertNotIn("tool_call", out)

    def test_filtered_json_agrees_with_the_record_template(self):
        # The same window dict the record/{seq} template's
        # ?tool= filter serves, byte for byte.
        server = MCPServer(self.path, task="t")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            response = server.handle_message(_request(
                2, "resources/read",
                {"uri": "blackbox://session/record/4"
                        "?tool=search&before=1&after=1"}))
        finally:
            server.close()
        template_text = response["result"]["contents"][0]["text"]
        code, out, err = self._run(4, "--tool", "search",
                                   "--before", 1, "--after", 1,
                                   "--json")
        self.assertEqual(code, 0)
        self.assertEqual(out, template_text + "\n")

    def test_step_dropped_by_filter_is_an_error(self):
        # The summary (seq 6) is a record unfiltered, but a
        # filtered read is over steps only, so it drops too.
        for argv in ((1, "--model", "gpt-5"),
                     (0, "--tool", "search"),
                     (1, "--type", "model_call"),
                     (6, "--tool", "search")):
            code, out, err = self._run(*argv)
            self.assertEqual(code, 2, argv)
            self.assertEqual(out, "")
            self.assertIn("no step %d" % argv[0], err)

    def test_unknown_empty_and_summary_names_are_errors(self):
        cases = (
            (0, "--type", "nope", "no type 'nope'"),
            (0, "--model", "nope", "no model 'nope'"),
            (1, "--tool", "nope", "no tool 'nope'"),
            (0, "--type", "", "no type ''"),
            (0, "--model", "", "no model ''"),
            (1, "--tool", "", "no tool ''"),
            # The summary is not a step: its type and the
            # session model do not count as known names.
            (0, "--type", "summary", "no type 'summary'"),
            (0, "--model", "session-only-model",
             "no model 'session-only-model'"),
        )
        for seq, flag, name, message in cases:
            code, out, err = self._run(seq, flag, name)
            self.assertEqual(code, 2, (flag, name))
            self.assertEqual(out, "")
            self.assertIn(message, err)

    def test_more_than_one_filter_is_an_error(self):
        for argv in ((1, "--type", "tool_call", "--tool", "search"),
                     (0, "--type", "model_call", "--model", "gpt-5"),
                     (0, "--model", "gpt-5", "--tool", "search")):
            code, out, err = self._run(*argv)
            self.assertEqual(code, 2, argv)
            self.assertEqual(out, "")
            self.assertIn("cannot be combined", err)

    def test_known_name_survives_window_dropping_it(self):
        # The name is checked against the whole session before
        # the --since window, like the template: a window past
        # every step leaves a known tool with no step in the
        # session, not an unknown-name error.
        code, out, err = self._run(
            1, "--tool", "search", "--since", "2999-01-01T00:00:00Z")
        self.assertEqual(code, 2)
        self.assertEqual(out, "")
        self.assertIn("no step 1", err)
        self.assertNotIn("no tool", err)
        # An unknown name is still unknown under the same window.
        code, out, err = self._run(
            1, "--tool", "nope", "--since", "2999-01-01T00:00:00Z")
        self.assertEqual(code, 2)
        self.assertIn("no tool 'nope'", err)

    def test_filter_works_on_sqlite_store(self):
        path = os.path.join(self.tmp.name, "run.db")
        with Recorder(path, task="t") as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "hi"})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "one"}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "first"})
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(["show", path, "1", "--tool", "search",
                         "--after", "1", "--json"])
        self.assertEqual(code, 0)
        window = json.loads(out.getvalue())
        self.assertEqual(window["tool"], "search")
        self.assertEqual(window["total"], 2)
        self.assertEqual(self._seqs(window), [1, 2])


if __name__ == "__main__":
    unittest.main()
