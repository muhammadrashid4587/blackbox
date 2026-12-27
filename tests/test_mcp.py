"""MCP server: handshake, tools/list, and the tools over
newline-delimited JSON-RPC on stdio."""

import io
import json
import os
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import datetime, timezone

from blackbox import Recorder
from blackbox.mcp_server import MCPServer
from blackbox.otel import records_to_spans, session_span, span_window
from blackbox.replay import load_records, show_window, transcript_window
from blackbox.verify import verify
from blackbox.watch import watch_since


def _request(msg_id, method, params=None):
    msg = {"jsonrpc": "2.0", "id": msg_id, "method": method}
    if params is not None:
        msg["params"] = params
    return msg


def _call(server, msg_id, tool, arguments):
    return server.handle_message(_request(
        msg_id, "tools/call",
        {"name": tool, "arguments": arguments}))


def _nanos(ts):
    """Unix nanoseconds for an ISO timestamp, exact like otel._nanos."""
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta = (datetime.fromisoformat(ts.replace("Z", "+00:00")) - epoch)
    return str((delta.days * 86400 + delta.seconds) * 1_000_000_000
               + delta.microseconds * 1000)


class MCPServerTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        self.server = MCPServer(self.path, task="mcp test")

    def tearDown(self):
        try:
            self.server.close()
        except Exception:
            pass
        self.tmp.cleanup()

    def _init(self):
        response = self.server.handle_message(
            _request(1, "initialize", {"protocolVersion": "2024-11-05"}))
        self.assertEqual(response["result"]["serverInfo"]["name"],
                         "blackbox")
        self.assertIn("tools", response["result"]["capabilities"])
        return response

    def test_initialize_returns_server_info(self):
        self._init()

    def test_tools_call_before_initialize_is_rejected(self):
        response = _call(self.server, 1, "blackbox_verify", {})
        self.assertIn("error", response)
        self.assertEqual(response["error"]["code"], -32600)

    def test_tools_list(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "tools/list"))
        names = [t["name"] for t in response["result"]["tools"]]
        self.assertEqual(names, ["blackbox_record", "blackbox_verify",
                                 "blackbox_replay", "blackbox_query",
                                 "blackbox_cost", "blackbox_aggregates",
                                 "blackbox_errors",
                                 "blackbox_trace", "blackbox_diff",
                                 "blackbox_span", "blackbox_transcript",
                                 "blackbox_show", "blackbox_watch",
                                 "blackbox_retention",
                                 "blackbox_compact",
                                 "blackbox_tail_sample",
                                 "blackbox_metrics",
                                 "blackbox_otel",
                                 "blackbox_export",
                                 "blackbox_anomalies",
                                 "blackbox_sampling",
                                 "blackbox_analyze",
                                 "blackbox_trace_tree",
                                 "blackbox_session_json",
                                 "blackbox_sample"])
        for tool in response["result"]["tools"]:
            self.assertIn("inputSchema", tool)

    def test_record_tool_appends_a_step(self):
        self._init()
        response = _call(self.server, 2, "blackbox_record", {
            "type": "tool_call",
            "payload": {"tool": "search", "args": {"query": "mcp"}},
        })
        self.assertFalse(response["result"]["isError"])
        self.assertIn("recorded step 0", response["result"]["content"][0]["text"])
        self.server.close()
        records = load_records(self.path)
        self.assertEqual(len(records), 2)  # step + summary
        self.assertEqual(records[0]["payload"]["tool"], "search")

    def test_record_tool_rejects_missing_type(self):
        self._init()
        response = _call(self.server, 2, "blackbox_record", {"payload": {}})
        self.assertEqual(response["error"]["code"], -32602)

    def test_record_tool_ts_argument(self):
        self._init()
        # The schema advertises ts, like `blackbox record --ts`.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        record = response["result"]["tools"][0]
        self.assertEqual(record["name"], "blackbox_record")
        self.assertIn("ts", record["inputSchema"]["properties"])
        response = _call(self.server, 3, "blackbox_record", {
            "type": "tool_call",
            "payload": {"tool": "search"},
            # An offset timestamp is normalised to UTC 'Z' form,
            # the same record the CLI's --ts writes.
            "ts": "2026-11-24T03:00:00+02:00",
        })
        self.assertFalse(response["result"]["isError"])
        self.assertIn("recorded step 0",
                      response["result"]["content"][0]["text"])
        self.server.close()
        records = load_records(self.path)
        self.assertEqual(records[0]["ts"], "2026-11-24T01:00:00Z")
        self.assertTrue(verify(self.path)["ok"])

    def test_record_tool_rejects_bad_ts(self):
        self._init()
        # Unparseable, timezone-less and wrongly typed ts values
        # are INVALID_PARAMS, like `blackbox record --ts` exiting
        # non-zero — and nothing is recorded for any of them.
        for msg_id, ts in [(2, "not-a-time"),
                           (3, "2026-11-24T01:00:00"),
                           (4, 1763946000),
                           (5, True)]:
            response = _call(self.server, msg_id, "blackbox_record", {
                "type": "note", "payload": {}, "ts": ts})
            self.assertEqual(response["error"]["code"], -32602, ts)
        # The next good step still takes seq 0: the rejected
        # calls left the log (and the chain) untouched.
        response = _call(self.server, 6, "blackbox_record", {
            "type": "note", "payload": {"text": "hello"},
            "ts": "2026-11-24T01:00:00Z"})
        self.assertIn("recorded step 0",
                      response["result"]["content"][0]["text"])
        self.server.close()
        records = load_records(self.path)
        self.assertEqual(len(records), 2)  # step + summary
        self.assertEqual(records[0]["ts"], "2026-11-24T01:00:00Z")

    def test_record_tool_ts_none_means_now(self):
        self._init()
        response = _call(self.server, 2, "blackbox_record", {
            "type": "note", "payload": {}, "ts": None})
        self.assertFalse(response["result"]["isError"])
        self.server.close()
        records = load_records(self.path)
        # Stamped with the current time, in UTC 'Z' form.
        self.assertTrue(records[0]["ts"].endswith("Z"))

    def test_record_tool_task_and_model_arguments(self):
        self._init()
        # The schema advertises task/model, like `blackbox record
        # --task` / `--model`.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        record = response["result"]["tools"][0]
        self.assertEqual(record["name"], "blackbox_record")
        self.assertIn("task", record["inputSchema"]["properties"])
        self.assertIn("model", record["inputSchema"]["properties"])
        # Naming the session on the step overrides the names the
        # server started with (task "mcp test", no model): the
        # summary carries them, and a model_call with no model of
        # its own is priced against the named model, exactly as a
        # CLI record with --model writes it.
        response = _call(self.server, 3, "blackbox_record", {
            "type": "model_call", "payload": {"prompt": "hi"},
            "tokens": {"input": 1200, "output": 340},
            "task": "research", "model": "gpt-5"})
        self.assertFalse(response["result"]["isError"])
        # A later step with no names keeps the session's current
        # ones, like the CLI defaulting to the log's existing
        # values.
        _call(self.server, 4, "blackbox_record",
              {"type": "note", "payload": {"text": "done"}})
        self.server.close()
        records = load_records(self.path)
        summary = records[-1]["payload"]
        self.assertEqual(summary["task"], "research")
        self.assertEqual(summary["model"], "gpt-5")
        self.assertIn("gpt-5", summary["cost_by_model"])
        self.assertIsNotNone(
            summary["cost_by_model"]["gpt-5"]["cost_usd"])
        self.assertTrue(verify(self.path)["ok"])

    def test_record_tool_rejects_bad_task_and_model(self):
        self._init()
        # Empty and wrongly typed names are INVALID_PARAMS, and
        # nothing is recorded for any of them.
        for msg_id, arguments in [
                (2, {"task": ""}),
                (3, {"model": ""}),
                (4, {"task": 42}),
                (5, {"model": True}),
                # A bad ts rejects the whole call: the names it
                # carried must not stick either.
                (6, {"task": "should not stick",
                     "model": "gpt-5", "ts": "not-a-time"})]:
            arguments = dict(arguments, type="note", payload={})
            response = _call(self.server, msg_id, "blackbox_record",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        # The next good step still takes seq 0, and the summary
        # keeps the names the server started with.
        response = _call(self.server, 7, "blackbox_record", {
            "type": "note", "payload": {"text": "hello"}})
        self.assertIn("recorded step 0",
                      response["result"]["content"][0]["text"])
        self.server.close()
        records = load_records(self.path)
        self.assertEqual(len(records), 2)  # step + summary
        self.assertEqual(records[-1]["payload"]["task"], "mcp test")
        self.assertIsNone(records[-1]["payload"]["model"])

    def test_record_tool_bulk_steps_argument(self):
        self._init()
        # The schema advertises steps, like the JSON array
        # `blackbox record --stdin` / `--file` reads, and no longer
        # requires the single-step type.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        record = response["result"]["tools"][0]
        self.assertIn("steps", record["inputSchema"]["properties"])
        self.assertNotIn("required", record["inputSchema"])
        response = _call(self.server, 3, "blackbox_record", {
            "steps": [
                {"type": "model_call", "payload": {"prompt": "hi"},
                 "tokens": {"input": 1200, "output": 340},
                 "ts": "2026-11-24T03:00:00+02:00"},
                {"type": "tool_call",
                 "payload": {"tool": "search",
                             "api_key": "sk-secret-value"}},
                {"type": "note"},
            ],
            "task": "bulk run", "model": "gpt-5"})
        self.assertFalse(response["result"]["isError"])
        self.assertEqual(response["result"]["content"][0]["text"],
                         "recorded 3 steps (seqs 0-2)")
        self.server.close()
        records = load_records(self.path)
        self.assertEqual([r["type"] for r in records],
                         ["model_call", "tool_call", "note",
                          "summary"])
        # Per-step ts normalised to UTC, payload defaulted,
        # secrets redacted, and task/model named the session for
        # the whole batch, like the CLI bulk flags.
        self.assertEqual(records[0]["ts"], "2026-11-24T01:00:00Z")
        self.assertEqual(records[2]["payload"], {})
        self.assertNotIn("sk-secret-value",
                         json.dumps(records[1]["payload"]))
        summary = records[-1]["payload"]
        self.assertEqual(summary["task"], "bulk run")
        self.assertEqual(summary["model"], "gpt-5")
        self.assertIn("gpt-5", summary["cost_by_model"])
        self.assertTrue(verify(self.path)["ok"])

    def test_record_tool_bulk_steps_rejects_bad_batches(self):
        self._init()
        # All-or-nothing, like `blackbox record --stdin` / `--file`:
        # a bad step anywhere rejects the whole batch, and mixing
        # in single-step arguments is an error too.
        good = {"type": "note", "payload": {"text": "ok"}}
        for msg_id, arguments in [
                (2, {"steps": []}),
                (3, {"steps": "note"}),
                (4, {"steps": [good, "note"]}),
                (5, {"steps": [good, {"type": "summary"}]}),
                (6, {"steps": [good, {"type": "checkpoint"}]}),
                (7, {"steps": [{"type": "note", "payload": []}]}),
                (8, {"steps": [{"type": "note", "tokens": -1}]}),
                (9, {"steps": [{"type": "note", "tokens": True}]}),
                (10, {"steps": [{"type": "note",
                                  "tokens": {"input": -1}}]}),
                (11, {"steps": [good,
                                 {"type": "note",
                                  "ts": "2026-11-24T01:00:00"}]}),
                (12, {"steps": [good], "type": "note"}),
                (13, {"steps": [good], "payload": {}}),
                (14, {"steps": [good], "tokens": 1}),
                (15, {"steps": [good],
                      "ts": "2026-11-24T01:00:00Z"}),
                # A rejected batch renames nothing either.
                (16, {"steps": [{"type": "note", "ts": "bad"}],
                      "task": "should not stick"})]:
            response = _call(self.server, msg_id, "blackbox_record",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        # The next good step still takes seq 0, and the summary
        # keeps the names the server started with.
        response = _call(self.server, 17, "blackbox_record",
                         {"steps": [good]})
        self.assertEqual(response["result"]["content"][0]["text"],
                         "recorded step 0 (note)")
        self.server.close()
        records = load_records(self.path)
        self.assertEqual(len(records), 2)  # step + summary
        self.assertEqual(records[-1]["payload"]["task"], "mcp test")

    def test_record_tool_bulk_steps_on_sqlite_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path)
        try:
            server.handle_message(_request(1, "initialize", {}))
            response = _call(server, 2, "blackbox_record", {
                "steps": [{"type": "note",
                           "payload": {"text": "one"}},
                          {"type": "note",
                           "payload": {"text": "two"},
                           "tokens": 5}]})
            self.assertEqual(
                response["result"]["content"][0]["text"],
                "recorded 2 steps (seqs 0-1)")
        finally:
            server.close()
        records = load_records(db_path)
        self.assertEqual([r["payload"]["text"] for r in records[:2]],
                         ["one", "two"])
        self.assertTrue(verify(db_path)["ok"])

    def test_verify_tool_reports_intact_chain(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "note", "payload": {"text": "hello"}})
        response = _call(self.server, 3, "blackbox_verify", {})
        self.assertFalse(response["result"]["isError"])
        self.assertIn("hash chain intact",
                      response["result"]["content"][0]["text"])

    def test_replay_tool_returns_transcript(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search", "args": {"query": "mcp"}}})
        response = _call(self.server, 3, "blackbox_replay", {})
        text = response["result"]["content"][0]["text"]
        self.assertIn("tool_call", text)
        self.assertIn("search", text)

    def _replay(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_replay",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return response["result"]["content"][0]["text"]

    def test_replay_tool_time_window(self):
        self._init()
        self._seed_query_log()
        # The schema advertises the window, like blackbox replay.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        tool = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_replay")
        self.assertEqual(
            sorted(tool["inputSchema"]["properties"]),
            ["last", "since", "until"])
        text = self._replay(3, {"since": self._t1})
        self.assertNotIn("model=gpt-5", text)
        self.assertIn("model=other-model", text)
        self.assertIn("search -> error: timeout", text)
        # The closed window [since, until] keeps both bounds.
        text = self._replay(4, {"since": self._t0,
                                "until": self._t0})
        self.assertIn("model=gpt-5", text)
        self.assertNotIn("other-model", text)
        # Steps an hour old are outside a 10m last window; the
        # empty window is an empty transcript, not an error.
        self.assertEqual(self._replay(5, {"last": "10m"}), "")
        text = self._replay(6, {"last": "2h"})
        self.assertIn("model=gpt-5", text)
        self.assertIn("search -> error: timeout", text)

    def test_replay_tool_window_keeps_summary(self):
        self._init()
        self._seed_query_log()
        self.server.close()
        # The summary record is kept untouched under a window,
        # like the CLI replay, so it still totals the whole log
        # even when the window holds only the first step.
        text = self._replay(2, {"since": self._t0,
                                "until": self._t0})
        self.assertIn("model=gpt-5", text)
        self.assertNotIn("model=other-model", text)
        self.assertIn("events: 3", text)

    def test_replay_tool_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"since": "not-a-time"},
                          {"since": "2026-01-01T00:00:00"},
                          {"since": self._t2, "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "10m", "until": self._t0},
                          {"last": "soon"},
                          {"since": 123}, {"until": True},
                          {"last": 10}):
            response = _call(self.server, 2, "blackbox_replay",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _query(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_query", arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def _seed_query_log(self):
        """Three steps with timestamps an hour ago: a priced gpt-5 call,
        an unpriced call for another model, and a failing tool result."""
        from datetime import timedelta
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        self._t0 = base.isoformat().replace("+00:00", "Z")
        self._t1 = (base + timedelta(minutes=1)).isoformat().replace(
            "+00:00", "Z")
        self._t2 = (base + timedelta(minutes=2)).isoformat().replace(
            "+00:00", "Z")
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340}, ts=self._t0)
        rec.record("model_call", {"model": "other-model", "prompt": "hi"},
                   tokens=50, ts=self._t1)
        rec.record("tool_result",
                   {"tool": "search", "result": "error: timeout"},
                   ts=self._t2)

    def test_query_tool_filters_by_model(self):
        self._init()
        self._seed_query_log()
        result = self._query(2, {"model": "GPT-5"})
        self.assertEqual(result["matched"], 1)
        self.assertEqual(result["total"], 3)
        self.assertEqual(result["tokens"], 1540)
        self.assertAlmostEqual(result["cost_usd"], 0.0049, places=6)
        self.assertEqual(result["unpriced"], 0)
        self.assertEqual(result["records"][0]["payload"]["model"], "gpt-5")

    def test_query_tool_filters_by_tool_and_errors_only(self):
        self._init()
        self._seed_query_log()
        result = self._query(2, {"tool": "search", "errorsOnly": True})
        self.assertEqual(result["matched"], 1)
        self.assertEqual(result["records"][0]["type"], "tool_result")
        result = self._query(3, {"errorsOnly": True})
        self.assertEqual(result["matched"], 1)

    def test_query_tool_min_cost_skips_unpriced_calls(self):
        self._init()
        self._seed_query_log()
        result = self._query(2, {"minCost": 0.001})
        self.assertEqual(result["matched"], 1)
        self.assertEqual(result["records"][0]["payload"]["model"], "gpt-5")
        result = self._query(3, {"minCost": 1.0})
        self.assertEqual(result["matched"], 0)
        self.assertEqual(result["records"], [])
        self.assertIsNone(result["cost_usd"])

    def test_query_tool_time_window(self):
        self._init()
        self._seed_query_log()
        result = self._query(2, {"since": self._t1, "until": self._t2})
        self.assertEqual(result["matched"], 2)
        result = self._query(3, {"last": "1d"})
        self.assertEqual(result["matched"], 3)

    def test_query_tool_excludes_summary_unless_asked(self):
        self._init()
        self._seed_query_log()
        self.server.close()
        result = self._query(2, {})
        self.assertEqual(result["matched"], 3)
        self.assertEqual(result["total"], 3)
        result = self._query(3, {"type": ["summary"]})
        self.assertEqual(result["matched"], 1)
        self.assertEqual(result["records"][0]["type"], "summary")

    def test_query_tool_count_only(self):
        self._init()
        self._seed_query_log()
        # countOnly returns only the match count, like
        # `blackbox query --count` prints only the number:
        # no records, totals or cost.
        self.assertEqual(self._query(2, {"countOnly": True}),
                         {"matched": 3})
        self.assertEqual(
            self._query(3, {"model": "GPT-5", "countOnly": True}),
            {"matched": 1})
        self.assertEqual(
            self._query(4, {"model": "nope", "countOnly": True}),
            {"matched": 0})
        # countOnly false is the full summary, unchanged.
        result = self._query(5, {"countOnly": False})
        self.assertEqual(result["matched"], 3)
        self.assertEqual(len(result["records"]), 3)
        # A non-boolean countOnly is INVALID_PARAMS.
        for arguments in ({"countOnly": "yes"}, {"countOnly": 1}):
            response = _call(self.server, 6, "blackbox_query",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_query_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10x"},  # not a duration
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"type": "model_call"},  # must be a list
                {"minTokens": "100"},  # must be an int
                {"minCost": "0.01"},  # must be a number
                {"errorsOnly": "yes"},  # must be a boolean
        ):
            response = _call(self.server, 2, "blackbox_query", arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_unknown_tool_is_an_error(self):
        self._init()
        response = _call(self.server, 2, "blackbox_nope", {})
        self.assertEqual(response["error"]["code"], -32602)

    def _cost(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_cost", arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def _seed_cost_log(self):
        """A priced gpt-5 call invoking search, and an unpriced
        unknown-model call invoking fetch."""
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340})
        rec.record("tool_call", {"tool": "search", "args": {}})
        rec.record("model_call", {"model": "other-model", "prompt": "hi"},
                   tokens={"input": 100, "output": 50})
        rec.record("tool_call", {"tool": "fetch", "args": {}})

    def test_cost_tool_returns_whole_breakdown(self):
        self._init()
        self._seed_cost_log()
        result = self._cost(2, {})
        self.assertAlmostEqual(result["total_cost_usd"], 0.0049,
                               places=6)
        self.assertEqual(result["unpriced_model_calls"], 1)
        gpt5 = result["per_model"]["gpt-5"]
        self.assertEqual(gpt5["calls"], 1)
        self.assertEqual((gpt5["input_tokens"], gpt5["output_tokens"]),
                         (1200, 340))
        self.assertAlmostEqual(gpt5["cost_usd"], 0.0049, places=6)
        other = result["per_model"]["other-model"]
        self.assertIsNone(other["cost_usd"])
        search = result["per_tool"]["search"]
        self.assertEqual(search["calls"], 1)
        self.assertAlmostEqual(search["cost_usd"], 0.0049, places=6)
        self.assertEqual(search["unpriced_calls"], 0)
        fetch = result["per_tool"]["fetch"]
        self.assertIsNone(fetch["cost_usd"])
        self.assertEqual(fetch["unpriced_calls"], 1)

    def test_cost_tool_model_slice_matches_template(self):
        self._init()
        self._seed_cost_log()
        result = self._cost(2, {"model": "gpt-5"})
        self.assertEqual(result["model"]["model"], "gpt-5")
        self.assertAlmostEqual(result["model"]["cost_usd"], 0.0049,
                               places=6)
        result = self._cost(3, {"model": "other-model"})
        self.assertIsNone(result["model"]["cost_usd"])

    def test_cost_tool_tool_slice_and_both_slices(self):
        self._init()
        self._seed_cost_log()
        result = self._cost(2, {"tool": "search"})
        self.assertEqual(result["tool"]["tool"], "search")
        self.assertAlmostEqual(result["tool"]["cost_usd"], 0.0049,
                               places=6)
        result = self._cost(3, {"model": "gpt-5", "tool": "fetch"})
        self.assertAlmostEqual(result["model"]["cost_usd"], 0.0049,
                               places=6)
        self.assertIsNone(result["tool"]["cost_usd"])

    def test_cost_tool_window_narrows_the_session(self):
        self._init()
        self._seed_cost_log()
        # Every step was recorded just now, so a window starting in
        # 2020 keeps the whole session and one ending in 2020 keeps
        # none of it.
        result = self._cost(2, {"since": "2020-01-01T00:00:00Z"})
        self.assertAlmostEqual(result["total_cost_usd"], 0.0049,
                               places=6)
        self.assertEqual(result["unpriced_model_calls"], 1)
        result = self._cost(3, {"until": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["per_model"], {})
        self.assertEqual(result["per_tool"], {})
        self.assertEqual(result["total_cost_usd"], 0.0)
        self.assertEqual(result["unpriced_model_calls"], 0)
        result = self._cost(4, {"last": "1h"})
        self.assertAlmostEqual(result["total_cost_usd"], 0.0049,
                               places=6)
        # A model slice inside the window, and a model with no steps
        # in the window is not in the session.
        result = self._cost(5, {"model": "gpt-5",
                                "since": "2020-01-01T00:00:00Z"})
        self.assertAlmostEqual(result["model"]["cost_usd"], 0.0049,
                               places=6)
        response = _call(self.server, 6, "blackbox_cost",
                         {"model": "gpt-5",
                          "until": "2020-01-01T00:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)

    def test_cost_tool_rejects_unknown_and_bad_arguments(self):
        self._init()
        self._seed_cost_log()
        for arguments in (
                {"model": "no-such-model"},
                {"tool": "no-such-tool"},
                {"model": ""},
                {"tool": ""},
                {"model": 5},
                {"tool": ["search"]},
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = _call(self.server, 2, "blackbox_cost", arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _errors(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_errors",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def test_errors_tool_returns_grouped_errors(self):
        self._init()
        self._seed_error_log()
        result = self._errors(2, {})
        # The same errors `blackbox query --errors-only` finds for
        # this session: 4 error steps in 3 groups, groups newest
        # first, step numbers newest first inside a group.
        self.assertEqual(result["errors"], 4)
        self.assertEqual(result["error_seqs"], [2, 4, 5, 6])
        self.assertEqual(result["groups"], [
            {"type": "model_call", "tool": "", "model": "other-model",
             "count": 1, "seqs": [6]},
            {"type": "tool_result", "tool": "fetch", "model": "",
             "count": 2, "seqs": [5, 4]},
            {"type": "tool_result", "tool": "search", "model": "",
             "count": 1, "seqs": [2]},
        ])

    def test_errors_tool_agrees_with_resource_and_prompt_and_cli(self):
        # The tool, the blackbox://session/errors resource, the
        # summarize_errors prompt and `blackbox errors` read the
        # same session_errors, so they agree field for field.
        self._init()
        self._seed_error_log()
        result = self._errors(2, {})
        from blackbox.aggregates import session_errors
        self.assertEqual(result,
                         session_errors(load_records(self.path)))
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/errors"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, result)
        query = self._query(4, {"errorsOnly": True})
        self.assertEqual(query["matched"], result["errors"])
        self.assertEqual(
            [r["seq"] for r in query["records"]],
            result["error_seqs"])
        lines = self.server._error_lines()
        self.assertIn("4 error steps in 3 groups:", lines)
        self.assertIn("model_call other-model: 1 error (seqs 6)",
                      lines)

    def test_errors_tool_empty_and_clean_sessions(self):
        self._init()
        result = self._errors(2, {})
        self.assertEqual(result, {"errors": 0, "groups": [],
                                  "error_seqs": []})
        self._seed_cost_log()
        result = self._errors(3, {})
        self.assertEqual(result, {"errors": 0, "groups": [],
                                  "error_seqs": []})

    def test_errors_tool_window_narrows_the_session(self):
        self._init()
        self._seed_error_log()
        # Every step was recorded just now, so last=1h keeps the
        # whole session and a window ending in 2020 keeps none
        # of it.
        result = self._errors(2, {"last": "1h"})
        self.assertEqual(result["errors"], 4)
        self.assertEqual(len(result["groups"]), 3)
        result = self._errors(3, {"until": "2020-01-01T00:00:00Z"})
        self.assertEqual(result, {"errors": 0, "groups": [],
                                  "error_seqs": []})
        result = self._errors(4, {"since": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["errors"], 4)

    def test_errors_tool_type_filter(self):
        # 'type' narrows to one step type's error steps — the
        # same slice `blackbox errors --type --json` prints and
        # the errors/type/{type} template serves.
        self._init()
        self._seed_error_log()
        result = self._errors(2, {"type": "tool_result"})
        self.assertEqual(result, {
            "type": "tool_result", "errors": 3,
            "error_seqs": [2, 4, 5],
            "groups": [
                {"type": "tool_result", "tool": "fetch",
                 "model": "", "count": 2, "seqs": [5, 4]},
                {"type": "tool_result", "tool": "search",
                 "model": "", "count": 1, "seqs": [2]},
            ]})
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/errors/type/"
                            "tool_result"}))
        self.assertEqual(
            json.loads(response["result"]["contents"][0]["text"]),
            result)
        from blackbox.aggregates import errors_slice, session_errors
        self.assertEqual(result, errors_slice(
            session_errors(load_records(self.path)),
            "type", "tool_result"))

    def test_errors_tool_type_no_errors_and_window(self):
        # A known type with no error steps returns the empty
        # groups, and a window dropping every error does too —
        # the type is checked against the whole session first,
        # like the CLI and the template.
        self._init()
        self._seed_error_log()
        self.assertEqual(self._errors(2, {"type": "tool_call"}),
                         {"type": "tool_call", "errors": 0,
                          "groups": [], "error_seqs": []})
        self.assertEqual(
            self._errors(3, {"type": "tool_result",
                             "until": "2020-01-01T00:00:00Z"}),
            {"type": "tool_result", "errors": 0,
             "groups": [], "error_seqs": []})
        self.assertEqual(
            self._errors(4, {"type": "model_call",
                             "last": "1h"})["error_seqs"], [6])

    def test_errors_tool_type_rejects_bad_arguments(self):
        self._init()
        self._seed_error_log()
        for arguments in ({"type": "bogus"}, {"type": ""},
                          {"type": "summary"}, {"type": 5},
                          {"type": ["tool_result"]}):
            response = _call(self.server, 2, "blackbox_errors",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_errors_tool_tool_and_model_filters(self):
        # 'tool' / 'model' narrow to one tool's / model's error
        # steps — the same slice `blackbox errors --tool` /
        # `--model --json` prints and the errors/tool/{tool} /
        # errors/model/{model} template serves.
        self._init()
        self._seed_error_log()
        result = self._errors(2, {"tool": "fetch"})
        self.assertEqual(result, {
            "tool": "fetch", "errors": 2, "error_seqs": [4, 5],
            "groups": [{"type": "tool_result", "tool": "fetch",
                        "model": "", "count": 2, "seqs": [5, 4]}]})
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/errors/tool/fetch"}))
        self.assertEqual(
            json.loads(response["result"]["contents"][0]["text"]),
            result)
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": "blackbox://session/errors?tool=fetch"}))
        self.assertEqual(
            json.loads(response["result"]["contents"][0]["text"]),
            result)
        result = self._errors(5, {"model": "other-model"})
        self.assertEqual(result, {
            "model": "other-model", "errors": 1, "error_seqs": [6],
            "groups": [{"type": "model_call", "tool": "",
                        "model": "other-model", "count": 1,
                        "seqs": [6]}]})
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/errors/model/"
                            "other-model"}))
        self.assertEqual(
            json.loads(response["result"]["contents"][0]["text"]),
            result)
        from blackbox.aggregates import errors_slice, session_errors
        self.assertEqual(result, errors_slice(
            session_errors(load_records(self.path)),
            "model", "other-model"))

    def test_errors_tool_tool_model_no_errors_and_window(self):
        # A known tool/model with no error steps returns the
        # empty groups, and a window dropping every error does
        # too — the name is checked against the whole session
        # first, like the CLI and the templates.
        self._init()
        self._seed_error_log()
        self.assertEqual(self._errors(2, {"model": "gpt-5"}),
                         {"model": "gpt-5", "errors": 0,
                          "groups": [], "error_seqs": []})
        self.assertEqual(
            self._errors(3, {"tool": "fetch",
                             "until": "2020-01-01T00:00:00Z"}),
            {"tool": "fetch", "errors": 0,
             "groups": [], "error_seqs": []})
        self.assertEqual(
            self._errors(4, {"tool": "search", "last": "1h"})
            ["error_seqs"], [2])

    def test_errors_tool_tool_model_rejects_bad_arguments(self):
        self._init()
        self._seed_error_log()
        for arguments in (
                {"tool": "bogus"}, {"model": "bogus"},
                {"tool": ""}, {"model": ""},
                {"tool": 5}, {"model": ["gpt-5"]},
                {"type": "tool_result", "tool": "fetch"},
                {"type": "tool_result", "model": "other-model"},
                {"tool": "fetch", "model": "other-model"},
                {"type": "tool_result", "tool": "fetch",
                 "model": "other-model"}):
            response = _call(self.server, 2, "blackbox_errors",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_errors_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_error_log()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = _call(self.server, 2, "blackbox_errors",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_errors_tool_limit_bounds_groups_like_the_prompt(self):
        # 'limit' is the summarize_errors prompt's bound on the
        # tool, the resource and the templates too, through the
        # shared limit_errors: newest groups, total count kept,
        # omitted groups reported.
        self._init()
        self._seed_error_log()
        result = self._errors(2, {"limit": 2})
        self.assertEqual(result["errors"], 4)
        self.assertEqual(len(result["groups"]), 2)
        self.assertEqual(result["error_seqs"], [4, 5, 6])
        self.assertEqual(result["limit"], 2)
        self.assertEqual(result["groups_total"], 3)
        self.assertEqual(result["groups_omitted"], 1)
        self.assertEqual(result["errors_omitted"], 1)
        from blackbox.aggregates import (errors_slice,
                                         limit_errors,
                                         session_errors)
        self.assertEqual(result, limit_errors(
            session_errors(load_records(self.path)), 2))
        for uri in ("blackbox://session/errors?limit=2",):
            response = self.server.handle_message(
                _request(3, "resources/read", {"uri": uri}))
            self.assertEqual(
                json.loads(
                    response["result"]["contents"][0]["text"]),
                result)
        # A slice under the bound, on the tool and the template.
        sliced = self._errors(4, {"type": "tool_result",
                                  "limit": 1})
        self.assertEqual(sliced, limit_errors(errors_slice(
            session_errors(load_records(self.path)),
            "type", "tool_result"), 1))
        response = self.server.handle_message(
            _request(5, "resources/read",
                     {"uri": "blackbox://session/errors/type/"
                             "tool_result?limit=1"}))
        self.assertEqual(
            json.loads(response["result"]["contents"][0]["text"]),
            sliced)
        # The prompt's lines are the same bounded report.
        lines = self.server._error_lines(limit=2)
        self.assertIn("4 error steps in 3 groups:", lines)
        self.assertIn("... and 1 more error steps in 1 more "
                      "groups", lines)
        # Unbounded by default, as before.
        self.assertNotIn("limit", self._errors(6, {}))

    def test_errors_limit_rejects_bad_values_everywhere(self):
        self._init()
        self._seed_error_log()
        for bad in (0, -1, True, "2", 2.5):
            response = _call(self.server, 2, "blackbox_errors",
                             {"limit": bad})
            self.assertEqual(response["error"]["code"], -32602, bad)
        for uri in ("blackbox://session/errors?limit=0",
                    "blackbox://session/errors?limit=-1",
                    "blackbox://session/errors?limit=abc",
                    "blackbox://session/errors?limit=2.5",
                    "blackbox://session/errors?limit=",
                    "blackbox://session/errors/tool/fetch"
                    "?limit=abc",
                    "blackbox://session/errors/model/other-model"
                    "?limit=0",
                    "blackbox://session/errors/type/tool_result"
                    "?limit="):
            response = self.server.handle_message(
                _request(3, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602, uri)

    def _aggregates(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_aggregates",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def _seed_aggregates_log(self):
        """A priced gpt-5 call invoking search, an unpriced
        unknown-model call invoking fetch, and a fetch result that
        errored."""
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340})
        rec.record("tool_call", {"tool": "search", "args": {}})
        rec.record("tool_result", {"tool": "search", "result": "ok"})
        rec.record("model_call", {"model": "other-model", "prompt": "hi"},
                   tokens={"input": 100, "output": 50})
        rec.record("tool_call", {"tool": "fetch", "args": {}})
        rec.record("tool_result",
                   {"tool": "fetch", "error": "connection refused"})

    def test_aggregates_tool_returns_session_totals(self):
        self._init()
        self._seed_aggregates_log()
        result = self._aggregates(2, {})
        self.assertEqual(result["steps"], 6)
        self.assertEqual(result["total_tokens"], 1690)
        self.assertAlmostEqual(result["total_cost_usd"], 0.0049,
                               places=6)
        self.assertEqual(result["unpriced_model_calls"], 1)
        self.assertEqual(result["by_type"],
                         {"model_call": 2, "tool_call": 2,
                          "tool_result": 2})
        self.assertEqual(result["by_tool"], {"search": 1, "fetch": 1})
        gpt5 = result["by_model"]["gpt-5"]
        self.assertEqual(gpt5["calls"], 1)
        self.assertEqual((gpt5["input_tokens"], gpt5["output_tokens"]),
                         (1200, 340))
        self.assertAlmostEqual(gpt5["cost_usd"], 0.0049, places=6)
        self.assertIsNone(result["by_model"]["other-model"]["cost_usd"])
        self.assertEqual(result["errors"], 1)
        self.assertEqual(result["error_seqs"], [5])
        self.assertEqual(set(result["slowest_step"]),
                         {"seq", "type", "latency_seconds"})

    def test_aggregates_tool_agrees_with_cli_and_resource(self):
        self._init()
        self._seed_aggregates_log()
        from blackbox.aggregates import session_aggregates
        expected = session_aggregates(load_records(self.path))
        self.assertEqual(self._aggregates(2, {}), expected)
        response = self.server.handle_message(_request(
            3, "resources/read",
            {"uri": "blackbox://session/aggregates"}))
        resource = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(self._aggregates(4, {}), resource)

    def test_aggregates_tool_window_narrows_the_session(self):
        self._init()
        self._seed_aggregates_log()
        # Every step was recorded just now, so a window starting in
        # 2020 keeps the whole session and one ending in 2020 keeps
        # none of it.
        result = self._aggregates(
            2, {"since": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["steps"], 6)
        result = self._aggregates(
            3, {"until": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["steps"], 0)
        self.assertIsNone(result["started"])
        self.assertIsNone(result["ended"])
        result = self._aggregates(4, {"last": "1h"})
        self.assertEqual(result["steps"], 6)

    def test_aggregates_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = _call(self.server, 2, "blackbox_aggregates",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_aggregates_tool_model_slice(self):
        self._init()
        self._seed_aggregates_log()
        result = self._aggregates(2, {"model": "gpt-5"})
        self.assertEqual(result["model"], "gpt-5")
        self.assertEqual(result["calls"], 1)
        self.assertEqual((result["input_tokens"],
                          result["output_tokens"],
                          result["tokens"]), (1200, 340, 0))
        self.assertAlmostEqual(result["cost_usd"], 0.0049, places=6)
        # An unpriced model costs None, never a guessed number.
        result = self._aggregates(3, {"model": "other-model"})
        self.assertEqual(result["calls"], 1)
        self.assertIsNone(result["cost_usd"])

    def test_aggregates_tool_tool_slice(self):
        self._init()
        self._seed_aggregates_log()
        # search is charged with the gpt-5 call that invoked it;
        # fetch with the unpriced other-model call.
        result = self._aggregates(2, {"tool": "search"})
        self.assertEqual(result["tool"], "search")
        self.assertEqual(result["calls"], 1)
        self.assertEqual((result["input_tokens"],
                          result["output_tokens"]), (1200, 340))
        self.assertAlmostEqual(result["cost_usd"], 0.0049, places=6)
        self.assertEqual(result["unpriced_calls"], 0)
        result = self._aggregates(3, {"tool": "fetch"})
        self.assertEqual((result["input_tokens"],
                          result["output_tokens"]), (100, 50))
        self.assertIsNone(result["cost_usd"])
        self.assertEqual(result["unpriced_calls"], 1)

    def test_aggregates_tool_slices_agree_with_templates(self):
        self._init()
        self._seed_aggregates_log()
        from blackbox.aggregates import cost_slice, cost_totals
        totals = cost_totals(load_records(self.path))
        for msg_id, kind, name in ((2, "model", "gpt-5"),
                                   (3, "tool", "search")):
            result = self._aggregates(msg_id, {kind: name})
            self.assertEqual(result, cost_slice(totals, kind, name))
            response = self.server.handle_message(_request(
                msg_id + 10, "resources/read",
                {"uri": "blackbox://session/aggregates/%s/%s"
                        % (kind, name)}))
            template = json.loads(
                response["result"]["contents"][0]["text"])
            self.assertEqual(result, template)

    def test_aggregates_tool_slice_window_narrows_the_session(self):
        self._init()
        self._seed_aggregates_log()
        result = self._aggregates(
            2, {"model": "gpt-5",
                "since": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["calls"], 1)
        result = self._aggregates(3, {"tool": "search",
                                      "last": "1h"})
        self.assertEqual(result["calls"], 1)
        # A window that drops every step leaves the model/tool
        # not in the session, like the aggregates templates.
        for arguments in (
                {"model": "gpt-5",
                 "until": "2020-01-01T00:00:00Z"},
                {"tool": "search",
                 "until": "2020-01-01T00:00:00Z"}):
            response = _call(self.server, 4, "blackbox_aggregates",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_aggregates_tool_slice_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        for arguments in (
                {"model": "gpt-5", "tool": "search"},  # one slice
                {"model": ""},  # empty name
                {"tool": ""},
                {"model": 5},  # must be a string
                {"tool": ["search"]},
                {"model": "claude-sonnet-4"},  # no such model
                {"tool": "browse"},  # no such tool
        ):
            response = _call(self.server, 2, "blackbox_aggregates",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _trace(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_trace",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def test_trace_tool_returns_single_step(self):
        self._init()
        self._seed_aggregates_log()
        result = self._trace(2, {"seq": 2})
        self.assertEqual(result["seq"], 2)
        self.assertEqual((result["before"], result["after"]), (0, 0))
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["total"], 6)
        record = result["records"][0]
        self.assertEqual(record["seq"], 2)
        self.assertEqual(record["type"], "tool_result")
        self.assertEqual(record["payload"]["tool"], "search")
        self.assertIn("hash", record)
        self.assertIn("prev_hash", record)

    def test_trace_tool_agrees_with_record_template(self):
        self._init()
        self._seed_aggregates_log()
        result = self._trace(2, {"seq": 4})
        response = self.server.handle_message(_request(
            3, "resources/read",
            {"uri": "blackbox://session/record/4"}))
        template = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(result["records"], [template])

    def test_trace_tool_window_around_seq(self):
        self._init()
        self._seed_aggregates_log()
        result = self._trace(2, {"seq": 2, "before": 1, "after": 2})
        self.assertEqual([r["seq"] for r in result["records"]],
                         [1, 2, 3, 4])
        self.assertEqual(result["count"], 4)
        # Clamped at the session's ends: no step before 0, none
        # after the last.
        result = self._trace(3, {"seq": 0, "before": 5})
        self.assertEqual([r["seq"] for r in result["records"]], [0])
        result = self._trace(4, {"seq": 5, "after": 5})
        self.assertEqual([r["seq"] for r in result["records"]], [5])
        # A window of exactly 100 steps is allowed.
        result = self._trace(5, {"seq": 2, "before": 50, "after": 49})
        self.assertEqual([r["seq"] for r in result["records"]],
                         [0, 1, 2, 3, 4, 5])

    def test_trace_tool_window_narrows_the_session(self):
        self._init()
        self._seed_aggregates_log()
        # Every step was recorded just now, so a window starting in
        # 2020 keeps the whole session and one ending in 2020 keeps
        # none of it — the step is not in the session.
        result = self._trace(
            2, {"seq": 0, "since": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["total"], 6)
        response = _call(self.server, 3, "blackbox_trace",
                         {"seq": 0, "until": "2020-01-01T00:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)
        result = self._trace(4, {"seq": 5, "last": "1h"})
        self.assertEqual(result["total"], 6)

    def test_trace_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        for arguments in (
                {},  # seq is required
                {"seq": "2"},  # must be an integer
                {"seq": True},  # a bool is not an integer
                {"seq": 2.0},  # a float is not an integer
                {"seq": 99},  # no such step
                {"seq": 0, "before": -1},
                {"seq": 0, "after": -1},
                {"seq": 0, "before": 1.5},
                {"seq": 0, "after": "1"},
                {"seq": 0, "before": 60, "after": 50},  # over 100
                {"seq": 0, "since": 5},  # must be a string
                {"seq": 0, "until": ["2020-01-01T00:00:00Z"]},
                {"seq": 0, "last": 10},
                {"seq": 0, "since": ""},  # empty is not a timestamp
                {"seq": 0, "until": ""},
                {"seq": 0, "last": ""},
                {"seq": 0, "since": "2026-11-24T01:00:00"},  # no tz
                {"seq": 0, "last": "10x"},  # not a duration
                {"seq": 0, "since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"seq": 0, "last": "10m",
                 "since": "2026-11-24T01:00:00Z"},
                {"seq": 0, "last": "10m",
                 "until": "2026-11-24T01:00:00Z"},
        ):
            response = _call(self.server, 2, "blackbox_trace",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_trace_tool_rejects_summary_seq(self):
        self._init()
        self._seed_aggregates_log()
        # Closing the server writes the summary record (seq 6):
        # it is bookkeeping, not a step, so tracing it is an error.
        self.server.close()
        response = _call(self.server, 2, "blackbox_trace",
                         {"seq": 6})
        self.assertEqual(response["error"]["code"], -32602)

    def test_trace_tool_type_filter_window_within_slice(self):
        self._init()
        self._seed_aggregates_log()
        # The tool advertises the three filter arguments.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        trace = next(t for t in response["result"]["tools"]
                     if t["name"] == "blackbox_trace")
        properties = trace["inputSchema"]["properties"]
        for kind in ("type", "model", "tool"):
            self.assertEqual(properties[kind]["type"], "string")
        # With type=model_call only steps 0 and 3 are in the
        # session, so before/after count neighbours within that
        # slice: the tool steps between them are skipped, and
        # total is the slice's step count.
        result = self._trace(3, {"seq": 3, "type": "model_call",
                                 "before": 1, "after": 1})
        self.assertEqual(result["type"], "model_call")
        self.assertEqual([r["seq"] for r in result["records"]],
                         [0, 3])
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["total"], 2)
        result = self._trace(4, {"seq": 1, "type": "tool_call",
                                 "after": 1})
        self.assertEqual([r["seq"] for r in result["records"]],
                         [1, 4])
        self.assertEqual(result["total"], 2)

    def test_trace_tool_model_and_tool_filters(self):
        self._init()
        self._seed_aggregates_log()
        # model=gpt-5 keeps only step 0, the same record the
        # unfiltered tool returns for it.
        result = self._trace(2, {"seq": 0, "model": "gpt-5"})
        self.assertEqual(result["model"], "gpt-5")
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["records"],
                         self._trace(3, {"seq": 0})["records"])
        # Clamped at the slice's ends, like the session's.
        result = self._trace(4, {"seq": 3, "model": "other-model",
                                 "before": 5, "after": 5})
        self.assertEqual([r["seq"] for r in result["records"]], [3])
        self.assertEqual(result["total"], 1)
        # tool=search keeps the call and its result; tool=fetch
        # the fetch pair.
        result = self._trace(5, {"seq": 2, "tool": "search",
                                 "before": 1})
        self.assertEqual(result["tool"], "search")
        self.assertEqual([r["seq"] for r in result["records"]],
                         [1, 2])
        self.assertEqual(result["total"], 2)
        result = self._trace(6, {"seq": 4, "tool": "fetch",
                                 "after": 1})
        self.assertEqual([r["seq"] for r in result["records"]],
                         [4, 5])

    def test_trace_tool_filter_drops_step(self):
        self._init()
        self._seed_aggregates_log()
        # A step the filter drops is not in the session, like
        # one the time window dropped.
        for arguments in ({"seq": 1, "type": "model_call"},
                          {"seq": 0, "tool": "search"},
                          {"seq": 2, "model": "gpt-5"},
                          {"seq": 3, "tool": "fetch"}):
            response = _call(self.server, 2, "blackbox_trace",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
            self.assertIn("no step %d" % arguments["seq"],
                          response["error"]["message"])

    def test_trace_tool_filter_window(self):
        self._init()
        self._seed_aggregates_log()
        # The name is checked against the whole session before
        # the window, like the trace/{seq} template: a window
        # dropping every matching step leaves a known name (the
        # step is then not in the session, not an unknown tool),
        # and last=1h keeps the just-recorded steps.
        response = _call(self.server, 2, "blackbox_trace",
                         {"seq": 1, "tool": "search",
                          "until": "2020-01-01T00:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step 1", response["error"]["message"])
        result = self._trace(3, {"seq": 1, "tool": "search",
                                 "after": 1, "last": "1h"})
        self.assertEqual([r["seq"] for r in result["records"]],
                         [1, 2])
        result = self._trace(
            4, {"seq": 3, "type": "model_call", "before": 1,
                "since": "2020-01-01T00:00:00Z"})
        self.assertEqual([r["seq"] for r in result["records"]],
                         [0, 3])

    def test_trace_tool_filter_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        # Closing writes the summary record: its type is not a
        # step type the session has, so type=summary is unknown.
        self.server.close()
        for arguments in (
                {"seq": 0, "type": "model_call",
                 "model": "gpt-5"},  # one slice only
                {"seq": 0, "type": "tool_call", "tool": "search"},
                {"seq": 0, "model": "gpt-5", "tool": "search"},
                {"seq": 0, "type": ""},  # empty name
                {"seq": 0, "model": ""},
                {"seq": 0, "tool": ""},
                {"seq": 0, "type": 5},  # must be a string
                {"seq": 0, "model": ["gpt-5"]},
                {"seq": 0, "tool": True},
                {"seq": 0, "type": "bogus"},  # no such type
                {"seq": 0, "type": "summary"},
                {"seq": 0, "model": "bogus"},  # no such model
                {"seq": 0, "tool": "bogus"},  # no such tool
                # The match is exact, like the trace template's
                # filters, not the query tool's case-insensitive
                # one.
                {"seq": 0, "type": "Model_Call"},
                {"seq": 0, "model": "GPT-5"},
                {"seq": 1, "tool": "Search"},
                {"seq": 1, "tool": "search",
                 "since": "not-a-time"},  # bad window, known name
        ):
            response = _call(self.server, 2, "blackbox_trace",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = _call(self.server, 3, "blackbox_trace",
                         {"seq": 0, "tool": "bogus"})
        self.assertIn("bogus", response["error"]["message"])
        response = _call(self.server, 4, "blackbox_trace",
                         {"seq": 0, "model": "gpt-5",
                          "tool": "search"})
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def _diff(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_diff",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def test_diff_tool_returns_the_diff(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        result = self._diff(2, {"otherPath": other})
        # Same diff `blackbox diff` prints for these runs: steps
        # 1-2 changed (query, then an error result), one extra
        # fetch call, same 1690 tokens on both sides.
        self.assertEqual(result["run_a"], {"steps": 4, "tokens": 1690})
        self.assertEqual(result["run_b"], {"steps": 5, "tokens": 1690})
        self.assertEqual(result["tokens_diff"], 0)
        self.assertFalse(result["identical"])
        self.assertEqual([c["position"] for c in result["changed"]],
                         [1, 2])
        self.assertEqual(len(result["added"]), 1)
        self.assertEqual(result["added"][0]["payload"]["tool"], "fetch")
        self.assertEqual(result["removed"], [])
        gpt5 = result["per_model"]["gpt-5"]
        self.assertEqual(gpt5["tokens_a"], 1690)
        self.assertEqual(gpt5["tokens_b"], 1690)
        self.assertEqual(gpt5["tokens_delta"], 0)
        self.assertEqual(gpt5["cost_usd_a"], 0.005525)
        self.assertEqual(gpt5["cost_usd_b"], 0.005525)
        self.assertEqual(gpt5["cost_usd_delta"], 0)
        self.assertEqual(len(result["new_errors"]), 1)
        self.assertEqual(result["new_errors"][0]["payload"],
                         {"tool": "search", "error": "timed out"})
        self.assertEqual(result["fixed_errors"], [])
        self.assertEqual(result["errors_a"], 0)
        self.assertEqual(result["errors_b"], 1)

    def test_diff_tool_agrees_with_resource_and_template(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        result = self._diff(2, {"otherPath": other})
        response = self.server.handle_message(_request(
            3, "resources/read",
            {"uri": "blackbox://session/diff?other_path=" + other}))
        resource = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(result, resource)
        response = self.server.handle_message(_request(
            4, "resources/read",
            {"uri": "blackbox://session/diff/" + other}))
        template = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(result, template)

    def test_diff_tool_identical_runs(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other)
        result = self._diff(2, {"otherPath": other})
        self.assertTrue(result["identical"])
        self.assertEqual(result["changed"], [])
        self.assertEqual(result["added"], [])
        self.assertEqual(result["removed"], [])
        self.assertEqual(result["tokens_diff"], 0)

    def test_diff_tool_window_narrows_both_runs(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        # Every step was recorded just now, so a window starting
        # in 2020 keeps both runs whole and one ending in 2020
        # keeps neither — two empty runs are identical.
        result = self._diff(2, {"otherPath": other,
                                "since": "2020-01-01T00:00:00Z"})
        self.assertFalse(result["identical"])
        self.assertEqual(result["run_a"]["steps"], 4)
        result = self._diff(3, {"otherPath": other,
                                "until": "2020-01-01T00:00:00Z"})
        self.assertTrue(result["identical"])
        self.assertEqual(result["run_a"], {"steps": 0, "tokens": 0})
        self.assertEqual(result["run_b"], {"steps": 0, "tokens": 0})
        result = self._diff(4, {"otherPath": other, "last": "1h"})
        self.assertFalse(result["identical"])
        self.assertEqual(result["run_a"]["steps"], 4)
        # Two windows of one session: the same log as the other
        # run, narrowed to a window that keeps nothing, is
        # identical to itself.
        result = self._diff(5, {"otherPath": self.path,
                                "until": "2020-01-01T00:00:00Z"})
        self.assertTrue(result["identical"])
        self.assertEqual(result["run_a"]["steps"], 0)

    def test_diff_tool_rejects_bad_arguments(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other)
        missing = os.path.join(self.tmp.name, "nope.jsonl")
        for arguments in (
                {},  # otherPath is required
                {"otherPath": 5},  # must be a string
                {"otherPath": ""},  # must not be empty
                {"otherPath": missing},  # no such log
                {"otherPath": other, "since": 5},
                {"otherPath": other, "until": ["2020-01-01T00:00:00Z"]},
                {"otherPath": other, "last": 10},
                {"otherPath": other, "since": ""},
                {"otherPath": other, "until": ""},
                {"otherPath": other, "last": ""},
                {"otherPath": other,
                 "since": "2026-11-24T01:00:00"},  # no timezone
                {"otherPath": other, "last": "10x"},  # not a duration
                {"otherPath": other,
                 "since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"otherPath": other, "last": "10m",
                 "since": "2026-11-24T01:00:00Z"},
                {"otherPath": other, "last": "10m",
                 "until": "2026-11-24T01:00:00Z"},
        ):
            response = _call(self.server, 2, "blackbox_diff",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_diff_tool_is_read_only(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        with open(self.path, "rb") as f:
            before = f.read()
        self._diff(2, {"otherPath": other})
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)

    def _span(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_span",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def _span_tool_seqs(self, result):
        # The span id is the step number, zero-padded to 16 hex.
        return [int(span["spanId"], 16) for span in result["spans"]]

    def test_span_tool_returns_single_span(self):
        self._init()
        self._seed_aggregates_log()
        result = self._span(2, {"seq": 2})
        self.assertEqual(result["seq"], 2)
        self.assertEqual((result["before"], result["after"]), (0, 0))
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["total"], 6)
        span = result["spans"][0]
        self.assertEqual(span["spanId"], "%016x" % 2)
        self.assertEqual(span["name"], "tool_result")
        records = load_records(self.path)
        self.assertEqual(span["traceId"], records[0]["hash"][:32])
        self.assertEqual(span["startTimeUnixNano"],
                         _nanos(records[2]["ts"]))
        self.assertEqual(span["endTimeUnixNano"],
                         _nanos(records[3]["ts"]))

    def test_span_tool_agrees_with_span_template(self):
        self._init()
        self._record_session()
        result = self._span(2, {"seq": 0})
        response = self.server.handle_message(_request(
            3, "resources/read",
            {"uri": "blackbox://session/span/0"}))
        template = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(result["spans"], [template])
        # The priced gpt-5 call carries its USD cost, never a
        # guessed number: 1200 in + 340 out = $0.0049.
        attrs = {a["key"]: a["value"]
                 for a in result["spans"][0]["attributes"]}
        self.assertEqual(attrs["blackbox.cost_usd"]["doubleValue"],
                         0.0049)

    def test_span_tool_window_around_seq(self):
        self._init()
        self._seed_aggregates_log()
        result = self._span(2, {"seq": 2, "before": 1, "after": 2})
        self.assertEqual(self._span_tool_seqs(result), [1, 2, 3, 4])
        self.assertEqual(result["count"], 4)
        # Clamped at the session's ends: no step before 0, none
        # after the last.
        result = self._span(3, {"seq": 0, "before": 5})
        self.assertEqual(self._span_tool_seqs(result), [0])
        result = self._span(4, {"seq": 5, "after": 5})
        self.assertEqual(self._span_tool_seqs(result), [5])
        # A window of exactly 100 steps is allowed.
        result = self._span(5, {"seq": 2, "before": 50, "after": 49})
        self.assertEqual(self._span_tool_seqs(result), [0, 1, 2, 3, 4, 5])

    def test_span_tool_window_narrows_the_session(self):
        self._init()
        self._seed_aggregates_log()
        # Every step was recorded just now, so a window starting in
        # 2020 keeps the whole session and one ending in 2020 keeps
        # none of it — the step is not in the session.
        result = self._span(
            2, {"seq": 0, "since": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["total"], 6)
        response = _call(self.server, 3, "blackbox_span",
                         {"seq": 0, "until": "2020-01-01T00:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)
        result = self._span(4, {"seq": 5, "last": "1h"})
        self.assertEqual(result["total"], 6)

    def test_span_tool_causal_parents(self):
        self._init()
        # One model_call invoking search twice, then both results:
        # the chain hangs each step off the previous one, the causal
        # tree hangs both calls off the model_call and pairs each
        # result with its call, first-in first-out.
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340})
        rec.record("tool_call", {"tool": "search", "args": {}})
        rec.record("tool_call", {"tool": "search", "args": {}})
        rec.record("tool_result", {"tool": "search", "result": "one"})
        rec.record("tool_result", {"tool": "search", "result": "two"})
        result = self._span(2, {"seq": 2, "before": 2, "after": 2,
                                "causal": True})
        self.assertTrue(result["causal"])
        self.assertEqual(result["count"], 5)
        parents = {int(span["spanId"], 16):
                   (int(span["parentSpanId"], 16)
                    if "parentSpanId" in span else None)
                   for span in result["spans"]}
        self.assertEqual(parents, {0: None, 1: 0, 2: 0, 3: 1, 4: 2})
        for span in result["spans"]:
            attrs = {a["key"]: a["value"] for a in span["attributes"]}
            self.assertTrue(attrs["blackbox.causal_parent"]
                            ["boolValue"])
        # Without causal the same window keeps the chain parents:
        # each span's parent is the previous record's hash prefix.
        result = self._span(3, {"seq": 2, "before": 2, "after": 2})
        self.assertFalse(result["causal"])
        records = load_records(self.path)
        parents = {int(span["spanId"], 16): span.get("parentSpanId")
                   for span in result["spans"]}
        self.assertEqual(parents, {
            0: None,
            1: records[0]["hash"][:16],
            2: records[1]["hash"][:16],
            3: records[2]["hash"][:16],
            4: records[3]["hash"][:16],
        })

    def test_span_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        for arguments in (
                {},  # seq is required
                {"seq": "2"},  # must be an integer
                {"seq": True},  # a bool is not an integer
                {"seq": 2.0},  # a float is not an integer
                {"seq": 99},  # no such step
                {"seq": 0, "before": -1},
                {"seq": 0, "after": -1},
                {"seq": 0, "before": 1.5},
                {"seq": 0, "after": "1"},
                {"seq": 0, "before": 60, "after": 50},  # over 100
                {"seq": 0, "since": 5},  # must be a string
                {"seq": 0, "until": ["2020-01-01T00:00:00Z"]},
                {"seq": 0, "last": 10},
                {"seq": 0, "since": ""},  # empty is not a timestamp
                {"seq": 0, "until": ""},
                {"seq": 0, "last": ""},
                {"seq": 0, "since": "2026-11-24T01:00:00"},  # no tz
                {"seq": 0, "last": "10x"},  # not a duration
                {"seq": 0, "since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"seq": 0, "last": "10m",
                 "since": "2026-11-24T01:00:00Z"},
                {"seq": 0, "last": "10m",
                 "until": "2026-11-24T01:00:00Z"},
                {"seq": 0, "causal": "yes"},  # must be a boolean
                {"seq": 0, "causal": 1},
        ):
            response = _call(self.server, 2, "blackbox_span",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_span_tool_rejects_summary_seq(self):
        self._init()
        self._seed_aggregates_log()
        # Closing the server writes the summary record (seq 6):
        # it is bookkeeping, not a step, so spanning it is an error.
        self.server.close()
        response = _call(self.server, 2, "blackbox_span",
                         {"seq": 6})
        self.assertEqual(response["error"]["code"], -32602)

    def test_span_tool_rejects_step_without_usable_timestamp(self):
        # A step whose timestamp does not parse has no honest start
        # or end time, so the tool is an error instead of a span
        # with invented times — the same rule as the template.
        path = os.path.join(self.tmp.name, "bad-ts.jsonl")
        with open(path, "w", encoding="utf-8") as f:
            f.write(json.dumps({
                "seq": 0, "ts": "not-a-time", "type": "model_call",
                "payload": {"model": "gpt-5", "prompt": "hi"},
                "tokens": {"input": 1, "output": 1},
                "prev_hash": "0" * 64, "hash": "a" * 64}) + "\n")
        server = MCPServer(path, task="bad ts")
        try:
            server.handle_message(
                _request(1, "initialize",
                         {"protocolVersion": "2024-11-05"}))
            response = _call(server, 2, "blackbox_span", {"seq": 0})
            self.assertEqual(response["error"]["code"], -32602)
        finally:
            try:
                server.close()
            except Exception:
                pass

    def test_span_tool_is_read_only(self):
        self._init()
        self._seed_aggregates_log()
        with open(self.path, "rb") as f:
            before = f.read()
        self._span(2, {"seq": 2, "before": 1, "after": 1})
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)

    def test_span_tool_type_filter_window_within_slice(self):
        self._init()
        self._seed_aggregates_log()
        # The tool advertises the three filter arguments.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        span_tool = next(t for t in response["result"]["tools"]
                         if t["name"] == "blackbox_span")
        properties = span_tool["inputSchema"]["properties"]
        for kind in ("type", "model", "tool"):
            self.assertEqual(properties[kind]["type"], "string")
        # With type=model_call only steps 0 and 3 are in the
        # session, so before/after count neighbours within that
        # slice: the tool steps between them are skipped, and
        # total is the slice's step count — the same window the
        # span/{seq} template's ?type= filter serves. The spans
        # themselves are unchanged, built from the whole
        # session: seq 0 still ends at seq 1.
        result = self._span(
            3, {"seq": 3, "type": "model_call",
                "before": 1, "after": 1})
        self.assertEqual(result["type"], "model_call")
        self.assertEqual(self._span_tool_seqs(result), [0, 3])
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["total"], 2)
        records = load_records(self.path)
        self.assertEqual(result["spans"][0],
                         session_span(records, 0))
        self.assertEqual(result["spans"][0]["endTimeUnixNano"],
                         _nanos(records[1]["ts"]))
        result = self._span(
            4, {"seq": 1, "type": "tool_call", "after": 1})
        self.assertEqual(self._span_tool_seqs(result), [1, 4])
        self.assertEqual(result["total"], 2)
        template = self.server.handle_message(_request(
            5, "resources/read",
            {"uri": "blackbox://session/span/3"
                    "?type=model_call&before=1"}))
        self.assertEqual(
            self._span(6, {"seq": 3, "type": "model_call",
                           "before": 1}),
            json.loads(
                template["result"]["contents"][0]["text"]))

    def test_span_tool_model_and_tool_filters(self):
        self._init()
        self._seed_aggregates_log()
        # model=gpt-5 keeps only step 0, the same span the
        # unfiltered tool returns for it.
        result = self._span(2, {"seq": 0, "model": "gpt-5"})
        self.assertEqual(result["model"], "gpt-5")
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["spans"],
                         self._span(3, {"seq": 0})["spans"])
        # Clamped at the slice's ends, like the session's.
        result = self._span(
            4, {"seq": 3, "model": "other-model",
                "before": 5, "after": 5})
        self.assertEqual(self._span_tool_seqs(result), [3])
        self.assertEqual(result["total"], 1)
        # tool=search keeps the call and its result; tool=fetch
        # the fetch pair.
        result = self._span(
            5, {"seq": 2, "tool": "search", "before": 1})
        self.assertEqual(result["tool"], "search")
        self.assertEqual(self._span_tool_seqs(result), [1, 2])
        self.assertEqual(result["total"], 2)
        result = self._span(
            6, {"seq": 4, "tool": "fetch", "after": 1})
        self.assertEqual(self._span_tool_seqs(result), [4, 5])
        # Causal parent outside the slice: the tool_call hangs
        # off the model_call that decided it, exactly as the
        # unfiltered causal span does.
        result = self._span(
            7, {"seq": 1, "tool": "search", "causal": True})
        self.assertTrue(result["causal"])
        self.assertEqual(result["spans"][0]["parentSpanId"],
                         "%016x" % 0)
        records = load_records(self.path)
        self.assertEqual(result["spans"][0],
                         session_span(records, 1, causal=True))

    def test_span_tool_filter_drops_step(self):
        self._init()
        self._seed_aggregates_log()
        # A step the filter drops is not in the session, like
        # one the time window dropped — and so is the summary
        # record, which a filtered read never serves.
        for arguments in ({"seq": 1, "type": "model_call"},
                          {"seq": 0, "tool": "search"},
                          {"seq": 2, "model": "gpt-5"},
                          {"seq": 3, "tool": "fetch"}):
            response = _call(self.server, 2, "blackbox_span",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
            self.assertIn("no step %d" % arguments["seq"],
                          response["error"]["message"])
        self.server.close()  # writes the summary record, seq 6
        response = _call(self.server, 3, "blackbox_span",
                         {"seq": 6, "type": "model_call"})
        self.assertEqual(response["error"]["code"], -32602)

    def test_span_tool_filter_window(self):
        self._init()
        self._seed_aggregates_log()
        # The name is checked against the whole session before
        # the window, like the span/{seq} template: a window
        # dropping every matching step leaves a known name (the
        # step is then not in the session, not an unknown
        # tool), and last=1h keeps the just-recorded steps.
        response = _call(self.server, 2, "blackbox_span",
                         {"seq": 1, "tool": "search",
                          "until": "2020-01-01T00:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step 1", response["error"]["message"])
        result = self._span(
            3, {"seq": 1, "tool": "search", "after": 1,
                "last": "1h"})
        self.assertEqual(self._span_tool_seqs(result), [1, 2])
        result = self._span(
            4, {"seq": 3, "type": "model_call", "before": 1,
                "since": "2020-01-01T00:00:00Z"})
        self.assertEqual(self._span_tool_seqs(result), [0, 3])

    def test_span_tool_filter_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        # Closing writes the summary record: its type is not a
        # step type the session has, so type=summary is unknown.
        self.server.close()
        for arguments in (
                {"seq": 0, "type": "model_call",
                 "model": "gpt-5"},  # one slice only
                {"seq": 0, "type": "tool_call", "tool": "search"},
                {"seq": 0, "model": "gpt-5", "tool": "search"},
                {"seq": 0, "type": ""},  # empty name
                {"seq": 0, "model": ""},
                {"seq": 0, "tool": ""},
                {"seq": 0, "type": 5},  # must be a string
                {"seq": 0, "model": ["gpt-5"]},
                {"seq": 0, "tool": True},
                {"seq": 0, "type": "bogus"},  # no such type
                {"seq": 0, "type": "summary"},
                {"seq": 0, "model": "bogus"},  # no such model
                {"seq": 0, "tool": "bogus"},  # no such tool
                # The match is exact, like the span template's
                # filters, not the query tool's case-insensitive
                # one.
                {"seq": 0, "type": "Model_Call"},
                {"seq": 0, "model": "GPT-5"},
                {"seq": 1, "tool": "Search"},
                {"seq": 1, "tool": "search",
                 "since": "not-a-time"},  # bad window, known name
                {"seq": 1, "tool": "search", "last": "1h",
                 "since": "2026-11-24T01:00:00Z"},
                {"seq": 1, "tool": "search",
                 "causal": "yes"},  # must be a boolean
        ):
            response = _call(self.server, 2, "blackbox_span",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = _call(self.server, 3, "blackbox_span",
                         {"seq": 0, "tool": "bogus"})
        self.assertIn("bogus", response["error"]["message"])
        response = _call(self.server, 4, "blackbox_span",
                         {"seq": 0, "model": "gpt-5",
                          "tool": "search"})
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def _transcript(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_transcript",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def _transcript_tool_seqs(self, result):
        return [line["seq"] for line in result["lines"]]

    def test_transcript_tool_returns_single_line(self):
        self._init()
        self._seed_aggregates_log()
        result = self._transcript(2, {"seq": 1})
        self.assertEqual(result["seq"], 1)
        self.assertEqual((result["before"], result["after"]), (0, 0))
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["total"], 6)
        self.assertEqual(len(result["lines"]), 1)
        line = result["lines"][0]
        self.assertEqual(line["seq"], 1)
        self.assertIn("tool_call", line["line"])
        self.assertIn("search()", line["line"])

    def test_transcript_tool_agrees_with_transcript_template(self):
        self._init()
        self._record_session()
        result = self._transcript(2, {"seq": 0})
        response = self.server.handle_message(_request(
            3, "resources/read",
            {"uri": "blackbox://session/transcript/0"}))
        template = response["result"]["contents"][0]["text"]
        self.assertEqual(result["lines"], [{"seq": 0, "line": template}])
        # The model_call line carries its prompt line, like the
        # transcript resource does.
        self.assertIn("model_call", template)
        self.assertIn("prompt: hi", template)

    def test_transcript_tool_window_around_seq(self):
        self._init()
        self._seed_aggregates_log()
        result = self._transcript(2, {"seq": 2, "before": 1, "after": 2})
        self.assertEqual(self._transcript_tool_seqs(result), [1, 2, 3, 4])
        self.assertEqual(result["count"], 4)
        # Clamped at the session's ends: no step before 0, none
        # after the last.
        result = self._transcript(3, {"seq": 0, "before": 5})
        self.assertEqual(self._transcript_tool_seqs(result), [0])
        result = self._transcript(4, {"seq": 5, "after": 5})
        self.assertEqual(self._transcript_tool_seqs(result), [5])
        # A window of exactly 100 steps is allowed.
        result = self._transcript(5, {"seq": 2, "before": 50, "after": 49})
        self.assertEqual(self._transcript_tool_seqs(result),
                         [0, 1, 2, 3, 4, 5])

    def test_transcript_tool_window_narrows_the_session(self):
        self._init()
        self._seed_aggregates_log()
        # Every step was recorded just now, so a window starting in
        # 2020 keeps the whole session and one ending in 2020 keeps
        # none of it — the step is not in the session.
        result = self._transcript(
            2, {"seq": 0, "since": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["total"], 6)
        response = _call(self.server, 3, "blackbox_transcript",
                         {"seq": 0, "until": "2020-01-01T00:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)
        result = self._transcript(4, {"seq": 5, "last": "1h"})
        self.assertEqual(result["total"], 6)

    def test_transcript_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        for arguments in (
                {},  # seq is required
                {"seq": "2"},  # must be an integer
                {"seq": True},  # a bool is not an integer
                {"seq": 2.0},  # a float is not an integer
                {"seq": 99},  # no such step
                {"seq": 0, "before": -1},
                {"seq": 0, "after": -1},
                {"seq": 0, "before": 1.5},
                {"seq": 0, "after": "1"},
                {"seq": 0, "before": 60, "after": 50},  # over 100
                {"seq": 0, "since": 5},  # must be a string
                {"seq": 0, "until": ["2020-01-01T00:00:00Z"]},
                {"seq": 0, "last": 10},
                {"seq": 0, "since": ""},  # empty is not a timestamp
                {"seq": 0, "until": ""},
                {"seq": 0, "last": ""},
                {"seq": 0, "since": "2026-11-24T01:00:00"},  # no tz
                {"seq": 0, "last": "10x"},  # not a duration
                {"seq": 0, "since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"seq": 0, "last": "10m",
                 "since": "2026-11-24T01:00:00Z"},
                {"seq": 0, "last": "10m",
                 "until": "2026-11-24T01:00:00Z"},
        ):
            response = _call(self.server, 2, "blackbox_transcript",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_transcript_tool_rejects_summary_seq(self):
        self._init()
        self._seed_aggregates_log()
        # Closing the server writes the summary record (seq 6):
        # it is bookkeeping, not a step, so transcribing it is an
        # error.
        self.server.close()
        response = _call(self.server, 2, "blackbox_transcript",
                         {"seq": 6})
        self.assertEqual(response["error"]["code"], -32602)

    def test_transcript_tool_is_read_only(self):
        self._init()
        self._seed_aggregates_log()
        with open(self.path, "rb") as f:
            before = f.read()
        self._transcript(2, {"seq": 2, "before": 1, "after": 1})
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)

    def test_transcript_tool_type_filter_window_within_slice(self):
        self._init()
        self._seed_aggregates_log()
        # The tool advertises the three filter arguments.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        transcript = next(t for t in response["result"]["tools"]
                          if t["name"] == "blackbox_transcript")
        properties = transcript["inputSchema"]["properties"]
        for kind in ("type", "model", "tool"):
            self.assertEqual(properties[kind]["type"], "string")
        # With type=model_call only steps 0 and 3 are in the
        # session, so before/after count neighbours within that
        # slice: the tool steps between them are skipped, and
        # total is the slice's step count — the same window the
        # transcript/{seq} template's ?type= filter serves.
        result = self._transcript(
            3, {"seq": 3, "type": "model_call",
                "before": 1, "after": 1})
        self.assertEqual(result["type"], "model_call")
        self.assertEqual(self._transcript_tool_seqs(result), [0, 3])
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["total"], 2)
        result = self._transcript(
            4, {"seq": 1, "type": "tool_call", "after": 1})
        self.assertEqual(self._transcript_tool_seqs(result), [1, 4])
        self.assertEqual(result["total"], 2)
        template = self._transcript_template(
            "blackbox://session/transcript/3"
            "?type=model_call&before=1")
        self.assertEqual(
            self._transcript(5, {"seq": 3, "type": "model_call",
                                 "before": 1}),
            template)

    def test_transcript_tool_model_and_tool_filters(self):
        self._init()
        self._seed_aggregates_log()
        # model=gpt-5 keeps only step 0, the same line the
        # unfiltered tool returns for it.
        result = self._transcript(2, {"seq": 0, "model": "gpt-5"})
        self.assertEqual(result["model"], "gpt-5")
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["lines"],
                         self._transcript(3, {"seq": 0})["lines"])
        # Clamped at the slice's ends, like the session's.
        result = self._transcript(
            4, {"seq": 3, "model": "other-model",
                "before": 5, "after": 5})
        self.assertEqual(self._transcript_tool_seqs(result), [3])
        self.assertEqual(result["total"], 1)
        # tool=search keeps the call and its result; tool=fetch
        # the fetch pair.
        result = self._transcript(
            5, {"seq": 2, "tool": "search", "before": 1})
        self.assertEqual(result["tool"], "search")
        self.assertEqual(self._transcript_tool_seqs(result), [1, 2])
        self.assertEqual(result["total"], 2)
        self.assertIn("search()", result["lines"][0]["line"])
        result = self._transcript(
            6, {"seq": 4, "tool": "fetch", "after": 1})
        self.assertEqual(self._transcript_tool_seqs(result), [4, 5])

    def test_transcript_tool_filter_drops_step(self):
        self._init()
        self._seed_aggregates_log()
        # A step the filter drops is not in the session, like
        # one the time window dropped — and so is the summary
        # record, which a filtered read never serves.
        for arguments in ({"seq": 1, "type": "model_call"},
                          {"seq": 0, "tool": "search"},
                          {"seq": 2, "model": "gpt-5"},
                          {"seq": 3, "tool": "fetch"}):
            response = _call(self.server, 2, "blackbox_transcript",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
            self.assertIn("no step %d" % arguments["seq"],
                          response["error"]["message"])
        self.server.close()  # writes the summary record, seq 6
        response = _call(self.server, 3, "blackbox_transcript",
                         {"seq": 6, "type": "model_call"})
        self.assertEqual(response["error"]["code"], -32602)

    def test_transcript_tool_filter_window(self):
        self._init()
        self._seed_aggregates_log()
        # The name is checked against the whole session before
        # the window, like the transcript/{seq} template: a
        # window dropping every matching step leaves a known
        # name (the step is then not in the session, not an
        # unknown tool), and last=1h keeps the just-recorded
        # steps.
        response = _call(self.server, 2, "blackbox_transcript",
                         {"seq": 1, "tool": "search",
                          "until": "2020-01-01T00:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step 1", response["error"]["message"])
        result = self._transcript(
            3, {"seq": 1, "tool": "search", "after": 1,
                "last": "1h"})
        self.assertEqual(self._transcript_tool_seqs(result), [1, 2])
        result = self._transcript(
            4, {"seq": 3, "type": "model_call", "before": 1,
                "since": "2020-01-01T00:00:00Z"})
        self.assertEqual(self._transcript_tool_seqs(result), [0, 3])

    def test_transcript_tool_filter_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        # Closing writes the summary record: its type is not a
        # step type the session has, so type=summary is unknown.
        self.server.close()
        for arguments in (
                {"seq": 0, "type": "model_call",
                 "model": "gpt-5"},  # one slice only
                {"seq": 0, "type": "tool_call", "tool": "search"},
                {"seq": 0, "model": "gpt-5", "tool": "search"},
                {"seq": 0, "type": ""},  # empty name
                {"seq": 0, "model": ""},
                {"seq": 0, "tool": ""},
                {"seq": 0, "type": 5},  # must be a string
                {"seq": 0, "model": ["gpt-5"]},
                {"seq": 0, "tool": True},
                {"seq": 0, "type": "bogus"},  # no such type
                {"seq": 0, "type": "summary"},
                {"seq": 0, "model": "bogus"},  # no such model
                {"seq": 0, "tool": "bogus"},  # no such tool
                # The match is exact, like the transcript
                # template's filters, not the query tool's
                # case-insensitive one.
                {"seq": 0, "type": "Model_Call"},
                {"seq": 0, "model": "GPT-5"},
                {"seq": 1, "tool": "Search"},
                {"seq": 1, "tool": "search",
                 "since": "not-a-time"},  # bad window, known name
                {"seq": 1, "tool": "search", "last": "1h",
                 "since": "2026-11-24T01:00:00Z"},
        ):
            response = _call(self.server, 2, "blackbox_transcript",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = _call(self.server, 3, "blackbox_transcript",
                         {"seq": 0, "tool": "bogus"})
        self.assertIn("bogus", response["error"]["message"])
        response = _call(self.server, 4, "blackbox_transcript",
                         {"seq": 0, "model": "gpt-5",
                          "tool": "search"})
        self.assertIn("cannot be combined",
                      response["error"]["message"])


    def _show(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_show",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def _show_tool_seqs(self, result):
        return [record["seq"] for record in result["records"]]

    def test_show_tool_returns_single_record(self):
        self._init()
        self._seed_aggregates_log()
        result = self._show(2, {"seq": 1})
        self.assertEqual(result["seq"], 1)
        self.assertEqual((result["before"], result["after"]), (0, 0))
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["total"], 6)
        record = result["records"][0]
        self.assertEqual(record["seq"], 1)
        self.assertEqual(record["type"], "tool_call")
        self.assertEqual(record["payload"]["tool"], "search")
        # The raw record, hash chain included, byte for byte the
        # record in the log.
        self.assertEqual(record, load_records(self.path)[1])

    def test_show_tool_agrees_with_record_template_and_show_window(self):
        self._init()
        self._seed_aggregates_log()
        result = self._show(2, {"seq": 0})
        response = self.server.handle_message(_request(
            3, "resources/read",
            {"uri": "blackbox://session/record/0"}))
        template = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(result["records"], [template])
        # A window agrees with the template's window and with
        # the shared show_window the CLI prints.
        result = self._show(4, {"seq": 2, "before": 1, "after": 2})
        response = self.server.handle_message(_request(
            5, "resources/read",
            {"uri": "blackbox://session/record/2"
                    "?before=1&after=2"}))
        self.assertEqual(
            result,
            json.loads(response["result"]["contents"][0]["text"]))
        self.assertEqual(
            result,
            show_window(load_records(self.path), 2,
                        before=1, after=2))

    def test_show_tool_window_around_seq(self):
        self._init()
        self._seed_aggregates_log()
        result = self._show(2, {"seq": 2, "before": 1, "after": 2})
        self.assertEqual(self._show_tool_seqs(result), [1, 2, 3, 4])
        self.assertEqual(result["count"], 4)
        # Clamped at the session's ends: no record before 0,
        # none after the last.
        result = self._show(3, {"seq": 0, "before": 5})
        self.assertEqual(self._show_tool_seqs(result), [0])
        result = self._show(4, {"seq": 5, "after": 5})
        self.assertEqual(self._show_tool_seqs(result), [5])
        # A window of exactly 100 records is allowed.
        result = self._show(5, {"seq": 2, "before": 50, "after": 49})
        self.assertEqual(self._show_tool_seqs(result),
                         [0, 1, 2, 3, 4, 5])

    def test_show_tool_window_narrows_the_session(self):
        self._init()
        self._seed_aggregates_log()
        # Every step was recorded just now, so a window starting
        # in 2020 keeps the whole session and one ending in 2020
        # keeps none of it — the step is not in the session.
        result = self._show(
            2, {"seq": 0, "since": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["total"], 6)
        response = _call(self.server, 3, "blackbox_show",
                         {"seq": 0, "until": "2020-01-01T00:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)
        result = self._show(4, {"seq": 5, "last": "1h"})
        self.assertEqual(result["total"], 6)

    def test_show_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        for arguments in (
                {},  # seq is required
                {"seq": "2"},  # must be an integer
                {"seq": True},  # a bool is not an integer
                {"seq": 2.0},  # a float is not an integer
                {"seq": 99},  # no such step
                {"seq": 0, "before": -1},
                {"seq": 0, "after": -1},
                {"seq": 0, "before": 1.5},
                {"seq": 0, "after": "1"},
                {"seq": 0, "before": 60, "after": 50},  # over 100
                {"seq": 0, "since": 5},  # must be a string
                {"seq": 0, "until": ["2020-01-01T00:00:00Z"]},
                {"seq": 0, "last": 10},
                {"seq": 0, "since": ""},  # empty is not a timestamp
                {"seq": 0, "until": ""},
                {"seq": 0, "last": ""},
                {"seq": 0, "since": "2026-11-24T01:00:00"},  # no tz
                {"seq": 0, "last": "10x"},  # not a duration
                {"seq": 0, "since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"seq": 0, "last": "10m",
                 "since": "2026-11-24T01:00:00Z"},
                {"seq": 0, "last": "10m",
                 "until": "2026-11-24T01:00:00Z"},
        ):
            response = _call(self.server, 2, "blackbox_show",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_show_tool_shows_summary_record_unfiltered(self):
        self._init()
        self._seed_aggregates_log()
        # Closing the server writes the summary record (seq 6):
        # bookkeeping, not a step, but a record in the log, so
        # the unfiltered tool shows it, like `blackbox show` —
        # unlike the span and transcript tools.
        self.server.close()
        result = self._show(2, {"seq": 6})
        self.assertEqual(result["total"], 7)  # 6 steps + summary
        self.assertEqual(result["records"][0]["type"], "summary")
        result = self._show(3, {"seq": 5, "after": 1})
        self.assertEqual(self._show_tool_seqs(result), [5, 6])

    def test_show_tool_is_read_only(self):
        self._init()
        self._seed_aggregates_log()
        with open(self.path, "rb") as f:
            before = f.read()
        self._show(2, {"seq": 2, "before": 1, "after": 1})
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)

    def test_show_tool_type_filter_window_within_slice(self):
        self._init()
        self._seed_aggregates_log()
        # The tool advertises the three filter arguments.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        show = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_show")
        properties = show["inputSchema"]["properties"]
        for kind in ("type", "model", "tool"):
            self.assertEqual(properties[kind]["type"], "string")
        self.assertEqual(show["inputSchema"]["required"], ["seq"])
        # With type=model_call only steps 0 and 3 are in the
        # session, so before/after count neighbours within that
        # slice: the tool steps between them are skipped, and
        # total is the slice's step count — the same window the
        # record/{seq} template's ?type= filter serves.
        result = self._show(
            3, {"seq": 3, "type": "model_call",
                "before": 1, "after": 1})
        self.assertEqual(result["type"], "model_call")
        self.assertEqual(self._show_tool_seqs(result), [0, 3])
        self.assertEqual(result["count"], 2)
        self.assertEqual(result["total"], 2)
        result = self._show(
            4, {"seq": 1, "type": "tool_call", "after": 1})
        self.assertEqual(self._show_tool_seqs(result), [1, 4])
        self.assertEqual(result["total"], 2)
        response = self.server.handle_message(_request(
            5, "resources/read",
            {"uri": "blackbox://session/record/3"
                    "?type=model_call&before=1"}))
        template = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(
            self._show(6, {"seq": 3, "type": "model_call",
                           "before": 1}),
            template)

    def test_show_tool_model_and_tool_filters(self):
        self._init()
        self._seed_aggregates_log()
        # model=gpt-5 keeps only step 0, the same raw record the
        # unfiltered tool returns for it.
        result = self._show(2, {"seq": 0, "model": "gpt-5"})
        self.assertEqual(result["model"], "gpt-5")
        self.assertEqual(result["total"], 1)
        self.assertEqual(result["records"],
                         self._show(3, {"seq": 0})["records"])
        # Clamped at the slice's ends, like the session's.
        result = self._show(
            4, {"seq": 3, "model": "other-model",
                "before": 5, "after": 5})
        self.assertEqual(self._show_tool_seqs(result), [3])
        self.assertEqual(result["total"], 1)
        # tool=search keeps the call and its result; tool=fetch
        # the fetch pair.
        result = self._show(
            5, {"seq": 2, "tool": "search", "before": 1})
        self.assertEqual(result["tool"], "search")
        self.assertEqual(self._show_tool_seqs(result), [1, 2])
        self.assertEqual(result["total"], 2)
        result = self._show(
            6, {"seq": 4, "tool": "fetch", "after": 1})
        self.assertEqual(self._show_tool_seqs(result), [4, 5])

    def test_show_tool_filter_drops_step(self):
        self._init()
        self._seed_aggregates_log()
        # A step the filter drops is not in the session, like
        # one the time window dropped — and so is the summary
        # record, which a filtered read never serves even
        # though the unfiltered tool shows it.
        for arguments in ({"seq": 1, "type": "model_call"},
                          {"seq": 0, "tool": "search"},
                          {"seq": 2, "model": "gpt-5"},
                          {"seq": 3, "tool": "fetch"}):
            response = _call(self.server, 2, "blackbox_show",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
            self.assertIn("no step %d" % arguments["seq"],
                          response["error"]["message"])
        self.server.close()  # writes the summary record, seq 6
        response = _call(self.server, 3, "blackbox_show",
                         {"seq": 6, "type": "model_call"})
        self.assertEqual(response["error"]["code"], -32602)

    def test_show_tool_filter_window(self):
        self._init()
        self._seed_aggregates_log()
        # The name is checked against the whole session before
        # the window, like the record/{seq} template: a window
        # dropping every matching step leaves a known name (the
        # step is then not in the session, not an unknown tool),
        # and last=1h keeps the just-recorded steps.
        response = _call(self.server, 2, "blackbox_show",
                         {"seq": 1, "tool": "search",
                          "until": "2020-01-01T00:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step 1", response["error"]["message"])
        result = self._show(
            3, {"seq": 1, "tool": "search", "after": 1,
                "last": "1h"})
        self.assertEqual(self._show_tool_seqs(result), [1, 2])
        result = self._show(
            4, {"seq": 3, "type": "model_call", "before": 1,
                "since": "2020-01-01T00:00:00Z"})
        self.assertEqual(self._show_tool_seqs(result), [0, 3])

    def test_show_tool_filter_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        # Closing writes the summary record: its type is not a
        # step type the session has, so type=summary is unknown.
        self.server.close()
        for arguments in (
                {"seq": 0, "type": "model_call",
                 "model": "gpt-5"},  # one slice only
                {"seq": 0, "type": "tool_call", "tool": "search"},
                {"seq": 0, "model": "gpt-5", "tool": "search"},
                {"seq": 0, "type": ""},  # empty name
                {"seq": 0, "model": ""},
                {"seq": 0, "tool": ""},
                {"seq": 0, "type": 5},  # must be a string
                {"seq": 0, "model": ["gpt-5"]},
                {"seq": 0, "tool": True},
                {"seq": 0, "type": "bogus"},  # no such type
                {"seq": 0, "type": "summary"},
                {"seq": 0, "model": "bogus"},  # no such model
                {"seq": 0, "tool": "bogus"},  # no such tool
                # The match is exact, like the record template's
                # filters, not the query tool's case-insensitive
                # one.
                {"seq": 0, "type": "Model_Call"},
                {"seq": 0, "model": "GPT-5"},
                {"seq": 1, "tool": "Search"},
                {"seq": 1, "tool": "search",
                 "since": "not-a-time"},  # bad window, known name
                {"seq": 1, "tool": "search", "last": "1h",
                 "since": "2026-11-24T01:00:00Z"},
        ):
            response = _call(self.server, 2, "blackbox_show",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = _call(self.server, 3, "blackbox_show",
                         {"seq": 0, "tool": "bogus"})
        self.assertIn("bogus", response["error"]["message"])
        response = _call(self.server, 4, "blackbox_show",
                         {"seq": 0, "model": "gpt-5",
                          "tool": "search"})
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def _watch(self, msg_id, arguments, server=None):
        response = _call(server or self.server, msg_id,
                         "blackbox_watch", arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def _watch_seqs(self, result):
        return [record["seq"] for record in result["records"]]

    def test_watch_tool_polls_after_a_seq(self):
        self._init()
        self._seed_aggregates_log()
        # No afterSeq polls from the start; the cursor handed back
        # is the last step's seq, and polling from it is empty
        # until a new step lands — then only that step comes back.
        result = self._watch(2, {})
        self.assertEqual(result["after_seq"], -1)
        self.assertEqual(self._watch_seqs(result), [0, 1, 2, 3, 4, 5])
        self.assertEqual((result["count"], result["matched"]), (6, 6))
        self.assertFalse(result["has_more"])
        self.assertEqual(result["latest_seq"], 5)
        self.assertEqual(result["next_after_seq"], 5)
        self.assertEqual(result["records"], load_records(self.path))
        self.assertEqual(
            result, watch_since(load_records(self.path)))
        result = self._watch(3, {"afterSeq": 2})
        self.assertEqual(self._watch_seqs(result), [3, 4, 5])
        result = self._watch(4, {"afterSeq": result["next_after_seq"]})
        self.assertEqual(result["records"], [])
        self.assertEqual(result["next_after_seq"], 5)
        self.server.recorder.record(
            "note", {"text": "landed while polling"})
        result = self._watch(5, {"afterSeq": 5})
        self.assertEqual(self._watch_seqs(result), [6])
        self.assertEqual(result["records"][0]["type"], "note")
        self.assertEqual(result["next_after_seq"], 6)
        # A cursor past the end returns nothing and is handed back
        # unchanged; latest_seq shows where the log ends.
        result = self._watch(6, {"afterSeq": 99})
        self.assertEqual(result["records"], [])
        self.assertEqual(result["next_after_seq"], 99)
        self.assertEqual(result["latest_seq"], 6)

    def test_watch_tool_limit_pages_through_matches(self):
        self._init()
        self._seed_aggregates_log()
        # limit bounds one poll; has_more and the cursor say where
        # the next poll continues, so paging loses nothing and
        # repeats nothing.
        result = self._watch(2, {"limit": 2})
        self.assertEqual(self._watch_seqs(result), [0, 1])
        self.assertEqual((result["count"], result["matched"]), (2, 6))
        self.assertTrue(result["has_more"])
        self.assertEqual(result["next_after_seq"], 1)
        seen = self._watch_seqs(result)
        while result["has_more"]:
            result = self._watch(
                3, {"afterSeq": result["next_after_seq"], "limit": 2})
            seen += self._watch_seqs(result)
        self.assertEqual(seen, [0, 1, 2, 3, 4, 5])
        self.assertEqual(result["next_after_seq"], 5)
        # A limit of exactly the match count leaves nothing over.
        result = self._watch(4, {"afterSeq": 3, "limit": 2})
        self.assertEqual(self._watch_seqs(result), [4, 5])
        self.assertFalse(result["has_more"])

    def test_watch_tool_filters_like_the_tail(self):
        self._init()
        self._seed_aggregates_log()
        # The tool advertises the poll and filter arguments.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        watch = next(t for t in response["result"]["tools"]
                     if t["name"] == "blackbox_watch")
        properties = watch["inputSchema"]["properties"]
        self.assertEqual(properties["afterSeq"]["type"], "integer")
        self.assertEqual(properties["type"]["type"], "array")
        self.assertEqual(properties["errorsOnly"]["type"], "boolean")
        self.assertNotIn("required", watch["inputSchema"])
        # type is a list, like the repeatable --type; model and
        # tool match case-insensitively, like the tail and the
        # query tool, not the slice tools' exact match.
        result = self._watch(
            3, {"type": ["tool_call", "tool_result"]})
        self.assertEqual(self._watch_seqs(result), [1, 2, 4, 5])
        result = self._watch(4, {"model": "GPT-5"})
        self.assertEqual(self._watch_seqs(result), [0])
        result = self._watch(5, {"tool": "Search"})
        self.assertEqual(self._watch_seqs(result), [1, 2])
        result = self._watch(6, {"errorsOnly": True})
        self.assertEqual(self._watch_seqs(result), [5])
        # minTokens / minCost keep the heavy, priced steps: the
        # gpt-5 call (1540 tokens, priced) and the other-model
        # call (150 tokens, unpriced, so never a minCost match).
        result = self._watch(7, {"minTokens": 100})
        self.assertEqual(self._watch_seqs(result), [0, 3])
        result = self._watch(8, {"minCost": 0.001})
        self.assertEqual(self._watch_seqs(result), [0])
        # Filters combine with AND, and the cursor still advances
        # past the filtered-out tail, so it is not rescanned.
        result = self._watch(
            9, {"type": ["tool_result"], "errorsOnly": True})
        self.assertEqual(self._watch_seqs(result), [5])
        self.assertEqual(result["next_after_seq"], 5)
        result = self._watch(10, {"afterSeq": 0, "tool": "search"})
        self.assertEqual(self._watch_seqs(result), [1, 2])
        self.assertEqual(result["next_after_seq"], 5)
        # A name the session does not have yet is an empty poll,
        # not an error: it may be recorded later.
        for arguments in ({"type": ["bogus"]}, {"model": "bogus"},
                          {"tool": "bogus"}):
            result = self._watch(11, arguments)
            self.assertEqual(result["records"], [], arguments)
            self.assertEqual(result["next_after_seq"], 5)

    def test_watch_tool_time_window(self):
        self._init()
        # Steps stamped at fixed times, so the window is exact.
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5"},
                   ts="2026-11-24T10:00:00Z")
        rec.record("tool_call", {"tool": "search", "args": {}},
                   ts="2026-11-24T11:00:00Z")
        rec.record("tool_result", {"tool": "search", "result": "ok"},
                   ts="2026-11-24T12:00:00Z")
        # The tool advertises the window arguments.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        watch = next(t for t in response["result"]["tools"]
                     if t["name"] == "blackbox_watch")
        properties = watch["inputSchema"]["properties"]
        for name in ("since", "until", "last"):
            self.assertEqual(properties[name]["type"], "string", name)
        # since/until keep the closed window, like the tail, and
        # agree with the shared watch_since.
        arguments = {"since": "2026-11-24T11:00:00Z",
                     "until": "2026-11-24T12:00:00Z"}
        result = self._watch(3, arguments)
        self.assertEqual(self._watch_seqs(result), [1, 2])
        self.assertEqual(result, watch_since(
            load_records(self.path), since=arguments["since"],
            until=arguments["until"]))
        # The window combines with afterSeq and the other filters.
        result = self._watch(4, {"afterSeq": 1,
                                 "since": "2026-11-24T10:00:00Z"})
        self.assertEqual(self._watch_seqs(result), [2])
        result = self._watch(5, {"type": ["tool_call"],
                                 "until": "2026-11-24T11:00:00Z"})
        self.assertEqual(self._watch_seqs(result), [1])
        # last keeps the recent steps; a window before every step
        # is an empty poll and the cursor still advances.
        result = self._watch(6, {"last": "36500d"})
        self.assertEqual(self._watch_seqs(result), [0, 1, 2])
        result = self._watch(7, {"until": "2026-11-24T09:00:00Z"})
        self.assertEqual(result["records"], [])
        self.assertEqual(result["next_after_seq"], 2)

    def test_watch_tool_summary_does_not_advance_the_cursor(self):
        self._init()
        self._seed_aggregates_log()
        self.server.close()  # writes the summary record, seq 6
        # Unfiltered, the summary is returned like the tail prints
        # it, but the cursor stays at the last step: a resumed log
        # reuses the summary's seq, and a cursor past it would
        # miss that step.
        result = self._watch(2, {"afterSeq": 5})
        self.assertEqual(self._watch_seqs(result), [6])
        self.assertEqual(result["records"][0]["type"], "summary")
        self.assertEqual(result["latest_seq"], 6)
        self.assertEqual(result["next_after_seq"], 5)
        # Under a filter the summary is kept only when type lists
        # it explicitly, the tail's rule.
        result = self._watch(3, {"afterSeq": 5, "errorsOnly": True})
        self.assertEqual(result["records"], [])
        result = self._watch(4, {"afterSeq": 5, "type": ["summary"]})
        self.assertEqual(self._watch_seqs(result), [6])
        self.assertEqual(result["next_after_seq"], 5)
        # Resuming drops the summary and the new step takes seq 6;
        # polling from the handed-back cursor returns that step.
        with Recorder(self.path, task="resumed") as rec:
            rec.record("note", {"text": "after the summary"})
        result = self._watch(5, {"afterSeq": 5})
        self.assertEqual(self._watch_seqs(result), [6, 7])
        self.assertEqual([r["type"] for r in result["records"]],
                         ["note", "summary"])
        self.assertEqual(result["next_after_seq"], 6)

    def test_watch_tool_works_on_a_db_store_and_is_read_only(self):
        self._init()
        self._seed_aggregates_log()
        with open(self.path, "rb") as f:
            before = f.read()
        self._watch(2, {"afterSeq": 2, "limit": 2})
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp watch db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search", "args": {}})
            server.recorder.record(
                "tool_result", {"tool": "search", "result": "ok"})
            result = self._watch(2, {"afterSeq": 0}, server=server)
            self.assertEqual(self._watch_seqs(result), [1])
            self.assertEqual(result["next_after_seq"], 1)
        finally:
            server.close()

    def test_watch_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_aggregates_log()
        for arguments in (
                {"afterSeq": "2"},  # must be an integer
                {"afterSeq": True},  # a bool is not an integer
                {"afterSeq": 2.0},  # a float is not an integer
                {"afterSeq": -2},  # -1 is the start, no earlier
                {"limit": 0},
                {"limit": -1},
                {"limit": 101},  # over the 100-record page
                {"limit": "2"},
                {"limit": True},
                {"type": "tool_call"},  # a list, like --type repeated
                {"type": []},  # an empty list keeps nothing, say so
                {"type": ["tool_call", 5]},
                {"type": [None]},
                {"model": 5},
                {"tool": ["search"]},
                {"errorsOnly": "yes"},
                {"errorsOnly": 1},
                {"minTokens": "100"},
                {"minTokens": True},
                {"minTokens": 1.5},
                {"minCost": "0.01"},
                {"minCost": False},
                {"since": 5},
                {"until": True},
                {"last": 10},
                {"since": "not-a-time"},
                {"since": "2026-11-24T11:00:00"},  # no timezone
                {"until": "2026-11-24"},
                {"since": "2026-11-24T12:00:00Z",
                 "until": "2026-11-24T11:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T11:00:00Z"},
                {"last": "10m", "until": "2026-11-24T11:00:00Z"},
                {"last": "10"},  # a bare number has no unit
                {"last": "0m"},
        ):
            response = _call(self.server, 2, "blackbox_watch",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = _call(self.server, 3, "blackbox_watch",
                         {"limit": 101})
        self.assertIn("limit", response["error"]["message"])


    def _read_watch(self, msg_id, uri, server=None):
        response = (server or self.server).handle_message(
            _request(msg_id, "resources/read", {"uri": uri}))
        self.assertNotIn("error", response, uri)
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_watch_resource_polls_like_the_tool(self):
        self._init()
        self._seed_aggregates_log()
        base = "blackbox://session/watch"
        # No query polls from the start, exactly the tool's dict.
        result = self._read_watch(2, base)
        self.assertEqual(self._watch_seqs(result), [0, 1, 2, 3, 4, 5])
        self.assertEqual(result, self._watch(3, {}))
        self.assertEqual(result, watch_since(load_records(self.path)))
        # Cursor + limit page like the tool; the handed-back
        # cursor continues without repeats or gaps.
        result = self._read_watch(4, base + "?after_seq=1&limit=2")
        self.assertEqual(self._watch_seqs(result), [2, 3])
        self.assertTrue(result["has_more"])
        self.assertEqual(result["next_after_seq"], 3)
        result = self._read_watch(
            5, base + "?after_seq=%d&limit=2"
            % result["next_after_seq"])
        self.assertEqual(self._watch_seqs(result), [4, 5])
        self.assertFalse(result["has_more"])
        # A cursor past the end is empty and handed back unchanged.
        result = self._read_watch(6, base + "?after_seq=99")
        self.assertEqual(result["records"], [])
        self.assertEqual(result["next_after_seq"], 99)

    def test_watch_resource_filters_and_window(self):
        self._init()
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5"},
                   tokens={"input": 1200, "output": 340},
                   ts="2026-11-24T10:00:00Z")
        rec.record("tool_call", {"tool": "search", "args": {}},
                   ts="2026-11-24T11:00:00Z")
        rec.record("tool_result",
                   {"tool": "search", "error": "boom"},
                   ts="2026-11-24T12:00:00Z")
        base = "blackbox://session/watch"
        cases = (
            ("?type=tool_call&type=tool_result", [1, 2]),
            ("?model=GPT-5", [0]),
            ("?tool=Search", [1, 2]),
            ("?errors_only=true", [2]),
            ("?errors_only=false", [0, 1, 2]),
            ("?min_tokens=100", [0]),
            ("?min_cost=0.001", [0]),
            ("?since=2026-11-24T11:00:00Z"
             "&until=2026-11-24T12:00:00Z", [1, 2]),
            ("?last=36500d", [0, 1, 2]),
            ("?type=tool_result&errors_only=true", [2]),
            # A name not recorded yet is an empty poll, not an
            # error, and the cursor still advances.
            ("?tool=bogus", []),
            ("?type=bogus", []),
        )
        for i, (query, seqs) in enumerate(cases):
            result = self._read_watch(10 + i, base + query)
            self.assertEqual(self._watch_seqs(result), seqs, query)
            self.assertEqual(result["next_after_seq"], 2, query)
        # The filtered read agrees with the tool, byte for byte
        # as data.
        self.assertEqual(
            self._read_watch(30, base + "?type=tool_result"
                             "&errors_only=true"),
            self._watch(31, {"type": ["tool_result"],
                             "errorsOnly": True}))

    def test_watch_resource_summary_and_db_store(self):
        self._init()
        self._seed_aggregates_log()
        self.server.close()  # summary at seq 6
        base = "blackbox://session/watch"
        result = self._read_watch(2, base + "?after_seq=5")
        self.assertEqual(self._watch_seqs(result), [6])
        self.assertEqual(result["next_after_seq"], 5)
        result = self._read_watch(
            3, base + "?after_seq=5&errors_only=true")
        self.assertEqual(result["records"], [])
        result = self._read_watch(
            4, base + "?after_seq=5&type=summary")
        self.assertEqual(self._watch_seqs(result), [6])
        # Works on a .db store too, and reading changes nothing.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp watch resource db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search", "args": {}})
            server.recorder.record(
                "tool_result", {"tool": "search", "result": "ok"})
            result = self._read_watch(
                2, base + "?after_seq=0", server=server)
            self.assertEqual(self._watch_seqs(result), [1])
        finally:
            server.close()

    def test_watch_resource_rejects_bad_query(self):
        self._init()
        self._seed_aggregates_log()
        base = "blackbox://session/watch"
        for query in (
                "?after_seq=abc", "?after_seq=1.5", "?after_seq=",
                "?after_seq=-2",
                "?limit=0", "?limit=101", "?limit=abc", "?limit=",
                "?type=", "?type=tool_call&type=",
                "?model=", "?tool=",
                "?errors_only=yes", "?errors_only=",
                "?min_tokens=abc", "?min_tokens=1.5",
                "?min_cost=abc", "?min_cost=nan", "?min_cost=inf",
                "?since=not-a-time", "?since=2026-11-24T11:00:00",
                "?since=2026-11-24T12:00:00Z"
                "&until=2026-11-24T11:00:00Z",
                "?last=10m&since=2026-11-24T11:00:00Z",
                "?last=10", "?last=",
        ):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?limit=101"}))
        self.assertIn("limit", response["error"]["message"])


    def _read_metrics(self, msg_id, uri, server=None):
        response = (server or self.server).handle_message(
            _request(msg_id, "resources/read", {"uri": uri}))
        self.assertNotIn("error", response, uri)
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_metrics_resource_matches_export(self):
        self._init()
        self._seed_query_log()
        from blackbox.otel import export_otlp_metrics
        base = "blackbox://session/metrics"
        # No query is the shared export `blackbox metrics` prints
        # and the summarize_metrics prompt summarises.
        self.assertEqual(self._read_metrics(2, base),
                         export_otlp_metrics(self.path))
        # ?service_name= is --service-name / the prompt argument.
        result = self._read_metrics(3, base + "?service_name=my-agent")
        self.assertEqual(result, export_otlp_metrics(
            self.path, "my-agent"))
        attrs = result["resourceMetrics"][0]["resource"]["attributes"]
        self.assertIn({"key": "service.name",
                       "value": {"stringValue": "my-agent"}}, attrs)
        # The window narrows before metrics are computed; an
        # empty window is an empty metrics list, not an error.
        result = self._read_metrics(4, base + "?since=" + self._t1)
        self.assertEqual(result, export_otlp_metrics(
            self.path, since=self._t1))
        self.assertNotIn("gpt-5", json.dumps(result))
        result = self._read_metrics(5, base + "?last=10m")
        self.assertEqual(
            result["resourceMetrics"][0]["scopeMetrics"][0]
            ["metrics"], [])

    def test_metrics_resource_db_store_and_empty_log(self):
        self._init()
        base = "blackbox://session/metrics"
        result = self._read_metrics(2, base)
        self.assertEqual(
            result["resourceMetrics"][0]["scopeMetrics"][0]
            ["metrics"], [])
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp metrics resource db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "model_call", {"model": "gpt-5"},
                tokens={"input": 10, "output": 5})
            from blackbox.otel import export_otlp_metrics
            self.assertEqual(
                self._read_metrics(2, base, server=server),
                export_otlp_metrics(db_path))
        finally:
            server.close()

    def test_metrics_resource_rejects_bad_query(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/metrics"
        for query in ("?service_name=",
                      "?since=not-a-time",
                      "?since=2026-11-24T11:00:00",
                      "?since=" + self._t2 + "&until=" + self._t0,
                      "?last=10m&since=" + self._t0,
                      "?last=10", "?last="):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?service_name="}))
        self.assertIn("service_name",
                      response["error"]["message"])

    def _read_otel(self, msg_id, uri, server=None):
        response = (server or self.server).handle_message(
            _request(msg_id, "resources/read", {"uri": uri}))
        self.assertNotIn("error", response, uri)
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_otel_resource_matches_export(self):
        self._init()
        self._seed_query_log()
        from blackbox.otel import export_otlp
        base = "blackbox://session/otel"
        # No query is the shared export `blackbox otel` prints
        # and the summarize_otel prompt summarises.
        self.assertEqual(self._read_otel(2, base),
                         export_otlp(self.path))
        # ?service_name= is --service-name / the prompt argument.
        result = self._read_otel(3, base + "?service_name=my-agent")
        self.assertEqual(result, export_otlp(self.path, "my-agent"))
        attrs = result["resourceSpans"][0]["resource"]["attributes"]
        self.assertIn({"key": "service.name",
                       "value": {"stringValue": "my-agent"}}, attrs)
        # ?causal=true is --causal / the prompt argument: parents
        # from the causal trace reconstruction, marked as such.
        result = self._read_otel(4, base + "?causal=true")
        self.assertEqual(result,
                         export_otlp(self.path, causal=True))
        self.assertIn("blackbox.causal_parent", json.dumps(result))
        self.assertNotIn("blackbox.causal_parent",
                         json.dumps(self._read_otel(
                             5, base + "?causal=false")))
        # The window narrows before spans are built; an empty
        # window is an empty span list, not an error.
        result = self._read_otel(6, base + "?since=" + self._t1)
        self.assertEqual(result,
                         export_otlp(self.path, since=self._t1))
        self.assertNotIn("gpt-5", json.dumps(result))
        result = self._read_otel(7, base + "?last=10m")
        self.assertEqual(
            result["resourceSpans"][0]["scopeSpans"][0]["spans"],
            [])

    def test_otel_resource_db_store_and_empty_log(self):
        self._init()
        base = "blackbox://session/otel"
        result = self._read_otel(2, base)
        self.assertEqual(
            result["resourceSpans"][0]["scopeSpans"][0]["spans"],
            [])
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp otel resource db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "model_call", {"model": "gpt-5"},
                tokens={"input": 10, "output": 5})
            from blackbox.otel import export_otlp
            self.assertEqual(
                self._read_otel(2, base + "?causal=true",
                                server=server),
                export_otlp(db_path, causal=True))
        finally:
            server.close()

    def test_otel_resource_rejects_bad_query(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/otel"
        for query in ("?service_name=",
                      "?causal=yes", "?causal=",
                      "?since=not-a-time",
                      "?since=2026-11-24T11:00:00",
                      "?since=" + self._t2 + "&until=" + self._t0,
                      "?last=10m&since=" + self._t0,
                      "?last=10", "?last="):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?causal=yes"}))
        self.assertIn("causal", response["error"]["message"])

    def _read_tail_sample(self, msg_id, uri, server=None):
        response = (server or self.server).handle_message(
            _request(msg_id, "resources/read", {"uri": uri}))
        self.assertNotIn("error", response, uri)
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_tail_sample_resource_matches_export(self):
        self._init()
        self._seed_query_log()
        from blackbox.tail_sampling import export_tail_sampled_otlp
        base = "blackbox://session/tail-sample"
        # No query is the shared export `blackbox tail-sample`
        # prints with the prompt's reproducible seed 0, not the
        # CLI's random default. The seeded steps are a minute
        # apart, so the slow-span trigger keeps the trace whole.
        result = self._read_tail_sample(2, base)
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, seed=0))
        self.assertEqual(result["tail_sampling"]["decision"],
                         "kept_all")
        self.assertIn("slow_span",
                      result["tail_sampling"]["reasons"])
        # ?service_name= is --service-name / the prompt argument.
        result = self._read_tail_sample(
            3, base + "?service_name=my-agent")
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, service_name="my-agent", seed=0))
        attrs = result["resourceSpans"][0]["resource"]["attributes"]
        self.assertIn({"key": "service.name",
                       "value": {"stringValue": "my-agent"}}, attrs)
        # Decision parameters ride in the query string: raising
        # ?slow_ms= past the seeded gaps makes the trace boring,
        # so ?keep_rate= / ?seed= sample it reproducibly.
        query = "?slow_ms=999999&keep_rate=0.5&seed=7"
        result = self._read_tail_sample(4, base + query)
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, keep_rate=0.5, seed=7, slow_ms=999999))
        self.assertEqual(result["tail_sampling"]["decision"],
                         "sampled")
        # ?causal=true is --causal / the prompt argument.
        result = self._read_tail_sample(
            5, base + query + "&causal=true")
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, keep_rate=0.5, seed=7, slow_ms=999999,
            causal=True))
        self.assertTrue(result["tail_sampling"]["causal"])
        # The window narrows before the tail decision; an empty
        # window is an empty span list with a zeroed decision,
        # not an error.
        result = self._read_tail_sample(6, base + "?since=" + self._t1)
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, seed=0, since=self._t1))
        self.assertNotIn("gpt-5", json.dumps(result))
        result = self._read_tail_sample(7, base + "?last=10m")
        self.assertEqual(
            result["resourceSpans"][0]["scopeSpans"][0]["spans"],
            [])
        self.assertEqual(result["tail_sampling"]["total_spans"], 0)

    def test_tail_sample_resource_db_store_and_empty_log(self):
        self._init()
        base = "blackbox://session/tail-sample"
        result = self._read_tail_sample(2, base)
        self.assertEqual(
            result["resourceSpans"][0]["scopeSpans"][0]["spans"],
            [])
        self.assertEqual(result["tail_sampling"]["total_spans"], 0)
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path,
                           task="mcp tail-sample resource db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "model_call", {"model": "gpt-5"},
                tokens={"input": 10, "output": 5})
            from blackbox.tail_sampling import (
                export_tail_sampled_otlp)
            self.assertEqual(
                self._read_tail_sample(
                    2, base + "?causal=true&seed=3",
                    server=server),
                export_tail_sampled_otlp(db_path, seed=3,
                                         causal=True))
        finally:
            server.close()

    def test_tail_sample_resource_rejects_bad_query(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/tail-sample"
        for query in ("?service_name=",
                      "?causal=yes", "?causal=",
                      "?keep_rate=", "?keep_rate=abc",
                      "?keep_rate=0", "?keep_rate=1.5",
                      "?keep_rate=nan", "?keep_rate=inf",
                      "?seed=", "?seed=1.5", "?seed=abc",
                      "?slow_ms=abc", "?slow_ms=nan",
                      "?max_cost_usd=inf", "?max_cost_usd=",
                      "?since=not-a-time",
                      "?since=2026-11-24T11:00:00",
                      "?since=" + self._t2 + "&until=" + self._t0,
                      "?last=10m&since=" + self._t0,
                      "?last=10", "?last="):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?seed=1.5"}))
        self.assertIn("seed", response["error"]["message"])

    def _call_tail_sample(self, msg_id, arguments, server=None):
        response = _call(server or self.server, msg_id,
                         "blackbox_tail_sample", arguments)
        self.assertNotIn("error", response, arguments)
        self.assertFalse(response["result"]["isError"])
        return json.loads(
            response["result"]["content"][0]["text"])

    def test_tail_sample_tool_matches_export(self):
        self._init()
        self._seed_query_log()
        from blackbox.tail_sampling import export_tail_sampled_otlp
        # The schema advertises the resource/prompt parameters
        # under the tool wire names (camelCase).
        response = self.server.handle_message(
            _request(2, "tools/list"))
        tool = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_tail_sample")
        self.assertEqual(
            sorted(tool["inputSchema"]["properties"]),
            ["causal", "keepRate", "last", "maxCostUsd", "seed",
             "serviceName", "since", "slowMs", "until"])
        # No arguments is the shared export with the prompt's
        # reproducible seed 0, not the CLI's random default —
        # the same dict the tail-sample resource serves.
        result = self._call_tail_sample(3, {})
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, seed=0))
        self.assertEqual(result, self._read_tail_sample(
            4, "blackbox://session/tail-sample"))
        self.assertEqual(result["tail_sampling"]["decision"],
                         "kept_all")
        # serviceName is --service-name / ?service_name=.
        result = self._call_tail_sample(
            5, {"serviceName": "my-agent"})
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, service_name="my-agent", seed=0))
        # Decision parameters: raising slowMs past the seeded
        # gaps makes the trace boring, so keepRate / seed
        # sample it reproducibly; causal pulls ancestors in.
        args = {"slowMs": 999999, "keepRate": 0.5, "seed": 7,
                "maxCostUsd": 999}
        result = self._call_tail_sample(6, args)
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, keep_rate=0.5, seed=7, slow_ms=999999,
            max_cost_usd=999))
        self.assertEqual(result["tail_sampling"]["decision"],
                         "sampled")
        result = self._call_tail_sample(
            7, dict(args, causal=True))
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, keep_rate=0.5, seed=7, slow_ms=999999,
            max_cost_usd=999, causal=True))
        self.assertTrue(result["tail_sampling"]["causal"])
        # The window narrows before the tail decision; an
        # empty window is an empty span list with a zeroed
        # decision, not an error.
        result = self._call_tail_sample(8, {"since": self._t1})
        self.assertEqual(result, export_tail_sampled_otlp(
            self.path, seed=0, since=self._t1))
        self.assertNotIn("gpt-5", json.dumps(result))
        result = self._call_tail_sample(9, {"last": "10m"})
        self.assertEqual(
            result["resourceSpans"][0]["scopeSpans"][0]["spans"],
            [])
        self.assertEqual(result["tail_sampling"]["total_spans"],
                         0)

    def test_tail_sample_tool_db_store_and_empty_log(self):
        self._init()
        result = self._call_tail_sample(2, {})
        self.assertEqual(
            result["resourceSpans"][0]["scopeSpans"][0]["spans"],
            [])
        self.assertEqual(result["tail_sampling"]["total_spans"],
                         0)
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path,
                           task="mcp tail-sample tool db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "model_call", {"model": "gpt-5"},
                tokens={"input": 10, "output": 5})
            from blackbox.tail_sampling import (
                export_tail_sampled_otlp)
            self.assertEqual(
                self._call_tail_sample(
                    2, {"causal": True, "seed": 3},
                    server=server),
                export_tail_sampled_otlp(db_path, seed=3,
                                         causal=True))
        finally:
            server.close()

    def test_tail_sample_tool_rejects_bad_args(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"serviceName": ""},
                          {"serviceName": 3},
                          {"causal": "yes"}, {"causal": 1},
                          {"keepRate": 0}, {"keepRate": 1.5},
                          {"keepRate": "0.5"},
                          {"keepRate": float("nan")},
                          {"keepRate": float("inf")},
                          {"seed": 1.5}, {"seed": "7"},
                          {"seed": True},
                          {"slowMs": "abc"},
                          {"slowMs": float("nan")},
                          {"maxCostUsd": float("inf")},
                          {"since": 3}, {"until": True},
                          {"since": "not-a-time"},
                          {"since": "2026-11-24T11:00:00"},
                          {"since": self._t2,
                           "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "10"}, {"last": ""}):
            response = _call(self.server, 2,
                             "blackbox_tail_sample", arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = _call(self.server, 3, "blackbox_tail_sample",
                         {"seed": 1.5})
        self.assertIn("seed", response["error"]["message"])

    def _call_metrics(self, msg_id, arguments, server=None):
        response = _call(server or self.server, msg_id,
                         "blackbox_metrics", arguments)
        self.assertNotIn("error", response, arguments)
        self.assertFalse(response["result"]["isError"])
        return json.loads(
            response["result"]["content"][0]["text"])

    def test_metrics_tool_matches_export(self):
        self._init()
        self._seed_query_log()
        from blackbox.otel import export_otlp_metrics
        # The schema advertises the resource/prompt parameters
        # under the tool wire names (camelCase).
        response = self.server.handle_message(
            _request(2, "tools/list"))
        tool = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_metrics")
        self.assertEqual(
            sorted(tool["inputSchema"]["properties"]),
            ["last", "serviceName", "since", "until"])
        # No arguments is the shared export `blackbox metrics`
        # prints — the same dict the metrics resource serves.
        result = self._call_metrics(3, {})
        self.assertEqual(result, export_otlp_metrics(self.path))
        self.assertEqual(result, self._read_metrics(
            4, "blackbox://session/metrics"))
        # serviceName is --service-name / ?service_name=.
        result = self._call_metrics(
            5, {"serviceName": "my-agent"})
        self.assertEqual(result, export_otlp_metrics(
            self.path, "my-agent"))
        attrs = result["resourceMetrics"][0]["resource"]["attributes"]
        self.assertIn({"key": "service.name",
                       "value": {"stringValue": "my-agent"}}, attrs)
        # The window narrows before metrics are computed; an
        # empty window is an empty metrics list, not an error.
        result = self._call_metrics(6, {"since": self._t1})
        self.assertEqual(result, export_otlp_metrics(
            self.path, since=self._t1))
        self.assertNotIn("gpt-5", json.dumps(result))
        result = self._call_metrics(7, {"last": "10m"})
        self.assertEqual(
            result["resourceMetrics"][0]["scopeMetrics"][0]
            ["metrics"], [])

    def test_metrics_tool_db_store_and_empty_log(self):
        self._init()
        result = self._call_metrics(2, {})
        self.assertEqual(
            result["resourceMetrics"][0]["scopeMetrics"][0]
            ["metrics"], [])
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path,
                           task="mcp metrics tool db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "model_call", {"model": "gpt-5"},
                tokens={"input": 10, "output": 5})
            from blackbox.otel import export_otlp_metrics
            self.assertEqual(
                self._call_metrics(2, {}, server=server),
                export_otlp_metrics(db_path))
        finally:
            server.close()

    def test_metrics_tool_rejects_bad_args(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"serviceName": ""},
                          {"serviceName": 3},
                          {"since": 3}, {"until": True},
                          {"since": "not-a-time"},
                          {"since": "2026-11-24T11:00:00"},
                          {"since": self._t2,
                           "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "10m", "until": self._t0},
                          {"last": "10"}, {"last": ""}):
            response = _call(self.server, 2,
                             "blackbox_metrics", arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = _call(self.server, 3, "blackbox_metrics",
                         {"serviceName": ""})
        self.assertIn("serviceName",
                      response["error"]["message"])

    def _call_otel(self, msg_id, arguments, server=None):
        response = _call(server or self.server, msg_id,
                         "blackbox_otel", arguments)
        self.assertNotIn("error", response, arguments)
        self.assertFalse(response["result"]["isError"])
        return json.loads(
            response["result"]["content"][0]["text"])

    def test_otel_tool_matches_export(self):
        self._init()
        self._seed_query_log()
        from blackbox.otel import export_otlp
        # The schema advertises the resource/prompt parameters
        # under the tool wire names (camelCase).
        response = self.server.handle_message(
            _request(2, "tools/list"))
        tool = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_otel")
        self.assertEqual(
            sorted(tool["inputSchema"]["properties"]),
            ["causal", "last", "serviceName", "since", "until"])
        # No arguments is the shared export `blackbox otel`
        # prints — the same dict the otel resource serves.
        result = self._call_otel(3, {})
        self.assertEqual(result, export_otlp(self.path))
        self.assertEqual(result, self._read_otel(
            4, "blackbox://session/otel"))
        # serviceName is --service-name / ?service_name=.
        result = self._call_otel(
            5, {"serviceName": "my-agent"})
        self.assertEqual(result, export_otlp(
            self.path, "my-agent"))
        attrs = result["resourceSpans"][0]["resource"]["attributes"]
        self.assertIn({"key": "service.name",
                       "value": {"stringValue": "my-agent"}}, attrs)
        # causal is --causal / ?causal=true: parents from the
        # causal trace reconstruction, marked as such.
        result = self._call_otel(6, {"causal": True})
        self.assertEqual(result,
                         export_otlp(self.path, causal=True))
        self.assertIn("blackbox.causal_parent", json.dumps(result))
        self.assertNotIn("blackbox.causal_parent",
                         json.dumps(self._call_otel(
                             7, {"causal": False})))
        # The window narrows before spans are built; an
        # empty window is an empty span list, not an error.
        result = self._call_otel(8, {"since": self._t1})
        self.assertEqual(result, export_otlp(
            self.path, since=self._t1))
        self.assertNotIn("gpt-5", json.dumps(result))
        result = self._call_otel(9, {"last": "10m"})
        self.assertEqual(
            result["resourceSpans"][0]["scopeSpans"][0]
            ["spans"], [])

    def test_otel_tool_db_store_and_empty_log(self):
        self._init()
        result = self._call_otel(2, {})
        self.assertEqual(
            result["resourceSpans"][0]["scopeSpans"][0]
            ["spans"], [])
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path,
                           task="mcp otel tool db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "model_call", {"model": "gpt-5"},
                tokens={"input": 10, "output": 5})
            from blackbox.otel import export_otlp
            self.assertEqual(
                self._call_otel(2, {"causal": True},
                                server=server),
                export_otlp(db_path, causal=True))
        finally:
            server.close()

    def test_otel_tool_rejects_bad_args(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"serviceName": ""},
                          {"serviceName": 3},
                          {"causal": "yes"}, {"causal": 1},
                          {"since": 3}, {"until": True},
                          {"since": "not-a-time"},
                          {"since": "2026-11-24T11:00:00"},
                          {"since": self._t2,
                           "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "10m", "until": self._t0},
                          {"last": "10"}, {"last": ""}):
            response = _call(self.server, 2,
                             "blackbox_otel", arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = _call(self.server, 3, "blackbox_otel",
                         {"causal": "yes"})
        self.assertIn("causal",
                      response["error"]["message"])

    def _call_anomalies(self, msg_id, arguments, server=None):
        response = _call(server or self.server, msg_id,
                         "blackbox_anomalies", arguments)
        self.assertNotIn("error", response, arguments)
        self.assertFalse(response["result"]["isError"])
        return json.loads(
            response["result"]["content"][0]["text"])

    def test_anomalies_tool_matches_prompt_findings(self):
        self._init()
        # The schema advertises only the prompt's window.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        tool = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_anomalies")
        self.assertEqual(
            sorted(tool["inputSchema"]["properties"]),
            ["last", "since", "until"])
        # All four heuristics, as in the prompt test: an error
        # result from a tool called twice with the same
        # arguments, an unanswered call, and a redacted secret
        # (the second search call is unanswered too).
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 4, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "result": "Error: timed out"}})
        for msg_id, payload in (
                (5, {"tool": "search", "args": {"query": "mcp"}}),
                (6, {"tool": "fetch",
                     "args": {"url": "https://example.com"}}),
                (7, {"tool": "login",
                     "args": {"api_key": "<redacted>"}})):
            _call(self.server, msg_id, "blackbox_record",
                  {"type": "tool_call", "payload": payload})
        result = self._call_anomalies(8, {})
        self.assertEqual(result["count"], len(result["findings"]))
        self.assertEqual(
            [(f["kind"], f.get("seq", f.get("seqs")))
             for f in result["findings"]],
            [("error_result", 1),
             ("repeated_tool_call", [0, 2]),
             ("unanswered_tool_call", 2),
             ("unanswered_tool_call", 3),
             ("unanswered_tool_call", 4),
             ("redacted_secret", 4)])
        repeated = result["findings"][1]
        self.assertEqual(repeated["count"], 2)
        self.assertEqual(repeated["tool"], "search")
        self.assertEqual(repeated["args"], {"query": "mcp"})
        self.assertEqual(result["findings"][5]["type"], "tool_call")
        # The messages are the prompt's lines, verbatim.
        prompt = self.server.handle_message(
            _request(9, "prompts/get",
                     {"name": "summarize_anomalies"}))
        text = prompt["result"]["messages"][0]["content"]["text"]
        for finding in result["findings"]:
            self.assertIn(finding["message"], text)

    def test_anomalies_tool_window_clean_and_db_store(self):
        self._init()
        # An empty log is an empty findings list, not an error.
        self.assertEqual(self._call_anomalies(2, {}),
                         {"count": 0, "findings": []})
        self._seed_query_log()
        # The error tool_result at t2 is the one finding; a
        # window ending at t1 drops it, like the prompt.
        result = self._call_anomalies(3, {"since": self._t1})
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["findings"][0]["kind"],
                         "error_result")
        self.assertEqual(result["findings"][0]["seq"], 2)
        self.assertEqual(result["findings"][0]["tool"], "search")
        self.assertEqual(
            self._call_anomalies(
                4, {"until": "2020-01-01T00:00:00Z"}),
            {"count": 0, "findings": []})
        self.assertEqual(self._call_anomalies(5, {"last": "30m"}),
                         {"count": 0, "findings": []})
        self.assertEqual(
            self._call_anomalies(6, {"last": "2h"})["count"], 1)
        # A clean .db session: no findings, no error.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path,
                           task="mcp anomalies tool db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            server.recorder.record(
                "tool_result", {"tool": "search",
                                "result": "3 results"})
            self.assertEqual(
                self._call_anomalies(2, {}, server=server),
                {"count": 0, "findings": []})
            server.recorder.record(
                "tool_result", {"tool": "search",
                                "error": "upstream 500"})
            result = self._call_anomalies(3, {}, server=server)
            self.assertEqual(result["count"], 1)
            self.assertIn("'error' field",
                          result["findings"][0]["message"])
        finally:
            server.close()

    def test_anomalies_tool_rejects_bad_args(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"since": 3}, {"until": True},
                          {"last": 10},
                          {"since": "not-a-time"},
                          {"since": "2026-11-24T11:00:00"},
                          {"since": self._t2,
                           "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "10m", "until": self._t0},
                          {"last": "10"}, {"last": ""}):
            response = _call(self.server, 2,
                             "blackbox_anomalies", arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _call_sampling(self, msg_id, arguments, server=None):
        response = _call(server or self.server, msg_id,
                         "blackbox_sampling", arguments)
        self.assertNotIn("error", response, arguments)
        self.assertFalse(response["result"]["isError"])
        return json.loads(
            response["result"]["content"][0]["text"])

    def test_sampling_tool_matches_prompt_decision(self):
        self._init()
        # The schema advertises the prompt's decision
        # parameters under the tool wire names, plus the
        # window.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        tool = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_sampling")
        self.assertEqual(
            sorted(tool["inputSchema"]["properties"]),
            ["keepRate", "last", "maxCostUsd", "seed", "since",
             "slowMs", "until"])
        # Four steps, no trigger, as in the prompt test: seed 0
        # keeps steps 2 and 3, so the model_call and the search
        # call are sampled out and step 2 has a parent gap.
        _call(self.server, 3, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": 100})
        _call(self.server, 4, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 5, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "fetch",
                           "args": {"url": "https://example.com"}}})
        _call(self.server, 6, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "fetch", "result": "ok"}})
        result = self._call_sampling(7, {})
        self.assertEqual(result["decision"], "sampled")
        self.assertEqual(result["reasons"], [])
        self.assertEqual(result["keep_rate"], 0.5)
        self.assertEqual(result["seed"], 0)
        self.assertEqual(result["slow_ms"], 5000)
        self.assertEqual(result["max_cost_usd"], 1.0)
        self.assertEqual(result["total_spans"], 4)
        self.assertEqual(result["kept_spans"], 2)
        self.assertEqual(result["dropped_spans"], 2)
        self.assertEqual(result["kept_seqs"], [2, 3])
        self.assertEqual(result["dropped_seqs"], [0, 1])
        self.assertEqual(result["parent_gaps"], 1)
        self.assertIsNone(result["total_cost_usd"])
        self.assertEqual(result["dropped_by_label"],
                         {"model_call (gpt-5)": 1,
                          "tool_call (search)": 1})
        # The prompt lists the same decision, verbatim lines.
        prompt = self.server.handle_message(
            _request(8, "prompts/get",
                     {"name": "summarize_sampling"}))
        text = prompt["result"]["messages"][0]["content"]["text"]
        self.assertIn("Decision: sampled", text)
        self.assertIn("Kept 2 of 4 spans, 2 sampled out", text)
        self.assertIn("Parent gaps: 1 kept span(s)", text)
        self.assertIn("model_call (gpt-5): 1", text)
        # keepRate 1 keeps every span of the sampled trace and
        # names the effective parameters, like the prompt.
        result = self._call_sampling(
            9, {"keepRate": 1, "seed": 7, "slowMs": 123456,
                "maxCostUsd": 100})
        self.assertEqual(result["decision"], "sampled")
        self.assertEqual(result["kept_seqs"], [0, 1, 2, 3])
        self.assertEqual(result["dropped_seqs"], [])
        self.assertEqual(result["dropped_by_label"], {})
        self.assertEqual(result["seed"], 7)
        self.assertEqual(result["slow_ms"], 123456)

    def test_sampling_tool_window_empty_and_db_store(self):
        self._init()
        # An empty log is a zeroed decision, not an error.
        result = self._call_sampling(2, {})
        self.assertEqual(result["total_spans"], 0)
        self.assertEqual(result["kept_seqs"], [])
        self.assertEqual(result["dropped_seqs"], [])
        self.assertEqual(result["dropped_by_label"], {})
        self.assertIsNone(result["max_span_ms"])
        # Five steps an hour ago, one second apart, an error
        # first, as in the prompt window test: the error keeps
        # the whole trace until the window drops it.
        from datetime import timedelta
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        stamps = [(base + timedelta(seconds=i)).isoformat()
                  .replace("+00:00", "Z") for i in range(5)]
        rec = self.server.recorder
        rec.record("tool_result",
                   {"tool": "search", "error": "upstream 500"},
                   ts=stamps[0])
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens=100, ts=stamps[1])
        rec.record("tool_call",
                   {"tool": "search", "args": {"query": "mcp"}},
                   ts=stamps[2])
        rec.record("tool_call",
                   {"tool": "fetch",
                    "args": {"url": "https://example.com"}},
                   ts=stamps[3])
        rec.record("tool_result",
                   {"tool": "fetch", "result": "ok"}, ts=stamps[4])
        result = self._call_sampling(3, {})
        self.assertEqual(result["decision"], "kept_all")
        self.assertEqual(result["reasons"], ["error"])
        self.assertEqual(result["kept_seqs"], [0, 1, 2, 3, 4])
        result = self._call_sampling(4, {"since": stamps[1]})
        self.assertEqual(result["decision"], "sampled")
        self.assertEqual(result["total_spans"], 4)
        self.assertEqual(result["kept_seqs"], [3, 4])
        self.assertEqual(result["dropped_seqs"], [1, 2])
        self.assertEqual(result["parent_gaps"], 1)
        self.assertEqual(result["max_span_ms"], 1000.0)
        self.assertEqual(
            self._call_sampling(
                5, {"until": "2020-01-01T00:00:00Z"})
            ["total_spans"], 0)
        self.assertEqual(
            self._call_sampling(6, {"last": "30m"})
            ["total_spans"], 0)
        self.assertEqual(
            self._call_sampling(7, {"last": "2h"})["decision"],
            "kept_all")
        # A .db session decides the same way.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path,
                           task="mcp sampling tool db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            server.recorder.record(
                "tool_result", {"tool": "search",
                                "error": "upstream 500"})
            result = self._call_sampling(2, {}, server=server)
            self.assertEqual(result["decision"], "kept_all")
            self.assertEqual(result["reasons"], ["error"])
            self.assertEqual(result["kept_seqs"], [0, 1])
        finally:
            server.close()

    def test_sampling_tool_rejects_bad_args(self):
        self._init()
        # Empty session: a bad keepRate is still rejected,
        # like the prompt, even though no decision is reached.
        for arguments in ({"keepRate": 0}, {"keepRate": 1.5},
                          {"keepRate": "0.5"},
                          {"keepRate": True},
                          {"keepRate": float("nan")},
                          {"seed": "0"}, {"seed": 1.5},
                          {"seed": True},
                          {"slowMs": "5000"},
                          {"slowMs": float("inf")},
                          {"maxCostUsd": float("nan")},
                          {"maxCostUsd": False},
                          {"since": 3}, {"until": True},
                          {"last": 10},
                          {"since": "not-a-time"},
                          {"since": "2026-11-24T11:00:00"},
                          {"last": "10m",
                           "since": "2026-11-24T01:00:00Z"},
                          {"last": "10"}, {"last": ""}):
            response = _call(self.server, 2,
                             "blackbox_sampling", arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        self._seed_query_log()
        response = _call(self.server, 3, "blackbox_sampling",
                         {"since": self._t2, "until": self._t0})
        self.assertEqual(response["error"]["code"], -32602)

    def _read_anomalies(self, msg_id, uri, server=None):
        response = (server or self.server).handle_message(
            _request(msg_id, "resources/read", {"uri": uri}))
        self.assertNotIn("error", response, uri)
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_anomalies_resource_matches_tool_and_prompt(self):
        self._init()
        base = "blackbox://session/anomalies"
        # All four heuristics, as in the tool test.
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "result": "Error: timed out"}})
        for msg_id, payload in (
                (4, {"tool": "search", "args": {"query": "mcp"}}),
                (5, {"tool": "fetch",
                     "args": {"url": "https://example.com"}}),
                (6, {"tool": "login",
                     "args": {"api_key": "<redacted>"}})):
            _call(self.server, msg_id, "blackbox_record",
                  {"type": "tool_call", "payload": payload})
        result = self._read_anomalies(7, base)
        # The resource, the tool and the prompt always agree.
        self.assertEqual(result, self._call_anomalies(8, {}))
        self.assertEqual(result["count"], len(result["findings"]))
        self.assertEqual(
            [(f["kind"], f.get("seq", f.get("seqs")))
             for f in result["findings"]],
            [("error_result", 1),
             ("repeated_tool_call", [0, 2]),
             ("unanswered_tool_call", 2),
             ("unanswered_tool_call", 3),
             ("unanswered_tool_call", 4),
             ("redacted_secret", 4)])
        prompt = self.server.handle_message(
            _request(9, "prompts/get",
                     {"name": "summarize_anomalies"}))
        text = prompt["result"]["messages"][0]["content"]["text"]
        for finding in result["findings"]:
            self.assertIn(finding["message"], text)

    def test_anomalies_resource_window_clean_and_db_store(self):
        self._init()
        base = "blackbox://session/anomalies"
        # An empty log is an empty findings list, not an error.
        self.assertEqual(self._read_anomalies(2, base),
                         {"count": 0, "findings": []})
        self._seed_query_log()
        # The error tool_result at t2 is the one finding; the
        # window narrows before the heuristics run, like the
        # tool and the prompt.
        result = self._read_anomalies(3, base + "?since=" + self._t1)
        self.assertEqual(result, self._call_anomalies(
            4, {"since": self._t1}))
        self.assertEqual(result["count"], 1)
        self.assertEqual(result["findings"][0]["kind"],
                         "error_result")
        self.assertEqual(
            self._read_anomalies(
                5, base + "?until=2020-01-01T00:00:00Z"),
            {"count": 0, "findings": []})
        self.assertEqual(self._read_anomalies(6, base + "?last=30m"),
                         {"count": 0, "findings": []})
        self.assertEqual(
            self._read_anomalies(7, base + "?last=2h")["count"], 1)
        # A clean .db session: no findings, no error.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path,
                           task="mcp anomalies resource db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            server.recorder.record(
                "tool_result", {"tool": "search",
                                "result": "3 results"})
            self.assertEqual(
                self._read_anomalies(2, base, server=server),
                {"count": 0, "findings": []})
            server.recorder.record(
                "tool_result", {"tool": "search",
                                "error": "upstream 500"})
            result = self._read_anomalies(3, base, server=server)
            self.assertEqual(result["count"], 1)
            self.assertIn("'error' field",
                          result["findings"][0]["message"])
        finally:
            server.close()

    def test_anomalies_resource_rejects_bad_query(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/anomalies"
        for query in ("?since=not-a-time", "?since=",
                      "?since=2026-11-24T11:00:00",
                      "?since=" + self._t2 + "&until=" + self._t0,
                      "?last=10m&since=" + self._t0,
                      "?last=10m&until=" + self._t0,
                      "?last=10", "?last="):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)

    def _read_sampling(self, msg_id, uri, server=None):
        response = (server or self.server).handle_message(
            _request(msg_id, "resources/read", {"uri": uri}))
        self.assertNotIn("error", response, uri)
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_sampling_resource_matches_tool_and_prompt(self):
        self._init()
        base = "blackbox://session/sampling"
        # Four steps, no trigger, as in the tool test: seed 0
        # keeps steps 2 and 3.
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": 100})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 4, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "fetch",
                           "args": {"url": "https://example.com"}}})
        _call(self.server, 5, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "fetch", "result": "ok"}})
        result = self._read_sampling(6, base)
        # The resource, the tool and the prompt always agree.
        self.assertEqual(result, self._call_sampling(7, {}))
        self.assertEqual(result["decision"], "sampled")
        self.assertEqual(result["kept_seqs"], [2, 3])
        self.assertEqual(result["dropped_seqs"], [0, 1])
        self.assertEqual(result["parent_gaps"], 1)
        self.assertIsNone(result["total_cost_usd"])
        prompt = self.server.handle_message(
            _request(8, "prompts/get",
                     {"name": "summarize_sampling"}))
        text = prompt["result"]["messages"][0]["content"]["text"]
        self.assertIn("Decision: sampled", text)
        self.assertIn("Kept 2 of 4 spans, 2 sampled out", text)
        # Decision parameters ride in the query string, under
        # the snake_case names, and name themselves back.
        result = self._read_sampling(
            9, base + "?keep_rate=1&seed=7&slow_ms=123456"
                      "&max_cost_usd=100")
        self.assertEqual(
            result,
            self._call_sampling(
                10, {"keepRate": 1, "seed": 7, "slowMs": 123456,
                     "maxCostUsd": 100}))
        self.assertEqual(result["kept_seqs"], [0, 1, 2, 3])
        self.assertEqual(result["seed"], 7)
        self.assertEqual(result["slow_ms"], 123456.0)

    def test_sampling_resource_window_empty_and_db_store(self):
        self._init()
        base = "blackbox://session/sampling"
        # An empty log is a zeroed decision, not an error.
        result = self._read_sampling(2, base)
        self.assertEqual(result["total_spans"], 0)
        self.assertEqual(result["kept_seqs"], [])
        self.assertEqual(result["dropped_by_label"], {})
        # The seeded log's minute-long steps are slow spans,
        # so a trigger keeps the whole trace; a window plus
        # a slow threshold above them samples it down, like
        # the tool and the prompt.
        self._seed_query_log()
        result = self._read_sampling(3, base)
        self.assertEqual(result["decision"], "kept_all")
        self.assertIn("slow_span", result["reasons"])
        result = self._read_sampling(
            4, base + "?since=" + self._t0 + "&until=" + self._t1
                      + "&slow_ms=123456")
        self.assertEqual(
            result,
            self._call_sampling(
                5, {"since": self._t0, "until": self._t1,
                    "slowMs": 123456}))
        self.assertEqual(result["decision"], "sampled")
        self.assertEqual(result["total_spans"], 2)
        self.assertEqual(
            self._read_sampling(
                6, base + "?until=2020-01-01T00:00:00Z")
            ["total_spans"], 0)
        self.assertEqual(
            self._read_sampling(7, base + "?last=30m")
            ["total_spans"], 0)
        self.assertEqual(
            self._read_sampling(8, base + "?last=2h")["decision"],
            "kept_all")
        # A .db session decides the same way.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path,
                           task="mcp sampling resource db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            server.recorder.record(
                "tool_result", {"tool": "search",
                                "error": "upstream 500"})
            result = self._read_sampling(2, base, server=server)
            self.assertEqual(result["decision"], "kept_all")
            self.assertEqual(result["kept_seqs"], [0, 1])
        finally:
            server.close()

    def test_sampling_resource_rejects_bad_query(self):
        self._init()
        base = "blackbox://session/sampling"
        # Empty session: bad decision parameters are still
        # rejected, like the tool and the prompt.
        for query in ("?keep_rate=0", "?keep_rate=1.5",
                      "?keep_rate=", "?keep_rate=nan",
                      "?keep_rate=inf", "?seed=1.5", "?seed=",
                      "?seed=abc", "?slow_ms=", "?slow_ms=inf",
                      "?max_cost_usd=nan", "?max_cost_usd=abc",
                      "?since=not-a-time", "?since=",
                      "?since=2026-11-24T11:00:00",
                      "?last=10m&since=2026-11-24T01:00:00Z",
                      "?last=10", "?last="):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)
        self._seed_query_log()
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?since=" + self._t2
                             + "&until=" + self._t0}))
        self.assertEqual(response["error"]["code"], -32602)

    def _read_query(self, msg_id, uri, server=None):
        response = (server or self.server).handle_message(
            _request(msg_id, "resources/read", {"uri": uri}))
        self.assertNotIn("error", response, uri)
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_query_resource_matches_tool_and_prompt(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/query"
        # No filters: every step, summary excluded, unpriced
        # other-model call counted, never a guessed cost.
        result = self._read_query(2, base)
        self.assertEqual(result, self._query(3, {}))
        self.assertEqual(result["matched"], 3)
        self.assertEqual(result["total"], 3)
        self.assertEqual(result["unpriced"], 1)
        self.assertAlmostEqual(result["cost_usd"], 0.0049,
                               places=6)
        # Filters ride in the query string, snake_case, and
        # agree with the tool's camelCase arguments.
        result = self._read_query(
            4, base + "?type=model_call&type=tool_result"
                      "&model=GPT-5")
        self.assertEqual(
            result,
            self._query(5, {"type": ["model_call", "tool_result"],
                            "model": "GPT-5"}))
        self.assertEqual(result["matched"], 1)
        self.assertEqual(result["tokens"], 1540)
        result = self._read_query(
            6, base + "?tool=search&errors_only=true")
        self.assertEqual(
            result, self._query(7, {"tool": "search",
                                    "errorsOnly": True}))
        self.assertEqual(result["records"][0]["type"],
                         "tool_result")
        # min_cost skips the unpriced call; min_tokens and the
        # window narrow the same way as the tool.
        result = self._read_query(8, base + "?min_cost=0.001")
        self.assertEqual(result, self._query(9, {"minCost": 0.001}))
        self.assertEqual(result["matched"], 1)
        result = self._read_query(
            10, base + "?min_tokens=100&since=" + self._t0
                       + "&until=" + self._t1)
        self.assertEqual(
            result,
            self._query(11, {"minTokens": 100, "since": self._t0,
                             "until": self._t1}))
        self.assertEqual(result["matched"], 1)
        # The prompt lists the same matches and footer.
        prompt = self.server.handle_message(
            _request(12, "prompts/get",
                     {"name": "summarize_query",
                      "arguments": {"model": "gpt-5"}}))
        text = prompt["result"]["messages"][0]["content"]["text"]
        self.assertIn("matched: 1 of 3 records, 1540 tokens", text)
        # A type/model/tool the session does not have is an
        # empty match, not an error, like the tool.
        result = self._read_query(13, base + "?model=nope")
        self.assertEqual(result["matched"], 0)
        self.assertEqual(result["records"], [])
        self.assertIsNone(result["cost_usd"])

    def test_query_resource_summary_window_and_db_store(self):
        self._init()
        base = "blackbox://session/query"
        # An empty log is an empty match, not an error.
        result = self._read_query(2, base)
        self.assertEqual(result["matched"], 0)
        self.assertEqual(result["total"], 0)
        self.assertIsNone(result["cost_usd"])
        self._seed_query_log()
        self.server.close()
        # The summary is included only when ?type= lists it.
        result = self._read_query(3, base + "?type=summary")
        self.assertEqual(result["matched"], 1)
        self.assertEqual(result["records"][0]["type"], "summary")
        self.assertEqual(
            self._read_query(
                4, base + "?until=2020-01-01T00:00:00Z")
            ["matched"], 0)
        self.assertEqual(
            self._read_query(5, base + "?last=30m")["matched"], 0)
        self.assertEqual(
            self._read_query(6, base + "?last=2h")["matched"], 3)
        # A .db session queries the same way.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp query resource db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            server.recorder.record(
                "tool_result", {"tool": "search",
                                "error": "upstream 500"})
            result = self._read_query(
                2, base + "?errors_only=true", server=server)
            self.assertEqual(result["matched"], 1)
            self.assertEqual(result["total"], 2)
        finally:
            server.close()

    def test_query_resource_count_only(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/query"
        # ?count_only=true serves only the match count, the
        # same dict the tool's countOnly returns and the number
        # `blackbox query --count` prints.
        result = self._read_query(2, base + "?count_only=true")
        self.assertEqual(result, {"matched": 3})
        self.assertEqual(result,
                         self._query(3, {"countOnly": True}))
        result = self._read_query(
            4, base + "?tool=search&errors_only=true"
                      "&count_only=1")
        self.assertEqual(result, {"matched": 1})
        # ?count_only=false is the full summary, unchanged.
        result = self._read_query(5, base + "?count_only=false")
        self.assertEqual(result["matched"], 3)
        self.assertEqual(len(result["records"]), 3)
        # A ?count_only= that is not true/false is an error.
        for query in ("?count_only=yes", "?count_only="):
            response = self.server.handle_message(
                _request(6, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)

    def test_query_resource_rejects_bad_query(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/query"
        for query in ("?type=", "?type=model_call&type=",
                      "?model=", "?tool=",
                      "?errors_only=yes", "?errors_only=",
                      "?min_tokens=1.5", "?min_tokens=",
                      "?min_tokens=abc", "?min_cost=",
                      "?min_cost=nan", "?min_cost=inf",
                      "?min_cost=abc", "?since=not-a-time",
                      "?since=", "?since=2026-11-24T11:00:00",
                      "?since=" + self._t2 + "&until=" + self._t0,
                      "?last=10m&since=" + self._t0,
                      "?last=10m&until=" + self._t0,
                      "?last=10", "?last="):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)

    def _read_verify(self, msg_id, uri, server=None):
        response = (server or self.server).handle_message(
            _request(msg_id, "resources/read", {"uri": uri}))
        self.assertNotIn("error", response, uri)
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_verify_resource_matches_tool_and_prompt(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/verify"
        result = self._read_verify(2, base)
        # The resource, the tool, the prompt and the shared
        # verify() always agree.
        self.assertEqual(result, verify(self.path))
        self.assertTrue(result["ok"])
        self.assertEqual(result["records"], 3)
        self.assertIsNone(result["first_bad_seq"])
        self.assertIsNone(result["error"])
        self.assertEqual(result["compacted"], 0)
        self.assertIsNone(result["checkpoint_hash"])
        response = _call(self.server, 3, "blackbox_verify", {})
        self.assertFalse(response["result"]["isError"])
        self.assertIn("OK: 3 records, hash chain intact",
                      response["result"]["content"][0]["text"])
        prompt = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_verify"}))
        text = prompt["result"]["messages"][0]["content"]["text"]
        self.assertIn("OK: 3 records, hash chain intact", text)
        self.assertIn('"records": 3', text)
        # A closed log verifies with its summary counted.
        self.server.close()
        result = self._read_verify(5, base)
        self.assertEqual(result["records"], 4)
        self.assertTrue(result["ok"])

    def test_verify_resource_empty_tampered_torn_and_db(self):
        self._init()
        base = "blackbox://session/verify"
        # An empty log verifies with zero records, not an error.
        result = self._read_verify(2, base)
        self.assertTrue(result["ok"])
        self.assertEqual(result["records"], 0)
        self._seed_query_log()
        # A tampered record is a FAIL result naming the first
        # bad seq, not a resource error, like the prompt.
        with open(self.path, encoding="utf-8") as f:
            lines = f.read().splitlines()
        record = json.loads(lines[1])
        record["payload"]["prompt"] = "tampered"
        lines[1] = json.dumps(record)
        with open(self.path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        result = self._read_verify(3, base)
        self.assertFalse(result["ok"])
        self.assertEqual(result["first_bad_seq"], 1)
        self.assertIn("hash mismatch at seq 1", result["error"])
        self.assertEqual(result, verify(self.path))
        # A torn final line fails at its position.
        with open(self.path, "a", encoding="utf-8") as f:
            f.write('{"seq": 3, "type": "note", "payl')
        result = self._read_verify(4, base)
        self.assertFalse(result["ok"])
        self.assertEqual(result["first_bad_seq"], 3)
        self.assertIn("unparseable line at position 3",
                      result["error"])
        # A .db session verifies the same way.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp verify resource db")
        try:
            server.handle_message(_request(
                1, "initialize", {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            result = self._read_verify(2, base, server=server)
            self.assertTrue(result["ok"])
            self.assertEqual(result["records"], 1)
            self.assertEqual(result, verify(db_path))
        finally:
            server.close()

    def test_verify_resource_compacted(self):
        self._init()
        self._record_session()
        self.server.close()
        from blackbox.compact import compact_log
        compacted = compact_log(self.path, keep_n=2)
        self.assertEqual(compacted["compacted"], 2)
        self.server = MCPServer(self.path, task="mcp test")
        self._init()
        result = self._read_verify(2, "blackbox://session/verify")
        self.assertTrue(result["ok"])
        self.assertEqual(result["compacted"], 2)
        self.assertEqual(result, verify(self.path))

    def test_verify_resource_rejects_query_parameters(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/verify"
        # The whole log is verified, like the tool and the
        # prompt: any parameter, window included, is an error,
        # not a narrowed check.
        for query in ("?since=" + self._t0,
                      "?until=" + self._t0,
                      "?last=10m", "?since=", "?last=",
                      "?focus=errors", "?limit=1"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)
            self.assertIn("takes no query parameters",
                          response["error"]["message"])

    def _read_analyze(self, msg_id, uri, server=None):
        response = (server or self.server).handle_message(
            _request(msg_id, "resources/read", {"uri": uri}))
        self.assertNotIn("error", response, uri)
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_analyze_resource_matches_tool_and_prompt(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/analyze"
        result = self._read_analyze(2, base)
        # The resource, the tool and the prompt always agree.
        self.assertIsNone(result["focus"])
        self.assertIsNone(result["focus_line"])
        self.assertEqual(result["window"],
                         {"since": None, "until": None,
                          "last": None})
        self.assertIn("gpt-5", result["transcript"])
        self.assertIn("other-model", result["transcript"])
        self.assertIn("error: timeout", result["transcript"])
        self.assertEqual(result["verification"],
                         verify(self.path))
        self.assertTrue(result["verification"]["ok"])
        self.assertEqual(result["verification"]["records"], 3)
        tool = _call(self.server, 3, "blackbox_analyze", {})
        self.assertEqual(
            result,
            json.loads(tool["result"]["content"][0]["text"]))
        text = self._prompt_analyze(4, {})
        self.assertIn(result["transcript"], text)
        self.assertIn("hash chain intact", text)
        # A known focus gets its canned line, in the resource,
        # the tool and the prompt alike; anything else a plain
        # line; an empty ?focus= is no focus, like the tool.
        result = self._read_analyze(5, base + "?focus=cost")
        self.assertEqual(result["focus"], "cost")
        self.assertIn("most expensive", result["focus_line"])
        self.assertIn(result["focus_line"],
                      self._prompt_analyze(6, {"focus": "cost"}))
        result = self._read_analyze(
            7, base + "?focus=tool%20usage")
        self.assertEqual(result["focus"], "tool usage")
        self.assertIn("tool usage", result["focus_line"])
        result = self._read_analyze(8, base + "?focus=model_call")
        self.assertEqual(result["focus_line"],
                         "Focus on: model_call.")
        result = self._read_analyze(9, base + "?focus=")
        self.assertIsNone(result["focus"])
        self.assertIsNone(result["focus_line"])
        # A .db session bundles the same way.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp analyze resource db")
        try:
            server.handle_message(_request(
                1, "initialize",
                {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            result = self._read_analyze(
                2, base + "?focus=errors", server=server)
            self.assertIn("look like errors",
                          result["focus_line"])
            self.assertIn("search", result["transcript"])
            self.assertTrue(result["verification"]["ok"])
            self.assertEqual(
                result["verification"]["records"], 1)
        finally:
            server.close()

    def test_analyze_resource_window(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/analyze"
        # A window from t1 drops the gpt-5 step from the
        # transcript, while the verification still covers
        # the whole log — the tool's window, as a resource.
        result = self._read_analyze(
            2, base + "?since=" + self._t1)
        self.assertEqual(result["window"],
                         {"since": self._t1, "until": None,
                          "last": None})
        self.assertNotIn("gpt-5", result["transcript"])
        self.assertIn("other-model", result["transcript"])
        self.assertIn("error: timeout", result["transcript"])
        self.assertTrue(result["verification"]["ok"])
        self.assertEqual(result["verification"]["records"], 3)
        tool = _call(self.server, 3, "blackbox_analyze",
                     {"since": self._t1})
        self.assertEqual(
            result,
            json.loads(tool["result"]["content"][0]["text"]))
        # A closed window on one step keeps only that step.
        result = self._read_analyze(
            4, base + "?since=" + self._t0
            + "&until=" + self._t0)
        self.assertIn("gpt-5", result["transcript"])
        self.assertNotIn("other-model", result["transcript"])
        # A window ending before every step is an empty
        # transcript, not an error, and the verification
        # still covers the whole log.
        result = self._read_analyze(
            5, base + "?until=2020-01-01T00:00:00Z")
        self.assertNotIn("gpt-5", result["transcript"])
        self.assertNotIn("other-model", result["transcript"])
        self.assertTrue(result["verification"]["ok"])
        self.assertEqual(result["verification"]["records"], 3)
        # A relative window: the steps are an hour old, so
        # the last 30 minutes keeps none and the last
        # 2 hours all; focus and a window combine.
        result = self._read_analyze(6, base + "?last=30m")
        self.assertNotIn("gpt-5", result["transcript"])
        result = self._read_analyze(
            7, base + "?focus=errors&last=2h")
        self.assertIn("look like errors", result["focus_line"])
        self.assertIn("gpt-5", result["transcript"])
        self.assertIn("error: timeout", result["transcript"])

    def test_analyze_resource_rejects_bad_query(self):
        self._init()
        self._seed_query_log()
        base = "blackbox://session/analyze"
        for query in ("?since=not-a-time", "?since=",
                      "?until=", "?last=",
                      "?since=2026-11-24T11:00:00",
                      "?since=" + self._t2
                      + "&until=" + self._t0,
                      "?last=10m&since=" + self._t0,
                      "?last=10m&until=" + self._t0,
                      "?last=10x", "?focus=errors&last=10x"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + query}))
            self.assertEqual(response["error"]["code"], -32602,
                             query)

    def test_initialize_advertises_resources_and_prompts(self):
        response = self._init()
        capabilities = response["result"]["capabilities"]
        self.assertIn("resources", capabilities)
        self.assertIn("prompts", capabilities)
        from blackbox import __version__
        self.assertEqual(response["result"]["serverInfo"]["version"],
                         __version__)

    def test_resources_list(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/list"))
        uris = [r["uri"] for r in response["result"]["resources"]]
        self.assertEqual(uris, ["blackbox://session",
                                "blackbox://session.json",
                                "blackbox://session/aggregates",
                                "blackbox://session/retention",
                                "blackbox://session/costs",
                                "blackbox://session/errors",
                                "blackbox://session/trace",
                                "blackbox://session/diff",
                                "blackbox://session/watch",
                                "blackbox://session/metrics",
                                "blackbox://session/otel",
                                "blackbox://session/tail-sample",
                                "blackbox://session/anomalies",
                                "blackbox://session/sampling",
                                "blackbox://session/query",
                                "blackbox://session/verify",
                                "blackbox://session/analyze"])
        for resource in response["result"]["resources"]:
            self.assertIn("mimeType", resource)

    def test_resources_templates_list(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/templates/list"))
        templates = response["result"]["resourceTemplates"]
        self.assertEqual(len(templates), 14)
        self.assertEqual(
            [t["uriTemplate"] for t in templates],
            ["blackbox://session/diff/{other_path}",
             "blackbox://session/trace/{seq}",
             "blackbox://session/aggregates/model/{model}",
             "blackbox://session/aggregates/tool/{tool}",
             "blackbox://session/errors/tool/{tool}",
             "blackbox://session/errors/model/{model}",
             "blackbox://session/errors/type/{type}",
             "blackbox://session/costs/model/{model}",
             "blackbox://session/costs/tool/{tool}",
             "blackbox://session/retention/keep-days/{days}",
             "blackbox://session/retention/keep-n/{n}",
             "blackbox://session/record/{seq}",
             "blackbox://session/transcript/{seq}",
             "blackbox://session/span/{seq}"])
        self.assertEqual(
            [t["name"] for t in templates],
            ["session/diff/{other_path}", "session/trace/{seq}",
             "session/aggregates/model/{model}",
             "session/aggregates/tool/{tool}",
             "session/errors/tool/{tool}",
             "session/errors/model/{model}",
             "session/errors/type/{type}",
             "session/costs/model/{model}",
             "session/costs/tool/{tool}",
             "session/retention/keep-days/{days}",
             "session/retention/keep-n/{n}",
             "session/record/{seq}", "session/transcript/{seq}",
             "session/span/{seq}"])
        self.assertEqual(
            [t["mimeType"] for t in templates],
            ["application/json"] * 12 + ["text/plain",
                                         "application/json"])
        self.assertIn("other run", templates[0]["description"])
        self.assertIn("step", templates[1]["description"])
        self.assertIn("model", templates[2]["description"])
        self.assertIn("tool", templates[3]["description"])
        self.assertIn("tool", templates[4]["description"])
        self.assertIn("model", templates[5]["description"])
        self.assertIn("type", templates[6]["description"])
        self.assertIn("model", templates[7]["description"])
        self.assertIn("tool", templates[8]["description"])
        self.assertIn("days", templates[9]["description"])
        self.assertIn("records", templates[10]["description"])
        self.assertIn("record", templates[11]["description"])
        self.assertIn("transcript", templates[12]["description"])
        self.assertIn("span", templates[13]["description"])

    def test_resources_read_session_transcript(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search", "args": {"query": "mcp"}}})
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], "blackbox://session")
        self.assertEqual(content["mimeType"], "text/plain")
        self.assertIn("tool_call", content["text"])
        self.assertIn("search", content["text"])

    def test_resources_read_session_transcript_window_last(self):
        # The same --last window as `blackbox replay --last`: the
        # session was recorded just now, so last=1h keeps every
        # step and the transcript is the unwindowed one. The
        # server is closed first, so the summary record exists
        # and the transcript ends with the whole log's totals.
        self._init()
        self._record_session()
        self.server.close()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session?last=1h"}))
        text = response["result"]["contents"][0]["text"]
        self.assertIn("tool_call", text)
        self.assertIn("search", text)
        self.assertIn("model_call", text)
        self.assertIn("events: 4", text)

    def test_resources_read_session_transcript_window_since_excludes_all(self):
        # A --since window after every step drops the session to
        # zero steps, so the transcript holds only the summary line
        # — the steps outside the window cannot change it — while
        # the summary record is kept untouched, so the transcript
        # still ends with the whole log's totals.
        self._init()
        self._record_session()
        self.server.close()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session"
                            "?since=2999-01-01T00:00:00Z"}))
        text = response["result"]["contents"][0]["text"]
        self.assertNotIn("tool_call", text)
        self.assertNotIn("model_call", text)
        self.assertIn("events: 4", text)

    def test_resources_read_session_transcript_window_bad_bounds_are_errors(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI replay's exit
        # code 2.
        self._init()
        self._record_session()
        base = "blackbox://session"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_json(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "note", "payload": {"text": "hello"}})
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session.json"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["mimeType"], "application/json")
        records = json.loads(content["text"])
        self.assertEqual(records[0]["type"], "note")
        self.assertIn("hash", records[0])
        self.assertIn("prev_hash", records[0])

    def test_resources_read_session_json_window_last(self):
        # The same --last window as `blackbox replay --last`: the
        # session was recorded just now, so last=1h keeps every
        # step and the records are the unwindowed ones. The server
        # is closed first, so the summary record exists.
        self._init()
        self._record_session()
        self.server.close()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session.json?last=1h"}))
        records = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual([r["type"] for r in records],
                         ["model_call", "tool_call", "tool_result",
                          "model_call", "summary"])

    def test_resources_read_session_json_window_since_excludes_all(self):
        # A --since window after every step drops the session to
        # zero steps, so the records hold only the summary — the
        # steps outside the window cannot change them — while the
        # summary record is kept untouched, so the bookkeeping
        # still describes the whole log.
        self._init()
        self._record_session()
        self.server.close()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session.json"
                            "?since=2999-01-01T00:00:00Z"}))
        records = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual([r["type"] for r in records], ["summary"])
        self.assertEqual(records[0]["payload"]["events"], 4)

    def test_resources_read_session_json_window_bad_bounds_are_errors(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI replay's exit
        # code 2.
        self._init()
        self._record_session()
        base = "blackbox://session.json"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_aggregates(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/aggregates")
        self.assertEqual(content["mimeType"], "application/json")
        agg = json.loads(content["text"])
        # Same totals `blackbox aggregates` prints for this session:
        # 4 steps, 1690 tokens, gpt-5 1300 in + 390 out = $0.005525.
        self.assertEqual(agg["steps"], 4)
        self.assertEqual(agg["total_tokens"], 1690)
        self.assertEqual(agg["total_cost_usd"], 0.005525)
        self.assertEqual(agg["by_type"],
                         {"model_call": 2, "tool_call": 1,
                          "tool_result": 1})
        self.assertEqual(agg["by_tool"], {"search": 1})
        self.assertEqual(agg["by_model"]["gpt-5"]["calls"], 2)
        self.assertEqual(agg["by_model"]["gpt-5"]["input_tokens"],
                         1300)
        self.assertEqual(agg["by_model"]["gpt-5"]["output_tokens"],
                         390)
        self.assertEqual(agg["by_model"]["gpt-5"]["cost_usd"],
                         0.005525)
        self.assertEqual(agg["errors"], 0)
        self.assertEqual(agg["error_seqs"], [])
        self.assertIsNotNone(agg["slowest_step"])
        self.assertEqual(agg["compacted_count"], 0)
        self.assertEqual(agg["sampled_out"], 0)

    def test_resources_read_session_aggregates_with_error(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "result": "error: timeout"}})
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": "blackbox://session/aggregates"}))
        agg = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(agg["steps"], 2)
        self.assertEqual(agg["errors"], 1)
        self.assertEqual(agg["error_seqs"], [1])

    def test_resources_read_session_aggregates_compacted(self):
        self._init()
        self._record_session()
        self.server.close()
        from blackbox.compact import compact_log
        result = compact_log(self.path, keep_n=2)
        self.assertTrue(result["changed"])
        self.assertEqual(result["compacted"], 2)
        self.server = MCPServer(self.path, task="mcp test")
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/aggregates"}))
        agg = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(agg["steps"], 2)
        self.assertEqual(agg["compacted_count"], 2)

    def test_resources_read_session_aggregates_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/aggregates"}))
        agg = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(agg["steps"], 0)
        self.assertEqual(agg["total_tokens"], 0)
        self.assertEqual(agg["by_type"], {})
        self.assertIsNone(agg["slowest_step"])

    def test_resources_read_session_aggregates_window_last(self):
        # The same --last window as `blackbox aggregates --last`:
        # the session was recorded just now, so last=1h keeps every
        # step and the totals are the unwindowed ones.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates?last=1h"}))
        agg = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(agg["steps"], 4)
        self.assertEqual(agg["total_tokens"], 1690)
        self.assertEqual(agg["total_cost_usd"], 0.005525)
        self.assertEqual(agg["by_type"],
                         {"model_call": 2, "tool_call": 1,
                          "tool_result": 1})
        self.assertEqual(agg["by_tool"], {"search": 1})
        self.assertEqual(agg["by_model"]["gpt-5"]["calls"], 2)
        self.assertEqual(agg["errors"], 0)
        self.assertIsNotNone(agg["slowest_step"])
        self.assertEqual(agg["compacted_count"], 0)
        self.assertEqual(agg["sampled_out"], 0)

    def test_resources_read_session_aggregates_window_since_excludes_all(self):
        # A --since window after every step drops the session to
        # zero steps, so the totals are the empty ones — the steps
        # outside the window cannot change them — while the
        # summary record is kept untouched.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates"
                            "?since=2999-01-01T00:00:00Z"}))
        agg = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(agg["steps"], 0)
        self.assertIsNone(agg["started"])
        self.assertIsNone(agg["ended"])
        self.assertIsNone(agg["duration_seconds"])
        self.assertEqual(agg["total_tokens"], 0)
        self.assertEqual(agg["total_cost_usd"], 0.0)
        self.assertEqual(agg["by_type"], {})
        self.assertEqual(agg["by_tool"], {})
        self.assertEqual(agg["by_model"], {})
        self.assertEqual(agg["errors"], 0)
        self.assertIsNone(agg["slowest_step"])
        self.assertEqual(agg["compacted_count"], 0)
        self.assertEqual(agg["sampled_out"], 0)

    def test_resources_read_session_aggregates_window_bad_bounds_are_errors(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI aggregates' exit
        # code 2.
        self._init()
        self._record_session()
        base = "blackbox://session/aggregates"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_aggregates_model_query(self):
        # ?model= returns only that model's totals — the same
        # entry the aggregates/model template serves: 2 calls,
        # 1300 in + 390 out = $0.005525.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates"
                            "?model=gpt-5"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/aggregates?model=gpt-5")
        self.assertEqual(content["mimeType"], "application/json")
        entry = json.loads(content["text"])
        self.assertEqual(entry["model"], "gpt-5")
        self.assertEqual(entry["calls"], 2)
        self.assertEqual(entry["input_tokens"], 1300)
        self.assertEqual(entry["output_tokens"], 390)
        self.assertEqual(entry["tokens"], 0)
        self.assertEqual(entry["cost_usd"], 0.005525)

    def test_resources_read_session_aggregates_tool_query(self):
        # ?tool= returns only that tool's totals — the same entry
        # the aggregates/tool template serves: 1 call, charged
        # with the 1200 in + 340 out of the model call that
        # invoked it = $0.0049.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates"
                            "?tool=search"}))
        entry = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(entry["tool"], "search")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 1200)
        self.assertEqual(entry["output_tokens"], 340)
        self.assertEqual(entry["tokens"], 0)
        self.assertEqual(entry["cost_usd"], 0.0049)
        self.assertEqual(entry["unpriced_calls"], 0)

    def test_resources_read_aggregates_query_agrees_with_surfaces(self):
        # The query, the template and the blackbox_aggregates
        # tool all read the shared cost_slice over cost_totals,
        # so they agree field for field.
        self._init()
        self._record_session()
        for msg_id, kind, name in ((2, "model", "gpt-5"),
                                   (3, "tool", "search")):
            response = self.server.handle_message(_request(
                msg_id, "resources/read",
                {"uri": "blackbox://session/aggregates?%s=%s"
                        % (kind, name)}))
            entry = json.loads(
                response["result"]["contents"][0]["text"])
            response = self.server.handle_message(_request(
                msg_id + 10, "resources/read",
                {"uri": "blackbox://session/aggregates/%s/%s"
                        % (kind, name)}))
            template = json.loads(
                response["result"]["contents"][0]["text"])
            self.assertEqual(entry, template)
            self.assertEqual(entry,
                             self._aggregates(msg_id + 20,
                                              {kind: name}))

    def test_resources_read_aggregates_query_window_narrows(self):
        # The window is applied before the slice is read, like
        # the templates: last=1h keeps the just-recorded steps,
        # a window after every step leaves the model/tool not
        # in the session.
        self._init()
        self._record_session()
        for suffix in ("?model=gpt-5&last=1h",
                       "?tool=search&last=1h"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/aggregates"
                                 + suffix}))
            entry = json.loads(
                response["result"]["contents"][0]["text"])
            self.assertEqual(entry["calls"],
                             2 if "model" in suffix else 1, suffix)
        for suffix in ("?model=gpt-5"
                       "&since=2999-01-01T00:00:00Z",
                       "?tool=search"
                       "&since=2999-01-01T00:00:00Z"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/aggregates"
                                 + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_aggregates_query_rejects_bad_filters(self):
        # Both filters, an empty filter, and a model/tool the
        # session does not have are INVALID_PARAMS errors.
        self._init()
        self._record_session()
        base = "blackbox://session/aggregates"
        for suffix in ("?model=gpt-5&tool=search",
                       "?model=",
                       "?tool=",
                       "?model=claude-sonnet-4",
                       "?tool=browse"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_costs_model_query(self):
        # ?model= returns only that model's totals — the same
        # entry the costs/model template serves: 2 calls,
        # 1300 in + 390 out = $0.005525.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/costs"
                            "?model=gpt-5"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/costs?model=gpt-5")
        self.assertEqual(content["mimeType"], "application/json")
        entry = json.loads(content["text"])
        self.assertEqual(entry["model"], "gpt-5")
        self.assertEqual(entry["calls"], 2)
        self.assertEqual(entry["input_tokens"], 1300)
        self.assertEqual(entry["output_tokens"], 390)
        self.assertEqual(entry["tokens"], 0)
        self.assertEqual(entry["cost_usd"], 0.005525)

    def test_resources_read_session_costs_tool_query(self):
        # ?tool= returns only that tool's totals — the same entry
        # the costs/tool template serves: 1 call, charged with
        # the 1200 in + 340 out of the model call that invoked
        # it = $0.0049.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/costs"
                            "?tool=search"}))
        entry = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(entry["tool"], "search")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 1200)
        self.assertEqual(entry["output_tokens"], 340)
        self.assertEqual(entry["tokens"], 0)
        self.assertEqual(entry["cost_usd"], 0.0049)
        self.assertEqual(entry["unpriced_calls"], 0)

    def test_resources_read_costs_query_agrees_with_surfaces(self):
        # The query, the costs template, the aggregates query
        # and the blackbox_cost tool all read the shared
        # cost_slice over cost_totals, so they agree field for
        # field.
        self._init()
        self._record_session()
        for msg_id, kind, name in ((2, "model", "gpt-5"),
                                   (3, "tool", "search")):
            response = self.server.handle_message(_request(
                msg_id, "resources/read",
                {"uri": "blackbox://session/costs?%s=%s"
                        % (kind, name)}))
            entry = json.loads(
                response["result"]["contents"][0]["text"])
            for namespace in ("costs", "aggregates"):
                response = self.server.handle_message(_request(
                    msg_id + 10, "resources/read",
                    {"uri": "blackbox://session/%s/%s/%s"
                            % (namespace, kind, name)}))
                template = json.loads(
                    response["result"]["contents"][0]["text"])
                self.assertEqual(entry, template, namespace)
            self.assertEqual(
                entry,
                self._cost(msg_id + 20, {kind: name})[kind])

    def test_resources_read_costs_query_window_narrows(self):
        # The window is applied before the slice is read, like
        # the templates: last=1h keeps the just-recorded steps,
        # a window after every step leaves the model/tool not
        # in the session.
        self._init()
        self._record_session()
        for suffix in ("?model=gpt-5&last=1h",
                       "?tool=search&last=1h"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/costs"
                                 + suffix}))
            entry = json.loads(
                response["result"]["contents"][0]["text"])
            self.assertEqual(entry["calls"],
                             2 if "model" in suffix else 1, suffix)
        for suffix in ("?model=gpt-5"
                       "&since=2999-01-01T00:00:00Z",
                       "?tool=search"
                       "&since=2999-01-01T00:00:00Z"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/costs"
                                 + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_costs_query_rejects_bad_filters(self):
        # Both filters, an empty filter, and a model/tool the
        # session does not have are INVALID_PARAMS errors.
        self._init()
        self._record_session()
        base = "blackbox://session/costs"
        for suffix in ("?model=gpt-5&tool=search",
                       "?model=",
                       "?tool=",
                       "?model=claude-sonnet-4",
                       "?tool=browse"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_retention(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/retention"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/retention")
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        # The same state the blackbox_retention tool returns for
        # this session: never compacted, 4 steps, and dry-run
        # projections that would remove nothing.
        self.assertFalse(data["compacted"])
        self.assertEqual(data["compacted_count"], 0)
        self.assertIsNone(data["head_hash"])
        self.assertFalse(data["windowed"])
        self.assertEqual(data["steps"], 4)
        self.assertIsNotNone(data["oldest_ts"])
        self.assertIsNotNone(data["newest_ts"])
        self.assertAlmostEqual(data["span_days"], 0.0, places=3)
        self.assertEqual(data["projections"], [
            {"rule": "--keep-days 30", "would_remove": 0, "kept": 4,
             "head_hash": None},
            {"rule": "--keep-n 1000", "would_remove": 0, "kept": 4,
             "head_hash": None},
        ])

    def test_resources_read_session_retention_agrees_with_tool(self):
        # The resource and the blackbox_retention tool read the
        # same session_retention, so they agree field for field
        # (oldest_days_ago is clocked at read time, so it agrees
        # only to the second).
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/retention"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        tool_data = self._retention(7, {})
        for key in ("compacted", "compacted_count", "head_hash",
                    "cutoff_ts", "kept_count", "original_events",
                    "original_total_tokens", "windowed", "steps",
                    "oldest_ts", "newest_ts", "span_days",
                    "projections"):
            self.assertEqual(data[key], tool_data[key], key)
        self.assertAlmostEqual(data["oldest_days_ago"],
                               tool_data["oldest_days_ago"], places=3)

    def test_resources_read_session_retention_compacted(self):
        self._init()
        self._record_session()
        self.server.close()
        from blackbox.compact import compact_log
        result = compact_log(self.path, keep_n=2)
        self.assertTrue(result["changed"])
        self.assertEqual(result["compacted"], 2)
        self.server = MCPServer(self.path, task="mcp test")
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/retention"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertTrue(data["compacted"])
        self.assertEqual(data["compacted_count"], 2)
        self.assertIsNotNone(data["head_hash"])
        self.assertEqual(data["kept_count"], 2)
        self.assertEqual(data["original_events"], 4)
        self.assertEqual(data["original_total_tokens"], 1690)
        self.assertEqual(data["steps"], 2)
        self.assertEqual(data["projections"][1]["would_remove"], 0)

    def test_resources_read_session_retention_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/retention"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertFalse(data["compacted"])
        self.assertEqual(data["steps"], 0)
        self.assertIsNone(data["oldest_ts"])
        self.assertIsNone(data["newest_ts"])
        self.assertIsNone(data["span_days"])
        self.assertEqual(data["projections"][0]["kept"], 0)

    def test_resources_read_session_retention_window_last(self):
        # The same --last window as `blackbox retention --last`:
        # the session was recorded just now, so last=1h keeps
        # every step and the step count is the unwindowed one.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/retention?last=1h"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertTrue(data["windowed"])
        self.assertEqual(data["steps"], 4)
        self.assertEqual(data["projections"][1]["would_remove"], 0)

    def test_resources_read_session_retention_window_since_excludes_all(self):
        # A --since window after every step drops the session to
        # zero steps, so the count is the empty one — the steps
        # outside the window cannot change it — while the
        # projections still describe the whole log (keep-n 1000
        # would remove nothing of the 4 steps).
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/retention"
                            "?since=2999-01-01T00:00:00Z"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertTrue(data["windowed"])
        self.assertEqual(data["steps"], 0)
        self.assertIsNone(data["oldest_ts"])
        self.assertIsNone(data["newest_ts"])
        self.assertEqual(data["projections"], [
            {"rule": "--keep-days 30", "would_remove": 0, "kept": 4,
             "head_hash": None},
            {"rule": "--keep-n 1000", "would_remove": 0, "kept": 4,
             "head_hash": None},
        ])

    def test_resources_read_session_retention_window_bad_bounds_are_errors(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI retention's exit
        # code 2.
        self._init()
        self._record_session()
        base = "blackbox://session/retention"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_retention_keep_limits(self):
        # ?keep_days= / ?keep_n= set the limits the projections
        # dry-run against, like the tool's keepDays / keepN: a
        # zero-day rule would remove all 4 steps, keep-n 2 would
        # remove 2 of them.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/retention"
                            "?keep_days=0"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["projections"][0]["rule"],
                         "--keep-days 0")
        self.assertEqual(data["projections"][0]["would_remove"], 4)
        self.assertEqual(data["projections"][0]["kept"], 0)
        self.assertIsNotNone(data["projections"][0]["head_hash"])
        self.assertEqual(data["projections"][1],
                         {"rule": "--keep-n 1000", "would_remove": 0,
                          "kept": 4, "head_hash": None})
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/retention"
                            "?keep_n=2"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["projections"][0]["rule"],
                         "--keep-days 30")
        self.assertEqual(data["projections"][1]["rule"], "--keep-n 2")
        self.assertEqual(data["projections"][1]["would_remove"], 2)
        self.assertEqual(data["projections"][1]["kept"], 2)
        self.assertIsNotNone(data["projections"][1]["head_hash"])

    def test_resources_read_session_retention_bad_limits_are_errors(self):
        # A limit that is not a non-negative integer is an
        # INVALID_PARAMS error.
        self._init()
        self._record_session()
        base = "blackbox://session/retention"
        for suffix in ("?keep_days=soon", "?keep_days=-1",
                       "?keep_n=2.5"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_retention_projection_query(self):
        # ?projection=keep-n returns only that rule's dry-run
        # projection — the same slice dict the blackbox_retention
        # tool's projection argument returns and the keep-n
        # template serves — with ?keep_n= still setting the
        # limit it dry-runs against.
        self._init()
        self._record_session()
        full = self._retention(6, {"keepN": 2})
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/retention"
                            "?projection=keep-n&keep_n=2"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, full["projections"][1])
        self.assertEqual(data["rule"], "--keep-n 2")
        self.assertEqual(data["would_remove"], 2)
        self.assertEqual(data["kept"], 2)
        # keep-days with its default limit would remove nothing.
        response = self.server.handle_message(
            _request(8, "resources/read",
                     {"uri": "blackbox://session/retention"
                            "?projection=keep-days"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"rule": "--keep-days 30",
                                "would_remove": 0, "kept": 4,
                                "head_hash": None})
        # The window is still validated even though the
        # projection describes the whole log.
        response = self.server.handle_message(
            _request(9, "resources/read",
                     {"uri": "blackbox://session/retention"
                            "?projection=keep-n&since=not-a-time"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_retention_bad_projection_is_error(self):
        # An unknown or empty ?projection= is an INVALID_PARAMS
        # error, like the tool's projection argument.
        self._init()
        self._record_session()
        base = "blackbox://session/retention"
        for suffix in ("?projection=keep", "?projection=",
                       "?projection=KEEP-N"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_retention_keep_days_template(self):
        # One retention projection: --keep-days 0 would remove
        # all 4 steps, --keep-days 30 would remove nothing.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/retention/"
                            "keep-days/0"}))
        content = response["result"]["contents"][0]
        self.assertEqual(
            content["uri"],
            "blackbox://session/retention/keep-days/0")
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        self.assertEqual(data["rule"], "--keep-days 0")
        self.assertEqual(data["would_remove"], 4)
        self.assertEqual(data["kept"], 0)
        self.assertIsNotNone(data["head_hash"])
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/retention/"
                            "keep-days/30"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"rule": "--keep-days 30",
                                "would_remove": 0, "kept": 4,
                                "head_hash": None})

    def test_resources_read_session_retention_keep_days_agrees(self):
        # The template is the retention resource filtered to one
        # projection: the same dict the resource carries for that
        # limit.
        self._init()
        self._record_session()
        for days in (0, 30):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/retention/"
                                "keep-days/%d" % days}))
            data = json.loads(
                response["result"]["contents"][0]["text"])
            full = self.server.handle_message(
                _request(3, "resources/read",
                         {"uri": "blackbox://session/retention"
                                "?keep_days=%d" % days}))
            full_data = json.loads(
                full["result"]["contents"][0]["text"])
            self.assertEqual(data, full_data["projections"][0])

    def test_resources_read_session_retention_keep_days_bad_days(self):
        # An empty, non-integer or negative number of days is an
        # INVALID_PARAMS error naming the value — the template
        # cannot dry-run a rule with no limit.
        self._init()
        self._record_session()
        base = "blackbox://session/retention/keep-days/"
        for suffix in ("", "soon", "-1", "2.5"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)
            if suffix:
                self.assertIn(suffix,
                              response["error"]["message"])

    def test_resources_read_session_retention_keep_days_window(self):
        # The same --last / --since window as `blackbox replay`:
        # last=1h keeps every step and the projection is the
        # whole-log one; a --since after every step still returns
        # the whole-log projection — the steps outside the window
        # cannot change what the rule would remove — while a bad
        # bound, a reversed window, --last combined with --since,
        # and a bad --last are INVALID_PARAMS errors.
        self._init()
        self._record_session()
        base = ("blackbox://session/retention/keep-days/0")
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": base + "?last=1h"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["would_remove"], 4)
        self.assertEqual(data["kept"], 0)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base
                            + "?since=2999-01-01T00:00:00Z"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["would_remove"], 4)
        self.assertEqual(data["kept"], 0)
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_retention_keep_n_template(self):
        # One retention projection: --keep-n 0 would remove
        # all 4 steps, --keep-n 2 would remove 2 and keep 2,
        # --keep-n 4 would remove nothing.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/retention/"
                            "keep-n/0"}))
        content = response["result"]["contents"][0]
        self.assertEqual(
            content["uri"],
            "blackbox://session/retention/keep-n/0")
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        self.assertEqual(data["rule"], "--keep-n 0")
        self.assertEqual(data["would_remove"], 4)
        self.assertEqual(data["kept"], 0)
        self.assertIsNotNone(data["head_hash"])
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/retention/"
                            "keep-n/2"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["rule"], "--keep-n 2")
        self.assertEqual(data["would_remove"], 2)
        self.assertEqual(data["kept"], 2)
        self.assertIsNotNone(data["head_hash"])
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": "blackbox://session/retention/"
                            "keep-n/4"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"rule": "--keep-n 4",
                                "would_remove": 0, "kept": 4,
                                "head_hash": None})

    def test_resources_read_session_retention_keep_n_agrees(self):
        # The template is the retention resource filtered to one
        # projection: the same dict the resource carries for that
        # limit.
        self._init()
        self._record_session()
        for n in (0, 2, 4):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/retention/"
                                "keep-n/%d" % n}))
            data = json.loads(
                response["result"]["contents"][0]["text"])
            full = self.server.handle_message(
                _request(3, "resources/read",
                         {"uri": "blackbox://session/retention"
                                "?keep_n=%d" % n}))
            full_data = json.loads(
                full["result"]["contents"][0]["text"])
            self.assertEqual(data, full_data["projections"][1])

    def test_resources_read_session_retention_keep_n_bad_n(self):
        # An empty, non-integer or negative number of records is
        # an INVALID_PARAMS error naming the value — the template
        # cannot dry-run a rule with no limit.
        self._init()
        self._record_session()
        base = "blackbox://session/retention/keep-n/"
        for suffix in ("", "soon", "-1", "2.5"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)
            if suffix:
                self.assertIn(suffix,
                              response["error"]["message"])

    def test_resources_read_session_retention_keep_n_window(self):
        # The same --last / --since window as `blackbox replay`:
        # last=1h keeps every step and the projection is the
        # whole-log one; a --since after every step still returns
        # the whole-log projection — the steps outside the window
        # cannot change what the rule would remove — while a bad
        # bound, a reversed window, --last combined with --since,
        # and a bad --last are INVALID_PARAMS errors.
        self._init()
        self._record_session()
        base = ("blackbox://session/retention/keep-n/0")
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": base + "?last=1h"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["would_remove"], 4)
        self.assertEqual(data["kept"], 0)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base
                            + "?since=2999-01-01T00:00:00Z"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["would_remove"], 4)
        self.assertEqual(data["kept"], 0)
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_costs(self):
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/costs")
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        # The same totals `blackbox costs` prints for this
        # session: one priced gpt-5 call invoking search, one
        # unpriced unknown-model call invoking fetch.
        self.assertAlmostEqual(data["total_cost_usd"], 0.0049,
                               places=6)
        self.assertEqual(data["unpriced_model_calls"], 1)
        gpt5 = data["per_model"]["gpt-5"]
        self.assertEqual(gpt5["calls"], 1)
        self.assertEqual((gpt5["input_tokens"],
                          gpt5["output_tokens"]), (1200, 340))
        self.assertAlmostEqual(gpt5["cost_usd"], 0.0049, places=6)
        self.assertIsNone(data["per_model"]["other-model"]["cost_usd"])
        search = data["per_tool"]["search"]
        self.assertEqual(search["calls"], 1)
        self.assertAlmostEqual(search["cost_usd"], 0.0049, places=6)
        self.assertEqual(search["unpriced_calls"], 0)
        fetch = data["per_tool"]["fetch"]
        self.assertIsNone(fetch["cost_usd"])
        self.assertEqual(fetch["unpriced_calls"], 1)

    def test_resources_read_session_costs_agrees_with_tool_and_cli(self):
        # The resource, the blackbox_cost tool and `blackbox
        # costs` read the same cost_totals, so they agree field
        # for field.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, self._cost(3, {}))
        from blackbox.aggregates import cost_totals
        self.assertEqual(data, cost_totals(load_records(self.path)))

    def test_resources_read_session_costs_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["per_model"], {})
        self.assertEqual(data["per_tool"], {})
        self.assertEqual(data["total_cost_usd"], 0.0)
        self.assertEqual(data["unpriced_model_calls"], 0)

    def test_resources_read_session_costs_window_last(self):
        # The same --last window as `blackbox costs --last`:
        # the session was recorded just now, so last=1h keeps
        # every step and the totals are the unwindowed ones.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs?last=1h"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertAlmostEqual(data["total_cost_usd"], 0.0049,
                               places=6)
        self.assertEqual(data["unpriced_model_calls"], 1)

    def test_resources_read_session_costs_window_since_excludes_all(self):
        # A --since window after every step drops the session to
        # zero steps, so the totals are the empty ones — the
        # steps outside the window cannot change them — and a
        # model or tool with no steps in the window is not in
        # the session.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs"
                            "?since=2999-01-01T00:00:00Z"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["per_model"], {})
        self.assertEqual(data["per_tool"], {})
        self.assertEqual(data["total_cost_usd"], 0.0)
        self.assertEqual(data["unpriced_model_calls"], 0)

    def test_resources_read_session_costs_window_bad_bounds_are_errors(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI costs' exit
        # code 2.
        self._init()
        self._seed_cost_log()
        base = "blackbox://session/costs"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def _seed_error_log(self):
        """A session with four error steps in three groups: a search
        result mentioning an error, two fetch failures, and a
        model_call with an error status."""
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340})
        rec.record("tool_call", {"tool": "search", "args": {}})
        rec.record("tool_result",
                   {"tool": "search", "result": "error: timeout"})
        rec.record("tool_call", {"tool": "fetch", "args": {}})
        rec.record("tool_result",
                   {"tool": "fetch", "error": "connection refused"})
        rec.record("tool_result",
                   {"tool": "fetch", "result": "Error: 500"})
        rec.record("model_call", {"model": "other-model", "prompt": "hi",
                                  "status": "error"},
                   tokens={"input": 100, "output": 50})

    def test_resources_read_session_errors(self):
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/errors")
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        # The same errors `blackbox query --errors-only` finds for
        # this session: 4 error steps in 3 groups, groups newest
        # first, step numbers newest first inside a group.
        self.assertEqual(data["errors"], 4)
        self.assertEqual(data["error_seqs"], [2, 4, 5, 6])
        self.assertEqual(data["groups"], [
            {"type": "model_call", "tool": "", "model": "other-model",
             "count": 1, "seqs": [6]},
            {"type": "tool_result", "tool": "fetch", "model": "",
             "count": 2, "seqs": [5, 4]},
            {"type": "tool_result", "tool": "search", "model": "",
             "count": 1, "seqs": [2]},
        ])

    def test_resources_read_session_errors_agrees_with_prompt_and_cli(self):
        # The resource, the summarize_errors prompt and `blackbox
        # query --errors-only` read the same session_errors, so
        # they agree field for field.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        from blackbox.aggregates import session_errors
        self.assertEqual(data, session_errors(load_records(self.path)))
        result = self._query(3, {"errorsOnly": True})
        self.assertEqual(result["matched"], data["errors"])
        self.assertEqual(
            [r["seq"] for r in result["records"]], data["error_seqs"])
        lines = self.server._error_lines()
        self.assertIn("4 error steps in 3 groups:", lines)
        self.assertIn("model_call other-model: 1 error (seqs 6)",
                      lines)
        self.assertIn("tool_result fetch: 2 errors (seqs 5, 4)", lines)
        self.assertIn("tool_result search: 1 error (seqs 2)", lines)

    def test_resources_read_session_errors_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"errors": 0, "groups": [],
                                "error_seqs": []})

    def test_resources_read_session_errors_clean_session(self):
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"errors": 0, "groups": [],
                                "error_seqs": []})

    def test_resources_read_session_errors_window_last(self):
        # The same --last window as `blackbox query --last`: the
        # session was recorded just now, so last=1h keeps every
        # step and the groups are the unwindowed ones.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors?last=1h"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["errors"], 4)
        self.assertEqual(len(data["groups"]), 3)

    def test_resources_read_session_errors_window_since_excludes_all(self):
        # A --since window after every step drops the session to
        # zero steps, so the errors are the empty ones — the
        # failures outside the window cannot change them.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors"
                            "?since=2999-01-01T00:00:00Z"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"errors": 0, "groups": [],
                                "error_seqs": []})

    def test_resources_read_session_errors_window_bad_bounds_are_errors(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI query's exit
        # code 2.
        self._init()
        self._seed_error_log()
        base = "blackbox://session/errors"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_errors_type_query_filter(self):
        # ?type= narrows to one step type's error steps — the
        # same slice `blackbox errors --type --json` prints, the
        # blackbox_errors tool's 'type' argument returns and the
        # errors/type/{type} template serves.
        self._init()
        self._seed_error_log()
        uri = "blackbox://session/errors?type=tool_result"
        response = self.server.handle_message(
            _request(2, "resources/read", {"uri": uri}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        self.assertEqual(data, {
            "type": "tool_result", "errors": 3,
            "error_seqs": [2, 4, 5],
            "groups": [
                {"type": "tool_result", "tool": "fetch",
                 "model": "", "count": 2, "seqs": [5, 4]},
                {"type": "tool_result", "tool": "search",
                 "model": "", "count": 1, "seqs": [2]},
            ]})
        self.assertEqual(data, self._errors(3, {"type": "tool_result"}))
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": "blackbox://session/errors/type/"
                            "tool_result"}))
        self.assertEqual(
            json.loads(response["result"]["contents"][0]["text"]),
            data)
        from blackbox.aggregates import errors_slice, session_errors
        self.assertEqual(data, errors_slice(
            session_errors(load_records(self.path)),
            "type", "tool_result"))

    def test_resources_read_session_errors_type_query_no_errors(self):
        # A known type with no error steps returns the empty
        # groups, and a window dropping every error does too —
        # the type is checked against the whole session first,
        # like the CLI, the template, the tool and the prompt.
        self._init()
        self._seed_error_log()
        for uri, expected in (
                ("blackbox://session/errors?type=tool_call",
                 {"type": "tool_call", "errors": 0,
                  "groups": [], "error_seqs": []}),
                ("blackbox://session/errors?type=tool_result"
                 "&until=2020-01-01T00:00:00Z",
                 {"type": "tool_result", "errors": 0,
                  "groups": [], "error_seqs": []}),
                ("blackbox://session/errors?type=model_call&last=1h",
                 {"type": "model_call", "errors": 1,
                  "error_seqs": [6],
                  "groups": [{"type": "model_call", "tool": "",
                              "model": "other-model", "count": 1,
                              "seqs": [6]}]})):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(
                json.loads(
                    response["result"]["contents"][0]["text"]),
                expected, uri)

    def test_resources_read_session_errors_type_query_rejects(self):
        # A type the session does not have, the summary record's
        # type, and an empty ?type= are INVALID_PARAMS errors
        # naming the type, like the other surfaces; a bad window
        # alongside a known type is an error too.
        self._init()
        self._seed_error_log()
        base = "blackbox://session/errors"
        for suffix in ("?type=bogus", "?type=summary", "?type=",
                       "?type=tool_result&since=not-a-time",
                       "?type=tool_result&last=1h"
                       "&since=2026-11-24T01:00:00Z"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?type=bogus"}))
        self.assertIn("bogus", response["error"]["message"])

    def test_resources_read_session_errors_tool_query_filter(self):
        # ?tool= narrows to one tool's error steps — the same
        # slice the errors/tool/{tool} template serves, through
        # the shared errors_slice.
        self._init()
        self._seed_error_log()
        uri = "blackbox://session/errors?tool=fetch"
        response = self.server.handle_message(
            _request(2, "resources/read", {"uri": uri}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        self.assertEqual(data, {
            "tool": "fetch", "errors": 2, "error_seqs": [4, 5],
            "groups": [
                {"type": "tool_result", "tool": "fetch",
                 "model": "", "count": 2, "seqs": [5, 4]},
            ]})
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/errors/tool/fetch"}))
        self.assertEqual(
            json.loads(response["result"]["contents"][0]["text"]),
            data)
        from blackbox.aggregates import errors_slice, session_errors
        self.assertEqual(data, errors_slice(
            session_errors(load_records(self.path)), "tool", "fetch"))

    def test_resources_read_session_errors_model_query_filter(self):
        # ?model= narrows to one model's error steps — the same
        # slice the errors/model/{model} template serves. A known
        # model with no error steps returns the empty groups, and
        # a window dropping every error does too — the model is
        # checked against the whole session first, like ?type=.
        self._init()
        self._seed_error_log()
        for uri, expected in (
                ("blackbox://session/errors?model=other-model",
                 {"model": "other-model", "errors": 1,
                  "error_seqs": [6],
                  "groups": [{"type": "model_call", "tool": "",
                              "model": "other-model", "count": 1,
                              "seqs": [6]}]}),
                ("blackbox://session/errors?model=gpt-5",
                 {"model": "gpt-5", "errors": 0,
                  "groups": [], "error_seqs": []}),
                ("blackbox://session/errors?tool=fetch"
                 "&until=2020-01-01T00:00:00Z",
                 {"tool": "fetch", "errors": 0,
                  "groups": [], "error_seqs": []}),
                ("blackbox://session/errors?tool=search&last=1h",
                 {"tool": "search", "errors": 1,
                  "error_seqs": [2],
                  "groups": [{"type": "tool_result",
                              "tool": "search", "model": "",
                              "count": 1, "seqs": [2]}]})):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(
                json.loads(
                    response["result"]["contents"][0]["text"]),
                expected, uri)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/errors/model/"
                            "other-model"}))
        self.assertEqual(
            json.loads(response["result"]["contents"][0]["text"])
            ["error_seqs"], [6])

    def test_resources_read_session_errors_tool_model_query_rejects(self):
        # A tool or model the session does not have, an empty
        # ?tool= / ?model=, more than one of ?type= / ?tool= /
        # ?model=, and a bad window alongside a known name are
        # INVALID_PARAMS errors naming the offender.
        self._init()
        self._seed_error_log()
        base = "blackbox://session/errors"
        for suffix in ("?tool=bogus", "?tool=", "?model=bogus",
                       "?model=",
                       "?type=tool_result&tool=fetch",
                       "?tool=fetch&model=other-model",
                       "?type=model_call&model=other-model",
                       "?tool=fetch&since=not-a-time",
                       "?model=other-model&last=1h"
                       "&since=2026-11-24T01:00:00Z"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?tool=bogus"}))
        self.assertIn("bogus", response["error"]["message"])
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": base + "?tool=fetch&model=gpt-5"}))
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def test_resources_read_session_errors_tool_template(self):
        # One tool's grouped errors: fetch has 2 errors (seqs 5,
        # 4) in one group — the same group the
        # blackbox://session/errors resource carries for fetch.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/tool/fetch"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/errors/tool/fetch")
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        self.assertEqual(data["tool"], "fetch")
        self.assertEqual(data["errors"], 2)
        self.assertEqual(data["error_seqs"], [4, 5])
        self.assertEqual(data["groups"], [
            {"type": "tool_result", "tool": "fetch", "model": "",
             "count": 2, "seqs": [5, 4]},
        ])

    def test_resources_read_session_errors_tool_template_agrees(self):
        # The template is the errors resource filtered to one
        # tool: the same groups `session_errors` computes.
        self._init()
        self._seed_error_log()
        from blackbox.aggregates import session_errors
        full = session_errors(load_records(self.path))
        for tool, expected in (("fetch", 2), ("search", 1)):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/errors/tool/"
                                + tool}))
            data = json.loads(
                response["result"]["contents"][0]["text"])
            self.assertEqual(
                data["groups"],
                [g for g in full["groups"] if g["tool"] == tool])
            self.assertEqual(data["errors"], expected)
            self.assertEqual(
                data["error_seqs"],
                sorted(s for g in data["groups"]
                       for s in g["seqs"]))

    def test_resources_read_session_errors_tool_template_unknown(self):
        # A tool the session does not have is an INVALID_PARAMS
        # error naming the tool — the template cannot serve a
        # tool that never ran.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/tool/browse"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("browse", response["error"]["message"])

    def test_resources_read_session_errors_tool_template_needs_name(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/tool/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_errors_tool_template_no_errors(self):
        # A tool the session has but with no error steps returns
        # the empty groups, not an error.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/tool/search"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"tool": "search", "errors": 0,
                                "groups": [], "error_seqs": []})

    def test_resources_read_session_errors_tool_template_window(self):
        # The same --last / --since window as `blackbox query`:
        # last=1h keeps every step, so fetch still has 2 errors;
        # a --since after every step leaves the tool with no
        # errors in the window, so the groups are empty — the
        # failures outside the window cannot change them.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/tool/fetch"
                            "?last=1h"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["errors"], 2)
        self.assertEqual(data["error_seqs"], [4, 5])
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/errors/tool/fetch"
                            "?since=2999-01-01T00:00:00Z"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"tool": "fetch", "errors": 0,
                                "groups": [], "error_seqs": []})

    def test_resources_read_session_errors_tool_template_bad_window(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI query's exit
        # code 2.
        self._init()
        self._seed_error_log()
        base = "blackbox://session/errors/tool/fetch"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_errors_model_template(self):
        # One model's grouped errors: other-model has 1 error
        # (seq 6) in one group — the same group the
        # blackbox://session/errors resource carries for
        # other-model.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/model/"
                            "other-model"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/errors/model/other-model")
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        self.assertEqual(data["model"], "other-model")
        self.assertEqual(data["errors"], 1)
        self.assertEqual(data["error_seqs"], [6])
        self.assertEqual(data["groups"], [
            {"type": "model_call", "tool": "", "model": "other-model",
             "count": 1, "seqs": [6]},
        ])

    def test_resources_read_session_errors_model_template_agrees(self):
        # The template is the errors resource filtered to one
        # model: the same groups `session_errors` computes.
        self._init()
        self._seed_error_log()
        from blackbox.aggregates import session_errors
        full = session_errors(load_records(self.path))
        for model, expected in (("other-model", 1), ("gpt-5", 0)):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/errors/model/"
                                + model}))
            data = json.loads(
                response["result"]["contents"][0]["text"])
            self.assertEqual(
                data["groups"],
                [g for g in full["groups"] if g["model"] == model])
            self.assertEqual(data["errors"], expected)
            self.assertEqual(
                data["error_seqs"],
                sorted(s for g in data["groups"]
                       for s in g["seqs"]))

    def test_resources_read_session_errors_model_template_unknown(self):
        # A model the session does not have is an INVALID_PARAMS
        # error naming the model — the template cannot serve a
        # model that never ran.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/model/"
                            "claude-x"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("claude-x", response["error"]["message"])

    def test_resources_read_session_errors_model_template_needs_name(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/model/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_errors_model_template_no_errors(self):
        # A model the session has but with no error steps returns
        # the empty groups, not an error.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/model/gpt-5"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"model": "gpt-5", "errors": 0,
                                "groups": [], "error_seqs": []})

    def test_resources_read_session_errors_model_summary_only(self):
        # A model named only by the summary — the session's model
        # with no model_call step — is not a model the session
        # has: the summary is bookkeeping, not a step.
        other = os.path.join(self.tmp.name, "other.jsonl")
        with Recorder(other, model="gpt-5") as rec:
            rec.record("tool_call", {"tool": "search", "args": {}})
        server = MCPServer(other, task="mcp test")
        try:
            response = server.handle_message(
                _request(1, "initialize",
                         {"protocolVersion": "2024-11-05"}))
            response = server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/errors/model/"
                                "gpt-5"}))
        finally:
            server.close()
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("gpt-5", response["error"]["message"])

    def test_resources_read_session_errors_model_template_window(self):
        # The same --last / --since window as `blackbox query`:
        # last=1h keeps every step, so other-model still has 1
        # error; a --since after every step leaves the model with
        # no errors in the window, so the groups are empty — the
        # failures outside the window cannot change them.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/model/"
                            "other-model?last=1h"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["errors"], 1)
        self.assertEqual(data["error_seqs"], [6])
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/errors/model/"
                            "other-model"
                            "?since=2999-01-01T00:00:00Z"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"model": "other-model", "errors": 0,
                                "groups": [], "error_seqs": []})

    def test_resources_read_session_errors_model_template_bad_window(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI query's exit
        # code 2.
        self._init()
        self._seed_error_log()
        base = "blackbox://session/errors/model/other-model"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_errors_type_template(self):
        # One step type's grouped errors: tool_result has 3
        # errors (seqs 2, 4, 5) in two groups — the same groups
        # the blackbox://session/errors resource carries for
        # tool_result, newest group first.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/type/"
                            "tool_result"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/errors/type/tool_result")
        self.assertEqual(content["mimeType"], "application/json")
        data = json.loads(content["text"])
        self.assertEqual(data["type"], "tool_result")
        self.assertEqual(data["errors"], 3)
        self.assertEqual(data["error_seqs"], [2, 4, 5])
        self.assertEqual(data["groups"], [
            {"type": "tool_result", "tool": "fetch", "model": "",
             "count": 2, "seqs": [5, 4]},
            {"type": "tool_result", "tool": "search", "model": "",
             "count": 1, "seqs": [2]},
        ])

    def test_resources_read_session_errors_type_template_agrees(self):
        # The template is the errors resource filtered to one
        # type: the same groups `session_errors` computes.
        self._init()
        self._seed_error_log()
        from blackbox.aggregates import session_errors
        full = session_errors(load_records(self.path))
        for step_type, expected in (("tool_result", 3),
                                    ("model_call", 1)):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/errors/type/"
                                + step_type}))
            data = json.loads(
                response["result"]["contents"][0]["text"])
            self.assertEqual(
                data["groups"],
                [g for g in full["groups"] if g["type"] == step_type])
            self.assertEqual(data["errors"], expected)
            self.assertEqual(
                data["error_seqs"],
                sorted(s for g in data["groups"]
                       for s in g["seqs"]))

    def test_resources_read_session_errors_type_template_unknown(self):
        # A type the session does not have is an INVALID_PARAMS
        # error naming the type — the template cannot serve a
        # type that never ran.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/type/"
                            "bogus"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("bogus", response["error"]["message"])

    def test_resources_read_session_errors_type_template_needs_name(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/type/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_errors_type_template_no_errors(self):
        # A type the session has but with no error steps returns
        # the empty groups, not an error.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/type/"
                            "tool_call"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"type": "tool_call", "errors": 0,
                                "groups": [], "error_seqs": []})

    def test_resources_read_session_errors_type_summary_only(self):
        # "summary" is the summary record's type, not a step's —
        # the summary is bookkeeping, so it is not a type the
        # session has.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/type/"
                            "summary"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("summary", response["error"]["message"])

    def test_resources_read_session_errors_type_template_window(self):
        # The same --last / --since window as `blackbox query`:
        # last=1h keeps every step, so tool_result still has 3
        # errors; a --since after every step leaves the type with
        # no errors in the window, so the groups are empty — the
        # failures outside the window cannot change them.
        self._init()
        self._seed_error_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/errors/type/"
                            "tool_result?last=1h"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data["errors"], 3)
        self.assertEqual(data["error_seqs"], [2, 4, 5])
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/errors/type/"
                            "tool_result"
                            "?since=2999-01-01T00:00:00Z"}))
        data = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(data, {"type": "tool_result", "errors": 0,
                                "groups": [], "error_seqs": []})

    def test_resources_read_session_errors_type_template_bad_window(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI query's exit
        # code 2.
        self._init()
        self._seed_error_log()
        base = "blackbox://session/errors/type/tool_result"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_costs_model_template(self):
        # The same per-model entry `blackbox costs` prints for
        # gpt-5: 1 call, 1200 in + 340 out = $0.0049.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs/model/"
                            "gpt-5"}))
        content = response["result"]["contents"][0]
        self.assertEqual(
            content["uri"],
            "blackbox://session/costs/model/gpt-5")
        self.assertEqual(content["mimeType"], "application/json")
        entry = json.loads(content["text"])
        self.assertEqual(entry["model"], "gpt-5")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 1200)
        self.assertEqual(entry["output_tokens"], 340)
        self.assertEqual(entry["tokens"], 0)
        self.assertAlmostEqual(entry["cost_usd"], 0.0049, places=6)

    def test_resources_read_session_costs_model_template_agrees(self):
        # The template is the costs resource filtered to one
        # model: the same entry `cost_totals` computes, and the
        # same slice the blackbox_cost tool returns for that
        # model — an unpriced model costs None, never a guessed
        # number.
        self._init()
        self._seed_cost_log()
        from blackbox.aggregates import cost_totals
        totals = cost_totals(load_records(self.path))
        for model in ("gpt-5", "other-model"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/costs/model/"
                                + model}))
            entry = json.loads(
                response["result"]["contents"][0]["text"])
            expected = {"model": model}
            expected.update(totals["per_model"][model])
            self.assertEqual(entry, expected)
            tool_entry = self._cost(3, {"model": model})["model"]
            self.assertEqual(entry, tool_entry)

    def test_resources_read_session_costs_model_template_slash(self):
        # A model name with a slash in it is one model, not two
        # path segments: the name is the whole remainder of the
        # URI. An unpriced model costs None, never a guessed
        # number.
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "acme/gpt-x", "prompt": "hi"},
               "tokens": {"input": 10, "output": 5}})
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/costs/model/"
                            "acme/gpt-x"}))
        entry = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual(entry["model"], "acme/gpt-x")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 10)
        self.assertEqual(entry["output_tokens"], 5)
        self.assertIsNone(entry["cost_usd"])

    def test_resources_read_session_costs_model_template_unknown(self):
        # A model the session does not have is an INVALID_PARAMS
        # error naming the model — the template cannot serve a
        # model that never ran.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs/model/"
                            "claude-x"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("claude-x", response["error"]["message"])

    def test_resources_read_session_costs_model_template_needs_name(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs/model/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_costs_model_template_window(self):
        # The same --last / --since window as `blackbox costs`:
        # last=1h keeps every step, so gpt-5 still costs
        # $0.0049; a --since after every step leaves the model
        # with no steps in the window, so it is not in the
        # session — an error, the same rule as the aggregates
        # templates.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs/model/"
                            "gpt-5?last=1h"}))
        entry = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertAlmostEqual(entry["cost_usd"], 0.0049, places=6)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/costs/model/"
                            "gpt-5?since=2999-01-01T00:00:00Z"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("gpt-5", response["error"]["message"])

    def test_resources_read_session_costs_model_template_bad_window(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI costs' exit
        # code 2.
        self._init()
        self._seed_cost_log()
        base = "blackbox://session/costs/model/gpt-5"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_costs_tool_template(self):
        # The same per-tool entry `blackbox costs` prints for
        # search: 1 call, charged with the 1200 in + 340 out of
        # the model call that invoked it = $0.0049.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs/tool/"
                            "search"}))
        content = response["result"]["contents"][0]
        self.assertEqual(
            content["uri"],
            "blackbox://session/costs/tool/search")
        self.assertEqual(content["mimeType"], "application/json")
        entry = json.loads(content["text"])
        self.assertEqual(entry["tool"], "search")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 1200)
        self.assertEqual(entry["output_tokens"], 340)
        self.assertEqual(entry["tokens"], 0)
        self.assertAlmostEqual(entry["cost_usd"], 0.0049, places=6)
        self.assertEqual(entry["unpriced_calls"], 0)

    def test_resources_read_session_costs_tool_template_agrees(self):
        # The template is the costs resource filtered to one
        # tool: the same entry `cost_totals` computes, and the
        # same slice the blackbox_cost tool returns for that
        # tool — an unpriced tool costs None, never a guessed
        # number.
        self._init()
        self._seed_cost_log()
        from blackbox.aggregates import cost_totals
        totals = cost_totals(load_records(self.path))
        for tool in ("search", "fetch"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": "blackbox://session/costs/tool/"
                                + tool}))
            entry = json.loads(
                response["result"]["contents"][0]["text"])
            expected = {"tool": tool}
            expected.update(totals["per_tool"][tool])
            self.assertEqual(entry, expected)
            tool_entry = self._cost(3, {"tool": tool})["tool"]
            self.assertEqual(entry, tool_entry)

    def test_resources_read_session_costs_tool_template_slash(self):
        # A tool name with a slash in it is one tool, not two
        # path segments: the name is the whole remainder of the
        # URI. An orphaned tool call — no invoking model call —
        # costs None, never a guessed number.
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "acme/search", "args": {}}})
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/costs/tool/"
                            "acme/search"}))
        entry = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual(entry["tool"], "acme/search")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 0)
        self.assertEqual(entry["output_tokens"], 0)
        self.assertIsNone(entry["cost_usd"])

    def test_resources_read_session_costs_tool_template_unknown(self):
        # A tool the session does not have is an INVALID_PARAMS
        # error naming the tool — the template cannot serve a
        # tool that never ran.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs/tool/"
                            "browse"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("browse", response["error"]["message"])

    def test_resources_read_session_costs_tool_template_needs_name(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs/tool/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_costs_tool_template_window(self):
        # The same --last / --since window as `blackbox costs`:
        # last=1h keeps every step, so search still costs
        # $0.0049; a --since after every step leaves the tool
        # with no steps in the window, so it is not in the
        # session — an error, the same rule as the aggregates
        # templates.
        self._init()
        self._seed_cost_log()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/costs/tool/"
                            "search?last=1h"}))
        entry = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertAlmostEqual(entry["cost_usd"], 0.0049, places=6)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/costs/tool/"
                            "search?since=2999-01-01T00:00:00Z"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("search", response["error"]["message"])

    def test_resources_read_session_costs_tool_template_bad_window(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI costs' exit
        # code 2.
        self._init()
        self._seed_cost_log()
        base = "blackbox://session/costs/tool/search"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_trace(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/trace"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/trace")
        self.assertEqual(content["mimeType"], "application/json")
        trace = json.loads(content["text"])
        # The same trace `blackbox trace` prints for this session:
        # 4 steps in one chain, model_call -> tool_call ->
        # tool_result -> model_call.
        self.assertEqual(trace["steps"], 4)
        self.assertEqual(trace["roots"], 1)
        self.assertEqual(trace["max_depth"], 4)
        self.assertEqual(trace["by_type"],
                         {"model_call": 2, "tool_call": 1,
                          "tool_result": 1})
        self.assertEqual(trace["errors"], 0)
        self.assertEqual(trace["error_seqs"], [])
        self.assertEqual(trace["error_steps"], [])
        self.assertEqual(len(trace["slowest_steps"]), 3)
        for step in trace["slowest_steps"]:
            self.assertIn(step["seq"], (0, 1, 2))
            self.assertGreaterEqual(step["latency_seconds"], 0)
        self.assertIn(trace["tail_sample_decision"],
                      ("kept_all", "sampled"))
        self.assertIsInstance(trace["parent_gaps"], list)
        tree = trace["tree"]
        self.assertEqual(len(tree), 1)
        self.assertEqual(tree[0]["seq"], 0)
        self.assertEqual(tree[0]["label"], "model_call gpt-5")
        self.assertEqual(tree[0]["children"][0]["seq"], 1)
        self.assertEqual(tree[0]["children"][0]["label"],
                         "tool_call search")
        self.assertEqual(
            tree[0]["children"][0]["children"][0]["seq"], 2)
        self.assertEqual(
            tree[0]["children"][0]["children"][0]["label"],
            "tool_result search")
        self.assertEqual(
            tree[0]["children"][0]["children"][0]["children"][0]
            ["seq"], 3)
        self.assertEqual(
            tree[0]["children"][0]["children"][0]["children"][0]
            ["label"], "model_call gpt-5")

    def test_resources_read_session_trace_with_error(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search", "error": "timeout"}})
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": "blackbox://session/trace"}))
        trace = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(trace["steps"], 2)
        self.assertEqual(trace["errors"], 1)
        self.assertEqual(trace["error_seqs"], [1])
        self.assertEqual(trace["error_steps"],
                         [{"seq": 1, "type": "tool_result",
                           "label": "tool_result search",
                           "error": "timeout"}])
        self.assertEqual(trace["tree"][0]["seq"], 0)
        self.assertEqual(trace["tree"][0]["children"][0]["seq"], 1)

    def test_resources_read_session_trace_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/trace"}))
        trace = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(trace["steps"], 0)
        self.assertEqual(trace["roots"], 0)
        self.assertEqual(trace["max_depth"], 0)
        self.assertEqual(trace["by_type"], {})
        self.assertEqual(trace["slowest_steps"], [])
        self.assertEqual(trace["errors"], 0)
        self.assertEqual(trace["error_seqs"], [])
        self.assertEqual(trace["parent_gaps"], [])
        self.assertEqual(trace["tree"], [])

    def test_resources_read_session_trace_window_last(self):
        # The same --last window as `blackbox trace --last`: the
        # session was recorded just now, so last=1h keeps every
        # step and the trace is the unwindowed one.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/trace?last=1h"}))
        trace = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(trace["steps"], 4)
        self.assertEqual(trace["roots"], 1)
        self.assertEqual(trace["max_depth"], 4)
        self.assertEqual(trace["by_type"],
                         {"model_call": 2, "tool_call": 1,
                          "tool_result": 1})
        self.assertEqual(trace["errors"], 0)
        self.assertEqual(trace["tree"][0]["seq"], 0)
        self.assertEqual(
            trace["tree"][0]["children"][0]["children"][0]
            ["children"][0]["seq"], 3)

    def test_resources_read_session_trace_window_since_excludes_all(self):
        # A --since window after every step drops the session to
        # zero steps, so the trace is the empty one — the steps
        # outside the window cannot change the tree.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/trace"
                            "?since=2999-01-01T00:00:00Z"}))
        trace = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(trace["steps"], 0)
        self.assertEqual(trace["roots"], 0)
        self.assertEqual(trace["max_depth"], 0)
        self.assertEqual(trace["by_type"], {})
        self.assertEqual(trace["slowest_steps"], [])
        self.assertEqual(trace["errors"], 0)
        self.assertEqual(trace["error_seqs"], [])
        self.assertEqual(trace["parent_gaps"], [])
        self.assertEqual(trace["tree"], [])

    def test_resources_read_session_trace_window_bad_bounds_are_errors(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI trace's exit
        # code 2.
        self._init()
        self._record_session()
        base = "blackbox://session/trace"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def _trace_resource(self, uri):
        response = self.server.handle_message(
            _request(2, "resources/read", {"uri": uri}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_resources_read_session_trace_type_query_filter(self):
        # ?type= traces only that step type's steps, links
        # rebuilt among the kept steps: the two model_calls
        # chain directly, the filtered-out tool steps gone.
        self._init()
        self._record_session()
        trace = self._trace_resource(
            "blackbox://session/trace?type=model_call")
        self.assertEqual(trace["steps"], 2)
        self.assertEqual(trace["roots"], 1)
        self.assertEqual(trace["max_depth"], 2)
        self.assertEqual(trace["by_type"], {"model_call": 2})
        self.assertEqual(trace["errors"], 0)
        self.assertEqual(trace["tree"][0]["seq"], 0)
        self.assertEqual(trace["tree"][0]["label"],
                         "model_call gpt-5")
        self.assertEqual(
            trace["tree"][0]["children"][0]["seq"], 3)
        from blackbox.trace import (filter_trace_records,
                                    session_trace)
        self.assertEqual(trace, session_trace(
            filter_trace_records(load_records(self.path),
                                 "type", "model_call")))

    def test_resources_read_session_trace_model_tool_query_filters(self):
        # ?model= / ?tool= trace only that model's or tool's
        # steps — the same exact name match the errors
        # resource's filters use.
        self._init()
        self._record_session()
        trace = self._trace_resource(
            "blackbox://session/trace?model=gpt-5")
        self.assertEqual(trace["steps"], 2)
        self.assertEqual(trace["by_type"], {"model_call": 2})
        self.assertEqual(trace["tree"][0]["seq"], 0)
        self.assertEqual(
            trace["tree"][0]["children"][0]["seq"], 3)
        trace = self._trace_resource(
            "blackbox://session/trace?tool=search")
        self.assertEqual(trace["steps"], 2)
        self.assertEqual(trace["roots"], 1)
        self.assertEqual(trace["max_depth"], 2)
        self.assertEqual(trace["by_type"],
                         {"tool_call": 1, "tool_result": 1})
        self.assertEqual(trace["tree"][0]["seq"], 1)
        self.assertEqual(trace["tree"][0]["label"],
                         "tool_call search")
        self.assertEqual(
            trace["tree"][0]["children"][0]["seq"], 2)
        self.assertEqual(
            trace["tree"][0]["children"][0]["label"],
            "tool_result search")
        from blackbox.trace import (filter_trace_records,
                                    session_trace)
        self.assertEqual(trace, session_trace(
            filter_trace_records(load_records(self.path),
                                 "tool", "search")))

    def test_resources_read_session_trace_filter_window(self):
        # The name is checked against the whole session before
        # the window, like the errors resource: a window
        # dropping every matching step leaves the empty trace,
        # and last=1h keeps the just-recorded steps.
        self._init()
        self._record_session()
        trace = self._trace_resource(
            "blackbox://session/trace?tool=search"
            "&until=2020-01-01T00:00:00Z")
        self.assertEqual(trace["steps"], 0)
        self.assertEqual(trace["roots"], 0)
        self.assertEqual(trace["max_depth"], 0)
        self.assertEqual(trace["by_type"], {})
        self.assertEqual(trace["tree"], [])
        trace = self._trace_resource(
            "blackbox://session/trace?model=gpt-5&last=1h")
        self.assertEqual(trace["steps"], 2)
        self.assertEqual(trace["by_type"], {"model_call": 2})

    def test_resources_read_session_trace_filter_rejects(self):
        # A type, model or tool the session does not have, the
        # summary record's type, an empty filter, more than one
        # filter, and a bad window alongside a known name are
        # INVALID_PARAMS errors naming the offender.
        self._init()
        self._record_session()
        base = "blackbox://session/trace"
        for suffix in ("?type=bogus", "?type=summary", "?type=",
                       "?model=bogus", "?model=",
                       "?tool=bogus", "?tool=",
                       "?type=model_call&model=gpt-5",
                       "?model=gpt-5&tool=search",
                       "?type=tool_call&tool=search",
                       "?tool=search&since=not-a-time",
                       "?model=gpt-5&last=1h"
                       "&since=2026-11-24T01:00:00Z"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?tool=bogus"}))
        self.assertIn("bogus", response["error"]["message"])
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": base + "?tool=search&model=gpt-5"}))
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def test_resources_read_session_diff(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/diff?other_path="
                            + other}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/diff?other_path=" + other)
        self.assertEqual(content["mimeType"], "application/json")
        diff = json.loads(content["text"])
        # Same diff `blackbox diff` prints for these runs: steps
        # 1-2 changed (query, then an error result), one extra
        # fetch call, same 1690 tokens on both sides.
        self.assertEqual(diff["run_a"], {"steps": 4, "tokens": 1690})
        self.assertEqual(diff["run_b"], {"steps": 5, "tokens": 1690})
        self.assertEqual(diff["tokens_diff"], 0)
        self.assertFalse(diff["identical"])
        self.assertEqual([c["position"] for c in diff["changed"]],
                         [1, 2])
        self.assertEqual(len(diff["added"]), 1)
        self.assertEqual(diff["added"][0]["payload"]["tool"], "fetch")
        self.assertEqual(diff["removed"], [])
        gpt5 = diff["per_model"]["gpt-5"]
        self.assertEqual(gpt5["tokens_a"], 1690)
        self.assertEqual(gpt5["tokens_b"], 1690)
        self.assertEqual(gpt5["tokens_delta"], 0)
        self.assertEqual(gpt5["cost_usd_a"], 0.005525)
        self.assertEqual(gpt5["cost_usd_b"], 0.005525)
        self.assertEqual(gpt5["cost_usd_delta"], 0)
        self.assertEqual(len(diff["new_errors"]), 1)
        self.assertEqual(diff["new_errors"][0]["payload"],
                         {"tool": "search", "error": "timed out"})
        self.assertEqual(diff["fixed_errors"], [])
        self.assertEqual(diff["errors_a"], 0)
        self.assertEqual(diff["errors_b"], 1)

    def test_resources_read_session_diff_identical(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other)
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/diff?other_path="
                            + other}))
        diff = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertTrue(diff["identical"])
        self.assertEqual(diff["changed"], [])
        self.assertEqual(diff["added"], [])
        self.assertEqual(diff["removed"], [])
        self.assertEqual(diff["tokens_diff"], 0)

    def test_resources_read_session_diff_empty_session(self):
        self._init()
        other = os.path.join(self.tmp.name, "other.jsonl")
        with Recorder(other) as rec:
            pass
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/diff?other_path="
                            + other}))
        diff = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertTrue(diff["identical"])
        self.assertEqual(diff["run_a"], {"steps": 0, "tokens": 0})
        self.assertEqual(diff["run_b"], {"steps": 0, "tokens": 0})
        self.assertEqual(diff["per_model"], {})

    def test_resources_read_session_diff_needs_other_path(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/diff"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_diff_missing_file_is_an_error(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/diff?other_path="
                            + os.path.join(self.tmp.name,
                                           "nope.jsonl")}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_diff_template(self):
        # The same diff as the query-parameter resource, read by
        # expanding the template: the other run's path is the URI
        # path after blackbox://session/diff/ (an absolute path
        # keeps its leading slash).
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/diff/" + other}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/diff/" + other)
        self.assertEqual(content["mimeType"], "application/json")
        diff = json.loads(content["text"])
        self.assertEqual(diff["run_a"], {"steps": 4, "tokens": 1690})
        self.assertEqual(diff["run_b"], {"steps": 5, "tokens": 1690})
        self.assertEqual(diff["tokens_diff"], 0)
        self.assertFalse(diff["identical"])
        self.assertEqual([c["position"] for c in diff["changed"]],
                         [1, 2])
        self.assertEqual(len(diff["added"]), 1)
        self.assertEqual(diff["added"][0]["payload"]["tool"], "fetch")
        self.assertEqual(diff["removed"], [])
        gpt5 = diff["per_model"]["gpt-5"]
        self.assertEqual(gpt5["tokens_a"], 1690)
        self.assertEqual(gpt5["tokens_b"], 1690)
        self.assertEqual(gpt5["cost_usd_a"], 0.005525)
        self.assertEqual(gpt5["cost_usd_b"], 0.005525)
        self.assertEqual(gpt5["cost_usd_delta"], 0)
        self.assertEqual(len(diff["new_errors"]), 1)
        self.assertEqual(diff["new_errors"][0]["payload"],
                         {"tool": "search", "error": "timed out"})
        self.assertEqual(diff["fixed_errors"], [])
        self.assertEqual(diff["errors_a"], 0)
        self.assertEqual(diff["errors_b"], 1)

    def test_resources_read_session_diff_window_last(self):
        # The same --last window as `blackbox diff --last`: the
        # session and the other run were both recorded just now,
        # so last=1h keeps every step and the diff is the
        # unwindowed one.
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/diff?other_path="
                            + other + "&last=1h"}))
        diff = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(diff["run_a"], {"steps": 4, "tokens": 1690})
        self.assertEqual(diff["run_b"], {"steps": 5, "tokens": 1690})
        self.assertFalse(diff["identical"])
        self.assertEqual([c["position"] for c in diff["changed"]],
                         [1, 2])
        self.assertEqual(len(diff["added"]), 1)

    def test_resources_read_session_diff_window_since_excludes_all(self):
        # A --since window after every step drops both runs to
        # zero steps, so the runs compare identical over the
        # window — the changed steps outside it cannot make
        # them look different.
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/diff?other_path="
                            + other
                            + "&since=2999-01-01T00:00:00Z"}))
        diff = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertTrue(diff["identical"])
        self.assertEqual(diff["run_a"], {"steps": 0, "tokens": 0})
        self.assertEqual(diff["run_b"], {"steps": 0, "tokens": 0})
        self.assertEqual(diff["changed"], [])
        self.assertEqual(diff["added"], [])
        self.assertEqual(diff["removed"], [])
        self.assertEqual(diff["per_model"], {})

    def test_resources_read_session_diff_window_bad_bounds_are_errors(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI diff's exit
        # code 2.
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other)
        base = ("blackbox://session/diff?other_path=" + other)
        for suffix in ("&since=not-a-time",
                       "&since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "&last=1h&since=2026-11-24T01:00:00Z",
                       "&last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def test_resources_read_session_diff_template_window(self):
        # The window rides in the query string after the
        # template path too: last=1h keeps every step, so the
        # template diff is the unwindowed one.
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/diff/" + other
                            + "?last=1h"}))
        diff = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(diff["run_a"], {"steps": 4, "tokens": 1690})
        self.assertEqual(diff["run_b"], {"steps": 5, "tokens": 1690})
        self.assertFalse(diff["identical"])
        self.assertEqual([c["position"] for c in diff["changed"]],
                         [1, 2])

    def test_resources_read_session_diff_template_encoded_path(self):
        # A path with a space, percent-encoded in the URI, is
        # decoded before the log is read.
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other run.jsonl")
        self._write_other_run(other)
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/diff/"
                            + other.replace(" ", "%20")}))
        diff = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertTrue(diff["identical"])
        self.assertEqual(diff["run_a"], {"steps": 4, "tokens": 1690})
        self.assertEqual(diff["run_b"], {"steps": 4, "tokens": 1690})

    def test_resources_read_session_diff_template_needs_other_path(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/diff/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_diff_template_missing_file_is_an_error(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/diff/"
                            + os.path.join(self.tmp.name,
                                           "nope.jsonl")}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_trace_template(self):
        # The same node the blackbox://session/trace resource
        # carries for step 1: the tool_call and its result and the
        # model_call after it, but not the root model_call above.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/trace/1"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], "blackbox://session/trace/1")
        self.assertEqual(content["mimeType"], "application/json")
        node = json.loads(content["text"])
        self.assertEqual(node["seq"], 1)
        self.assertEqual(node["type"], "tool_call")
        self.assertEqual(len(node["children"]), 1)
        self.assertEqual(node["children"][0]["seq"], 2)
        self.assertEqual(node["children"][0]["children"][0]["seq"], 3)

    def test_resources_read_session_trace_template_root(self):
        # The root's subtree is the whole tree.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/trace/0"}))
        node = json.loads(
            response["result"]["contents"][0]["text"])
        chain = [node]
        while chain[-1]["children"]:
            chain.append(chain[-1]["children"][0])
        self.assertEqual([n["seq"] for n in chain], [0, 1, 2, 3])

    def test_resources_read_session_trace_template_unknown_seq(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/trace/99"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_trace_template_bad_seq(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/trace/abc"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_trace_template_needs_seq(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/trace/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_trace_template_window_last(self):
        # The same --last window as `blackbox trace --last`: the
        # session was recorded just now, so last=1h keeps every
        # step and the subtree is the unwindowed one.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/trace/1?last=1h"}))
        node = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(node["seq"], 1)
        self.assertEqual(node["type"], "tool_call")
        self.assertEqual(len(node["children"]), 1)
        self.assertEqual(node["children"][0]["seq"], 2)
        self.assertEqual(node["children"][0]["children"][0]["seq"], 3)

    def test_resources_read_session_trace_template_window_since_excludes_step(self):
        # A --since window after every step drops the session to
        # zero steps, so the windowed-out step is not in the
        # session and the template read is an error — the window
        # is applied before the subtree is built.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/trace/1"
                            "?since=2999-01-01T00:00:00Z"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_trace_template_window_bad_bounds_are_errors(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors —
        # the resource-read analogue of the CLI trace's exit
        # code 2.
        self._init()
        self._record_session()
        base = "blackbox://session/trace/1"
        for suffix in ("?since=not-a-time",
                       "?since=2026-11-24T02:00:00Z"
                       "&until=2026-11-24T01:00:00Z",
                       "?last=1h&since=2026-11-24T01:00:00Z",
                       "?last=soon"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)

    def _trace_template(self, uri):
        response = self.server.handle_message(
            _request(6, "resources/read", {"uri": uri}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_resources_read_session_trace_template_type_filter(self):
        # ?type= serves the step's subtree within only that
        # type's trace, links rebuilt among the kept steps: the
        # two model_calls chain directly, the tool steps gone —
        # the same node the filtered trace resource carries.
        self._init()
        self._record_session()
        node = self._trace_template(
            "blackbox://session/trace/0?type=model_call")
        self.assertEqual(node["seq"], 0)
        self.assertEqual(node["label"], "model_call gpt-5")
        self.assertEqual([c["seq"] for c in node["children"]], [3])
        self.assertEqual(node["children"][0]["children"], [])
        from blackbox.trace import (filter_trace_records,
                                    trace_subtree)
        self.assertEqual(node, trace_subtree(
            filter_trace_records(load_records(self.path),
                                 "type", "model_call"), 0))

    def test_resources_read_session_trace_template_model_tool_filters(self):
        # ?model= / ?tool= serve the subtree within only that
        # model's or tool's trace — the same exact name match
        # the trace resource's filters use.
        self._init()
        self._record_session()
        node = self._trace_template(
            "blackbox://session/trace/3?model=gpt-5")
        self.assertEqual(node["seq"], 3)
        self.assertEqual(node["children"], [])
        node = self._trace_template(
            "blackbox://session/trace/1?tool=search")
        self.assertEqual(node["seq"], 1)
        self.assertEqual(node["label"], "tool_call search")
        self.assertEqual([c["seq"] for c in node["children"]], [2])
        self.assertEqual(node["children"][0]["children"], [])
        from blackbox.trace import (filter_trace_records,
                                    trace_subtree)
        self.assertEqual(node, trace_subtree(
            filter_trace_records(load_records(self.path),
                                 "tool", "search"), 1))

    def test_resources_read_session_trace_template_filter_drops_step(self):
        # A step the filter drops is not in the session, like
        # one the window dropped: the tool_call is not in the
        # model_call trace, and the model_call is not in the
        # search trace.
        self._init()
        self._record_session()
        for uri in ("blackbox://session/trace/1?type=model_call",
                    "blackbox://session/trace/0?tool=search",
                    "blackbox://session/trace/2?model=gpt-5"):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602, uri)

    def test_resources_read_session_trace_template_filter_window(self):
        # The name is checked against the whole session before
        # the window, like the trace resource: a window dropping
        # every matching step leaves a known name (the step is
        # then not in the session, not an unknown tool), and
        # last=1h keeps the just-recorded steps.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/trace/1?tool=search"
                            "&until=2020-01-01T00:00:00Z"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step 1", response["error"]["message"])
        node = self._trace_template(
            "blackbox://session/trace/0?model=gpt-5&last=1h")
        self.assertEqual([c["seq"] for c in node["children"]], [3])

    def test_resources_read_session_trace_template_filter_rejects(self):
        # A type, model or tool the session does not have, the
        # summary record's type, an empty filter, more than one
        # filter, and a bad window alongside a known name are
        # INVALID_PARAMS errors naming the offender.
        self._init()
        self._record_session()
        base = "blackbox://session/trace/1"
        for suffix in ("?type=bogus", "?type=summary", "?type=",
                       "?model=bogus", "?model=",
                       "?tool=bogus", "?tool=",
                       "?type=tool_call&tool=search",
                       "?model=gpt-5&tool=search",
                       "?type=tool_call&model=gpt-5",
                       "?tool=search&since=not-a-time",
                       "?tool=search&last=1h"
                       "&since=2026-11-24T01:00:00Z"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?tool=bogus"}))
        self.assertIn("bogus", response["error"]["message"])
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": base + "?tool=search&model=gpt-5"}))
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def test_resources_read_session_aggregates_model_template(self):
        # The same per-model entry `blackbox costs` prints for
        # gpt-5: 2 calls, 1300 in + 390 out = $0.005525.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates/model/"
                            "gpt-5"}))
        content = response["result"]["contents"][0]
        self.assertEqual(
            content["uri"],
            "blackbox://session/aggregates/model/gpt-5")
        self.assertEqual(content["mimeType"], "application/json")
        entry = json.loads(content["text"])
        self.assertEqual(entry["model"], "gpt-5")
        self.assertEqual(entry["calls"], 2)
        self.assertEqual(entry["input_tokens"], 1300)
        self.assertEqual(entry["output_tokens"], 390)
        self.assertEqual(entry["tokens"], 0)
        self.assertEqual(entry["cost_usd"], 0.005525)

    def test_resources_read_session_aggregates_model_template_slash(self):
        # A model name with a slash in it is one model, not two
        # path segments: the name is the whole remainder of the
        # URI. An unpriced model costs None, never a guessed
        # number.
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "acme/gpt-x", "prompt": "hi"},
               "tokens": {"input": 10, "output": 5}})
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": "blackbox://session/aggregates/model/"
                            "acme/gpt-x"}))
        entry = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual(entry["model"], "acme/gpt-x")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 10)
        self.assertEqual(entry["output_tokens"], 5)
        self.assertIsNone(entry["cost_usd"])

    def test_resources_read_session_aggregates_model_template_unknown(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/aggregates/model/"
                            "claude-sonnet-4"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_aggregates_model_template_needs_name(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/aggregates/model/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_aggregates_tool_template(self):
        # The same per-tool entry `blackbox costs` prints for
        # search: 1 call, charged with the 1200 in + 340 out of
        # the model call that invoked it = $0.0049.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates/tool/"
                            "search"}))
        content = response["result"]["contents"][0]
        self.assertEqual(
            content["uri"],
            "blackbox://session/aggregates/tool/search")
        self.assertEqual(content["mimeType"], "application/json")
        entry = json.loads(content["text"])
        self.assertEqual(entry["tool"], "search")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 1200)
        self.assertEqual(entry["output_tokens"], 340)
        self.assertEqual(entry["tokens"], 0)
        self.assertEqual(entry["cost_usd"], 0.0049)
        self.assertEqual(entry["unpriced_calls"], 0)

    def test_resources_read_session_aggregates_tool_template_unknown(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/aggregates/tool/"
                            "browse"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_aggregates_tool_template_needs_name(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/aggregates/tool/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def _seed_windowed_aggregates(self):
        """Two gpt-5 calls an hour ago, a search tool call between
        them: the first call invoked the search, the second did
        not."""
        from datetime import timedelta
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        self._w0 = base.isoformat().replace("+00:00", "Z")
        self._w1 = (base + timedelta(minutes=1)).isoformat().replace(
            "+00:00", "Z")
        self._w2 = (base + timedelta(minutes=2)).isoformat().replace(
            "+00:00", "Z")
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340}, ts=self._w0)
        rec.record("tool_call", {"tool": "search",
                                 "args": {"query": "mcp"}}, ts=self._w1)
        rec.record("model_call", {"model": "gpt-5", "prompt": "again"},
                   tokens={"input": 100, "output": 50}, ts=self._w2)

    def test_resources_read_aggregates_model_template_window_since(self):
        # A --since window after the first gpt-5 call narrows the
        # model's totals to the second call only: 1 call, 100 in +
        # 50 out = $0.000625, the same slice `blackbox costs
        # --since` prints.
        self._init()
        self._seed_windowed_aggregates()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates/model/"
                            "gpt-5?since=" + self._w1}))
        entry = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(entry["model"], "gpt-5")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 100)
        self.assertEqual(entry["output_tokens"], 50)
        self.assertEqual(entry["cost_usd"], 0.000625)

    def test_resources_read_aggregates_model_template_window_last(self):
        # A --last window covering the whole hour-old session
        # returns the full entry; a --last window of 30 minutes
        # drops every step, so the model is not in the session.
        self._init()
        self._seed_windowed_aggregates()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates/model/"
                            "gpt-5?last=2h"}))
        entry = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(entry["calls"], 2)
        self.assertEqual(entry["cost_usd"], 0.005525)
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/aggregates/model/"
                            "gpt-5?last=30m"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_aggregates_tool_template_window_until(self):
        # An --until window up to the tool call keeps the first
        # model call and the search it invoked, and drops the
        # second call: 1 call charged with 1200 in + 340 out =
        # $0.0049.
        self._init()
        self._seed_windowed_aggregates()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates/tool/"
                            "search?until=" + self._w1}))
        entry = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(entry["tool"], "search")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 1200)
        self.assertEqual(entry["output_tokens"], 340)
        self.assertEqual(entry["cost_usd"], 0.0049)
        self.assertEqual(entry["unpriced_calls"], 0)

    def test_resources_read_aggregates_tool_template_window_drops_invoker(self):
        # A --since window after the model call that invoked the
        # search keeps the tool call but not the spend that
        # decided it: the call is still counted, with no cost —
        # the windowed totals never charge spend from outside the
        # window.
        self._init()
        self._seed_windowed_aggregates()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/aggregates/tool/"
                            "search?since=" + self._w1}))
        entry = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(entry["tool"], "search")
        self.assertEqual(entry["calls"], 1)
        self.assertEqual(entry["input_tokens"], 0)
        self.assertEqual(entry["output_tokens"], 0)
        self.assertIsNone(entry["cost_usd"])

    def test_resources_read_aggregates_templates_window_bad_bounds(self):
        # A bad bound, a reversed window, --last combined with
        # --since, and a bad --last are INVALID_PARAMS errors on
        # both templates — the resource-read analogue of the CLI
        # costs' exit code 2.
        self._init()
        self._seed_windowed_aggregates()
        for base in ("blackbox://session/aggregates/model/gpt-5",
                     "blackbox://session/aggregates/tool/search"):
            for suffix in ("?since=not-a-time",
                           "?since=2026-11-24T02:00:00Z"
                           "&until=2026-11-24T01:00:00Z",
                           "?last=1h&since=2026-11-24T01:00:00Z",
                           "?last=soon"):
                response = self.server.handle_message(
                    _request(2, "resources/read",
                             {"uri": base + suffix}))
                self.assertEqual(response["error"]["code"], -32602,
                                 base + suffix)

    def test_resources_read_session_record_template(self):
        # The same record the blackbox://session.json resource
        # carries for step 1: the tool_call, hash chain included.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/record/1"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], "blackbox://session/record/1")
        self.assertEqual(content["mimeType"], "application/json")
        record = json.loads(content["text"])
        self.assertEqual(record["seq"], 1)
        self.assertEqual(record["type"], "tool_call")
        self.assertEqual(record["payload"]["tool"], "search")
        self.assertEqual(record["payload"]["args"], {"query": "mcp"})
        self.assertIn("hash", record)
        self.assertIn("prev_hash", record)

    def test_resources_read_session_record_template_matches_session_json(self):
        # The template and the blackbox://session.json resource
        # always agree: the same record for the same step.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session.json"}))
        records = json.loads(
            response["result"]["contents"][0]["text"])
        expected = next(r for r in records if r["seq"] == 2)
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/record/2"}))
        record = json.loads(
            response["result"]["contents"][0]["text"])
        self.assertEqual(record, expected)

    def test_resources_read_session_record_template_unknown_seq(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/record/99"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_record_template_bad_seq(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/record/abc"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_record_template_needs_seq(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/record/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_record_template_window_around_seq(self):
        # With ?before= / ?after= the template returns a bounded
        # window of consecutive records around the step — the same
        # window dict show_window builds for `blackbox show` —
        # clamped at the session's ends, in log order.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/record/1"
                            "?before=1&after=2"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/record/1?before=1&after=2")
        self.assertEqual(content["mimeType"], "application/json")
        window = json.loads(content["text"])
        self.assertEqual(window["seq"], 1)
        self.assertEqual((window["before"], window["after"]), (1, 2))
        self.assertEqual(window["count"], 4)
        records = load_records(self.path)
        self.assertEqual(window["total"], len(records))
        self.assertEqual([r["seq"] for r in window["records"]],
                         [0, 1, 2, 3])
        self.assertEqual(window,
                         show_window(records, 1, before=1, after=2))
        # Clamped at the start: no record before 0.
        response = self.server.handle_message(
            _request(8, "resources/read",
                     {"uri": "blackbox://session/record/0?before=5"}))
        window = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual([r["seq"] for r in window["records"]], [0])
        self.assertEqual(window["count"], 1)

    def test_resources_read_session_record_template_window_with_since_until(self):
        # With ?since= / ?until= the session is narrowed first
        # through the same window as `blackbox show`, so a step
        # the window dropped is not in the session.
        self._init()
        self._record_session()
        records = load_records(self.path)
        since = records[0]["ts"]
        until = records[1]["ts"]
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/record/1"
                            "?before=1&after=1&since=%s&until=%s"
                            % (since, until)}))
        window = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual([r["seq"] for r in window["records"]],
                         [0, 1])
        self.assertEqual(window, show_window(
            records, 1, before=1, after=1, since=since, until=until))
        # Step 2 fell outside the window: not in the session.
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/record/2"
                            "?before=1&since=%s&until=%s"
                            % (since, until)}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_record_template_window_with_last(self):
        # With ?last= the session is narrowed to the recent past,
        # the same relative window as `blackbox show --last`.
        self._init()
        self._record_session()
        records = load_records(self.path)
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/record/1"
                            "?before=1&after=1&last=1d"}))
        window = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual([r["seq"] for r in window["records"]],
                         [0, 1, 2])
        self.assertEqual(window, show_window(
            records, 1, before=1, after=1, last="1d"))

    def test_resources_read_session_record_template_window_bad_value_is_an_error(self):
        self._init()
        self._record_session()
        for uri in ("blackbox://session/record/2?before=abc",
                    "blackbox://session/record/2?before=-1",
                    "blackbox://session/record/2?after=1.5",
                    "blackbox://session/record/2?before=60&after=60",
                    "blackbox://session/record/2?since=not-a-time",
                    "blackbox://session/record/2"
                    "?since=2026-11-24T02:00:00Z"
                    "&until=2026-11-24T01:00:00Z",
                    "blackbox://session/record/2"
                    "?last=1h&since=2026-11-24T01:00:00Z"):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_record_template_window_unknown_seq_is_an_error(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/record/99?before=1"}))
        self.assertEqual(response["error"]["code"], -32602)

    def _record_template(self, uri):
        response = self.server.handle_message(
            _request(6, "resources/read", {"uri": uri}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_resources_read_session_record_template_type_filter(self):
        # ?type= reads the record and its window within only
        # that type's steps: the two model_calls are neighbours
        # in the slice, the tool steps between them skipped,
        # total is the slice's step count, and the window dict
        # is the same one the blackbox_trace tool returns for
        # the same slice — the template and the tool agree.
        self._init()
        self._record_session()
        # The template advertises the three query filters.
        response = self.server.handle_message(
            _request(2, "resources/templates/list"))
        template = next(
            t for t in response["result"]["resourceTemplates"]
            if t["uriTemplate"]
            == "blackbox://session/record/{seq}")
        for flag in ("?type=", "?model=", "?tool="):
            self.assertIn(flag, template["description"])
        window = self._record_template(
            "blackbox://session/record/3"
            "?type=model_call&before=1&after=1")
        self.assertEqual(window["type"], "model_call")
        self.assertEqual([r["seq"] for r in window["records"]],
                         [0, 3])
        self.assertEqual(window["count"], 2)
        self.assertEqual(window["total"], 2)
        self.assertEqual(window, self._trace(
            3, {"seq": 3, "type": "model_call",
                "before": 1, "after": 1}))
        # A filter with no window flags still returns the
        # window dict, like the tool, not the bare record.
        window = self._record_template(
            "blackbox://session/record/0?type=model_call")
        self.assertEqual((window["count"], window["total"]),
                         (1, 2))
        self.assertEqual(window["records"][0]["seq"], 0)

    def test_resources_read_session_record_template_model_tool_filters(self):
        # ?model= / ?tool= read within only that model's or
        # tool's steps — the same exact name match the
        # blackbox_trace tool's arguments use.
        self._init()
        self._record_session()
        window = self._record_template(
            "blackbox://session/record/3?model=gpt-5&before=1")
        self.assertEqual(window["model"], "gpt-5")
        self.assertEqual([r["seq"] for r in window["records"]],
                         [0, 3])
        self.assertEqual(window["total"], 2)
        self.assertEqual(window, self._trace(
            3, {"seq": 3, "model": "gpt-5", "before": 1}))
        window = self._record_template(
            "blackbox://session/record/2?tool=search&before=1")
        self.assertEqual(window["tool"], "search")
        self.assertEqual([r["seq"] for r in window["records"]],
                         [1, 2])
        self.assertEqual(window["total"], 2)
        # Clamped at the slice's ends, like the session's.
        window = self._record_template(
            "blackbox://session/record/1"
            "?tool=search&before=5&after=5")
        self.assertEqual([r["seq"] for r in window["records"]],
                         [1, 2])

    def test_resources_read_session_record_template_filter_drops_step(self):
        # A step the filter drops is not in the session, like
        # one the window dropped — and so is the summary
        # record, which a filtered read never serves even
        # though the unfiltered template does.
        self._init()
        self._record_session()
        for uri in ("blackbox://session/record/1?type=model_call",
                    "blackbox://session/record/0?tool=search",
                    "blackbox://session/record/2?model=gpt-5"):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602, uri)
            self.assertIn("no step", response["error"]["message"])
        self.server.close()  # writes the summary record, seq 4
        record = self._record_template(
            "blackbox://session/record/4")
        self.assertEqual(record["type"], "summary")
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/record/4"
                             "?type=model_call"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_record_template_filter_window(self):
        # The name is checked against the whole session before
        # the window, like the blackbox_trace tool: a window
        # dropping every matching step leaves a known name
        # (the step is then not in the session, not an unknown
        # tool), and last=1h / since in 2020 keep the steps.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/record/1"
                             "?tool=search"
                             "&until=2020-01-01T00:00:00Z"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step 1", response["error"]["message"])
        window = self._record_template(
            "blackbox://session/record/1"
            "?tool=search&after=1&last=1h")
        self.assertEqual([r["seq"] for r in window["records"]],
                         [1, 2])
        window = self._record_template(
            "blackbox://session/record/3"
            "?type=model_call&before=1"
            "&since=2020-01-01T00:00:00Z")
        self.assertEqual([r["seq"] for r in window["records"]],
                         [0, 3])

    def test_resources_read_session_record_template_filter_rejects(self):
        # A type, model or tool the session does not have, the
        # summary record's type, an empty filter, more than one
        # filter, a case-mismatched name, and a bad window
        # alongside a known name are INVALID_PARAMS errors
        # naming the offender.
        self._init()
        self._record_session()
        self.server.close()  # summary record: not a step
        base = "blackbox://session/record/1"
        for suffix in ("?type=bogus", "?type=summary", "?type=",
                       "?model=bogus", "?model=",
                       "?tool=bogus", "?tool=",
                       "?type=tool_call&tool=search",
                       "?model=gpt-5&tool=search",
                       "?type=tool_call&model=gpt-5",
                       "?type=Tool_Call",  # exact match only
                       "?model=GPT-5",
                       "?tool=Search",
                       "?tool=search&since=not-a-time",
                       "?tool=search&last=1h"
                       "&since=2026-11-24T01:00:00Z",
                       "?tool=search&before=60&after=60"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?tool=bogus"}))
        self.assertIn("bogus", response["error"]["message"])
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": base + "?tool=search&model=gpt-5"}))
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def _transcript_template(self, uri):
        response = self.server.handle_message(
            _request(6, "resources/read", {"uri": uri}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_resources_read_session_transcript_template_type_filter(self):
        # ?type= reads the line and its window within only that
        # type's steps: the two model_calls are neighbours in
        # the slice, the tool steps between them skipped, and
        # total is the slice's step count.
        self._init()
        self._record_session()
        # The template advertises the three query filters.
        response = self.server.handle_message(
            _request(2, "resources/templates/list"))
        template = next(
            t for t in response["result"]["resourceTemplates"]
            if t["uriTemplate"]
            == "blackbox://session/transcript/{seq}")
        for flag in ("?type=", "?model=", "?tool="):
            self.assertIn(flag, template["description"])
        window = self._transcript_template(
            "blackbox://session/transcript/3"
            "?type=model_call&before=1&after=1")
        self.assertEqual(window["type"], "model_call")
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [0, 3])
        self.assertEqual(window["count"], 2)
        self.assertEqual(window["total"], 2)
        self.assertIn("prompt: hi", window["lines"][0]["line"])
        self.assertIn("prompt: again", window["lines"][1]["line"])
        # A filter with no window flags still returns the
        # window dict, like the record template, not the
        # bare line.
        window = self._transcript_template(
            "blackbox://session/transcript/0?type=model_call")
        self.assertEqual((window["count"], window["total"]),
                         (1, 2))
        self.assertEqual(window["lines"][0]["seq"], 0)

    def test_resources_read_session_transcript_template_model_tool_filters(self):
        # ?model= / ?tool= read within only that model's or
        # tool's steps — the same exact name match the
        # record/{seq} template's filters use.
        self._init()
        self._record_session()
        window = self._transcript_template(
            "blackbox://session/transcript/3?model=gpt-5&before=1")
        self.assertEqual(window["model"], "gpt-5")
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [0, 3])
        self.assertEqual(window["total"], 2)
        window = self._transcript_template(
            "blackbox://session/transcript/2?tool=search&before=1")
        self.assertEqual(window["tool"], "search")
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [1, 2])
        self.assertEqual(window["total"], 2)
        self.assertIn("search(query=mcp)",
                      window["lines"][0]["line"])
        # Clamped at the slice's ends, like the session's.
        window = self._transcript_template(
            "blackbox://session/transcript/1"
            "?tool=search&before=5&after=5")
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [1, 2])

    def test_resources_read_session_transcript_template_filter_drops_step(self):
        # A step the filter drops is not in the session, like
        # one the window dropped — and so is the summary
        # record, which a filtered read never serves.
        self._init()
        self._record_session()
        for uri in ("blackbox://session/transcript/1?type=model_call",
                    "blackbox://session/transcript/0?tool=search",
                    "blackbox://session/transcript/2?model=gpt-5"):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602, uri)
            self.assertIn("no step", response["error"]["message"])
        self.server.close()  # writes the summary record, seq 4
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/transcript/4"
                             "?type=model_call"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_transcript_template_filter_window(self):
        # The name is checked against the whole session before
        # the window, like the record/{seq} template: a window
        # dropping every matching step leaves a known name
        # (the step is then not in the session, not an unknown
        # tool), and last=1h / since in 2020 keep the steps.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/transcript/1"
                             "?tool=search"
                             "&until=2020-01-01T00:00:00Z"}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step 1", response["error"]["message"])
        window = self._transcript_template(
            "blackbox://session/transcript/1"
            "?tool=search&after=1&last=1h")
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [1, 2])
        window = self._transcript_template(
            "blackbox://session/transcript/3"
            "?type=model_call&before=1"
            "&since=2020-01-01T00:00:00Z")
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [0, 3])

    def test_resources_read_session_transcript_template_filter_rejects(self):
        # A type, model or tool the session does not have, the
        # summary record's type, an empty filter, more than one
        # filter, a case-mismatched name, and a bad window
        # alongside a known name are INVALID_PARAMS errors
        # naming the offender.
        self._init()
        self._record_session()
        self.server.close()  # summary record: not a step
        base = "blackbox://session/transcript/1"
        for suffix in ("?type=bogus", "?type=summary", "?type=",
                       "?model=bogus", "?model=",
                       "?tool=bogus", "?tool=",
                       "?type=tool_call&tool=search",
                       "?model=gpt-5&tool=search",
                       "?type=tool_call&model=gpt-5",
                       "?type=Tool_Call",  # exact match only
                       "?model=GPT-5",
                       "?tool=Search",
                       "?tool=search&since=not-a-time",
                       "?tool=search&last=1h"
                       "&since=2026-11-24T01:00:00Z",
                       "?tool=search&before=60&after=60"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?tool=bogus"}))
        self.assertIn("bogus", response["error"]["message"])
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": base + "?tool=search&model=gpt-5"}))
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def test_resources_read_session_transcript_template(self):
        # The same formatted line the blackbox://session resource
        # carries for step 1: the tool_call, one line.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/transcript/1"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/transcript/1")
        self.assertEqual(content["mimeType"], "text/plain")
        self.assertIn("tool_call", content["text"])
        self.assertIn("search(query=mcp)", content["text"])

    def test_resources_read_session_transcript_template_matches_transcript(self):
        # The template and the blackbox://session resource always
        # agree: the template text is the transcript's line(s) for
        # that step, including the prompt line of a model_call.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session"}))
        transcript = response["result"]["contents"][0]["text"]
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/transcript/0"}))
        text = response["result"]["contents"][0]["text"]
        self.assertIn(text, transcript)
        self.assertIn("model_call", text)
        self.assertIn("prompt: hi", text)

    def test_resources_read_session_transcript_template_unknown_seq(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/transcript/99"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_transcript_template_bad_seq(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/transcript/abc"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_transcript_template_needs_seq(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/transcript/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_transcript_template_window_around_seq(self):
        # With ?before= / ?after= the template returns a bounded
        # window of consecutive lines around the step — the same
        # window dict transcript_window builds for `blackbox
        # transcript` — clamped at the session's ends, in log
        # order.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/transcript/1"
                            "?before=1&after=2"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/transcript/1"
                         "?before=1&after=2")
        self.assertEqual(content["mimeType"], "application/json")
        window = json.loads(content["text"])
        self.assertEqual(window["seq"], 1)
        self.assertEqual((window["before"], window["after"]), (1, 2))
        self.assertEqual(window["count"], 4)
        records = load_records(self.path)
        self.assertEqual(window["total"], len(records))
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [0, 1, 2, 3])
        self.assertEqual(window, transcript_window(
            records, 1, before=1, after=2))
        self.assertIn("model_call", window["lines"][0]["line"])
        self.assertIn("prompt: hi", window["lines"][0]["line"])
        self.assertIn("search(query=mcp)", window["lines"][1]["line"])
        # Clamped at the start: no line before 0.
        response = self.server.handle_message(
            _request(8, "resources/read",
                     {"uri": "blackbox://session/transcript/0"
                            "?before=5"}))
        window = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [0])
        self.assertEqual(window["count"], 1)

    def test_resources_read_session_transcript_template_window_with_since_until(self):
        # With ?since= / ?until= the session is narrowed first
        # through the same window as `blackbox transcript`, so a
        # step the window dropped is not in the session.
        self._init()
        self._record_session()
        records = load_records(self.path)
        since = records[0]["ts"]
        until = records[1]["ts"]
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/transcript/1"
                            "?before=1&after=1&since=%s&until=%s"
                            % (since, until)}))
        window = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [0, 1])
        self.assertEqual(window, transcript_window(
            records, 1, before=1, after=1, since=since, until=until))
        # Step 2 fell outside the window: not in the session.
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/transcript/2"
                            "?before=1&since=%s&until=%s"
                            % (since, until)}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_transcript_template_window_with_last(self):
        # With ?last= the session is narrowed to the recent past,
        # the same relative window as `blackbox transcript --last`.
        self._init()
        self._record_session()
        records = load_records(self.path)
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/transcript/1"
                            "?before=1&after=1&last=1d"}))
        window = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual([line["seq"] for line in window["lines"]],
                         [0, 1, 2])
        self.assertEqual(window, transcript_window(
            records, 1, before=1, after=1, last="1d"))

    def test_resources_read_session_transcript_template_window_bad_value_is_an_error(self):
        self._init()
        self._record_session()
        for uri in ("blackbox://session/transcript/2?before=abc",
                    "blackbox://session/transcript/2?before=-1",
                    "blackbox://session/transcript/2?after=1.5",
                    "blackbox://session/transcript/2?before=60&after=60",
                    "blackbox://session/transcript/2?since=not-a-time",
                    "blackbox://session/transcript/2"
                    "?since=2026-11-24T02:00:00Z"
                    "&until=2026-11-24T01:00:00Z",
                    "blackbox://session/transcript/2"
                    "?last=1h&since=2026-11-24T01:00:00Z"):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_transcript_template_window_unknown_seq_is_an_error(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/transcript/99"
                            "?before=1"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_transcript_template_window_summary_is_not_a_step(self):
        # The summary record is bookkeeping, not a step: it has
        # no transcript line in a window, even though the single
        # line read formats any record.
        self._init()
        self._record_session()
        self.server.close()
        records = load_records(self.path)
        summary = next(r for r in records if r["type"] == "summary")
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/transcript/%d"
                            "?before=1" % summary["seq"]}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_span_template(self):
        # One step as a single OTLP span: the step number as the
        # span id, the step kind as the span name, times from the
        # record's timestamps, and the priced cost as an attribute.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/span/0"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], "blackbox://session/span/0")
        self.assertEqual(content["mimeType"], "application/json")
        span = json.loads(content["text"])
        records = load_records(self.path)
        self.assertEqual(span["spanId"], "%016x" % 0)
        self.assertEqual(span["name"], "model_call")
        self.assertEqual(span["traceId"], records[0]["hash"][:32])
        self.assertNotIn("parentSpanId", span)  # first step is the root
        self.assertEqual(span["startTimeUnixNano"],
                         _nanos(records[0]["ts"]))
        self.assertEqual(span["endTimeUnixNano"],
                         _nanos(records[1]["ts"]))
        attrs = {a["key"]: a["value"] for a in span["attributes"]}
        self.assertEqual(attrs["blackbox.seq"]["intValue"], "0")
        self.assertEqual(attrs["blackbox.hash"]["stringValue"],
                         records[0]["hash"])
        self.assertEqual(attrs["gen_ai.request.model"]["stringValue"],
                         "gpt-5")
        self.assertEqual(attrs["gen_ai.usage.input_tokens"]["intValue"],
                         "1200")
        self.assertEqual(attrs["gen_ai.usage.output_tokens"]["intValue"],
                         "340")
        # gpt-5, 1200 in + 340 out = $0.0049.
        self.assertEqual(attrs["blackbox.cost_usd"]["doubleValue"],
                         0.0049)

    def test_resources_read_session_span_template_matches_export_record_and_transcript(self):
        # The template span agrees with the full `blackbox otel`
        # export (same times, parent and attributes — only the
        # span id and name differ, by design), with the raw record,
        # and with the transcript line for the same step.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/span/1"}))
        span = json.loads(response["result"]["contents"][0]["text"])
        records = load_records(self.path)
        exported = records_to_spans(records)[1]
        self.assertEqual(span["traceId"], exported["traceId"])
        self.assertEqual(span["startTimeUnixNano"],
                         exported["startTimeUnixNano"])
        self.assertEqual(span["endTimeUnixNano"],
                         exported["endTimeUnixNano"])
        self.assertEqual(span["parentSpanId"],
                         exported["parentSpanId"])
        self.assertEqual(span["attributes"], exported["attributes"])
        attrs = {a["key"]: a["value"] for a in span["attributes"]}
        self.assertEqual(
            json.loads(attrs["blackbox.payload"]["stringValue"]),
            records[1]["payload"])
        self.assertEqual(attrs["tool.name"]["stringValue"], "search")
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/transcript/1"}))
        line = response["result"]["contents"][0]["text"]
        self.assertIn("tool_call", line)
        self.assertIn("search(query=mcp)", line)

    def test_resources_read_session_span_template_last_step_without_summary(self):
        # No summary yet: the last step's span ends 1 ms after it
        # starts, the same minimum-duration fallback as the full
        # export — no end time is invented from a later step.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/span/3"}))
        span = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual(int(span["endTimeUnixNano"])
                         - int(span["startTimeUnixNano"]), 1_000_000)

    def test_resources_read_session_span_template_last_step_ends_at_summary(self):
        self._init()
        self._record_session()
        self.server.close()  # writes the summary record
        records = load_records(self.path)
        summary = records[-1]
        self.assertEqual(summary["type"], "summary")
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/span/3"}))
        span = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual(span["endTimeUnixNano"], _nanos(summary["ts"]))

    def test_resources_read_session_span_template_unpriced_has_no_cost(self):
        # An unknown model, and a model_call with a plain int token
        # count (no input/output split), are both unpriced — the
        # span carries no cost attribute, never a guessed number.
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "mystery-model", "prompt": "hi"},
               "tokens": {"input": 100, "output": 50}})
        _call(self.server, 3, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": 120})
        for seq in (0, 1):
            response = self.server.handle_message(
                _request(6, "resources/read",
                         {"uri": "blackbox://session/span/%d" % seq}))
            span = json.loads(response["result"]["contents"][0]["text"])
            keys = [a["key"] for a in span["attributes"]]
            self.assertNotIn("blackbox.cost_usd", keys)

    def test_resources_read_session_span_template_unknown_seq(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/span/99"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_span_template_bad_seq(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/span/abc"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_span_template_needs_seq(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/span/"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_span_template_summary_is_not_a_step(self):
        self._init()
        self._record_session()
        self.server.close()  # writes the summary record (seq 4)
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/span/4"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_span_template_causal_parent(self):
        # With ?causal=true the span's parent comes from the causal
        # trace reconstruction, not the hash chain: the tool_result
        # hangs off the tool_call it answers, and the span carries
        # a blackbox.causal_parent attribute. It agrees with the
        # blackbox_span tool with causal true and with session_span
        # called with causal=True.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/span/2?causal=true"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/span/2?causal=true")
        span = json.loads(content["text"])
        self.assertEqual(span["parentSpanId"], "%016x" % 1)
        attrs = {a["key"]: a["value"] for a in span["attributes"]}
        self.assertTrue(attrs["blackbox.causal_parent"]["boolValue"])
        records = load_records(self.path)
        self.assertEqual(span,
                         session_span(records, 2, causal=True))
        tool = self._span(7, {"seq": 2, "causal": True})
        self.assertEqual(span, tool["spans"][0])
        # The tool_call hangs off the model_call that decided it.
        response = self.server.handle_message(
            _request(8, "resources/read",
                     {"uri": "blackbox://session/span/1?causal=true"}))
        span = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual(span["parentSpanId"], "%016x" % 0)

    def test_resources_read_session_span_template_causal_false_is_the_chain_parent(self):
        # ?causal=false is the default: the parent is the previous
        # record's hash prefix, and the span carries no causal
        # attribute.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/span/2?causal=false"}))
        span = json.loads(response["result"]["contents"][0]["text"])
        records = load_records(self.path)
        self.assertEqual(span["parentSpanId"],
                         records[1]["hash"][:16])
        keys = [a["key"] for a in span["attributes"]]
        self.assertNotIn("blackbox.causal_parent", keys)
        self.assertEqual(span, session_span(records, 2))

    def test_resources_read_session_span_template_causal_root_has_no_parent(self):
        # The first step is a root in the causal tree too: no
        # parentSpanId — but the span is still marked as causal,
        # since its (absent) parent was reconstructed, not chained.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/span/0?causal=true"}))
        span = json.loads(response["result"]["contents"][0]["text"])
        self.assertNotIn("parentSpanId", span)
        attrs = {a["key"]: a["value"] for a in span["attributes"]}
        self.assertTrue(attrs["blackbox.causal_parent"]["boolValue"])

    def test_resources_read_session_span_template_causal_bad_value_is_an_error(self):
        self._init()
        self._record_session()
        for uri in ("blackbox://session/span/2?causal=maybe",
                    "blackbox://session/span/2?causal=yes"):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_span_template_window_around_seq(self):
        # With ?before= / ?after= the template returns a bounded
        # window of consecutive spans around the step — the same
        # window dict the blackbox_span tool returns and span_window
        # builds — clamped at the session's ends, in log order.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/span/1"
                            "?before=1&after=2"}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"],
                         "blackbox://session/span/1?before=1&after=2")
        window = json.loads(content["text"])
        self.assertEqual(window["seq"], 1)
        self.assertEqual((window["before"], window["after"]), (1, 2))
        self.assertEqual(window["count"], 4)
        self.assertEqual(window["total"], 4)
        self.assertEqual([int(s["spanId"], 16) for s in window["spans"]],
                         [0, 1, 2, 3])
        records = load_records(self.path)
        self.assertEqual(window,
                         span_window(records, 1, before=1, after=2))
        tool = self._span(7, {"seq": 1, "before": 1, "after": 2})
        self.assertEqual(window, tool)
        # Clamped at the start: no step before 0.
        response = self.server.handle_message(
            _request(8, "resources/read",
                     {"uri": "blackbox://session/span/0?before=5"}))
        window = json.loads(response["result"]["contents"][0]["text"])
        self.assertEqual([int(s["spanId"], 16) for s in window["spans"]],
                         [0])
        self.assertEqual(window["count"], 1)

    def test_resources_read_session_span_template_window_with_causal(self):
        # ?before= / ?after= combine with ?causal=true: the window
        # spans take their parents from the causal trace
        # reconstruction, the same window the blackbox_span tool
        # returns with causal true.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "resources/read",
                     {"uri": "blackbox://session/span/2"
                            "?before=1&after=1&causal=true"}))
        window = json.loads(response["result"]["contents"][0]["text"])
        self.assertTrue(window["causal"])
        self.assertEqual([int(s["spanId"], 16) for s in window["spans"]],
                         [1, 2, 3])
        # The tool_result hangs off the tool_call it answers.
        spans = {int(s["spanId"], 16): s for s in window["spans"]}
        self.assertEqual(spans[2]["parentSpanId"], "%016x" % 1)
        attrs = {a["key"]: a["value"]
                 for a in spans[2]["attributes"]}
        self.assertTrue(attrs["blackbox.causal_parent"]["boolValue"])
        tool = self._span(7, {"seq": 2, "before": 1, "after": 1,
                              "causal": True})
        self.assertEqual(window, tool)

    def test_resources_read_session_span_template_window_bad_value_is_an_error(self):
        self._init()
        self._record_session()
        for uri in ("blackbox://session/span/2?before=abc",
                    "blackbox://session/span/2?before=-1",
                    "blackbox://session/span/2?after=1.5",
                    "blackbox://session/span/2?before=60&after=60"):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_span_template_window_unknown_seq_is_an_error(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/span/99?before=1"}))
        self.assertEqual(response["error"]["code"], -32602)

    def _span_template(self, uri):
        response = self.server.handle_message(
            _request(6, "resources/read", {"uri": uri}))
        content = response["result"]["contents"][0]
        self.assertEqual(content["uri"], uri)
        self.assertEqual(content["mimeType"], "application/json")
        return json.loads(content["text"])

    def test_resources_read_session_span_template_type_filter(self):
        # ?type= reads the span and its window within only that
        # type's steps: the two model_calls are neighbours in
        # the slice, the tool steps between them skipped, and
        # total is the slice's step count. The spans themselves
        # are unchanged — built from the whole session, so
        # seq 0 still ends at seq 1, not at the next model_call.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/templates/list"))
        template = next(
            t for t in response["result"]["resourceTemplates"]
            if t["uriTemplate"] == "blackbox://session/span/{seq}")
        for flag in ("?type=", "?model=", "?tool="):
            self.assertIn(flag, template["description"])
        window = self._span_template(
            "blackbox://session/span/3"
            "?type=model_call&before=1&after=1")
        self.assertEqual(window["type"], "model_call")
        self.assertEqual(
            [int(span["spanId"], 16) for span in window["spans"]],
            [0, 3])
        self.assertEqual(window["count"], 2)
        self.assertEqual(window["total"], 2)
        records = load_records(self.path)
        self.assertEqual(window["spans"][0],
                         session_span(records, 0))
        self.assertEqual(window["spans"][1],
                         session_span(records, 3))
        self.assertEqual(window["spans"][0]["endTimeUnixNano"],
                         _nanos(records[1]["ts"]))
        # A filter with no window flags still returns the
        # window dict, like the record template, not the
        # bare span.
        window = self._span_template(
            "blackbox://session/span/0?type=model_call")
        self.assertEqual((window["count"], window["total"]),
                         (1, 2))
        self.assertEqual(window["spans"][0],
                         session_span(records, 0))

    def test_resources_read_session_span_template_model_tool_filters(self):
        # ?model= / ?tool= read within only that model's or
        # tool's steps — the same exact name match the
        # record/{seq} template's filters use — and combine
        # with ?causal=true, whose parent still comes from the
        # whole session, even when it is outside the slice.
        self._init()
        self._record_session()
        window = self._span_template(
            "blackbox://session/span/3?model=gpt-5&before=1")
        self.assertEqual(window["model"], "gpt-5")
        self.assertEqual(
            [int(span["spanId"], 16) for span in window["spans"]],
            [0, 3])
        self.assertEqual(window["total"], 2)
        window = self._span_template(
            "blackbox://session/span/2?tool=search&before=1")
        self.assertEqual(window["tool"], "search")
        self.assertEqual(
            [int(span["spanId"], 16) for span in window["spans"]],
            [1, 2])
        self.assertEqual(window["total"], 2)
        # Clamped at the slice's ends, like the session's.
        window = self._span_template(
            "blackbox://session/span/1"
            "?tool=search&before=5&after=5")
        self.assertEqual(
            [int(span["spanId"], 16) for span in window["spans"]],
            [1, 2])
        # Causal parent outside the slice: the tool_call hangs
        # off the model_call that decided it, exactly as the
        # unfiltered causal span does.
        window = self._span_template(
            "blackbox://session/span/1"
            "?tool=search&causal=true")
        self.assertTrue(window["causal"])
        span = window["spans"][0]
        self.assertEqual(span["parentSpanId"], "%016x" % 0)
        records = load_records(self.path)
        self.assertEqual(span,
                         session_span(records, 1, causal=True))

    def test_resources_read_session_span_template_filter_drops_step(self):
        # A step the filter drops is not in the session — and
        # so is the summary record, which a filtered read
        # never serves.
        self._init()
        self._record_session()
        for uri in ("blackbox://session/span/1?type=model_call",
                    "blackbox://session/span/0?tool=search",
                    "blackbox://session/span/2?model=gpt-5"):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602, uri)
            self.assertIn("no step", response["error"]["message"])
        self.server.close()  # writes the summary record, seq 4
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://session/span/4"
                             "?type=model_call"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_resources_read_session_span_template_filter_rejects(self):
        # A type, model or tool the session does not have, the
        # summary record's type, an empty filter, more than one
        # filter, a case-mismatched name, and a window over 100
        # spans alongside a known name are INVALID_PARAMS
        # errors naming the offender.
        self._init()
        self._record_session()
        self.server.close()  # summary record: not a step
        base = "blackbox://session/span/1"
        for suffix in ("?type=bogus", "?type=summary", "?type=",
                       "?model=bogus", "?model=",
                       "?tool=bogus", "?tool=",
                       "?type=tool_call&tool=search",
                       "?model=gpt-5&tool=search",
                       "?type=tool_call&model=gpt-5",
                       "?type=Tool_Call",  # exact match only
                       "?model=GPT-5",
                       "?tool=Search",
                       "?tool=search&before=60&after=60",
                       "?tool=search&causal=maybe"):
            response = self.server.handle_message(
                _request(2, "resources/read",
                         {"uri": base + suffix}))
            self.assertEqual(response["error"]["code"], -32602,
                             suffix)
        response = self.server.handle_message(
            _request(3, "resources/read",
                     {"uri": base + "?tool=bogus"}))
        self.assertIn("bogus", response["error"]["message"])
        response = self.server.handle_message(
            _request(4, "resources/read",
                     {"uri": base + "?tool=search&model=gpt-5"}))
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def test_resources_read_session_span_template_window_with_since_until(self):
        # With ?since= / ?until= the session is narrowed first
        # through the same window as `blackbox span`, the
        # blackbox_span tool and the record/transcript
        # templates, so a step the window dropped is not in
        # the session.
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(2, "resources/templates/list"))
        template = next(
            t for t in response["result"]["resourceTemplates"]
            if t["uriTemplate"] == "blackbox://session/span/{seq}")
        for flag in ("?since=", "?until=", "?last="):
            self.assertIn(flag, template["description"])
        records = load_records(self.path)
        since = records[0]["ts"]
        until = records[1]["ts"]
        window = self._span_template(
            "blackbox://session/span/1"
            "?before=1&after=1&since=%s&until=%s" % (since, until))
        self.assertEqual(
            [int(span["spanId"], 16) for span in window["spans"]],
            [0, 1])
        self.assertEqual(window, span_window(
            records, 1, before=1, after=1,
            since=since, until=until))
        # A time window with no before/after still returns
        # the window dict, like the record template.
        window = self._span_template(
            "blackbox://session/span/1?since=%s&until=%s"
            % (since, until))
        self.assertEqual((window["count"], window["total"]),
                         (1, 2))
        # Step 2 fell outside the window: not in the session.
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/span/2"
                             "?before=1&since=%s&until=%s"
                             % (since, until)}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step", response["error"]["message"])

    def test_resources_read_session_span_template_window_with_last_and_filter(self):
        # With ?last= the session is narrowed to the recent
        # past, and a slice filter is read after the window:
        # the name is checked against the whole session, so a
        # window that drops every matching step still leaves
        # a known name.
        self._init()
        self._record_session()
        records = load_records(self.path)
        window = self._span_template(
            "blackbox://session/span/1?before=1&after=1&last=1d")
        self.assertEqual(
            [int(span["spanId"], 16) for span in window["spans"]],
            [0, 1, 2])
        self.assertEqual(window, span_window(
            records, 1, before=1, after=1, last="1d"))
        # Only the second model_call is in this window.
        window = self._span_template(
            "blackbox://session/span/3?type=model_call&since=%s"
            % records[3]["ts"])
        self.assertEqual(window["type"], "model_call")
        self.assertEqual((window["count"], window["total"]),
                         (1, 1))
        self.assertEqual(
            [int(span["spanId"], 16) for span in window["spans"]],
            [3])
        # search is a known tool, but no search step is in
        # the window: the step is simply not in the session.
        response = self.server.handle_message(
            _request(7, "resources/read",
                     {"uri": "blackbox://session/span/1"
                             "?tool=search&since=%s"
                             % records[3]["ts"]}))
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step", response["error"]["message"])

    def test_resources_read_session_span_template_window_bad_value_is_an_error(self):
        self._init()
        self._record_session()
        for uri in ("blackbox://session/span/2?since=not-a-time",
                    "blackbox://session/span/2?since=",
                    "blackbox://session/span/2"
                    "?since=2026-11-24T02:00:00Z"
                    "&until=2026-11-24T01:00:00Z",
                    "blackbox://session/span/2"
                    "?last=1h&since=2026-11-24T01:00:00Z",
                    "blackbox://session/span/2"
                    "?type=tool_result&since=not-a-time"):
            response = self.server.handle_message(
                _request(2, "resources/read", {"uri": uri}))
            self.assertEqual(response["error"]["code"], -32602,
                             uri)

    def test_resources_read_unknown_uri_is_an_error(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "resources/read",
                     {"uri": "blackbox://nope"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_prompts_list(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/list"))
        prompts = response["result"]["prompts"]
        self.assertEqual([p["name"] for p in prompts],
                         ["analyze_session", "summarize_costs",
                          "summarize_anomalies", "summarize_sampling",
                          "summarize_trace", "summarize_diff",
                          "summarize_retention",
                          "summarize_aggregates", "summarize_errors",
                          "summarize_watch", "summarize_query",
                          "summarize_verify", "summarize_replay",
                          "summarize_span", "summarize_show",
                          "summarize_transcript",
                          "summarize_metrics", "summarize_otel",
                          "summarize_tail_sample",
                          "summarize_session_json",
                          "summarize_export",
                          "summarize_compact",
                          "summarize_record",
                          "summarize_sample"])
        self.assertEqual(
            [a["name"] for a in prompts[0]["arguments"]],
            ["focus", "since", "until", "last"])
        self.assertFalse(prompts[0]["arguments"][0]["required"])
        self.assertFalse(prompts[0]["arguments"][1]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[1]["arguments"]],
            ["model", "tool", "since", "until", "last"])
        self.assertFalse(prompts[1]["arguments"][0]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[2]["arguments"]],
            ["since", "until", "last"])
        self.assertFalse(prompts[2]["arguments"][0]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[3]["arguments"]],
            ["since", "until", "last", "keep_rate", "seed",
             "slow_ms", "max_cost_usd"])
        self.assertFalse(prompts[3]["arguments"][0]["required"])
        self.assertFalse(prompts[3]["arguments"][3]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[4]["arguments"]],
            ["type", "model", "tool", "seq", "since", "until",
             "last"])
        self.assertFalse(prompts[4]["arguments"][0]["required"])
        self.assertFalse(prompts[4]["arguments"][3]["required"])
        self.assertEqual(prompts[5]["arguments"][0]["name"],
                         "other_path")
        self.assertTrue(prompts[5]["arguments"][0]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[5]["arguments"]],
            ["other_path", "since", "until", "last"])
        self.assertFalse(prompts[5]["arguments"][1]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[6]["arguments"]],
            ["keep_days", "keep_n", "projection", "since",
             "until", "last"])
        self.assertFalse(prompts[6]["arguments"][0]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[9]["arguments"]],
            ["after_seq", "limit", "type", "model", "tool",
             "errors_only", "min_tokens", "min_cost", "since",
             "until", "last"])
        self.assertFalse(prompts[9]["arguments"][0]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[10]["arguments"]],
            ["type", "model", "tool", "errors_only", "count_only",
             "min_tokens", "min_cost", "since", "until", "last"])
        self.assertFalse(prompts[10]["arguments"][0]["required"])
        self.assertEqual(prompts[11]["arguments"], [])
        self.assertEqual(
            [a["name"] for a in prompts[12]["arguments"]],
            ["since", "until", "last"])
        self.assertFalse(prompts[12]["arguments"][0]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[13]["arguments"]],
            ["seq", "before", "after", "type", "model", "tool",
             "since", "until", "last", "causal"])
        self.assertTrue(prompts[13]["arguments"][0]["required"])
        self.assertFalse(prompts[13]["arguments"][1]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[14]["arguments"]],
            ["seq", "before", "after", "type", "model", "tool",
             "since", "until", "last"])
        self.assertTrue(prompts[14]["arguments"][0]["required"])
        self.assertFalse(prompts[14]["arguments"][1]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[15]["arguments"]],
            ["seq", "before", "after", "type", "model", "tool",
             "since", "until", "last"])
        self.assertTrue(prompts[15]["arguments"][0]["required"])
        self.assertFalse(prompts[15]["arguments"][1]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[16]["arguments"]],
            ["service_name", "since", "until", "last"])
        self.assertFalse(prompts[16]["arguments"][0]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[17]["arguments"]],
            ["service_name", "since", "until", "last", "causal"])
        self.assertFalse(prompts[17]["arguments"][0]["required"])
        self.assertFalse(prompts[17]["arguments"][4]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[18]["arguments"]],
            ["service_name", "since", "until", "last",
             "keep_rate", "seed", "slow_ms", "max_cost_usd",
             "causal"])
        self.assertFalse(prompts[18]["arguments"][0]["required"])
        self.assertFalse(prompts[18]["arguments"][4]["required"])
        self.assertFalse(prompts[18]["arguments"][8]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[7]["arguments"]],
            ["model", "tool", "since", "until", "last"])
        self.assertFalse(prompts[7]["arguments"][0]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[8]["arguments"]],
            ["limit", "type", "tool", "model", "since", "until",
             "last"])
        self.assertFalse(prompts[8]["arguments"][0]["required"])
        self.assertFalse(prompts[6]["arguments"][1]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[19]["arguments"]],
            ["since", "until", "last"])
        self.assertFalse(prompts[19]["arguments"][0]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[21]["arguments"]],
            ["keep_days", "keep_n"])
        self.assertFalse(prompts[21]["arguments"][0]["required"])
        self.assertFalse(prompts[21]["arguments"][1]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[22]["arguments"]],
            ["type", "payload", "tokens", "ts", "task",
             "model", "steps"])
        self.assertFalse(prompts[22]["arguments"][0]["required"])
        self.assertFalse(prompts[22]["arguments"][6]["required"])
        self.assertEqual(
            [a["name"] for a in prompts[23]["arguments"]],
            ["messages", "system_prompt", "model_preferences",
             "max_tokens", "include_context", "temperature",
             "stop_sequences"])
        self.assertTrue(prompts[23]["arguments"][0]["required"])
        self.assertFalse(prompts[23]["arguments"][1]["required"])

    def test_prompts_get_includes_transcript_and_verification(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search", "args": {"query": "mcp"}}})
        response = self.server.handle_message(
            _request(3, "prompts/get",
                     {"name": "analyze_session"}))
        message = response["result"]["messages"][0]
        self.assertEqual(message["role"], "user")
        text = message["content"]["text"]
        self.assertIn("tool_call", text)
        self.assertIn("search", text)
        self.assertIn("hash chain intact", text)

    def test_prompts_get_with_focus(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": {"input": 10, "output": 5}})
        response = self.server.handle_message(
            _request(3, "prompts/get",
                     {"name": "analyze_session",
                      "arguments": {"focus": "cost"}}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("most expensive", text)
        self.assertIn("gpt-5", text)

    def _prompt_analyze(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "analyze_session",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_analyze_session_window(self):
        self._init()
        self._seed_query_log()
        # gpt-5 at t0, other-model at t1, an error tool_result at
        # t2. A window from t1 drops the gpt-5 step from the
        # transcript and says so, while the verification still
        # covers the whole log.
        text = self._prompt_analyze(2, {"since": self._t1})
        self.assertNotIn("gpt-5", text)
        self.assertIn("other-model", text)
        self.assertIn("error: timeout", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("since %s" % self._t1, text)
        self.assertIn("verification below still covers the "
                      "whole log", text)
        self.assertIn("hash chain intact", text)
        # A closed window on one step keeps only that step.
        text = self._prompt_analyze(
            3, {"since": self._t0, "until": self._t0})
        self.assertIn("gpt-5", text)
        self.assertNotIn("other-model", text)
        self.assertNotIn("error: timeout", text)
        # A window ending before every step leaves no steps, not
        # an error; the summary line still totals the whole log.
        text = self._prompt_analyze(
            4, {"until": "2020-01-01T00:00:00Z"})
        self.assertNotIn("gpt-5", text)
        self.assertNotIn("other-model", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("hash chain intact", text)
        # A relative window: the steps are an hour old, so the
        # last 30 minutes keeps none and the last 2 hours all.
        text = self._prompt_analyze(5, {"last": "30m"})
        self.assertNotIn("gpt-5", text)
        self.assertIn("last 30m", text)
        text = self._prompt_analyze(6, {"last": "2h"})
        self.assertIn("gpt-5", text)
        self.assertIn("other-model", text)
        # Focus and a window combine.
        text = self._prompt_analyze(
            7, {"focus": "errors", "since": self._t1})
        self.assertIn("look like errors", text)
        self.assertIn("error: timeout", text)
        self.assertNotIn("gpt-5", text)
        # With no window the prompt is unchanged and says nothing
        # about a window.
        text = self._prompt_analyze(8, {})
        self.assertIn("gpt-5", text)
        self.assertIn("other-model", text)
        self.assertNotIn("covers only the steps in the window",
                         text)

    def test_prompts_get_analyze_session_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
                {"focus": 5, "since": self._t1},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "analyze_session",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _call_analyze(self, msg_id, arguments, server=None):
        response = _call(server or self.server, msg_id,
                         "blackbox_analyze", arguments)
        self.assertNotIn("error", response, arguments)
        self.assertFalse(response["result"]["isError"])
        return json.loads(
            response["result"]["content"][0]["text"])

    def test_analyze_tool_matches_prompt(self):
        self._init()
        self._seed_query_log()
        # The tool is listed with the prompt's arguments.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        tool = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_analyze")
        self.assertEqual(
            list(tool["inputSchema"]["properties"]),
            ["focus", "since", "until", "last"])
        # No arguments: the whole session, no focus line, and
        # the whole log's verification — the bundle the
        # analyze_session prompt formats.
        result = self._call_analyze(3, {})
        self.assertIsNone(result["focus"])
        self.assertIsNone(result["focus_line"])
        self.assertEqual(result["window"],
                         {"since": None, "until": None,
                          "last": None})
        self.assertIn("gpt-5", result["transcript"])
        self.assertIn("other-model", result["transcript"])
        self.assertIn("error: timeout", result["transcript"])
        self.assertTrue(result["verification"]["ok"])
        self.assertEqual(result["verification"]["records"], 3)
        self.assertIsNone(
            result["verification"]["first_bad_seq"])
        text = self._prompt_analyze(4, {})
        self.assertIn(result["transcript"], text)
        self.assertIn("hash chain intact", text)
        # A known focus gets its canned line, in the tool and
        # the prompt alike; anything else a plain line; an
        # empty focus is no focus, like the prompt.
        result = self._call_analyze(5, {"focus": "cost"})
        self.assertEqual(result["focus"], "cost")
        self.assertIn("most expensive", result["focus_line"])
        self.assertIn(result["focus_line"],
                      self._prompt_analyze(6, {"focus": "cost"}))
        result = self._call_analyze(7, {"focus": "model_call"})
        self.assertEqual(result["focus_line"],
                         "Focus on: model_call.")
        result = self._call_analyze(8, {"focus": ""})
        self.assertIsNone(result["focus"])
        self.assertIsNone(result["focus_line"])
        # A .db session bundles the same way.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp analyze tool db")
        try:
            server.handle_message(_request(
                1, "initialize",
                {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            result = self._call_analyze(
                2, {"focus": "tool usage"}, server=server)
            self.assertIn("tool usage", result["focus_line"])
            self.assertIn("search", result["transcript"])
            self.assertTrue(result["verification"]["ok"])
            self.assertEqual(
                result["verification"]["records"], 1)
        finally:
            server.close()

    def test_analyze_tool_window(self):
        self._init()
        self._seed_query_log()
        # A window from t1 drops the gpt-5 step from the
        # transcript, while the verification still covers
        # the whole log — the prompt's window, as JSON.
        result = self._call_analyze(2, {"since": self._t1})
        self.assertEqual(result["window"],
                         {"since": self._t1, "until": None,
                          "last": None})
        self.assertNotIn("gpt-5", result["transcript"])
        self.assertIn("other-model", result["transcript"])
        self.assertIn("error: timeout", result["transcript"])
        self.assertTrue(result["verification"]["ok"])
        self.assertEqual(result["verification"]["records"], 3)
        text = self._prompt_analyze(3, {"since": self._t1})
        self.assertIn(result["transcript"], text)
        # A closed window on one step keeps only that step.
        result = self._call_analyze(
            4, {"since": self._t0, "until": self._t0})
        self.assertIn("gpt-5", result["transcript"])
        self.assertNotIn("other-model", result["transcript"])
        # A window ending before every step is an empty
        # transcript, not an error, and the verification
        # still covers the whole log.
        result = self._call_analyze(
            5, {"until": "2020-01-01T00:00:00Z"})
        self.assertNotIn("gpt-5", result["transcript"])
        self.assertNotIn("other-model", result["transcript"])
        self.assertTrue(result["verification"]["ok"])
        self.assertEqual(result["verification"]["records"], 3)
        # A relative window: the steps are an hour old, so
        # the last 30 minutes keeps none and the last
        # 2 hours all; focus and a window combine.
        result = self._call_analyze(6, {"last": "30m"})
        self.assertNotIn("gpt-5", result["transcript"])
        result = self._call_analyze(
            7, {"focus": "errors", "last": "2h"})
        self.assertIn("look like errors", result["focus_line"])
        self.assertIn("gpt-5", result["transcript"])
        self.assertIn("error: timeout", result["transcript"])

    def test_analyze_tool_rejects_bad_args(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"focus": 5},  # must be a string
                {"focus": ["cost"]},
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": self._t2, "until": self._t0},  # reversed
                {"last": "10m", "since": self._t0},
                {"last": "10m", "until": self._t0},
        ):
            response = _call(self.server, 2, "blackbox_analyze",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_unknown_prompt_is_an_error(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get", {"name": "nope"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_prompts_get_summarize_costs(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": {"input": 1200, "output": 340}})
        response = self.server.handle_message(
            _request(3, "prompts/get",
                     {"name": "summarize_costs"}))
        message = response["result"]["messages"][0]
        self.assertEqual(message["role"], "user")
        text = message["content"]["text"]
        # 1200 * 1.25 + 340 * 10.00 per 1M tokens = $0.0049.
        self.assertIn("gpt-5", text)
        self.assertIn("1200 input + 340 output tokens", text)
        self.assertIn("$0.0049", text)
        self.assertIn("Total priced cost: $0.0049", text)
        self.assertIn("gpt-5", text)  # transcript included too

    def test_prompts_get_summarize_costs_unpriced_calls(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": 500})
        _call(self.server, 3, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "mystery-model", "prompt": "hi"},
               "tokens": {"input": 10, "output": 5}})
        response = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_costs"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("500 tokens with no input/output split", text)
        self.assertIn("not priced: no input/output split", text)
        self.assertIn("cost unknown: no published price", text)
        self.assertNotIn("Total priced cost", text)

    def test_prompts_get_summarize_costs_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_costs"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("No model calls recorded yet.", text)

    def _prompt_costs(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_costs",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_costs_window_narrows_the_session(self):
        self._init()
        self._seed_query_log()
        # gpt-5 at t0 ($0.0049), unpriced other-model at t1, an error
        # tool_result at t2. A window from t1 drops the gpt-5 call
        # from the costs and from the transcript, and says so.
        text = self._prompt_costs(2, {"since": self._t1})
        self.assertNotIn("gpt-5", text)
        self.assertNotIn("$0.0049", text)
        self.assertNotIn("Total priced cost", text)
        self.assertIn("other-model", text)
        self.assertIn("50 tokens with no input/output split", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("since %s" % self._t1, text)
        # A window ending before every step leaves no model calls.
        text = self._prompt_costs(3, {"until": "2020-01-01T00:00:00Z"})
        self.assertIn("No model calls recorded yet.", text)
        self.assertIn("covers only the steps in the window", text)
        # A relative window: the steps are an hour old, so the last
        # 30 minutes keeps none and the last 2 hours keeps all.
        text = self._prompt_costs(4, {"last": "30m"})
        self.assertIn("No model calls recorded yet.", text)
        self.assertIn("last 30m", text)
        text = self._prompt_costs(5, {"last": "2h"})
        self.assertIn("$0.0049", text)
        self.assertIn("Total priced cost: $0.0049", text)
        # With no window the prompt is unchanged and says nothing
        # about a window.
        text = self._prompt_costs(6, {})
        self.assertIn("$0.0049", text)
        self.assertNotIn("covers only the steps in the window", text)

    def test_prompts_get_summarize_costs_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_costs",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_costs_model_narrows_to_one_model(self):
        self._init()
        self._seed_query_log()
        # gpt-5 at t0 ($0.0049), unpriced other-model at t1, an error
        # tool_result at t2. The model slice shows only gpt-5's
        # calls and cost, and the transcript is only its steps.
        text = self._prompt_costs(2, {"model": "gpt-5"})
        self.assertIn("gpt-5", text)
        self.assertIn("1200 in / 340 out", text)
        self.assertIn("$0.004900", text)
        self.assertIn("covers only model gpt-5", text)
        self.assertNotIn("other-model", text)
        self.assertNotIn("error: timeout", text)
        # An unpriced model prints unpriced, never a guessed number.
        text = self._prompt_costs(3, {"model": "other-model"})
        self.assertIn("other-model", text)
        self.assertIn("50 tokens", text)
        self.assertIn("unpriced", text)
        self.assertNotIn("gpt-5", text)
        # A model and a window combine: gpt-5's call is before t1,
        # so the window drops it and the model is not in the session.
        text = self._prompt_costs(4, {"model": "gpt-5",
                                      "until": self._t1})
        self.assertIn("gpt-5", text)
        self.assertIn("covers only model gpt-5", text)
        self.assertIn("covers only the steps in the window", text)

    def test_prompts_get_summarize_costs_rejects_bad_model(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"model": 5},  # must be a string
                {"model": ""},  # empty is not a model
                {"model": "no-such-model"},
                {"model": "gpt-5", "since": self._t1},
                # the window drops gpt-5's only call
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_costs",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_costs_tool_narrows_to_one_tool(self):
        self._init()
        rec = self.server.recorder
        # A priced gpt-5 call invoking search, then an unpriced
        # other-model call invoking fetch: the tool slice charges
        # search's invoking call in full, like `blackbox costs
        # --tool search`, and the transcript is search's steps.
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340})
        rec.record("tool_call", {"tool": "search", "args": {}})
        rec.record("tool_result", {"tool": "search", "result": "ok"})
        rec.record("model_call", {"model": "other-model"},
                   tokens=50)
        rec.record("tool_call", {"tool": "fetch", "args": {}})
        text = self._prompt_costs(2, {"tool": "search"})
        self.assertIn("covers only tool search", text)
        self.assertIn("search: 1 calls, 1200 in / 340 out", text)
        self.assertIn("$0.004900", text)
        self.assertNotIn("fetch", text)
        self.assertNotIn("other-model", text)
        # A tool whose attributed call is unpriced prints
        # unpriced, never a guessed number.
        text = self._prompt_costs(3, {"tool": "fetch"})
        self.assertIn("covers only tool fetch", text)
        self.assertIn("fetch: 1 calls", text)
        self.assertIn("50 tokens", text)
        self.assertIn("unpriced", text)
        self.assertNotIn("search", text)
        # A window that drops the tool's steps drops the tool:
        # it is not in the session, like the CLI.
        response = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_costs",
                      "arguments": {"tool": "search",
                                    "since": "2999-01-01T00:00:00Z"}}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_prompts_get_summarize_costs_rejects_bad_tool(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"tool": 5},  # must be a string
                {"tool": ""},  # empty is not a tool
                {"tool": "no-such-tool"},
                # model and tool cannot be combined, like the CLI
                {"model": "gpt-5", "tool": "search"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_costs",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_anomalies(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_anomalies",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_anomalies_window_narrows_findings(self):
        self._init()
        self._seed_query_log()
        # One anomaly, the error tool_result at t2. A window from t1
        # keeps it; a window ending at t1 drops it, and says so.
        text = self._prompt_anomalies(2, {"since": self._t1})
        self.assertIn("step 2: search returned an error result", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("since %s" % self._t1, text)
        self.assertNotIn("gpt-5", text)  # t0 is outside the window
        text = self._prompt_anomalies(
            3, {"until": "2020-01-01T00:00:00Z"})
        self.assertIn("No anomalies found", text)
        self.assertIn("covers only the steps in the window", text)
        # A relative window: the steps are an hour old, so the last
        # 30 minutes keeps none and the last 2 hours keeps the error.
        text = self._prompt_anomalies(4, {"last": "30m"})
        self.assertIn("No anomalies found", text)
        self.assertIn("last 30m", text)
        text = self._prompt_anomalies(5, {"last": "2h"})
        self.assertIn("step 2: search returned an error result", text)
        # With no window the prompt is unchanged and says nothing
        # about a window.
        text = self._prompt_anomalies(6, {})
        self.assertIn("step 2: search returned an error result", text)
        self.assertNotIn("covers only the steps in the window", text)

    def test_prompts_get_summarize_anomalies_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_anomalies",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_anomalies(self):
        self._init()
        # Error result, from a tool that was called twice with the
        # same arguments.
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "result": "Error: timed out"}})
        _call(self.server, 4, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        # A call with no result at all, and a step that had a secret
        # redacted before writing.
        _call(self.server, 5, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "fetch",
                           "args": {"url": "https://example.com"}}})
        _call(self.server, 6, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "login",
                           "args": {"api_key": "sk-abcdefghijklmnop"}}})
        response = self.server.handle_message(
            _request(7, "prompts/get",
                     {"name": "summarize_anomalies"}))
        message = response["result"]["messages"][0]
        self.assertEqual(message["role"], "user")
        text = message["content"]["text"]
        self.assertIn("step 1: search returned an error result", text)
        self.assertIn("Error: timed out", text)
        self.assertIn("tool search called 2 times with identical "
                      "arguments", text)
        self.assertIn("step 3: tool_call fetch has no matching "
                      "tool_result", text)
        self.assertIn("step 4: tool_call contained a secret that was "
                      "redacted before writing", text)
        self.assertIn("heuristics", text)
        self.assertIn("search", text)  # transcript included too

    def test_prompts_get_summarize_anomalies_error_field(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "error": "upstream 500"}})
        response = self.server.handle_message(
            _request(3, "prompts/get",
                     {"name": "summarize_anomalies"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("step 0: search returned a result with an "
                      "'error' field", text)

    def test_prompts_get_summarize_anomalies_clean_session(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search", "result": "3 results"}})
        response = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_anomalies"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("No anomalies found", text)

    def test_prompts_get_summarize_anomalies_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_anomalies"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("No anomalies found", text)

    def test_prompts_get_summarize_sampling(self):
        self._init()
        # Four steps, no trigger: with seed 0 the RNG keeps steps
        # 2 and 3 (draws 0.84, 0.76, 0.42, 0.26 against 0.5), so
        # the model_call and the search call are sampled out and
        # the kept fetch call has a parent gap.
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": 100})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 4, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "fetch",
                           "args": {"url": "https://example.com"}}})
        _call(self.server, 5, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "fetch", "result": "ok"}})
        response = self.server.handle_message(
            _request(6, "prompts/get",
                     {"name": "summarize_sampling"}))
        message = response["result"]["messages"][0]
        self.assertEqual(message["role"], "user")
        text = message["content"]["text"]
        self.assertIn("Decision: sampled", text)
        self.assertIn("Kept 2 of 4 spans, 2 sampled out", text)
        self.assertIn("seed 0", text)
        self.assertIn("Parent gaps: 1 kept span(s)", text)
        self.assertIn("model_call (gpt-5): 1", text)
        self.assertIn("tool_call (search): 1", text)
        self.assertIn("Total priced cost: unpriced", text)
        self.assertIn("still in the log", text)
        self.assertIn("search", text)  # transcript included too

    def test_prompts_get_summarize_sampling_kept_all(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "error": "upstream 500"}})
        response = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_sampling"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("Decision: kept_all", text)
        self.assertIn("error", text)
        self.assertIn("Kept 2 of 2 spans, 0 sampled out", text)
        self.assertIn("Nothing sampled out", text)
        self.assertNotIn("Parent gaps", text)

    def test_prompts_get_summarize_sampling_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_sampling"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("No steps recorded yet.", text)

    def _prompt_sampling(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_sampling",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_sampling_window_narrows_decision(self):
        self._init()
        # Five steps an hour ago, one second apart: an error result
        # first, then boring steps. The error keeps the whole trace
        # — until the window drops it.
        from datetime import timedelta
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        stamps = []
        for i in range(5):
            stamps.append((base + timedelta(seconds=i)).isoformat()
                          .replace("+00:00", "Z"))
        rec = self.server.recorder
        rec.record("tool_result",
                   {"tool": "search", "error": "upstream 500"},
                   ts=stamps[0])
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens=100, ts=stamps[1])
        rec.record("tool_call",
                   {"tool": "search", "args": {"query": "mcp"}},
                   ts=stamps[2])
        rec.record("tool_call",
                   {"tool": "fetch",
                    "args": {"url": "https://example.com"}},
                   ts=stamps[3])
        rec.record("tool_result",
                   {"tool": "fetch", "result": "ok"}, ts=stamps[4])
        # No window: the error trigger fires, everything is kept.
        text = self._prompt_sampling(2, {})
        self.assertIn("Decision: kept_all", text)
        self.assertIn("Kept 5 of 5 spans, 0 sampled out", text)
        self.assertNotIn("covers only the steps in the window", text)
        # A window from the second step drops the error, so the
        # trace is sampled instead: seed 0 keeps the last two of
        # the four windowed steps, and the kept fetch call has a
        # parent gap.
        text = self._prompt_sampling(3, {"since": stamps[1]})
        self.assertIn("Decision: sampled", text)
        self.assertIn("Kept 2 of 4 spans, 2 sampled out", text)
        self.assertIn("Parent gaps: 1 kept span(s)", text)
        self.assertIn("model_call (gpt-5): 1", text)
        self.assertIn("tool_call (search): 1", text)
        self.assertIn("Longest span: 1000.0 ms", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("since %s" % stamps[1], text)
        self.assertNotIn("upstream 500", text)
        # A window holding only the error step keeps just it.
        text = self._prompt_sampling(4, {"until": stamps[0]})
        self.assertIn("Decision: kept_all", text)
        self.assertIn("Kept 1 of 1 spans, 0 sampled out", text)
        # A relative window: the steps are an hour old, so the last
        # 30 minutes keeps none and the last 2 hours keeps them all.
        text = self._prompt_sampling(5, {"last": "30m"})
        self.assertIn("No steps recorded yet.", text)
        self.assertIn("last 30m", text)
        text = self._prompt_sampling(6, {"last": "2h"})
        self.assertIn("Decision: kept_all", text)
        self.assertIn("Kept 5 of 5 spans, 0 sampled out", text)

    def test_prompts_get_summarize_sampling_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_sampling",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_sampling_decision_params(self):
        self._init()
        # A boring trace (no trigger at the defaults): the
        # decision parameters are the CLI's --keep-rate /
        # --seed / --slow-ms / --max-cost-usd, the same ones
        # summarize_tail_sample takes, not hardcoded.
        rec = self.server.recorder
        for i in range(8):
            rec.record("model_call", {"model": "gpt-5"},
                       tokens={"input": 10, "output": 5})
            rec.record("tool_call", {"tool": "search"})
            rec.record("tool_result",
                       {"tool": "search", "result": "ok"})
        # Defaults are named, so a quoted summary says which
        # decision it summarises.
        text = self._prompt_sampling(2, {})
        self.assertIn("Tail decision parameters: keep_rate 0.5, "
                      "seed 0, slow_ms 5000, max_cost_usd 1.0",
                      text)
        self.assertIn("Decision: sampled", text)
        self.assertIn("slow threshold 5000 ms", text)
        self.assertIn("high-cost threshold $1.0", text)
        # keep_rate 1 keeps every span of the sampled trace,
        # and the lines name the effective parameters and
        # thresholds, not the defaults.
        text = self._prompt_sampling(
            3, {"keep_rate": 1, "seed": 7, "slow_ms": 123456,
                "max_cost_usd": 100})
        self.assertIn("keep_rate 1, seed 7, slow_ms 123456, "
                      "max_cost_usd 100", text)
        self.assertIn("Decision: sampled", text)
        self.assertIn("keep rate 1 (seed 7, reproducible)", text)
        self.assertIn("Kept 24 of 24 spans, 0 sampled out", text)
        self.assertIn("Nothing sampled out", text)
        self.assertIn("slow threshold 123456 ms", text)
        self.assertIn("high-cost threshold $100", text)
        # A max_cost_usd under the priced total fires the
        # high-cost trigger and keeps the trace whole.
        text = self._prompt_sampling(4, {"max_cost_usd": 0})
        self.assertIn("Decision: kept_all", text)
        self.assertIn("high_cost", text)
        self.assertIn("Kept 24 of 24 spans, 0 sampled out", text)

    def test_prompts_get_summarize_sampling_rejects_bad_params(self):
        self._init()
        # Empty session: a bad keep_rate is still rejected,
        # like summarize_tail_sample, even though no decision
        # is reached.
        for arguments in ({"keep_rate": 0}, {"keep_rate": 1.5},
                          {"keep_rate": "0.5"},
                          {"keep_rate": True},
                          {"keep_rate": float("nan")},
                          {"seed": "0"}, {"seed": 1.5},
                          {"seed": True},
                          {"slow_ms": "5000"},
                          {"slow_ms": float("inf")},
                          {"max_cost_usd": float("nan")},
                          {"max_cost_usd": False}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_sampling",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_trace(self):
        self._init()
        # Six steps, no trigger: with seed 0 the RNG keeps steps
        # 2, 3 and 5 (draws 0.84, 0.76, 0.42, 0.26, 0.51, 0.40
        # against 0.5), so the kept tool_result for search and the
        # kept tool_result for fetch both have a causal parent
        # that was sampled out — 2 parent gaps.
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": {"input": 1200, "output": 340}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 4, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search", "result": "3 results"}})
        _call(self.server, 5, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "again"},
               "tokens": {"input": 100, "output": 50}})
        _call(self.server, 6, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "fetch",
                           "args": {"url": "https://example.com"}}})
        _call(self.server, 7, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "fetch", "result": "ok"}})
        response = self.server.handle_message(
            _request(8, "prompts/get",
                     {"name": "summarize_trace"}))
        message = response["result"]["messages"][0]
        self.assertEqual(message["role"], "user")
        text = message["content"]["text"]
        self.assertIn("Trace: 6 steps, 1 root(s), max depth 6", text)
        self.assertIn("model_call: 2, tool_call: 2, tool_result: 2",
                      text)
        self.assertIn("Slowest steps:", text)
        self.assertIn("ms", text)
        self.assertIn("Error steps: none.", text)
        self.assertIn("Parent gaps: 2 kept span(s) whose causal "
                      "parent would be sampled out", text)
        self.assertIn("step 2: tool_result search "
                      "(causal parent step 1)", text)
        self.assertIn("step 5: tool_result fetch "
                      "(causal parent step 4)", text)
        self.assertIn("gpt-5: 1300 input + 390 output tokens, "
                      "$0.005525", text)
        self.assertIn("Total priced cost: $0.005525", text)
        self.assertIn("  fetch: 1", text)
        self.assertIn("  search: 1", text)
        self.assertIn("[0] model_call gpt-5", text)
        self.assertIn("[5] tool_result fetch", text)
        self.assertIn("reconstruction", text)
        self.assertIn("search", text)  # transcript included too

    def test_prompts_get_summarize_trace_kept_all(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "error": "upstream 500"}})
        response = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_trace"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("Trace: 2 steps, 1 root(s), max depth 2", text)
        self.assertIn("step 1: tool_result search: upstream 500", text)
        self.assertIn("Parent gaps: none — the trace would be kept "
                      "whole (trigger: error)", text)
        self.assertIn("Tool calls:", text)
        self.assertIn("  search: 1", text)

    def test_prompts_get_summarize_trace_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_trace"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("No steps recorded yet.", text)

    def _prompt_trace(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_trace",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_trace_window_narrows_trace(self):
        self._init()
        # Six steps an hour ago, one second apart, no trigger: with
        # seed 0 the RNG keeps steps 2, 3 and 5, so both tool_results
        # have a causal parent that was sampled out — 2 parent gaps.
        from datetime import timedelta
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        stamps = []
        for i in range(6):
            stamps.append((base + timedelta(seconds=i)).isoformat()
                          .replace("+00:00", "Z"))
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340}, ts=stamps[0])
        rec.record("tool_call",
                   {"tool": "search", "args": {"query": "mcp"}},
                   ts=stamps[1])
        rec.record("tool_result",
                   {"tool": "search", "result": "3 results"},
                   ts=stamps[2])
        rec.record("model_call", {"model": "gpt-5", "prompt": "again"},
                   tokens={"input": 100, "output": 50}, ts=stamps[3])
        rec.record("tool_call",
                   {"tool": "fetch",
                    "args": {"url": "https://example.com"}},
                   ts=stamps[4])
        rec.record("tool_result",
                   {"tool": "fetch", "result": "ok"}, ts=stamps[5])
        # No window: the whole six-step trace, 2 parent gaps.
        text = self._prompt_trace(2, {})
        self.assertIn("Trace: 6 steps, 1 root(s), max depth 6", text)
        self.assertIn("Parent gaps: 2 kept span(s) whose causal "
                      "parent would be sampled out", text)
        self.assertNotIn("covers only the steps in the window", text)
        # A window from the second model_call keeps steps 3-5: a
        # three-step trace with the fetch call rooted on it, and
        # seed 0 keeps only the last of the three, so its causal
        # parent is sampled out — 1 parent gap.
        text = self._prompt_trace(3, {"since": stamps[3]})
        self.assertIn("Trace: 3 steps, 1 root(s), max depth 3", text)
        self.assertIn("Parent gaps: 1 kept span(s) whose causal "
                      "parent would be sampled out", text)
        self.assertIn("step 5: tool_result fetch "
                      "(causal parent step 4)", text)
        self.assertIn("[3] model_call gpt-5", text)
        self.assertIn("[5] tool_result fetch", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("since %s" % stamps[3], text)
        self.assertNotIn("tool_result search", text)
        # A window holding only the first step traces just it.
        text = self._prompt_trace(4, {"until": stamps[0]})
        self.assertIn("Trace: 1 steps, 1 root(s), max depth 1", text)
        # A relative window: the steps are an hour old, so the last
        # 30 minutes keeps none and the last 2 hours keeps them all.
        text = self._prompt_trace(5, {"last": "30m"})
        self.assertIn("No steps recorded yet.", text)
        self.assertIn("last 30m", text)
        text = self._prompt_trace(6, {"last": "2h"})
        self.assertIn("Trace: 6 steps, 1 root(s), max depth 6", text)
        self.assertIn("Parent gaps: 2 kept span(s) whose causal "
                      "parent would be sampled out", text)

    def test_prompts_get_summarize_trace_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_trace",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_trace_type_model_tool(self):
        # type / model / tool trace only that slice's steps —
        # the same exact name match and rebuilt links as the
        # trace resource's ?type= / ?model= / ?tool= filters —
        # and the cost lines and transcript cover only the
        # kept steps too.
        self._init()
        self._record_session()
        text = self._prompt_trace(2, {"type": "model_call"})
        self.assertIn("Trace: 2 steps, 1 root(s), max depth 2", text)
        self.assertIn("By type: model_call: 2", text)
        self.assertIn("covers only model_call steps", text)
        self.assertIn("gpt-5: 1300 input + 390 output tokens", text)
        self.assertIn("[0] model_call gpt-5", text)
        self.assertIn("[3] model_call gpt-5", text)
        self.assertNotIn("[1] tool_call", text)
        self.assertNotIn("tool_result search", text)
        text = self._prompt_trace(3, {"model": "gpt-5"})
        self.assertIn("Trace: 2 steps, 1 root(s), max depth 2", text)
        self.assertIn("covers only model gpt-5", text)
        self.assertIn("gpt-5: 1300 input + 390 output tokens", text)
        self.assertNotIn("[1] tool_call", text)
        text = self._prompt_trace(4, {"tool": "search"})
        self.assertIn("Trace: 2 steps, 1 root(s), max depth 2", text)
        self.assertIn("tool_call: 1, tool_result: 1", text)
        self.assertIn("covers only tool search", text)
        self.assertIn("  search: 1", text)
        # No model call was kept, so no model cost is priced —
        # the filtered-out calls do not leak into the totals.
        self.assertIn("No model calls recorded yet.", text)
        self.assertNotIn("gpt-5:", text)
        self.assertIn("[1] tool_call search", text)
        self.assertIn("[2] tool_result search", text)
        self.assertNotIn("[0] model_call", text)

    def test_prompts_get_summarize_trace_filter_window(self):
        # The name is checked against the whole session before
        # the window, like the trace resource: a window
        # dropping every matching step leaves the empty trace,
        # and last=1h keeps the just-recorded steps.
        self._init()
        self._record_session()
        text = self._prompt_trace(
            2, {"tool": "search", "until": "2020-01-01T00:00:00Z"})
        self.assertIn("No steps recorded yet.", text)
        self.assertIn("covers only tool search", text)
        self.assertIn("covers only the steps in the window", text)
        text = self._prompt_trace(3, {"model": "gpt-5",
                                      "last": "1h"})
        self.assertIn("Trace: 2 steps", text)
        self.assertIn("covers only model gpt-5", text)

    def test_prompts_get_summarize_trace_filter_rejects(self):
        # A type, model or tool the session does not have, the
        # summary record's type, an empty or wrongly typed
        # name, more than one filter, and a bad window
        # alongside a known name are INVALID_PARAMS errors
        # naming the offender.
        self._init()
        self._record_session()
        for arguments in (
                {"type": "bogus"}, {"type": "summary"},
                {"type": ""}, {"type": 5},
                {"model": "bogus"}, {"model": ""},
                {"model": ["gpt-5"]},
                {"tool": "bogus"}, {"tool": ""}, {"tool": {}},
                {"type": "model_call", "model": "gpt-5"},
                {"model": "gpt-5", "tool": "search"},
                {"type": "tool_call", "tool": "search"},
                {"tool": "search", "since": "not-a-time"},
                {"model": "gpt-5", "last": "1h",
                 "since": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_trace",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = self.server.handle_message(
            _request(3, "prompts/get",
                     {"name": "summarize_trace",
                      "arguments": {"tool": "bogus"}}))
        self.assertIn("bogus", response["error"]["message"])
        response = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_trace",
                      "arguments": {"tool": "search",
                                    "model": "gpt-5"}}))
        self.assertIn("cannot be combined",
                      response["error"]["message"])

    def test_prompts_get_summarize_trace_seq_subtree(self):
        # seq summarises only the subtree rooted at that step —
        # the same node `blackbox trace --seq` prints — with
        # counts, cost lines and transcript covering only the
        # subtree's steps.
        self._init()
        self._record_session()
        text = self._prompt_trace(2, {"seq": 2})
        self.assertIn("Trace: 2 steps, 1 root(s), max depth 2", text)
        self.assertIn("By type: model_call: 1, tool_result: 1", text)
        self.assertIn("covers only the subtree rooted at step 2", text)
        self.assertIn("blackbox trace --seq 2", text)
        self.assertIn("[2] tool_result search", text)
        self.assertIn("[3] model_call gpt-5", text)
        self.assertNotIn("[0] model_call", text)
        self.assertNotIn("[1] tool_call", text)
        # Only the subtree's model call is priced.
        self.assertIn("gpt-5: 100 input + 50 output tokens", text)
        self.assertNotIn("1300 input", text)
        # A leaf subtree is just that step, transcript included.
        text = self._prompt_trace(3, {"seq": 3})
        self.assertIn("Trace: 1 steps, 1 root(s), max depth 1", text)
        self.assertNotIn("tool_result search", text)
        # seq composes with a slice and a window, read after
        # both: the model slice keeps steps 0 and 3, so the
        # subtree at 3 is that step alone.
        text = self._prompt_trace(4, {"seq": 3, "model": "gpt-5",
                                      "last": "1h"})
        self.assertIn("Trace: 1 steps, 1 root(s), max depth 1", text)
        self.assertIn("covers only model gpt-5", text)
        self.assertIn("covers only the subtree rooted at step 3", text)

    def test_prompts_get_summarize_trace_seq_rejects(self):
        # A non-integer seq, a step the session does not have,
        # the summary record, and a step dropped by the slice
        # or the window are INVALID_PARAMS errors.
        self._init()
        self._record_session()
        for arguments in (
                {"seq": "2"}, {"seq": 2.0}, {"seq": True},
                {"seq": [2]}, {"seq": 99}, {"seq": -1},
                {"seq": 4},  # the summary record is not a step
                {"seq": 1, "model": "gpt-5"},  # slice drops it
                {"seq": 0, "until": "2020-01-01T00:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_trace",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        response = self.server.handle_message(
            _request(3, "prompts/get",
                     {"name": "summarize_trace",
                      "arguments": {"seq": "2"}}))
        self.assertIn("must be an integer",
                      response["error"]["message"])
        response = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_trace",
                      "arguments": {"seq": 99}}))
        self.assertIn("no step 99", response["error"]["message"])

    def _write_other_run(self, path, query="mcp", result="3 results",
                         extra=False, error_result=False):
        # Run B: same shape as the session below, with a different
        # search query, a different result, and optionally one extra
        # step at the end. With error_result, the search result
        # carries an error field instead of a result string.
        with Recorder(path) as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                       tokens={"input": 1200, "output": 340})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": query}})
            if error_result:
                rec.record("tool_result", {"tool": "search",
                                           "error": "timed out"})
            else:
                rec.record("tool_result", {"tool": "search",
                                           "result": result})
            rec.record("model_call", {"model": "gpt-5",
                                      "prompt": "again"},
                       tokens={"input": 100, "output": 50})
            if extra:
                rec.record("tool_call", {"tool": "fetch",
                                         "args": {"url":
                                                  "https://example.com"}})

    def _record_session(self):
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": {"input": 1200, "output": 340}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 4, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search", "result": "3 results"}})
        _call(self.server, 5, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "again"},
               "tokens": {"input": 100, "output": 50}})

    def test_prompts_get_summarize_diff(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other, query="other",
                              extra=True, error_result=True)
        response = self.server.handle_message(
            _request(6, "prompts/get",
                     {"name": "summarize_diff",
                      "arguments": {"other_path": other}}))
        message = response["result"]["messages"][0]
        self.assertEqual(message["role"], "user")
        text = message["content"]["text"]
        self.assertIn("Run A (this session): 4 steps, 1690 tokens; "
                      "run B (other run): 5 steps, 1690 tokens "
                      "(token diff +0)", text)
        self.assertIn("CHANGED step 1:", text)
        self.assertIn("CHANGED step 2:", text)
        self.assertIn("ADDED step 4 (only in run B):", text)
        self.assertIn("fetch", text)
        # gpt-5 in both runs: 1300 in + 390 out = $0.005525 each.
        self.assertIn("gpt-5: 1690 tokens -> 1690 tokens (+0), "
                      "$0.005525 -> $0.005525 (+$0)", text)
        self.assertIn("New errors (in run B, not run A):", text)
        self.assertIn("step 2: tool_result search", text)
        self.assertIn("position-by-position", text)
        self.assertIn("Run A transcript (this session):", text)
        self.assertIn("Run B transcript (other run):", text)

    def test_prompts_get_summarize_diff_identical(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other)
        response = self.server.handle_message(
            _request(6, "prompts/get",
                     {"name": "summarize_diff",
                      "arguments": {"other_path": other}}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("IDENTICAL: 4 steps match", text)
        self.assertIn("token diff +0", text)
        self.assertIn("Error steps: none in either run.", text)

    def test_prompts_get_summarize_diff_fixed_error(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "error": "upstream 500"}})
        other = os.path.join(self.tmp.name, "other.jsonl")
        with Recorder(other) as rec:
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "mcp"}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "3 results"})
        response = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_diff",
                      "arguments": {"other_path": other}}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("CHANGED step 1:", text)
        self.assertIn("Errors fixed (in run A, not run B):", text)
        self.assertIn("step 1: tool_result search", text)

    def test_prompts_get_summarize_diff_needs_other_path(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_diff"}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_prompts_get_summarize_diff_missing_file_is_an_error(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_diff",
                      "arguments": {"other_path": os.path.join(
                          self.tmp.name, "nope.jsonl")}}))
        self.assertEqual(response["error"]["code"], -32602)

    def _prompt_diff(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_diff",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_diff_window_narrows_diff(self):
        self._init()
        # Four steps an hour ago, one second apart; run B differs
        # at steps 1 and 2 (a different query, a different result).
        from datetime import timedelta
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        stamps = []
        for i in range(4):
            stamps.append((base + timedelta(seconds=i)).isoformat()
                          .replace("+00:00", "Z"))
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340}, ts=stamps[0])
        rec.record("tool_call",
                   {"tool": "search", "args": {"query": "mcp"}},
                   ts=stamps[1])
        rec.record("tool_result",
                   {"tool": "search", "result": "3 results"},
                   ts=stamps[2])
        rec.record("model_call", {"model": "gpt-5", "prompt": "again"},
                   tokens={"input": 100, "output": 50}, ts=stamps[3])
        other = os.path.join(self.tmp.name, "other.jsonl")
        with Recorder(other) as rec_b:
            rec_b.record("model_call",
                         {"model": "gpt-5", "prompt": "hi"},
                         tokens={"input": 1200, "output": 340},
                         ts=stamps[0])
            rec_b.record("tool_call",
                         {"tool": "search", "args": {"query": "other"}},
                         ts=stamps[1])
            rec_b.record("tool_result",
                         {"tool": "search", "result": "different"},
                         ts=stamps[2])
            rec_b.record("model_call",
                         {"model": "gpt-5", "prompt": "again"},
                         tokens={"input": 100, "output": 50},
                         ts=stamps[3])
        # No window: the whole four-step diff, changed at 1 and 2.
        text = self._prompt_diff(2, {"other_path": other})
        self.assertIn("Run A (this session): 4 steps, 1690 tokens; "
                      "run B (other run): 4 steps, 1690 tokens "
                      "(token diff +0)", text)
        self.assertIn("CHANGED step 1:", text)
        self.assertIn("CHANGED step 2:", text)
        self.assertNotIn("covers only the steps in the window", text)
        # A window from the tool_result keeps steps 2-3: only the
        # result differs there, so the windowed diff has one
        # changed step, at window position 0.
        text = self._prompt_diff(3, {"other_path": other,
                                     "since": stamps[2]})
        self.assertIn("Run A (this session): 2 steps, 150 tokens; "
                      "run B (other run): 2 steps, 150 tokens "
                      "(token diff +0)", text)
        self.assertIn("CHANGED step 0:", text)
        self.assertNotIn("CHANGED step 1:", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("since %s" % stamps[2], text)
        self.assertIn("tool_result  search -> 3 results", text)
        self.assertIn("model_call  model=gpt-5", text)
        self.assertNotIn("tool_call", text)
        # A window holding only the first step diffs just it —
        # and the first step matches, so the runs are identical.
        text = self._prompt_diff(4, {"other_path": other,
                                     "until": stamps[0]})
        self.assertIn("IDENTICAL: 1 steps match", text)
        # A relative window: the steps are an hour old, so the
        # last 30 minutes keeps none and the last 2 hours keeps
        # them all.
        text = self._prompt_diff(5, {"other_path": other,
                                     "last": "30m"})
        self.assertIn("No steps in either run.", text)
        self.assertIn("last 30m", text)
        text = self._prompt_diff(6, {"other_path": other,
                                     "last": "2h"})
        self.assertIn("Run A (this session): 4 steps, 1690 tokens; "
                      "run B (other run): 4 steps, 1690 tokens "
                      "(token diff +0)", text)
        self.assertIn("CHANGED step 1:", text)
        self.assertIn("CHANGED step 2:", text)

    def test_prompts_get_summarize_diff_rejects_bad_window(self):
        self._init()
        self._record_session()
        other = os.path.join(self.tmp.name, "other.jsonl")
        self._write_other_run(other)
        for arguments in (
                {"other_path": other, "since": 5},  # must be a string
                {"other_path": other,
                 "until": ["2020-01-01T00:00:00Z"]},
                {"other_path": other, "last": 10},
                {"other_path": other, "since": ""},  # not a timestamp
                {"other_path": other, "until": ""},
                {"other_path": other, "last": ""},
                {"other_path": other,
                 "since": "2026-11-24T01:00:00"},  # no timezone
                {"other_path": other, "last": "10x"},  # not a duration
                {"other_path": other,
                 "since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"other_path": other, "last": "10m",
                 "since": "2026-11-24T01:00:00Z"},
                {"other_path": other, "last": "10m",
                 "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_diff",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_retention(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "prompts/get",
                     {"name": "summarize_retention"}))
        message = response["result"]["messages"][0]
        self.assertEqual(message["role"], "user")
        text = message["content"]["text"]
        self.assertIn("Never compacted", text)
        self.assertIn("Log now: 4 step(s)", text)
        self.assertIn("spanning 0.0 day(s)", text)
        self.assertIn("--keep-days 30: would remove nothing "
                      "(4 step(s) kept)", text)
        self.assertIn("--keep-n 1000: would remove nothing "
                      "(4 step(s) kept)", text)
        self.assertIn("Removed records are gone", text)
        self.assertIn("dry runs", text)
        self.assertIn("search", text)  # transcript included too

    def test_prompts_get_summarize_retention_keep_n_argument(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "prompts/get",
                     {"name": "summarize_retention",
                      "arguments": {"keep_n": 2}}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("--keep-days 30: would remove nothing "
                      "(4 step(s) kept)", text)
        self.assertIn("--keep-n 2: would remove 2 record(s), keep 2",
                      text)
        self.assertIn("new checkpoint would certify head hash", text)

    def test_prompts_get_summarize_retention_projection_argument(self):
        self._init()
        self._record_session()
        # Only that rule's slice, agreeing with the tool's slice.
        data = self._retention(6, {"projection": "keep-n",
                                   "keepN": 2})
        response = self.server.handle_message(
            _request(7, "prompts/get",
                     {"name": "summarize_retention",
                      "arguments": {"projection": "keep-n",
                                    "keep_n": 2}}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("only one retention rule's dry-run "
                      "projection", text)
        self.assertIn("retention projection (dry run", text)
        self.assertIn("--keep-n 2: would remove %d record(s), "
                      "keep %d" % (data["would_remove"],
                                   data["kept"]), text)
        self.assertIn("new checkpoint would certify head hash",
                      text)
        self.assertNotIn("--keep-days", text)
        self.assertNotIn("Never compacted", text)
        self.assertNotIn("Log now", text)
        self.assertIn("search", text)  # transcript still included
        # keep-days uses keep_days: 0 removes all 4 steps.
        response = self.server.handle_message(
            _request(8, "prompts/get",
                     {"name": "summarize_retention",
                      "arguments": {"projection": "keep-days",
                                    "keep_days": 0}}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("--keep-days 0: would remove 4 record(s), "
                      "keep 0", text)
        self.assertNotIn("--keep-n", text)
        # Window is still validated even though the projection
        # describes the whole log.
        response = self.server.handle_message(
            _request(9, "prompts/get",
                     {"name": "summarize_retention",
                      "arguments": {
                          "projection": "keep-n",
                          "since": "2026-11-24T02:00:00Z",
                          "until": "2026-11-24T01:00:00Z"}}))
        self.assertEqual(response["error"]["code"], -32602)
        for arguments in ({"projection": "keep"},
                          {"projection": ""},
                          {"projection": 5},
                          {"projection": True},
                          {"projection": None, "keep_n": -1}):
            # None alone means absent; pair it with a bad limit so
            # every case here must be rejected.
            response = self.server.handle_message(
                _request(10, "prompts/get",
                         {"name": "summarize_retention",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_retention_compacted(self):
        self._init()
        self._record_session()
        self.server.close()
        from blackbox.compact import compact_log
        result = compact_log(self.path, keep_n=2)
        self.assertTrue(result["changed"])
        self.assertEqual(result["compacted"], 2)
        self.server = MCPServer(self.path, task="mcp test")
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_retention"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("Already compacted: 2 record(s) were removed",
                      text)
        self.assertIn("certified by a checkpoint", text)
        self.assertIn("The checkpoint carries the dropped run's "
                      "totals: 4 events, 1690 tokens", text)
        self.assertIn("Log now: 2 step(s)", text)
        self.assertIn("--keep-n 1000: would remove nothing "
                      "(2 step(s) kept)", text)

    def test_prompts_get_summarize_retention_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_retention"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("No steps recorded yet.", text)

    def test_prompts_get_summarize_retention_bad_arguments(self):
        self._init()
        for arguments in ({"keep_days": -1}, {"keep_n": -5},
                          {"keep_days": "30"}, {"keep_n": 2.5}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_retention",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602)

    def _prompt_retention(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_retention",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_retention_window_narrows_log_line(self):
        self._init()
        # Four steps an hour ago, one second apart.
        from datetime import timedelta
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        stamps = []
        for i in range(4):
            stamps.append((base + timedelta(seconds=i)).isoformat()
                          .replace("+00:00", "Z"))
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340}, ts=stamps[0])
        rec.record("tool_call",
                   {"tool": "search", "args": {"query": "mcp"}},
                   ts=stamps[1])
        rec.record("tool_result",
                   {"tool": "search", "result": "3 results"},
                   ts=stamps[2])
        rec.record("model_call", {"model": "gpt-5", "prompt": "again"},
                   tokens={"input": 100, "output": 50}, ts=stamps[3])
        # No window: the whole four-step log, no window note.
        text = self._prompt_retention(2, {})
        self.assertIn("Log now: 4 step(s)", text)
        self.assertNotIn("covers only the steps in the window", text)
        # A window from the tool_result keeps steps 2-3: the Log
        # line counts only the window, the transcript holds only
        # the window's steps — but the projections still describe
        # the whole log (keep-n 2 would remove 2 of the 4).
        text = self._prompt_retention(3, {"since": stamps[2],
                                          "keep_n": 2})
        self.assertIn("Log in window: 2 step(s)", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("since %s" % stamps[2], text)
        self.assertIn("still describe the whole log", text)
        self.assertIn("--keep-n 2: would remove 2 record(s), keep 2",
                      text)
        self.assertIn("tool_result  search -> 3 results", text)
        self.assertIn("model_call  model=gpt-5", text)
        self.assertNotIn("tool_call", text)
        # A window holding only the first step counts just it.
        text = self._prompt_retention(4, {"until": stamps[0]})
        self.assertIn("Log in window: 1 step(s)", text)
        # A relative window: the steps are an hour old, so the
        # last 30 minutes keeps none and the last 2 hours keeps
        # them all.
        text = self._prompt_retention(5, {"last": "30m"})
        self.assertIn("No steps in this window.", text)
        self.assertIn("last 30m", text)
        text = self._prompt_retention(6, {"last": "2h"})
        self.assertIn("Log in window: 4 step(s)", text)

    def test_prompts_get_summarize_retention_rejects_bad_window(self):
        self._init()
        self._record_session()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m",
                 "since": "2026-11-24T01:00:00Z"},
                {"last": "10m",
                 "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_retention",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _retention(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_retention",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def test_retention_tool_returns_state(self):
        self._init()
        self._record_session()
        data = self._retention(6, {})
        self.assertFalse(data["compacted"])
        self.assertEqual(data["compacted_count"], 0)
        self.assertIsNone(data["head_hash"])
        self.assertFalse(data["windowed"])
        self.assertEqual(data["steps"], 4)
        self.assertIsNotNone(data["oldest_ts"])
        self.assertIsNotNone(data["newest_ts"])
        self.assertAlmostEqual(data["span_days"], 0.0, places=3)
        self.assertEqual(data["projections"], [
            {"rule": "--keep-days 30", "would_remove": 0, "kept": 4,
             "head_hash": None},
            {"rule": "--keep-n 1000", "would_remove": 0, "kept": 4,
             "head_hash": None},
        ])

    def test_retention_tool_keep_n_argument(self):
        self._init()
        self._record_session()
        data = self._retention(6, {"keepN": 2})
        self.assertEqual(data["projections"][0],
                         {"rule": "--keep-days 30", "would_remove": 0,
                          "kept": 4, "head_hash": None})
        self.assertEqual(data["projections"][1]["rule"], "--keep-n 2")
        self.assertEqual(data["projections"][1]["would_remove"], 2)
        self.assertEqual(data["projections"][1]["kept"], 2)
        self.assertIsNotNone(data["projections"][1]["head_hash"])

    def test_retention_tool_projection_argument(self):
        self._init()
        self._record_session()
        # Only that rule's slice, agreeing with the full state.
        full = self._retention(6, {"keepN": 2})
        data = self._retention(7, {"projection": "keep-n", "keepN": 2})
        self.assertEqual(data, full["projections"][1])
        self.assertEqual(data["rule"], "--keep-n 2")
        self.assertEqual(data["would_remove"], 2)
        self.assertEqual(data["kept"], 2)
        self.assertIsNotNone(data["head_hash"])
        # keep-days uses keepDays / its default, removes nothing here.
        data = self._retention(8, {"projection": "keep-days"})
        self.assertEqual(data, {"rule": "--keep-days 30",
                                "would_remove": 0, "kept": 4,
                                "head_hash": None})
        # Window is still validated even though the projection
        # describes the whole log.
        response = _call(self.server, 9, "blackbox_retention",
                         {"projection": "keep-n",
                          "since": "2026-11-24T02:00:00Z",
                          "until": "2026-11-24T01:00:00Z"})
        self.assertEqual(response["error"]["code"], -32602)
        for arguments in ({"projection": "keep"},
                          {"projection": ""},
                          {"projection": 5},
                          {"projection": True},
                          {"projection": None, "keepN": -1}):
            # None alone means absent; pair it with a bad limit so
            # every case here must be rejected.
            response = _call(self.server, 10, "blackbox_retention",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_retention_tool_compacted(self):
        self._init()
        self._record_session()
        self.server.close()
        from blackbox.compact import compact_log
        result = compact_log(self.path, keep_n=2)
        self.assertTrue(result["changed"])
        self.server = MCPServer(self.path, task="mcp test")
        self._init()
        data = self._retention(2, {})
        self.assertTrue(data["compacted"])
        self.assertEqual(data["compacted_count"], 2)
        self.assertIsNotNone(data["head_hash"])
        self.assertEqual(data["kept_count"], 2)
        self.assertEqual(data["original_events"], 4)
        self.assertEqual(data["original_total_tokens"], 1690)
        self.assertEqual(data["steps"], 2)
        self.assertEqual(data["projections"][1]["would_remove"], 0)

    def test_retention_tool_empty_session(self):
        self._init()
        data = self._retention(2, {})
        self.assertFalse(data["compacted"])
        self.assertEqual(data["steps"], 0)
        self.assertIsNone(data["oldest_ts"])
        self.assertIsNone(data["newest_ts"])
        self.assertIsNone(data["span_days"])
        self.assertEqual(data["projections"][0]["kept"], 0)

    def test_retention_tool_window_narrows_step_count(self):
        self._init()
        # Four steps an hour ago, one second apart.
        from datetime import timedelta
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        stamps = []
        for i in range(4):
            stamps.append((base + timedelta(seconds=i)).isoformat()
                          .replace("+00:00", "Z"))
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340}, ts=stamps[0])
        rec.record("tool_call",
                   {"tool": "search", "args": {"query": "mcp"}},
                   ts=stamps[1])
        rec.record("tool_result",
                   {"tool": "search", "result": "3 results"},
                   ts=stamps[2])
        rec.record("model_call", {"model": "gpt-5", "prompt": "again"},
                   tokens={"input": 100, "output": 50}, ts=stamps[3])
        # A window from the tool_result keeps steps 2-3, but the
        # projections still describe the whole log (keep-n 2 would
        # remove 2 of the 4).
        data = self._retention(2, {"since": stamps[2], "keepN": 2})
        self.assertTrue(data["windowed"])
        self.assertEqual(data["steps"], 2)
        self.assertEqual(data["projections"][1]["would_remove"], 2)
        # A relative window: the steps are an hour old, so the
        # last 30 minutes keeps none and the last 2 hours keeps
        # them all.
        data = self._retention(3, {"last": "30m"})
        self.assertEqual(data["steps"], 0)
        data = self._retention(4, {"last": "2h"})
        self.assertEqual(data["steps"], 4)

    def test_retention_tool_rejects_bad_arguments(self):
        self._init()
        self._record_session()
        for arguments in ({"keepDays": -1}, {"keepN": -5},
                          {"keepDays": "30"}, {"keepN": 2.5},
                          {"keepDays": True},
                          {"since": 5},
                          {"until": ["2020-01-01T00:00:00Z"]},
                          {"last": 10},
                          {"since": ""},
                          {"until": ""},
                          {"last": ""},
                          {"since": "2026-11-24T01:00:00"},
                          {"last": "10x"},
                          {"since": "2026-11-24T02:00:00Z",
                           "until": "2026-11-24T01:00:00Z"},
                          {"last": "10m",
                           "since": "2026-11-24T01:00:00Z"},
                          {"last": "10m",
                           "until": "2026-11-24T01:00:00Z"}):
            response = _call(self.server, 2, "blackbox_retention",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_retention_tool_agrees_with_prompt(self):
        self._init()
        self._record_session()
        data = self._retention(6, {"keepN": 2})
        text = self._prompt_retention(7, {"keep_n": 2})
        self.assertIn("Never compacted", text)
        self.assertIn("Log now: %d step(s)" % data["steps"], text)
        self.assertIn("--keep-n 2: would remove %d record(s), keep %d"
                      % (data["projections"][1]["would_remove"],
                         data["projections"][1]["kept"]), text)

    def _compact(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_compact",
                         arguments)
        self.assertNotIn("error", response)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def test_compact_tool_keep_n_and_recording_continues(self):
        self._init()
        # The schema advertises the CLI's limits, like --keep-days /
        # --keep-n / --dry-run.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        compact = [t for t in response["result"]["tools"]
                   if t["name"] == "blackbox_compact"][0]
        self.assertEqual(
            set(compact["inputSchema"]["properties"]),
            {"keepDays", "keepN", "dryRun"})
        self._record_session()
        data = self._compact(6, {"keepN": 2})
        self.assertTrue(data["changed"])
        self.assertEqual(data["compacted"], 2)
        self.assertEqual(data["kept"], 2)
        self.assertIsNotNone(data["head_hash"])
        self.assertIsNotNone(data["checkpoint_hash"])
        self.assertIsNone(data["cutoff_ts"])
        # The retention read side now reports the compaction.
        state = self._retention(7, {})
        self.assertTrue(state["compacted"])
        self.assertEqual(state["compacted_count"], 2)
        self.assertEqual(state["steps"], 2)
        # Recording continues on the compacted chain: checkpoint 0,
        # kept steps 1-2, so the next step is seq 3, not seq 4 on the
        # old chain.
        response = _call(self.server, 8, "blackbox_record",
                         {"type": "note",
                          "payload": {"text": "after compact"}})
        self.assertIn("recorded step 3",
                      response["result"]["content"][0]["text"])
        self.server.close()
        records = load_records(self.path)
        self.assertEqual([r["type"] for r in records],
                         ["checkpoint", "tool_result", "model_call",
                          "note", "summary"])
        self.assertEqual([r["seq"] for r in records],
                         [0, 1, 2, 3, 4])
        check = verify(self.path)
        self.assertTrue(check["ok"], check)
        self.assertEqual(check["compacted"], 2)

    def test_compact_tool_dry_run_writes_nothing(self):
        self._init()
        self._record_session()
        # The dry run agrees with the retention projection.
        projection = self._retention(
            6, {"projection": "keep-n", "keepN": 1})
        data = self._compact(7, {"keepN": 1, "dryRun": True})
        self.assertTrue(data["changed"])
        self.assertEqual(data["compacted"],
                         projection["would_remove"])
        self.assertEqual(data["kept"], projection["kept"])
        self.assertEqual(data["head_hash"], projection["head_hash"])
        self.assertIsNone(data["checkpoint_hash"])
        state = self._retention(8, {})
        self.assertFalse(state["compacted"])
        self.assertEqual(state["steps"], 4)
        # The Recorder was left as it was: next step is seq 4.
        response = _call(self.server, 9, "blackbox_record",
                         {"type": "note", "payload": {}})
        self.assertIn("recorded step 4",
                      response["result"]["content"][0]["text"])

    def test_compact_tool_nothing_to_remove(self):
        self._init()
        self._record_session()
        with open(self.path, "rb") as f:
            before = f.read()
        data = self._compact(6, {"keepN": 100})
        self.assertFalse(data["changed"])
        self.assertEqual(data["compacted"], 0)
        self.assertEqual(data["kept"], 4)
        self.assertIsNone(data["checkpoint_hash"])
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)
        response = _call(self.server, 7, "blackbox_record",
                         {"type": "note", "payload": {}})
        self.assertIn("recorded step 4",
                      response["result"]["content"][0]["text"])

    def test_compact_tool_keep_days(self):
        self._init()
        rec = self.server.recorder
        rec.record("note", {"text": "old 1"},
                   ts="2020-01-01T00:00:00Z")
        rec.record("note", {"text": "old 2"},
                   ts="2020-01-02T00:00:00Z")
        rec.record("note", {"text": "new"})
        # Both limits given: a record must satisfy both, so keepN 3
        # alone would keep everything but keepDays still drops the
        # two old steps.
        data = self._compact(2, {"keepDays": 30, "keepN": 3})
        self.assertTrue(data["changed"])
        self.assertEqual(data["compacted"], 2)
        self.assertEqual(data["kept"], 1)
        self.assertIsNotNone(data["cutoff_ts"])
        response = _call(self.server, 3, "blackbox_record",
                         {"type": "note", "payload": {}})
        self.assertIn("recorded step 2",
                      response["result"]["content"][0]["text"])
        self.server.close()
        check = verify(self.path)
        self.assertTrue(check["ok"], check)

    def test_compact_tool_rejects_bad_arguments(self):
        self._init()
        self._record_session()
        for arguments in ({}, {"dryRun": True},
                          {"keepN": -1}, {"keepN": 2.5},
                          {"keepN": "2"}, {"keepN": True},
                          {"keepDays": -1}, {"keepDays": "30"},
                          {"keepDays": True},
                          {"keepDays": float("nan")},
                          {"keepDays": float("inf")},
                          {"keepN": 1, "dryRun": "yes"},
                          {"keepN": 1, "dryRun": 1},
                          {"keepN": 1, "dryRun": None}):
            response = _call(self.server, 6, "blackbox_compact",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        # Nothing was removed and the Recorder still works.
        state = self._retention(7, {})
        self.assertFalse(state["compacted"])
        self.assertEqual(state["steps"], 4)
        response = _call(self.server, 8, "blackbox_record",
                         {"type": "note", "payload": {}})
        self.assertIn("recorded step 4",
                      response["result"]["content"][0]["text"])

    def test_compact_tool_sqlite_and_recording_continues(self):
        self.server.close()
        self.path = os.path.join(self.tmp.name, "run.db")
        self.server = MCPServer(self.path, task="mcp test")
        self._init()
        for i in range(3):
            _call(self.server, 2 + i, "blackbox_record",
                  {"type": "note", "payload": {"text": "step %d" % i}})
        data = self._compact(5, {"keepN": 1})
        self.assertTrue(data["changed"])
        self.assertEqual(data["compacted"], 2)
        self.assertEqual(data["kept"], 1)
        response = _call(self.server, 6, "blackbox_record",
                         {"type": "note",
                          "payload": {"text": "after compact"}})
        self.assertIn("recorded step 2",
                      response["result"]["content"][0]["text"])
        self.server.close()
        records = load_records(self.path)
        self.assertEqual([r["type"] for r in records],
                         ["checkpoint", "note", "note", "summary"])
        self.assertEqual(records[1]["payload"]["text"], "step 2")
        check = verify(self.path)
        self.assertTrue(check["ok"], check)

    def _collector(self, fail_first=0):
        """A local HTTP collector capturing POST bodies."""
        state = {"bodies": [], "requests": 0}

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                length = int(self.headers.get("Content-Length", 0))
                state["bodies"].append(self.rfile.read(length))
                state["requests"] += 1
                if state["requests"] <= fail_first:
                    self.send_response(500)
                    self.end_headers()
                    self.wfile.write(b"boom")
                    return
                self.send_response(200)
                self.end_headers()
                self.wfile.write(b"{}")

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        thread = threading.Thread(target=server.serve_forever,
                                  daemon=True)
        thread.start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        endpoint = ("http://127.0.0.1:%d/v1/traces"
                    % server.server_address[1])
        return state, endpoint

    def _export(self, msg_id, arguments):
        response = _call(self.server, msg_id, "blackbox_export",
                         arguments)
        self.assertNotIn("error", response)
        return response, json.loads(
            response["result"]["content"][0]["text"])

    def test_export_tool_posts_spans_to_collector(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "tools/list"))
        export = [t for t in response["result"]["tools"]
                  if t["name"] == "blackbox_export"][0]
        self.assertEqual(
            set(export["inputSchema"]["properties"]),
            {"endpoint", "serviceName", "causal", "maxRetries",
             "timeout", "since", "until", "last"})
        self._record_session()
        state, endpoint = self._collector()
        response, data = self._export(
            6, {"endpoint": endpoint, "serviceName": "svc"})
        self.assertFalse(response["result"]["isError"])
        self.assertTrue(data["ok"])
        self.assertEqual(data["endpoint"], endpoint)
        self.assertEqual(data["exported_spans"], 4)
        self.assertEqual(data["dropped_spans"], 0)
        self.assertEqual(data["posts"], 1)
        self.assertEqual(data["failed_posts"], 0)
        self.assertIsNone(data["error"])
        payload = json.loads(state["bodies"][0])
        resource = payload["resourceSpans"][0]
        self.assertEqual(
            resource["resource"]["attributes"][0]["value"]
            ["stringValue"], "svc")
        spans = resource["scopeSpans"][0]["spans"]
        self.assertEqual([sp["name"] for sp in spans],
                         ["model_call gpt-5", "tool_call search",
                          "tool_result search",
                          "model_call gpt-5"])
        # The same spans blackbox_otel returns: the file half
        # and the live half of `blackbox export` agree.
        otel = _call(self.server, 7, "blackbox_otel",
                     {"serviceName": "svc"})
        otel_data = json.loads(otel["result"]["content"][0]["text"])
        self.assertEqual(payload, otel_data)
        # An empty window posts an empty span list, not an error.
        response, data = self._export(
            8, {"endpoint": endpoint,
                "since": "2999-01-01T00:00:00Z"})
        self.assertTrue(data["ok"])
        self.assertEqual(data["exported_spans"], 0)
        self.assertEqual(state["requests"], 2)

    def test_export_tool_collector_failure_is_a_result(self):
        self._init()
        self._record_session()
        state, endpoint = self._collector(fail_first=10)
        response, data = self._export(
            6, {"endpoint": endpoint, "maxRetries": 1,
                "timeout": 5})
        self.assertTrue(response["result"]["isError"])
        self.assertFalse(data["ok"])
        self.assertEqual(data["exported_spans"], 0)
        self.assertEqual(data["dropped_spans"], 4)
        self.assertEqual(data["posts"], 2)  # first try + 1 retry
        self.assertEqual(data["failed_posts"], 1)
        self.assertEqual(data["error"], "HTTP 500")
        self.assertEqual(state["requests"], 2)

    def test_export_tool_rejects_bad_arguments(self):
        self._init()
        self._record_session()
        state, endpoint = self._collector()
        for arguments in (
                {"endpoint": ""},
                {"endpoint": 42},
                {"endpoint": "ftp://127.0.0.1/v1/traces"},
                {"endpoint": "http:///v1/traces"},
                {"endpoint": endpoint, "serviceName": ""},
                {"endpoint": endpoint, "serviceName": 42},
                {"endpoint": endpoint, "causal": "yes"},
                {"endpoint": endpoint, "maxRetries": -1},
                {"endpoint": endpoint, "maxRetries": 1.5},
                {"endpoint": endpoint, "maxRetries": True},
                {"endpoint": endpoint, "timeout": 0},
                {"endpoint": endpoint, "timeout": -1},
                {"endpoint": endpoint, "timeout": "10"},
                {"endpoint": endpoint, "timeout": True},
                {"endpoint": endpoint, "timeout": float("nan")},
                {"endpoint": endpoint, "timeout": float("inf")},
                {"endpoint": endpoint, "since": 42},
                {"endpoint": endpoint, "since": "not-a-time"},
                {"endpoint": endpoint, "last": "10m",
                 "since": "2026-01-01T00:00:00Z"}):
            response = _call(self.server, 6, "blackbox_export",
                             arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        # Nothing was posted for any of them.
        self.assertEqual(state["requests"], 0)

    def test_prompts_get_summarize_aggregates(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "prompts/get",
                     {"name": "summarize_aggregates"}))
        message = response["result"]["messages"][0]
        self.assertEqual(message["role"], "user")
        text = message["content"]["text"]
        self.assertIn("session: 4 steps", text)
        self.assertIn("tokens: 1690  cost: $0.005525", text)
        self.assertIn("  model_call: 2", text)
        self.assertIn("  tool search: 1 calls", text)
        # gpt-5: 1300 in + 390 out = $0.005525.
        self.assertIn("gpt-5: 2 calls, 1300 in / 390 out / 0 tokens "
                      "-> $0.005525", text)
        self.assertIn("slowest step: seq", text)
        self.assertIn("not in these totals", text)
        self.assertIn("read-only", text)
        self.assertIn("search", text)  # transcript included too

    def test_prompts_get_summarize_aggregates_with_error(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "result": "error: timeout"}})
        response = self.server.handle_message(
            _request(4, "prompts/get",
                     {"name": "summarize_aggregates"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("session: 2 steps", text)
        self.assertIn("errors: 1 (seqs 1)", text)

    def test_prompts_get_summarize_aggregates_compacted(self):
        self._init()
        self._record_session()
        self.server.close()
        from blackbox.compact import compact_log
        result = compact_log(self.path, keep_n=2)
        self.assertTrue(result["changed"])
        self.assertEqual(result["compacted"], 2)
        self.server = MCPServer(self.path, task="mcp test")
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_aggregates"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("session: 2 steps", text)
        self.assertIn("compacted away earlier: 2 records "
                      "(not in these totals)", text)

    def test_prompts_get_summarize_aggregates_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_aggregates"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("No steps recorded yet.", text)

    def _prompt_aggregates(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_aggregates",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_aggregates_window_narrows_totals(self):
        self._init()
        self._seed_query_log()
        # gpt-5 at t0 ($0.0049), unpriced other-model at t1, an error
        # tool_result at t2. A window from t1 drops the gpt-5 call
        # from the totals and from the transcript, and says so.
        text = self._prompt_aggregates(2, {"since": self._t1})
        self.assertIn("session: 2 steps", text)
        self.assertNotIn("gpt-5", text)
        self.assertNotIn("$0.004900", text)
        self.assertIn("other-model", text)
        self.assertIn("tokens: 50  cost: $0.000000", text)
        self.assertIn("errors: 1", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("since %s" % self._t1, text)
        # A window ending before every step leaves no steps.
        text = self._prompt_aggregates(
            3, {"until": "2020-01-01T00:00:00Z"})
        self.assertIn("No steps recorded yet.", text)
        self.assertIn("covers only the steps in the window", text)
        # A relative window: the steps are an hour old, so the last
        # 30 minutes keeps none and the last 2 hours keeps all.
        text = self._prompt_aggregates(4, {"last": "30m"})
        self.assertIn("No steps recorded yet.", text)
        self.assertIn("last 30m", text)
        text = self._prompt_aggregates(5, {"last": "2h"})
        self.assertIn("session: 3 steps", text)
        self.assertIn("$0.004900", text)
        # With no window the prompt is unchanged and says nothing
        # about a window.
        text = self._prompt_aggregates(6, {})
        self.assertIn("session: 3 steps", text)
        self.assertIn("$0.004900", text)
        self.assertNotIn("covers only the steps in the window", text)

    def test_prompts_get_summarize_aggregates_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_aggregates",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_aggregates_model_slice(self):
        self._init()
        self._seed_aggregates_log()
        # gpt-5 (priced, invoking search) and other-model
        # (unpriced, invoking fetch). The model slice shows only
        # gpt-5's totals, and the transcript is only its steps.
        text = self._prompt_aggregates(2, {"model": "gpt-5"})
        self.assertIn("covers only model gpt-5", text)
        self.assertIn("gpt-5: 1 calls, 1200 in / 340 out / 0 "
                      "tokens -> $0.004900", text)
        self.assertNotIn("other-model", text)
        self.assertNotIn("search", text)
        self.assertNotIn("fetch", text)
        # An unpriced model prints unpriced, never a guessed number.
        text = self._prompt_aggregates(3, {"model": "other-model"})
        self.assertIn("covers only model other-model", text)
        self.assertIn("other-model: 1 calls, 100 in / 50 out / 0 "
                      "tokens -> unpriced", text)
        self.assertNotIn("gpt-5", text)
        # A model and a window combine: a window keeping the call
        # keeps the slice, and the prompt says both narrow it.
        text = self._prompt_aggregates(
            4, {"model": "gpt-5",
                "since": "2020-01-01T00:00:00Z"})
        self.assertIn("covers only model gpt-5", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("$0.004900", text)

    def test_prompts_get_summarize_aggregates_rejects_bad_model(self):
        self._init()
        self._seed_aggregates_log()
        for arguments in (
                {"model": 5},  # must be a string
                {"model": ""},  # empty is not a model
                {"model": "no-such-model"},
                # the window drops gpt-5's only call, so the model
                # is not in the session, like the tool and templates
                {"model": "gpt-5",
                 "until": "2020-01-01T00:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_aggregates",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_aggregates_tool_slice(self):
        self._init()
        self._seed_aggregates_log()
        # search is charged with the priced gpt-5 call that
        # invoked it; fetch with the unpriced other-model call.
        # The transcript is that tool's steps.
        text = self._prompt_aggregates(2, {"tool": "search"})
        self.assertIn("covers only tool search", text)
        self.assertIn("search: 1 calls, 1200 in / 340 out / 0 "
                      "tokens -> $0.004900", text)
        self.assertNotIn("fetch", text)
        self.assertNotIn("gpt-5", text)
        self.assertNotIn("other-model", text)
        # A tool whose attributed call is unpriced prints
        # unpriced, never a guessed number.
        text = self._prompt_aggregates(3, {"tool": "fetch"})
        self.assertIn("covers only tool fetch", text)
        self.assertIn("fetch: 1 calls, 100 in / 50 out / 0 "
                      "tokens -> unpriced (1 unpriced)", text)
        self.assertNotIn("search", text)
        # A tool and a window combine the same way.
        text = self._prompt_aggregates(4, {"tool": "search",
                                           "last": "1h"})
        self.assertIn("covers only tool search", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("$0.004900", text)

    def test_prompts_get_summarize_aggregates_rejects_bad_tool(self):
        self._init()
        self._seed_aggregates_log()
        for arguments in (
                {"tool": 5},  # must be a string
                {"tool": ""},  # empty is not a tool
                {"tool": "no-such-tool"},
                # model and tool cannot be combined, like the tool
                {"model": "gpt-5", "tool": "search"},
                # the window drops search's steps, so the tool is
                # not in the session, like the tool and templates
                {"tool": "search",
                 "until": "2020-01-01T00:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_aggregates",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_errors(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_errors",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_errors_window_narrows_groups(self):
        self._init()
        self._seed_query_log()
        # One error step, the tool_result at t2. A window from t1
        # keeps it; a window ending at t1 drops it, and says so.
        text = self._prompt_errors(2, {"since": self._t1})
        self.assertIn("1 error steps in 1 groups:", text)
        self.assertIn("  tool_result search: 1 error (seqs 2)", text)
        self.assertIn("covers only the steps in the window", text)
        self.assertIn("since %s" % self._t1, text)
        self.assertNotIn("gpt-5", text)  # t0 is outside the window
        text = self._prompt_errors(
            3, {"until": "2020-01-01T00:00:00Z"})
        self.assertIn("No error steps recorded yet.", text)
        self.assertIn("covers only the steps in the window", text)
        # A relative window: the steps are an hour old, so the last
        # 30 minutes keeps none and the last 2 hours keeps the error.
        text = self._prompt_errors(4, {"last": "30m"})
        self.assertIn("No error steps recorded yet.", text)
        self.assertIn("last 30m", text)
        text = self._prompt_errors(5, {"last": "2h"})
        self.assertIn("1 error steps in 1 groups:", text)
        self.assertIn("tool_result search: 1 error (seqs 2)", text)
        # With no window the prompt is unchanged and says nothing
        # about a window.
        text = self._prompt_errors(6, {})
        self.assertIn("1 error steps in 1 groups:", text)
        self.assertNotIn("covers only the steps in the window", text)

    def test_prompts_get_summarize_errors_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"since": 5},  # must be a string
                {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10},
                {"since": ""},  # empty is not a timestamp
                {"until": ""},
                {"last": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},  # not a duration
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_errors",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_errors(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "search",
                           "args": {"query": "mcp"}}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "result": "error: timeout"}})
        _call(self.server, 4, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "result": "error: timeout"}})
        _call(self.server, 5, "blackbox_record",
              {"type": "tool_call",
               "payload": {"tool": "fetch",
                           "args": {"url": "https://x"}}})
        _call(self.server, 6, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "fetch", "result": "error: 404"}})
        _call(self.server, 7, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "error": "rate limited"}})
        response = self.server.handle_message(
            _request(8, "prompts/get",
                     {"name": "summarize_errors"}))
        message = response["result"]["messages"][0]
        self.assertEqual(message["role"], "user")
        text = message["content"]["text"]
        self.assertIn("4 error steps in 3 groups:", text)
        self.assertIn("  model_call gpt-5: 1 error (seqs 5)", text)
        self.assertIn("  tool_result fetch: 1 error (seqs 4)", text)
        self.assertIn("  tool_result search: 2 errors (seqs 2, 1)",
                      text)
        # Groups newest first: the gpt-5 error (seq 5) before the
        # fetch error (seq 4) before the search errors (seqs 2, 1).
        self.assertLess(text.index("model_call gpt-5"),
                        text.index("tool_result fetch"))
        self.assertLess(text.index("tool_result fetch"),
                        text.index("tool_result search"))
        self.assertIn("leads, not verdicts", text)
        self.assertIn("search", text)  # transcript included too

    def test_prompts_get_summarize_errors_limit(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "search",
                           "result": "error: timeout"}})
        _call(self.server, 3, "blackbox_record",
              {"type": "tool_result",
               "payload": {"tool": "fetch", "result": "error: 404"}})
        _call(self.server, 4, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "error": "rate limited"}})
        response = self.server.handle_message(
            _request(5, "prompts/get",
                     {"name": "summarize_errors",
                      "arguments": {"limit": 1}}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("3 error steps in 3 groups:", text)
        self.assertIn("  model_call gpt-5: 1 error (seqs 2)", text)
        self.assertNotIn("tool_result fetch", text)
        self.assertIn("... and 2 more error steps in 2 more groups",
                      text)

    def test_prompts_get_summarize_errors_clean_session(self):
        self._init()
        self._record_session()
        response = self.server.handle_message(
            _request(6, "prompts/get",
                     {"name": "summarize_errors"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("No error steps recorded yet.", text)

    def test_prompts_get_summarize_errors_empty_session(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "prompts/get",
                     {"name": "summarize_errors"}))
        text = response["result"]["messages"][0]["content"]["text"]
        self.assertIn("No error steps recorded yet.", text)

    def test_prompts_get_summarize_errors_type_filter(self):
        # 'type' narrows to one step type's error steps — the
        # same slice `blackbox errors --type` prints, the
        # blackbox_errors tool's 'type' argument returns and
        # the errors/type/{type} template serves.
        self._init()
        self._seed_error_log()
        text = self._prompt_errors(2, {"type": "tool_result"})
        self.assertIn("3 error steps in 2 groups:", text)
        self.assertIn("  tool_result fetch: 2 errors (seqs 5, 4)",
                      text)
        self.assertIn("  tool_result search: 1 error (seqs 2)", text)
        self.assertNotIn("model_call other-model", text)
        self.assertIn("covers only tool_result steps", text)
        # The transcript is that type's steps too.
        self.assertNotIn("gpt-5", text)
        self.assertNotIn("other-model", text)
        # Agrees with the tool's slice for the same type.
        result = self._errors(3, {"type": "tool_result"})
        self.assertEqual(result["errors"], 3)
        self.assertEqual(result["error_seqs"], [2, 4, 5])
        text = self._prompt_errors(4, {"type": "model_call"})
        self.assertIn("1 error steps in 1 groups:", text)
        self.assertIn("  model_call other-model: 1 error (seqs 6)",
                      text)
        self.assertNotIn("tool_result fetch", text)

    def test_prompts_get_summarize_errors_type_no_errors_and_window(self):
        # A known type with no error steps returns the empty
        # groups, and a window dropping every error does too —
        # the type is checked against the whole session first,
        # like the CLI, the template and the tool.
        self._init()
        self._seed_error_log()
        text = self._prompt_errors(2, {"type": "tool_call"})
        self.assertIn("No error steps recorded yet.", text)
        self.assertIn("covers only tool_call steps", text)
        text = self._prompt_errors(
            3, {"type": "tool_result",
                "until": "2020-01-01T00:00:00Z"})
        self.assertIn("No error steps recorded yet.", text)
        self.assertIn("covers only tool_result steps", text)
        self.assertIn("covers only the steps in the window", text)
        text = self._prompt_errors(
            4, {"type": "model_call", "last": "1h"})
        self.assertIn("1 error steps in 1 groups:", text)

    def test_prompts_get_summarize_errors_type_rejects_bad_arguments(self):
        self._init()
        self._seed_error_log()
        for arguments in ({"type": "bogus"}, {"type": ""},
                          {"type": "summary"}, {"type": 5},
                          {"type": ["tool_result"]}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_errors",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_errors_tool_and_model_filters(self):
        # 'tool' / 'model' narrow to one tool's / model's error
        # steps — the same slice `blackbox errors --tool` /
        # `--model` prints, the blackbox_errors tool's 'tool' /
        # 'model' argument returns and the errors/tool/{tool} /
        # errors/model/{model} template serves.
        self._init()
        self._seed_error_log()
        text = self._prompt_errors(2, {"tool": "fetch"})
        self.assertIn("2 error steps in 1 groups:", text)
        self.assertIn("  tool_result fetch: 2 errors (seqs 5, 4)",
                      text)
        self.assertNotIn("tool_result search", text)
        self.assertNotIn("model_call other-model", text)
        self.assertIn("covers only tool fetch", text)
        # The transcript is that tool's steps too.
        self.assertNotIn("search", text)
        self.assertNotIn("gpt-5", text)
        self.assertNotIn("other-model", text)
        # Agrees with the tool's slice for the same tool.
        result = self._errors(3, {"tool": "fetch"})
        self.assertEqual(result["errors"], 2)
        self.assertEqual(result["error_seqs"], [4, 5])
        text = self._prompt_errors(4, {"model": "other-model"})
        self.assertIn("1 error steps in 1 groups:", text)
        self.assertIn("  model_call other-model: 1 error (seqs 6)",
                      text)
        self.assertNotIn("tool_result fetch", text)
        self.assertIn("covers only model other-model", text)
        self.assertNotIn("fetch", text)
        self.assertNotIn("gpt-5", text)
        result = self._errors(5, {"model": "other-model"})
        self.assertEqual(result["errors"], 1)
        self.assertEqual(result["error_seqs"], [6])

    def test_prompts_get_summarize_errors_tool_model_no_errors_window(self):
        # A known tool/model with no error steps returns the
        # empty groups, and a window dropping every error does
        # too — the name is checked against the whole session
        # first, like the CLI, the templates and the tool.
        self._init()
        self._seed_error_log()
        text = self._prompt_errors(2, {"model": "gpt-5"})
        self.assertIn("No error steps recorded yet.", text)
        self.assertIn("covers only model gpt-5", text)
        text = self._prompt_errors(
            3, {"tool": "fetch",
                "until": "2020-01-01T00:00:00Z"})
        self.assertIn("No error steps recorded yet.", text)
        self.assertIn("covers only tool fetch", text)
        self.assertIn("covers only the steps in the window", text)
        text = self._prompt_errors(
            4, {"tool": "search", "last": "1h"})
        self.assertIn("1 error steps in 1 groups:", text)
        self.assertIn("  tool_result search: 1 error (seqs 2)", text)

    def test_prompts_get_summarize_errors_tool_model_rejects(self):
        self._init()
        self._seed_error_log()
        for arguments in (
                {"tool": "bogus"}, {"model": "bogus"},
                {"tool": ""}, {"model": ""},
                {"tool": 5}, {"model": ["gpt-5"]},
                {"type": "tool_result", "tool": "fetch"},
                {"type": "tool_result", "model": "other-model"},
                {"tool": "fetch", "model": "other-model"},
                {"type": "tool_result", "tool": "fetch",
                 "model": "other-model"}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_errors",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_errors_bad_limit(self):
        self._init()
        for arguments in ({"limit": 0}, {"limit": -1},
                          {"limit": "10"}, {"limit": True}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_errors",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602)

    def _prompt_watch(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_watch",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_watch(self):
        self._init()
        self._seed_query_log()
        # Whole log by default: all three steps, cursor past them.
        text = self._prompt_watch(2, {})
        self.assertIn("covers only one poll", text)
        self.assertIn("Polled after seq -1: 3 records shown of "
                      "3 matched; latest seq 2; next_after_seq 2.",
                      text)
        self.assertIn("gpt-5", text)
        self.assertIn("error: timeout", text)
        # Agrees with the tool's poll for the same cursor.
        result = self._watch(3, {"afterSeq": 0})
        self.assertEqual(result["next_after_seq"], 2)
        text = self._prompt_watch(4, {"after_seq": 0})
        self.assertIn("Polled after seq 0: 2 records shown of "
                      "2 matched", text)
        self.assertNotIn("gpt-5", text)  # seq 0 is behind cursor
        self.assertIn("other-model", text)
        # Bounded: limit leaves more for the next poll.
        text = self._prompt_watch(5, {"limit": 1})
        self.assertIn("1 record shown of 3 matched", text)
        self.assertIn("more matched records were left", text)
        self.assertIn("next_after_seq 0", text)
        self.assertNotIn("other-model", text)

    def test_prompts_get_summarize_watch_filters_and_window(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_watch(2, {"type": "tool_result"})
        self.assertIn("1 record shown of 1 matched", text)
        self.assertIn("type tool_result", text)
        self.assertNotIn("gpt-5", text)
        text = self._prompt_watch(
            3, {"type": ["model_call", "tool_result"],
                "errors_only": True})
        self.assertIn("1 record shown of 1 matched", text)
        self.assertIn("errors only", text)
        text = self._prompt_watch(4, {"model": "GPT-5"})
        self.assertIn("1 record shown of 1 matched", text)
        self.assertIn("model GPT-5", text)
        text = self._prompt_watch(5, {"tool": "search",
                                      "min_tokens": 0})
        self.assertIn("1 record shown of 1 matched", text)
        text = self._prompt_watch(6, {"min_cost": 0.001})
        self.assertIn("1 record shown of 1 matched", text)
        self.assertIn("gpt-5", text)
        # A name not recorded yet is an empty poll, not an error.
        text = self._prompt_watch(7, {"tool": "no-such-tool"})
        self.assertIn("0 records shown of 0 matched", text)
        self.assertIn("No new records matched this poll yet.", text)
        self.assertIn("empty poll", text)
        # Window: from t1 keeps seqs 1-2; last 30m keeps none
        # (steps are an hour old), last 2h keeps all.
        text = self._prompt_watch(8, {"since": self._t1})
        self.assertIn("2 records shown of 2 matched", text)
        self.assertIn("since %s" % self._t1, text)
        self.assertNotIn("gpt-5", text)
        text = self._prompt_watch(9, {"last": "30m"})
        self.assertIn("No new records matched this poll yet.", text)
        text = self._prompt_watch(10, {"last": "2h"})
        self.assertIn("3 records shown of 3 matched", text)

    def test_prompts_get_summarize_watch_empty_and_summary_cursor(self):
        self._init()
        text = self._prompt_watch(2, {})
        self.assertIn("0 records shown of 0 matched; latest seq -1; "
                      "next_after_seq -1.", text)
        self._record_session()
        self.server.close()  # summary record at the end
        text = self._prompt_watch(3, {})
        # The cursor never advances past the summary: it stops at
        # the last step before it.
        self.assertIn("never advances past the summary", text)
        result = self._watch(4, {})
        self.assertIn("next_after_seq %d" % result["next_after_seq"],
                      text)
        self.assertLess(result["next_after_seq"],
                        result["latest_seq"])

    def test_prompts_get_summarize_watch_rejects_bad_arguments(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"after_seq": -2}, {"after_seq": "0"},
                {"after_seq": True}, {"after_seq": 1.5},
                {"limit": 0}, {"limit": 101}, {"limit": "10"},
                {"limit": True},
                {"type": ""}, {"type": []}, {"type": [5]},
                {"type": [""]}, {"type": 5},
                {"model": ""}, {"model": 5},
                {"tool": ""}, {"tool": ["search"]},
                {"errors_only": "true"}, {"errors_only": 1},
                {"min_tokens": "10"}, {"min_tokens": True},
                {"min_cost": "0.01"}, {"min_cost": True},
                {"min_cost": float("nan")},
                {"min_cost": float("inf")},
                {"since": 5}, {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10}, {"since": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_watch",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_query(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_query",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_query(self):
        self._init()
        self._seed_query_log()
        # No filter: every step, footer agreeing with the tool.
        text = self._prompt_query(2, {})
        self.assertIn("covers only the steps matching the query",
                      text)
        self.assertIn("matched: 3 of 3 records, 1590 tokens, "
                      "$0.004900 cost (1 unpriced)", text)
        self.assertIn("gpt-5", text)
        self.assertIn("error: timeout", text)
        result = self._query(3, {})
        self.assertEqual(result["matched"], 3)
        self.assertEqual(result["tokens"], 1590)
        self.assertEqual(result["unpriced"], 1)
        # One type name, like the watch prompt's type argument.
        text = self._prompt_query(4, {"type": "tool_result"})
        self.assertIn("matched: 1 of 3 records, 0 tokens", text)
        self.assertIn("type tool_result", text)
        self.assertNotIn("gpt-5", text)

    def test_prompts_get_summarize_query_filters_and_window(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_query(2, {"model": "GPT-5"})
        self.assertIn("matched: 1 of 3 records, 1540 tokens, "
                      "$0.004900 cost", text)
        self.assertIn("model GPT-5", text)
        self.assertNotIn("other-model", text)
        text = self._prompt_query(
            3, {"type": ["model_call", "tool_result"],
                "errors_only": True})
        self.assertIn("matched: 1 of 3 records", text)
        self.assertIn("errors only", text)
        text = self._prompt_query(4, {"tool": "search",
                                      "min_tokens": 0})
        self.assertIn("matched: 1 of 3 records", text)
        # min_cost never matches the unpriced other-model call.
        text = self._prompt_query(5, {"min_cost": 0.001})
        self.assertIn("matched: 1 of 3 records", text)
        self.assertIn("gpt-5", text)
        self.assertNotIn("other-model", text)
        # A name the session does not have is an empty match.
        text = self._prompt_query(6, {"tool": "no-such-tool"})
        self.assertIn("No steps matched this query.", text)
        self.assertIn("matched: 0 of 3 records, 0 tokens", text)
        self.assertIn("empty match", text)
        # Window: from t1 keeps seqs 1-2; last 30m keeps none
        # (steps are an hour old), last 2h keeps all.
        text = self._prompt_query(7, {"since": self._t1})
        self.assertIn("matched: 2 of 3 records", text)
        self.assertIn("since %s" % self._t1, text)
        self.assertNotIn("gpt-5", text)
        text = self._prompt_query(8, {"last": "30m"})
        self.assertIn("No steps matched this query.", text)
        text = self._prompt_query(9, {"last": "2h"})
        self.assertIn("matched: 3 of 3 records", text)

    def test_prompts_get_summarize_query_summary_only_when_asked(self):
        self._init()
        self._seed_query_log()
        self.server.close()  # summary record at the end
        text = self._prompt_query(2, {})
        self.assertIn("matched: 3 of 3 records", text)
        self.assertIn("excluded unless type lists summary", text)
        text = self._prompt_query(3, {"type": ["summary"]})
        self.assertIn("matched: 1 of 3 records", text)
        result = self._query(4, {"type": ["summary"]})
        self.assertEqual(result["matched"], 1)

    def test_prompts_get_summarize_query_count_only(self):
        self._init()
        self._seed_query_log()
        # count_only lists only the match count, like
        # `blackbox query --count`: no steps, no footer totals.
        text = self._prompt_query(2, {"count_only": True})
        self.assertIn("Only the match count is listed", text)
        self.assertIn("matched: 3", text)
        self.assertNotIn("of 3 records", text)
        self.assertNotIn("error: timeout", text)
        text = self._prompt_query(
            3, {"model": "gpt-5", "count_only": True})
        self.assertIn("matched: 1", text)
        self.assertNotIn("other-model", text)
        # count_only false lists the steps, unchanged.
        text = self._prompt_query(4, {"count_only": False})
        self.assertIn("matched: 3 of 3 records", text)
        # A non-boolean count_only is INVALID_PARAMS.
        for arguments in ({"count_only": "true"},
                          {"count_only": 1}):
            response = self.server.handle_message(
                _request(5, "prompts/get",
                         {"name": "summarize_query",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_query_rejects_bad_arguments(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"type": ""}, {"type": []}, {"type": [5]},
                {"type": [""]}, {"type": 5},
                {"model": ""}, {"model": 5},
                {"tool": ""}, {"tool": ["search"]},
                {"errors_only": "true"}, {"errors_only": 1},
                {"min_tokens": "10"}, {"min_tokens": True},
                {"min_cost": "0.01"}, {"min_cost": True},
                {"min_cost": float("nan")},
                {"min_cost": float("inf")},
                {"since": 5}, {"until": ["2020-01-01T00:00:00Z"]},
                {"last": 10}, {"since": ""},
                {"since": "2026-11-24T01:00:00"},  # no timezone
                {"last": "10x"},
                {"since": "2026-11-24T02:00:00Z",
                 "until": "2026-11-24T01:00:00Z"},  # reversed
                {"last": "10m", "since": "2026-11-24T01:00:00Z"},
                {"last": "10m", "until": "2026-11-24T01:00:00Z"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_query",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_verify(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_verify",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_verify_intact(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_verify(2, {})
        self.assertIn("OK: 3 records, hash chain intact", text)
        self.assertIn('"ok": true', text)
        self.assertIn('"records": 3', text)
        self.assertIn('"first_bad_seq": null', text)
        self.assertIn('"compacted": 0', text)
        self.assertIn("no summary still verifies", text)
        self.assertIn("no transcript", text)
        # Agrees with the tool and the shared verify().
        response = _call(self.server, 3, "blackbox_verify", {})
        self.assertIn("OK: 3 records, hash chain intact",
                      response["result"]["content"][0]["text"])
        self.assertEqual(verify(self.path)["records"], 3)
        # A closed log verifies with its summary counted.
        self.server.close()
        text = self._prompt_verify(4, {})
        self.assertIn("OK: 4 records, hash chain intact", text)

    def test_prompts_get_summarize_verify_empty_log(self):
        self._init()
        text = self._prompt_verify(2, {})
        self.assertIn("OK: 0 records, hash chain intact", text)
        self.assertIn("an empty log verifies with zero records",
                      text)

    def test_prompts_get_summarize_verify_tampered(self):
        # A modified record is a FAIL naming the first bad seq,
        # not a prompt error — and no transcript is needed, so
        # the prompt works on a log too broken to replay.
        self._init()
        self._seed_query_log()
        with open(self.path, encoding="utf-8") as f:
            lines = f.read().splitlines()
        record = json.loads(lines[1])
        record["payload"]["prompt"] = "tampered"
        lines[1] = json.dumps(record)
        with open(self.path, "w", encoding="utf-8") as f:
            f.write("\n".join(lines) + "\n")
        text = self._prompt_verify(2, {})
        self.assertIn("FAIL: hash mismatch at seq 1", text)
        self.assertIn('"ok": false', text)
        self.assertIn('"first_bad_seq": 1', text)
        self.assertIn("records after", text)
        self.assertEqual(verify(self.path)["first_bad_seq"], 1)
        response = _call(self.server, 3, "blackbox_verify", {})
        self.assertTrue(response["result"]["isError"])
        self.assertIn("FAIL: hash mismatch at seq 1",
                      response["result"]["content"][0]["text"])

    def test_prompts_get_summarize_verify_torn_line(self):
        self._init()
        self._seed_query_log()
        with open(self.path, "a", encoding="utf-8") as f:
            f.write('{"seq": 3, "type": "note", "payl')
        text = self._prompt_verify(2, {})
        self.assertIn("FAIL: unparseable line at position 3", text)
        self.assertIn('"first_bad_seq": 3', text)
        self.assertIn("torn write", text)

    def test_prompts_get_summarize_verify_compacted(self):
        self._init()
        self._record_session()
        self.server.close()
        from blackbox.compact import compact_log
        result = compact_log(self.path, keep_n=2)
        self.assertEqual(result["compacted"], 2)
        self.server = MCPServer(self.path, task="mcp test")
        self._init()
        text = self._prompt_verify(2, {})
        self.assertIn("hash chain intact (compacted log: "
                      "2 records removed, checkpoint ", text)
        self.assertIn('"compacted": 2', text)
        self.assertIn("cannot be re-verified", text)
        self.assertEqual(verify(self.path)["compacted"], 2)

    def test_prompts_get_summarize_verify_rejects_arguments(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"focus": "errors"}, {"since": "x"},
                          {"limit": 1}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_verify",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
            self.assertIn("takes no arguments",
                          response["error"]["message"])

    def _prompt_replay(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_replay",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_replay_transcript(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_replay(2, {})
        self.assertIn("model=gpt-5", text)
        self.assertIn("model=other-model", text)
        self.assertIn("search -> error: timeout", text)
        self.assertIn("do not invent steps", text)
        self.assertIn("no summary line means the run never "
                      "closed cleanly", text)
        self.assertIn("transcript only, no verification result",
                      text)
        self.assertNotIn("covers only the steps in the window",
                         text)
        # Agrees with the blackbox_replay tool, line for line.
        response = _call(self.server, 3, "blackbox_replay", {})
        tool_text = response["result"]["content"][0]["text"]
        self.assertTrue(text.endswith(
            "Session transcript:\n" + tool_text))
        # A closed log's summary line totals the whole log.
        self.server.close()
        text = self._prompt_replay(4, {})
        self.assertIn("events: 3", text)

    def test_prompts_get_summarize_replay_empty_log(self):
        self._init()
        text = self._prompt_replay(2, {})
        self.assertIn("An empty transcript means no steps are "
                      "recorded yet, not an error", text)
        self.assertTrue(text.endswith("Session transcript:\n"))

    def test_prompts_get_summarize_replay_window(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_replay(2, {"since": self._t1})
        self.assertIn("covers only the steps in the window "
                      "(since %s)" % self._t1, text)
        self.assertNotIn("model=gpt-5", text)
        self.assertIn("model=other-model", text)
        self.assertIn("search -> error: timeout", text)
        text = self._prompt_replay(
            3, {"since": self._t0, "until": self._t0})
        self.assertIn("model=gpt-5", text)
        self.assertNotIn("other-model", text)
        # Steps an hour old are outside a 10m last window; the
        # empty window is not an error.
        text = self._prompt_replay(4, {"last": "10m"})
        self.assertIn("covers only the steps in the window "
                      "(last 10m)", text)
        self.assertNotIn("model=gpt-5", text)
        self.assertTrue(text.endswith("Session transcript:\n"))

    def test_prompts_get_summarize_replay_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"since": "not-a-time"},
                          {"since": "2026-01-01T00:00:00"},
                          {"since": self._t2, "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "soon"},
                          {"since": 123}, {"until": True},
                          {"last": 10}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_replay",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_session_json(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_session_json",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_session_json_records(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_session_json(2, {})
        self.assertIn('"model": "gpt-5"', text)
        self.assertIn('"model": "other-model"', text)
        self.assertIn('"prev_hash"', text)
        self.assertIn("do not invent steps", text)
        self.assertIn("not truncated", text)
        self.assertIn("never a guessed number", text)
        self.assertIn("records only, no verification result",
                      text)
        self.assertNotIn("covers only the steps in the window",
                         text)
        # Agrees with the blackbox_session_json tool, byte for
        # byte.
        response = _call(self.server, 3,
                         "blackbox_session_json", {})
        tool_text = response["result"]["content"][0]["text"]
        self.assertTrue(text.endswith(
            "Session records:\n" + tool_text))
        # A closed log's summary record totals the whole log.
        self.server.close()
        text = self._prompt_session_json(4, {})
        self.assertIn('"type": "summary"', text)

    def test_prompts_get_summarize_session_json_empty_log(self):
        self._init()
        text = self._prompt_session_json(2, {})
        self.assertIn("An empty list means no records are "
                      "recorded yet, not an error", text)
        self.assertTrue(text.endswith("Session records:\n[]"))

    def test_prompts_get_summarize_session_json_window(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_session_json(2, {"since": self._t1})
        self.assertIn("covers only the steps in the window "
                      "(since %s)" % self._t1, text)
        self.assertNotIn("gpt-5", text)
        self.assertIn("other-model", text)
        text = self._prompt_session_json(
            3, {"since": self._t0, "until": self._t0})
        self.assertIn("gpt-5", text)
        self.assertNotIn("other-model", text)
        # Steps an hour old are outside a 10m last window; the
        # empty window leaves no steps, not an error.
        text = self._prompt_session_json(4, {"last": "10m"})
        self.assertIn("covers only the steps in the window "
                      "(last 10m)", text)
        self.assertNotIn("gpt-5", text)
        self.assertTrue(text.endswith("Session records:\n[]"))
        # Closed, an empty window leaves just the summary
        # (whose cost breakdown still names the whole log's
        # models, but no step record is in the window).
        self.server.close()
        text = self._prompt_session_json(5, {"last": "10m"})
        self.assertIn('"type": "summary"', text)
        self.assertNotIn('"model": "gpt-5"', text)

    def test_prompts_get_summarize_session_json_rejects_bad(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"since": "not-a-time"},
                          {"since": "2026-01-01T00:00:00"},
                          {"since": self._t2, "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "soon"},
                          {"since": 123}, {"until": True},
                          {"last": 10}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_session_json",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_export(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_export",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_export_preview(self):
        self._init()
        self._seed_query_log()
        # An endpoint nothing listens on still previews fine:
        # asking for the prompt posts nothing.
        text = self._prompt_export(
            2, {"endpoint": "http://127.0.0.1:9/v1/traces"})
        self.assertIn("nothing has been posted", text)
        self.assertIn("endpoint http://127.0.0.1:9/v1/traces",
                      text)
        self.assertIn("service_name blackbox", text)
        self.assertIn("max_retries 3", text)
        self.assertIn("timeout 10.0 seconds", text)
        self.assertIn("do not report delivery", text)
        self.assertNotIn("covers only the steps in the window",
                         text)
        # Agrees with the shared export the exporter posts,
        # byte for byte, and with the blackbox_otel tool.
        from blackbox.otel import export_otlp
        expected = json.dumps(export_otlp(self.path), indent=2,
                              sort_keys=True)
        self.assertTrue(text.endswith(
            "Spans that would be exported:\n" + expected))
        response = _call(self.server, 3, "blackbox_otel", {})
        self.assertTrue(text.endswith(
            response["result"]["content"][0]["text"]))

    def test_prompts_get_summarize_export_empty_log(self):
        self._init()
        text = self._prompt_export(2, {})
        self.assertIn("endpoint "
                      "http://localhost:4318/v1/traces", text)
        self.assertIn("An empty spans list means no steps are "
                      "in scope", text)
        self.assertIn('"spans": []', text)

    def test_prompts_get_summarize_export_window_and_settings(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_export(
            2, {"since": self._t1, "causal": True,
                "service_name": "svc", "max_retries": 0,
                "timeout": 2})
        self.assertIn("covers only the steps in the window "
                      "(since %s)" % self._t1, text)
        self.assertIn("Parents are causal", text)
        self.assertIn("service_name svc", text)
        self.assertIn("max_retries 0", text)
        self.assertIn("timeout 2 seconds", text)
        self.assertNotIn("gpt-5", text)
        self.assertIn("other-model", text)
        # Steps an hour old are outside a 10m last window; the
        # empty window would export no spans, not an error.
        text = self._prompt_export(3, {"last": "10m"})
        self.assertIn('"spans": []', text)

    def test_prompts_get_summarize_export_rejects_bad(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {"endpoint": ""}, {"endpoint": "ftp://x/traces"},
                {"endpoint": "localhost:4318"}, {"endpoint": 123},
                {"service_name": ""}, {"service_name": 123},
                {"causal": "yes"}, {"max_retries": -1},
                {"max_retries": 1.5}, {"max_retries": True},
                {"timeout": 0}, {"timeout": -1},
                {"timeout": float("inf")}, {"timeout": "10"},
                {"since": "not-a-time"},
                {"since": "2026-01-01T00:00:00"},
                {"since": self._t2, "until": self._t0},
                {"last": "10m", "since": self._t0},
                {"last": "soon"}, {"since": 123}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_export",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_compact(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_compact",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_compact_preview(self):
        self._init()
        self._seed_query_log()
        with open(self.path, "rb") as f:
            before = f.read()
        text = self._prompt_compact(2, {"keep_n": 1})
        self.assertIn("nothing has been removed", text)
        self.assertIn("keep_n 1", text)
        self.assertIn("do not report a compaction", text)
        self.assertIn('"changed": true', text)
        self.assertIn('"compacted": 2', text)
        self.assertIn('"kept": 1', text)
        self.assertIn('"checkpoint_hash": null', text)
        # Asking removed nothing: the log is byte-identical.
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)
        # Agrees with the shared dry run the tool reports,
        # byte for byte, and with the blackbox_compact tool.
        from blackbox.compact import compact_log
        expected = json.dumps(
            compact_log(self.path, keep_n=1, dry_run=True),
            indent=2, sort_keys=True)
        self.assertTrue(text.endswith(
            "Compaction that would run:\n" + expected))
        response = _call(self.server, 3, "blackbox_compact",
                         {"keepN": 1, "dryRun": True})
        self.assertTrue(text.endswith(
            response["result"]["content"][0]["text"]))

    def test_prompts_get_summarize_compact_both_limits(self):
        self._init()
        self._seed_query_log()
        # Both limits combine (AND), like the tool: keep_days
        # alone would remove nothing (steps are an hour old),
        # keep_n alone removes two, both still removes two —
        # the combined result summarize_retention's separate
        # projections cannot state.
        text = self._prompt_compact(
            2, {"keep_days": 30, "keep_n": 1})
        self.assertIn("keep_days 30, keep_n 1", text)
        self.assertIn("a record must satisfy both", text)
        self.assertIn('"compacted": 2', text)
        # keep_days 0 removes every step already recorded.
        text = self._prompt_compact(3, {"keep_days": 0})
        self.assertIn('"compacted": 3', text)
        self.assertIn('"kept": 0', text)
        # Nothing to remove is a no-change preview.
        text = self._prompt_compact(4, {"keep_n": 100})
        self.assertIn('"changed": false', text)
        self.assertIn('"compacted": 0', text)

    def test_prompts_get_summarize_compact_empty_log(self):
        self._init()
        text = self._prompt_compact(2, {"keep_n": 10})
        self.assertIn("An empty log is a no-change preview",
                      text)
        self.assertIn('"changed": false', text)
        self.assertIn('"kept": 0', text)

    def test_prompts_get_summarize_compact_rejects_bad(self):
        self._init()
        self._seed_query_log()
        with open(self.path, "rb") as f:
            before = f.read()
        for arguments in (
                {}, {"keep_days": -1}, {"keep_days": "30"},
                {"keep_days": True},
                {"keep_days": float("inf")},
                {"keep_days": float("nan")},
                {"keep_n": -1}, {"keep_n": 1.5},
                {"keep_n": True}, {"keep_n": "10"}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_compact",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)

    def _prompt_record(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_record",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_record_preview(self):
        self._init()
        self._seed_query_log()
        with open(self.path, "rb") as f:
            before = f.read()
        arguments = {
            "type": "tool_call",
            "payload": {"tool": "search",
                        "api_key": "sk-secret-value-123456"},
            "tokens": 12,
            # An offset ts is normalised to UTC, like the tool.
            "ts": "2026-11-24T03:00:00+02:00",
            "task": "research", "model": "gpt-5"}
        text = self._prompt_record(2, arguments)
        self.assertIn("nothing has been recorded", text)
        self.assertIn("Record preview: 1 step, task research, "
                      "model gpt-5", text)
        self.assertIn("do not report a step as recorded", text)
        self.assertIn("records below are exact", text)
        # The secret is redacted in the preview, as written.
        self.assertNotIn("sk-secret-value", text)
        self.assertIn("[REDACTED]", text)
        # Asking recorded and renamed nothing.
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)
        self.assertEqual(self.server.recorder.task, "mcp test")
        self.assertIsNone(self.server.recorder.model)
        preview = json.loads(text.split(
            "Records that would be appended:\n", 1)[1])
        self.assertEqual(preview["count"], 1)
        self.assertEqual(preview["task"], "research")
        self.assertEqual(preview["model"], "gpt-5")
        self.assertEqual(preview["would_report"],
                         "recorded step 3 (tool_call)")
        record = preview["records"][0]
        self.assertEqual(record["seq"], 3)
        self.assertEqual(record["ts"], "2026-11-24T01:00:00Z")
        # Recording the same arguments now appends exactly
        # the previewed record and reports would_report.
        response = _call(self.server, 3, "blackbox_record",
                         arguments)
        self.assertEqual(response["result"]["content"][0]["text"],
                         preview["would_report"])
        self.server.close()
        records = load_records(self.path)
        self.assertEqual(records[3], record)
        self.assertEqual(records[-1]["payload"]["task"],
                         "research")
        self.assertTrue(verify(self.path)["ok"])

    def test_prompts_get_summarize_record_bulk_steps(self):
        self._init()
        self._seed_query_log()
        with open(self.path, "rb") as f:
            before = f.read()
        arguments = {"steps": [
            {"type": "model_call", "payload": {"prompt": "hi"},
             "tokens": {"input": 1200, "output": 340},
             "ts": "2026-11-24T01:00:00Z"},
            {"type": "note", "ts": "2026-11-24T01:01:00Z"}],
            "task": "bulk run", "model": "gpt-5"}
        text = self._prompt_record(2, arguments)
        self.assertIn("Record preview: 2 steps, task bulk run, "
                      "model gpt-5", text)
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)
        preview = json.loads(text.split(
            "Records that would be appended:\n", 1)[1])
        self.assertEqual(preview["would_report"],
                         "recorded 2 steps (seqs 3-4)")
        first, second = preview["records"]
        self.assertEqual(second["prev_hash"], first["hash"])
        self.assertEqual(second["payload"], {})
        response = _call(self.server, 3, "blackbox_record",
                         arguments)
        self.assertEqual(response["result"]["content"][0]["text"],
                         preview["would_report"])
        self.server.close()
        records = load_records(self.path)
        self.assertEqual(records[3:5], preview["records"])
        self.assertTrue(verify(self.path)["ok"])

    def test_prompts_get_summarize_record_empty_log_no_ts(self):
        self._init()
        text = self._prompt_record(2, {"type": "note",
                                       "payload": {"text": "hi"}})
        # No ts: stamped at preview time, and the prompt says
        # a later recording would stamp and hash differently.
        self.assertIn("stamped with the time of this preview",
                      text)
        self.assertIn("task mcp test, model None", text)
        preview = json.loads(text.split(
            "Records that would be appended:\n", 1)[1])
        record = preview["records"][0]
        self.assertEqual(record["seq"], 0)
        self.assertEqual(record["prev_hash"], "0" * 64)
        self.assertTrue(record["ts"].endswith("Z"))
        self.assertIsNone(preview["model"])
        # The next real step still takes seq 0.
        response = _call(self.server, 3, "blackbox_record",
                         {"type": "note", "payload": {}})
        self.assertIn("recorded step 0",
                      response["result"]["content"][0]["text"])

    def test_prompts_get_summarize_record_rejects_bad(self):
        self._init()
        self._seed_query_log()
        with open(self.path, "rb") as f:
            before = f.read()
        good = {"type": "note", "payload": {"text": "ok"}}
        for arguments in (
                {}, {"payload": {}},
                {"type": "summary"}, {"type": "checkpoint"},
                {"type": ""}, {"type": 42},
                {"type": "note", "payload": []},
                {"type": "note", "payload": "hi"},
                {"type": "note", "tokens": -1},
                {"type": "note", "tokens": True},
                {"type": "note", "tokens": 1.5},
                {"type": "note", "tokens": {"input": -1}},
                {"type": "note", "ts": "not-a-time"},
                {"type": "note", "ts": "2026-11-24T01:00:00"},
                {"type": "note", "ts": 1763946000},
                dict(good, task=""), dict(good, model=""),
                dict(good, task=42), dict(good, model=True),
                {"steps": []}, {"steps": "note"},
                {"steps": [good, {"type": "summary"}]},
                {"steps": [{"type": "note", "tokens": -1}]},
                {"steps": [good], "type": "note"},
                {"steps": [good], "payload": {}},
                {"steps": [good], "tokens": 1},
                {"steps": [good],
                 "ts": "2026-11-24T01:00:00Z"},
                # A rejected preview renames nothing either.
                {"type": "note", "ts": "bad",
                 "task": "should not stick"}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_record",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)
        self.assertEqual(self.server.recorder.task, "mcp test")

    def test_prompts_get_summarize_record_sqlite_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path)
        try:
            server.handle_message(_request(1, "initialize", {}))
            response = server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_record",
                          "arguments": {
                              "type": "note",
                              "payload": {"text": "one"},
                              "ts": "2026-11-24T01:00:00Z"}}))
            self.assertNotIn("error", response)
            text = (response["result"]["messages"][0]
                    ["content"]["text"])
            self.assertIn('"seq": 0', text)
        finally:
            server.close()
        # Only the summary was written, on close.
        records = load_records(db_path)
        self.assertEqual([r["type"] for r in records],
                         ["summary"])
        self.assertTrue(verify(db_path)["ok"])

    def _prompt_metrics(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_metrics",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_metrics(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_metrics(2, {})
        self.assertIn("blackbox.model_calls", text)
        self.assertIn("gpt-5", text)
        self.assertIn("other-model", text)
        self.assertIn("blackbox.model_cost_usd", text)
        self.assertIn("never a guessed number", text)
        self.assertIn("metrics only, no transcript", text)
        self.assertNotIn("covers only the steps in the window",
                         text)
        # Agrees with the shared export `blackbox metrics` prints.
        from blackbox.otel import export_otlp_metrics
        import json as _json
        expected = _json.dumps(
            export_otlp_metrics(self.path), indent=2,
            sort_keys=True)
        self.assertTrue(text.endswith(
            "Session metrics:\n" + expected))

    def test_prompts_get_summarize_metrics_empty_log(self):
        self._init()
        text = self._prompt_metrics(2, {})
        self.assertIn("An empty metrics list means no ", text)
        self.assertIn('"metrics": []', text)

    def test_prompts_get_summarize_metrics_window(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_metrics(2, {"since": self._t1})
        self.assertIn("covers only the steps in the window "
                      "(since %s)" % self._t1, text)
        self.assertNotIn("gpt-5", text)
        self.assertIn("other-model", text)
        # other-model's plain int tokens are unpriced: no cost.
        self.assertNotIn('"name": "blackbox.model_cost_usd"', text)
        text = self._prompt_metrics(
            3, {"since": self._t0, "until": self._t0})
        self.assertIn("gpt-5", text)
        self.assertNotIn("other-model", text)
        # Steps an hour old are outside a 10m last window; the
        # empty window is not an error.
        text = self._prompt_metrics(4, {"last": "10m"})
        self.assertIn("covers only the steps in the window "
                      "(last 10m)", text)
        self.assertIn('"metrics": []', text)

    def test_prompts_get_summarize_metrics_service_name(self):
        self._init()
        self._seed_query_log()
        # service_name is the CLI's --service-name, not
        # hardcoded: it lands in the resource attributes.
        text = self._prompt_metrics(
            2, {"service_name": "my-agent"})
        self.assertIn('"key": "service.name"', text)
        self.assertIn('"stringValue": "my-agent"', text)
        self.assertNotIn('"stringValue": "blackbox"', text)
        from blackbox.otel import export_otlp_metrics
        import json as _json
        expected = _json.dumps(
            export_otlp_metrics(self.path, "my-agent"),
            indent=2, sort_keys=True)
        self.assertTrue(text.endswith(
            "Session metrics:\n" + expected))

    def test_prompts_get_summarize_metrics_rejects_bad_window(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"since": "not-a-time"},
                          {"since": "2026-01-01T00:00:00"},
                          {"since": self._t2, "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "soon"},
                          {"since": 123}, {"until": True},
                          {"last": 10},
                          {"service_name": ""},
                          {"service_name": 123},
                          {"service_name": True},
                          {"service_name": None}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_metrics",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_otel(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_otel",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_otel(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_otel(2, {})
        self.assertIn('"name": "model_call gpt-5"', text)
        self.assertIn('"name": "tool_result search"', text)
        self.assertIn("do not read a chain parent as causation",
                      text)
        self.assertIn("gap to the next recorded step", text)
        self.assertIn("span export only, no transcript", text)
        self.assertNotIn("covers only the steps in the window",
                         text)
        self.assertNotIn('"key": "blackbox.causal_parent"', text)
        # Agrees with the shared export `blackbox otel` prints.
        from blackbox.otel import export_otlp
        import json as _json
        expected = _json.dumps(export_otlp(self.path), indent=2,
                               sort_keys=True)
        self.assertTrue(text.endswith(
            "Session spans:\n" + expected))

    def test_prompts_get_summarize_otel_causal(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_otel(2, {"causal": True})
        self.assertIn("Parents are causal", text)
        self.assertIn('"key": "blackbox.causal_parent"', text)
        from blackbox.otel import export_otlp
        import json as _json
        expected = _json.dumps(
            export_otlp(self.path, causal=True), indent=2,
            sort_keys=True)
        self.assertTrue(text.endswith(
            "Session spans:\n" + expected))

    def test_prompts_get_summarize_otel_empty_log(self):
        self._init()
        text = self._prompt_otel(2, {})
        self.assertIn("An empty spans list means no ", text)
        self.assertIn('"spans": []', text)

    def test_prompts_get_summarize_otel_window(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_otel(2, {"since": self._t1})
        self.assertIn("covers only the steps in the window "
                      "(since %s)" % self._t1, text)
        self.assertNotIn("model_call gpt-5", text)
        self.assertIn("model_call other-model", text)
        text = self._prompt_otel(
            3, {"since": self._t0, "until": self._t0})
        self.assertIn("model_call gpt-5", text)
        self.assertNotIn("other-model", text)
        # Steps an hour old are outside a 10m last window; the
        # empty window is not an error.
        text = self._prompt_otel(4, {"last": "10m"})
        self.assertIn("covers only the steps in the window "
                      "(last 10m)", text)
        self.assertIn('"spans": []', text)

    def test_prompts_get_summarize_otel_service_name(self):
        self._init()
        self._seed_query_log()
        # service_name is the CLI's --service-name, not
        # hardcoded: it lands in the resource attributes.
        text = self._prompt_otel(2, {"service_name": "my-agent"})
        self.assertIn('"key": "service.name"', text)
        self.assertIn('"stringValue": "my-agent"', text)
        self.assertNotIn('"stringValue": "blackbox"', text)
        from blackbox.otel import export_otlp
        import json as _json
        expected = _json.dumps(
            export_otlp(self.path, "my-agent"), indent=2,
            sort_keys=True)
        self.assertTrue(text.endswith(
            "Session spans:\n" + expected))

    def test_prompts_get_summarize_otel_rejects_bad_args(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"since": "not-a-time"},
                          {"since": "2026-01-01T00:00:00"},
                          {"since": self._t2, "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "soon"},
                          {"since": 123}, {"until": True},
                          {"last": 10}, {"causal": "yes"},
                          {"causal": 1},
                          {"service_name": ""},
                          {"service_name": 123},
                          {"service_name": True},
                          {"service_name": None}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_otel",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_tail_sample(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_tail_sample",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_tail_sample(self):
        self._init()
        self._seed_query_log()
        # The seeded log's steps are a minute apart, so the
        # slow-span trigger keeps the trace whole: every span
        # survives, decision recorded.
        text = self._prompt_tail_sample(2, {})
        self.assertIn('"decision": "kept_all"', text)
        self.assertIn('"reasons": [\n      "slow_span"', text)
        self.assertIn('"name": "model_call gpt-5"', text)
        self.assertIn('"name": "tool_result search"', text)
        self.assertIn("still in the log", text)
        self.assertIn("tail-sampled export only, no transcript",
                      text)
        self.assertNotIn("covers only the steps in the window",
                         text)
        self.assertNotIn('"key": "blackbox.causal_parent"', text)
        # Agrees with the shared export `blackbox tail-sample`
        # prints at keep rate 0.5, seed 0.
        from blackbox.tail_sampling import export_tail_sampled_otlp
        import json as _json
        expected = _json.dumps(
            export_tail_sampled_otlp(self.path, keep_rate=0.5,
                                     seed=0),
            indent=2, sort_keys=True)
        self.assertTrue(text.endswith(
            "Tail-sampled session spans:\n" + expected))

    def test_prompts_get_summarize_tail_sample_causal(self):
        self._init()
        # A boring trace (no trigger): sampled down, and causal
        # closure pulls kept spans' ancestors in.
        rec = self.server.recorder
        for i in range(8):
            rec.record("model_call", {"model": "gpt-5"},
                       tokens={"input": 10, "output": 5})
            rec.record("tool_call", {"tool": "search"})
            rec.record("tool_result",
                       {"tool": "search", "result": "ok"})
        text = self._prompt_tail_sample(2, {"causal": True})
        self.assertIn("Sampling is causal", text)
        self.assertIn('"decision": "sampled"', text)
        self.assertIn('"causal": true', text)
        self.assertIn('"key": "blackbox.causal_parent"', text)
        self.assertIn('"parent_gaps": 0', text)
        from blackbox.tail_sampling import export_tail_sampled_otlp
        import json as _json
        expected = _json.dumps(
            export_tail_sampled_otlp(self.path, keep_rate=0.5,
                                     seed=0, causal=True),
            indent=2, sort_keys=True)
        self.assertTrue(text.endswith(
            "Tail-sampled session spans:\n" + expected))
        # Causal closure keeps at least as many spans as plain.
        plain = export_tail_sampled_otlp(self.path, keep_rate=0.5,
                                         seed=0)
        causal = export_tail_sampled_otlp(self.path, keep_rate=0.5,
                                          seed=0, causal=True)
        self.assertGreaterEqual(
            causal["tail_sampling"]["kept_spans"],
            plain["tail_sampling"]["kept_spans"])

    def test_prompts_get_summarize_tail_sample_empty_log(self):
        self._init()
        text = self._prompt_tail_sample(2, {})
        self.assertIn("An empty spans list means no ", text)
        self.assertIn('"spans": []', text)
        self.assertIn('"total_spans": 0', text)

    def test_prompts_get_summarize_tail_sample_window(self):
        self._init()
        self._seed_query_log()
        # Window from t1 keeps the error, so still kept_all,
        # but the gpt-5 step is outside it.
        text = self._prompt_tail_sample(2, {"since": self._t1})
        self.assertIn("covers only the steps in the window "
                      "(since %s)" % self._t1, text)
        self.assertIn("triggers are judged on the windowed "
                      "steps only", text)
        self.assertNotIn("model_call gpt-5", text)
        self.assertIn("model_call other-model", text)
        self.assertIn('"decision": "kept_all"', text)
        # A window on the boring first step alone: no trigger
        # in scope, so it is sampled (seed 0 drops it), not
        # kept whole by the error outside the window.
        text = self._prompt_tail_sample(
            3, {"since": self._t0, "until": self._t0})
        self.assertIn('"decision": "sampled"', text)
        self.assertIn('"total_spans": 1', text)
        # Steps an hour old are outside a 10m last window; the
        # empty window is not an error.
        text = self._prompt_tail_sample(4, {"last": "10m"})
        self.assertIn("covers only the steps in the window "
                      "(last 10m)", text)
        self.assertIn('"spans": []', text)

    def test_prompts_get_summarize_tail_sample_decision_params(self):
        self._init()
        # A boring trace (no trigger at the defaults): the
        # decision parameters are the CLI's --keep-rate /
        # --seed / --slow-ms / --max-cost-usd, not hardcoded.
        rec = self.server.recorder
        for i in range(8):
            rec.record("model_call", {"model": "gpt-5"},
                       tokens={"input": 10, "output": 5})
            rec.record("tool_call", {"tool": "search"})
            rec.record("tool_result",
                       {"tool": "search", "result": "ok"})
        # Defaults are named, so a quoted summary says which
        # decision it summarises.
        text = self._prompt_tail_sample(2, {})
        self.assertIn("Tail decision parameters: keep_rate 0.5, "
                      "seed 0, slow_ms 5000, max_cost_usd 1.0",
                      text)
        self.assertIn('"decision": "sampled"', text)
        # keep_rate 1 keeps every span of the sampled trace,
        # and the export agrees with the shared export at
        # the same parameters.
        text = self._prompt_tail_sample(
            3, {"keep_rate": 1, "seed": 7,
                "slow_ms": 1000000000, "max_cost_usd": 100})
        self.assertIn("keep_rate 1, seed 7, "
                      "slow_ms 1000000000, max_cost_usd 100",
                      text)
        self.assertIn('"decision": "sampled"', text)
        self.assertIn('"kept_spans": 24', text)
        self.assertIn('"dropped_spans": 0', text)
        from blackbox.tail_sampling import export_tail_sampled_otlp
        import json as _json
        expected = _json.dumps(
            export_tail_sampled_otlp(
                self.path, keep_rate=1, seed=7,
                slow_ms=1000000000, max_cost_usd=100),
            indent=2, sort_keys=True)
        self.assertTrue(text.endswith(
            "Tail-sampled session spans:\n" + expected))
        # A max_cost_usd under the priced total fires the
        # high-cost trigger and keeps the trace whole.
        text = self._prompt_tail_sample(
            4, {"max_cost_usd": 0})
        self.assertIn('"decision": "kept_all"', text)
        self.assertIn('"high_cost"', text)
        self.assertIn('"kept_spans": 24', text)

    def test_prompts_get_summarize_tail_sample_service_name(self):
        self._init()
        self._seed_query_log()
        # service_name is the CLI's --service-name, not
        # hardcoded: it lands in the resource attributes.
        text = self._prompt_tail_sample(
            2, {"service_name": "my-agent"})
        self.assertIn('"key": "service.name"', text)
        self.assertIn('"stringValue": "my-agent"', text)
        self.assertNotIn('"stringValue": "blackbox"', text)
        from blackbox.tail_sampling import export_tail_sampled_otlp
        import json as _json
        expected = _json.dumps(
            export_tail_sampled_otlp(
                self.path, service_name="my-agent",
                keep_rate=0.5, seed=0),
            indent=2, sort_keys=True)
        self.assertTrue(text.endswith(
            "Tail-sampled session spans:\n" + expected))

    def test_prompts_get_summarize_tail_sample_rejects_bad_args(self):
        self._init()
        self._seed_query_log()
        for arguments in ({"since": "not-a-time"},
                          {"since": "2026-01-01T00:00:00"},
                          {"since": self._t2, "until": self._t0},
                          {"last": "10m", "since": self._t0},
                          {"last": "soon"},
                          {"since": 123}, {"until": True},
                          {"last": 10}, {"causal": "yes"},
                          {"causal": 1},
                          {"keep_rate": 0}, {"keep_rate": 1.5},
                          {"keep_rate": "0.5"},
                          {"keep_rate": True},
                          {"keep_rate": float("nan")},
                          {"seed": "0"}, {"seed": 1.5},
                          {"seed": True},
                          {"slow_ms": "5000"},
                          {"slow_ms": float("inf")},
                          {"max_cost_usd": float("nan")},
                          {"max_cost_usd": False},
                          {"service_name": ""},
                          {"service_name": 123},
                          {"service_name": True},
                          {"service_name": None}):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_tail_sample",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def _prompt_span(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_span",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_span_single_step(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_span(2, {"seq": 0})
        self.assertIn("This summary covers step 0", text)
        self.assertIn('"spanId": "0000000000000000"', text)
        self.assertIn('"name": "model_call"', text)
        self.assertIn("blackbox.cost_usd", text)
        self.assertIn('"count": 1', text)
        self.assertIn('"total": 3', text)
        self.assertIn("gap to the next recorded step, not a "
                      "measured execution time", text)
        self.assertIn("do not read a chain parent as causation",
                      text)
        # Agrees with the blackbox_span tool, byte for byte.
        response = _call(self.server, 3, "blackbox_span",
                         {"seq": 0})
        tool_text = response["result"]["content"][0]["text"]
        self.assertTrue(text.endswith(
            "Span window:\n" + tool_text))
        # The unpriced call carries no cost attribute.
        text = self._prompt_span(4, {"seq": 1})
        self.assertIn("other-model", text)
        self.assertNotIn("blackbox.cost_usd", text)
        self.assertIn("never a guessed number", text)

    def test_prompts_get_summarize_span_window_slice_causal(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_span(2, {"seq": 1, "before": 1,
                                     "after": 1})
        self.assertIn("with 1 step(s) before and 1 after it",
                      text)
        self.assertIn('"count": 3', text)
        # A type slice counts neighbours within the slice.
        text = self._prompt_span(3, {"seq": 1, "before": 5,
                                     "type": "model_call"})
        self.assertIn("Only type model_call steps", text)
        self.assertIn('"count": 2', text)
        self.assertIn('"total": 2', text)
        self.assertIn('"type": "model_call"', text)
        self.assertNotIn("search", text)
        # Model and tool slices name themselves too.
        text = self._prompt_span(4, {"seq": 0, "model": "gpt-5"})
        self.assertIn('"total": 1', text)
        self.assertIn('"model": "gpt-5"', text)
        text = self._prompt_span(5, {"seq": 2, "tool": "search"})
        self.assertIn('"tool": "search"', text)
        # Causal parents come from the trace reconstruction.
        self._record_session()
        text = self._prompt_span(6, {"seq": 5, "causal": True})
        self.assertIn("Parents are causal", text)
        self.assertIn("blackbox.causal_parent", text)
        self.assertIn('"causal": true', text)

    def test_prompts_get_summarize_span_time_window(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_span(2, {"seq": 1, "since": self._t1})
        self.assertIn("Only the steps in the window (since %s)"
                      % self._t1, text)
        self.assertIn('"total": 2', text)
        self.assertNotIn("gpt-5", text)
        # A step the window dropped is not in the session, and
        # steps an hour old are outside a 10m last window.
        for arguments in ({"seq": 0, "since": self._t1},
                          {"seq": 0, "last": "10m"},
                          {"seq": 2, "until": self._t1}):
            response = self.server.handle_message(
                _request(3, "prompts/get",
                         {"name": "summarize_span",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_span_rejects_bad_arguments(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {}, {"seq": "0"}, {"seq": True}, {"seq": 0.5},
                {"seq": 99},
                {"seq": 1, "before": -1}, {"seq": 1, "after": True},
                {"seq": 1, "before": 60, "after": 60},
                {"seq": 1, "type": "model_call", "model": "gpt-5"},
                {"seq": 1, "type": "bogus"},
                {"seq": 1, "type": "summary"},
                {"seq": 1, "type": ""},
                {"seq": 0, "model": "GPT-5"},  # exact match only
                {"seq": 2, "tool": "Search"},
                {"seq": 1, "since": "not-a-time"},
                {"seq": 1, "since": "2026-01-01T00:00:00"},
                {"seq": 1, "since": self._t2, "until": self._t0},
                {"seq": 1, "last": "10m", "since": self._t0},
                {"seq": 1, "last": "soon"},
                {"seq": 1, "since": 123},
                {"seq": 1, "causal": "yes"},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_span",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        # The summary record is bookkeeping, not a step.
        self.server.close()
        response = self.server.handle_message(
            _request(3, "prompts/get",
                     {"name": "summarize_span",
                      "arguments": {"seq": 3}}))
        self.assertEqual(response["error"]["code"], -32602)

    def _prompt_show(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_show",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_show_single_record(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_show(2, {"seq": 0})
        self.assertIn("This summary covers record 0", text)
        self.assertIn('"type": "model_call"', text)
        self.assertIn('"model": "gpt-5"', text)
        self.assertIn('"input": 1200', text)
        self.assertIn('"prev_hash":', text)
        self.assertIn('"hash":', text)
        self.assertIn('"count": 1', text)
        self.assertIn('"total": 3', text)
        self.assertIn("not truncated here", text)
        self.assertIn("a redacted value is gone, not hidden", text)
        self.assertIn("not a causal parent", text)
        self.assertIn("does not prove the chain is intact", text)
        self.assertIn("carries no cost, so do not price", text)
        # Agrees with the blackbox_show tool, byte for byte.
        response = _call(self.server, 3, "blackbox_show",
                         {"seq": 0})
        tool_text = response["result"]["content"][0]["text"]
        self.assertTrue(text.endswith(
            "Record window:\n" + tool_text))
        # A plain int token count stays a plain int.
        text = self._prompt_show(4, {"seq": 1})
        self.assertIn('"tokens": 50', text)
        self.assertNotIn("cost_usd", text)

    def test_prompts_get_summarize_show_window_and_slice(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_show(2, {"seq": 1, "before": 1,
                                     "after": 1})
        self.assertIn("with 1 record(s) before and 1 after it",
                      text)
        self.assertIn('"count": 3', text)
        # A type slice counts neighbours within the slice.
        text = self._prompt_show(3, {"seq": 1, "before": 5,
                                     "type": "model_call"})
        self.assertIn("Only type model_call steps", text)
        self.assertIn('"count": 2', text)
        self.assertIn('"total": 2', text)
        self.assertIn('"type": "model_call"', text)
        self.assertNotIn("search", text)
        # Model and tool slices name themselves too.
        text = self._prompt_show(4, {"seq": 0, "model": "gpt-5"})
        self.assertIn('"total": 1', text)
        self.assertIn('"model": "gpt-5"', text)
        text = self._prompt_show(5, {"seq": 2, "tool": "search"})
        self.assertIn('"tool": "search"', text)
        # Unfiltered, the summary record can be shown; a slice
        # never serves it.
        self.server.close()
        text = self._prompt_show(6, {"seq": 3})
        self.assertIn('"type": "summary"', text)
        self.assertIn('"total": 4', text)
        response = self.server.handle_message(
            _request(7, "prompts/get",
                     {"name": "summarize_show",
                      "arguments": {"seq": 3,
                                    "type": "summary"}}))
        self.assertEqual(response["error"]["code"], -32602)

    def test_prompts_get_summarize_show_time_window(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_show(2, {"seq": 1, "since": self._t1})
        self.assertIn("Only the steps in the window (since %s)"
                      % self._t1, text)
        self.assertIn('"total": 2', text)
        self.assertNotIn("gpt-5", text)
        # A step the window dropped is not in the session, and
        # steps an hour old are outside a 10m last window.
        for arguments in ({"seq": 0, "since": self._t1},
                          {"seq": 0, "last": "10m"},
                          {"seq": 2, "until": self._t1}):
            response = self.server.handle_message(
                _request(3, "prompts/get",
                         {"name": "summarize_show",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_show_rejects_bad_arguments(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {}, {"seq": "0"}, {"seq": True}, {"seq": 0.5},
                {"seq": 99},
                {"seq": 1, "before": -1}, {"seq": 1, "after": True},
                {"seq": 1, "before": 60, "after": 60},
                {"seq": 1, "type": "model_call", "model": "gpt-5"},
                {"seq": 1, "type": "bogus"},
                {"seq": 1, "type": "summary"},
                {"seq": 1, "type": ""},
                {"seq": 0, "model": "GPT-5"},  # exact match only
                {"seq": 2, "tool": "Search"},
                {"seq": 1, "since": "not-a-time"},
                {"seq": 1, "since": "2026-01-01T00:00:00"},
                {"seq": 1, "since": self._t2, "until": self._t0},
                {"seq": 1, "last": "10m", "since": self._t0},
                {"seq": 1, "last": "soon"},
                {"seq": 1, "since": 123},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_show",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)


    def _prompt_transcript(self, msg_id, arguments):
        response = self.server.handle_message(
            _request(msg_id, "prompts/get",
                     {"name": "summarize_transcript",
                      "arguments": arguments}))
        self.assertNotIn("error", response)
        return response["result"]["messages"][0]["content"]["text"]

    def test_prompts_get_summarize_transcript_single_line(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_transcript(2, {"seq": 0})
        self.assertIn("This summary covers step 0", text)
        self.assertIn("model_call", text)
        self.assertIn("model=gpt-5", text)
        self.assertIn("prompt: hi", text)
        self.assertIn('"count": 1', text)
        self.assertIn('"total": 3', text)
        self.assertIn("truncated in the line", text)
        self.assertIn("never guess what was cut", text)
        self.assertIn("carries no hash and no cost", text)
        self.assertIn("does not prove the chain is intact", text)
        self.assertNotIn('"prev_hash":', text)
        # Agrees with the blackbox_transcript tool, byte for byte.
        response = _call(self.server, 3, "blackbox_transcript",
                         {"seq": 0})
        tool_text = response["result"]["content"][0]["text"]
        self.assertTrue(text.endswith(
            "Transcript window:\n" + tool_text))

    def test_prompts_get_summarize_transcript_window_and_slice(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_transcript(2, {"seq": 1, "before": 1,
                                           "after": 1})
        self.assertIn("with 1 line(s) before and 1 after it", text)
        self.assertIn('"count": 3', text)
        self.assertIn("error: timeout", text)
        # A type slice counts neighbours within the slice.
        text = self._prompt_transcript(3, {"seq": 1, "before": 5,
                                           "type": "model_call"})
        self.assertIn("Only type model_call steps", text)
        self.assertIn('"count": 2', text)
        self.assertIn('"total": 2', text)
        self.assertNotIn("search", text)
        # Model and tool slices name themselves too.
        text = self._prompt_transcript(4, {"seq": 0,
                                           "model": "gpt-5"})
        self.assertIn('"total": 1', text)
        self.assertIn('"model": "gpt-5"', text)
        text = self._prompt_transcript(5, {"seq": 2,
                                           "tool": "search"})
        self.assertIn('"tool": "search"', text)
        self.assertIn("search -> error: timeout", text)

    def test_prompts_get_summarize_transcript_time_window(self):
        self._init()
        self._seed_query_log()
        text = self._prompt_transcript(2, {"seq": 1,
                                           "since": self._t1})
        self.assertIn("Only the steps in the window (since %s)"
                      % self._t1, text)
        self.assertIn('"total": 2', text)
        self.assertNotIn("gpt-5", text)
        for arguments in ({"seq": 0, "since": self._t1},
                          {"seq": 0, "last": "10m"},
                          {"seq": 2, "until": self._t1}):
            response = self.server.handle_message(
                _request(3, "prompts/get",
                         {"name": "summarize_transcript",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_prompts_get_summarize_transcript_rejects_bad(self):
        self._init()
        self._seed_query_log()
        for arguments in (
                {}, {"seq": "0"}, {"seq": True}, {"seq": 0.5},
                {"seq": 99},
                {"seq": 1, "before": -1}, {"seq": 1, "after": True},
                {"seq": 1, "before": 60, "after": 60},
                {"seq": 1, "type": "model_call", "model": "gpt-5"},
                {"seq": 1, "type": "bogus"},
                {"seq": 1, "type": "summary"},
                {"seq": 1, "type": ""},
                {"seq": 0, "model": "GPT-5"},  # exact match only
                {"seq": 2, "tool": "Search"},
                {"seq": 1, "since": "not-a-time"},
                {"seq": 1, "since": "2026-01-01T00:00:00"},
                {"seq": 1, "since": self._t2, "until": self._t0},
                {"seq": 1, "last": "10m", "since": self._t0},
                {"seq": 1, "last": "soon"},
                {"seq": 1, "since": 123},
        ):
            response = self.server.handle_message(
                _request(2, "prompts/get",
                         {"name": "summarize_transcript",
                          "arguments": arguments}))
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        # The summary record is bookkeeping, not a step: it has
        # no transcript line.
        self.server.close()
        response = self.server.handle_message(
            _request(3, "prompts/get",
                     {"name": "summarize_transcript",
                      "arguments": {"seq": 3}}))
        self.assertEqual(response["error"]["code"], -32602)

    def _seed_trace_log(self):
        """A model call deciding a tool call that then fails."""
        from datetime import timedelta
        base = datetime.now(timezone.utc) - timedelta(hours=1)
        self._t0 = base.isoformat().replace("+00:00", "Z")
        self._t1 = (base + timedelta(minutes=1)).isoformat().replace(
            "+00:00", "Z")
        self._t2 = (base + timedelta(minutes=2)).isoformat().replace(
            "+00:00", "Z")
        rec = self.server.recorder
        rec.record("model_call", {"model": "gpt-5", "prompt": "hi"},
                   tokens={"input": 1200, "output": 340}, ts=self._t0)
        rec.record("tool_call",
                   {"tool": "search", "args": {"query": "mcp"}},
                   ts=self._t1)
        rec.record("tool_result",
                   {"tool": "search", "error": "timeout"},
                   ts=self._t2)

    def _trace_tree(self, msg_id, arguments, server=None):
        response = _call(server or self.server, msg_id,
                         "blackbox_trace_tree", arguments)
        self.assertNotIn("error", response, arguments)
        self.assertFalse(response["result"]["isError"])
        return json.loads(response["result"]["content"][0]["text"])

    def test_trace_tree_tool_matches_resource_and_template(self):
        self._init()
        self._seed_trace_log()
        # The schema advertises seq and the trace filters.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        tool = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_trace_tree")
        self.assertEqual(
            set(tool["inputSchema"]["properties"]),
            {"seq", "type", "model", "tool",
             "since", "until", "last"})
        self.assertNotIn("required", tool["inputSchema"])
        # No seq: the whole causal trace, the same dict the
        # session/trace resource serves.
        result = self._trace_tree(3, {})
        self.assertEqual(result["steps"], 3)
        self.assertEqual(result["roots"], 1)
        self.assertEqual(result["max_depth"], 3)
        self.assertEqual(result["by_type"],
                         {"model_call": 1, "tool_call": 1,
                          "tool_result": 1})
        self.assertEqual(result["error_seqs"], [2])
        node = result["tree"][0]
        self.assertEqual(node["seq"], 0)
        self.assertEqual(node["children"][0]["seq"], 1)
        self.assertEqual(
            node["children"][0]["children"][0]["seq"], 2)
        resource = self.server.handle_message(_request(
            4, "resources/read",
            {"uri": "blackbox://session/trace"}))
        self.assertEqual(
            result, json.loads(
                resource["result"]["contents"][0]["text"]))
        # With seq: just that step's subtree, the same node
        # the trace/{seq} template serves.
        subtree = self._trace_tree(5, {"seq": 1})
        self.assertEqual(subtree["seq"], 1)
        self.assertEqual(subtree["type"], "tool_call")
        self.assertEqual(
            [c["seq"] for c in subtree["children"]], [2])
        resource = self.server.handle_message(_request(
            6, "resources/read",
            {"uri": "blackbox://session/trace/1"}))
        self.assertEqual(
            subtree, json.loads(
                resource["result"]["contents"][0]["text"]))
        # A .db session traces the same way.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp trace tree db")
        try:
            server.handle_message(_request(
                1, "initialize",
                {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            result = self._trace_tree(2, {}, server=server)
            self.assertEqual(result["steps"], 1)
            self.assertEqual(result["tree"][0]["type"],
                             "tool_call")
        finally:
            server.close()

    def test_trace_tree_tool_filters_and_window(self):
        self._init()
        self._seed_trace_log()
        # One slice at a time, links rebuilt among kept steps,
        # like `blackbox trace --type` / `--model` / `--tool`
        # and the trace resource's filters.
        result = self._trace_tree(2, {"type": "tool_call"})
        self.assertEqual(result["steps"], 1)
        self.assertEqual(result["tree"][0]["seq"], 1)
        self.assertEqual(result["tree"][0]["children"], [])
        result = self._trace_tree(3, {"model": "gpt-5"})
        self.assertEqual(result["steps"], 1)
        self.assertEqual(result["tree"][0]["seq"], 0)
        result = self._trace_tree(4, {"tool": "search"})
        self.assertEqual(result["steps"], 2)
        self.assertEqual(result["tree"][0]["seq"], 1)
        self.assertEqual(
            result["tree"][0]["children"][0]["seq"], 2)
        # The subtree is read within the slice too.
        subtree = self._trace_tree(
            5, {"seq": 1, "tool": "search"})
        self.assertEqual(
            [c["seq"] for c in subtree["children"]], [2])
        # A window narrows first: from t1 the model call is
        # gone and the tool call becomes a root.
        result = self._trace_tree(6, {"since": self._t1})
        self.assertEqual(result["steps"], 2)
        self.assertEqual(result["tree"][0]["seq"], 1)
        # A known filter whose steps the window drops is the
        # empty trace, not an error (the name is checked
        # against the whole session first).
        result = self._trace_tree(
            7, {"model": "gpt-5", "since": self._t1})
        self.assertEqual(result["steps"], 0)
        self.assertEqual(result["tree"], [])
        # An empty window is an empty trace, not an error.
        result = self._trace_tree(
            8, {"until": "2020-01-01T00:00:00Z"})
        self.assertEqual(result["steps"], 0)
        self.assertEqual(result["max_depth"], 0)
        # A relative window: the steps are an hour old.
        result = self._trace_tree(9, {"last": "30m"})
        self.assertEqual(result["steps"], 0)
        result = self._trace_tree(10, {"last": "2h"})
        self.assertEqual(result["steps"], 3)

    def test_trace_tree_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_trace_log()
        for arguments in (
                {"seq": True}, {"seq": "1"}, {"seq": 1.5},
                {"seq": 99}, {"seq": -1},
                # A step the window or the filter dropped.
                {"seq": 0, "since": self._t1},
                {"seq": 0, "tool": "search"},
                {"type": ""}, {"type": "summary"},
                {"type": "nope"}, {"model": ""},
                {"model": "nope"}, {"tool": "nope"},
                {"type": "tool_call", "tool": "search"},
                {"model": "gpt-5", "tool": "search"},
                {"type": 123}, {"model": True}, {"tool": ["x"]},
                {"since": "not-a-time"}, {"since": ""},
                {"since": "2026-11-24T11:00:00"},
                {"since": self._t2, "until": self._t0},
                {"last": "10m", "since": self._t0},
                {"last": "10m", "until": self._t0},
                {"last": "10x"},
                {"since": 123}, {"until": True}, {"last": 10},
        ):
            response = _call(self.server, 2,
                             "blackbox_trace_tree", arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)
        # The summary record is bookkeeping, not a step: it
        # has no subtree.
        self.server.close()
        response = _call(self.server, 3, "blackbox_trace_tree",
                         {"seq": 3})
        self.assertEqual(response["error"]["code"], -32602)
        self.assertIn("no step 3", response["error"]["message"])

    def _session_json(self, msg_id, arguments, server=None):
        response = _call(server or self.server, msg_id,
                         "blackbox_session_json", arguments)
        self.assertNotIn("error", response, arguments)
        self.assertFalse(response["result"]["isError"])
        return response["result"]["content"][0]["text"]

    def test_session_json_tool_matches_resource(self):
        self._init()
        self._seed_trace_log()
        # The schema advertises only the replay window.
        response = self.server.handle_message(
            _request(2, "tools/list"))
        tool = next(t for t in response["result"]["tools"]
                    if t["name"] == "blackbox_session_json")
        self.assertEqual(
            set(tool["inputSchema"]["properties"]),
            {"since", "until", "last"})
        self.assertNotIn("required", tool["inputSchema"])
        # The whole raw session, hash chain included — the same
        # text the blackbox://session.json resource serves, so a
        # tools-only client reads exactly what a resources
        # client reads.
        text = self._session_json(3, {})
        resource = self.server.handle_message(_request(
            4, "resources/read",
            {"uri": "blackbox://session.json"}))
        self.assertEqual(
            text, resource["result"]["contents"][0]["text"])
        records = json.loads(text)
        self.assertEqual(records, load_records(self.path))
        self.assertEqual([r["type"] for r in records],
                         ["model_call", "tool_call",
                          "tool_result"])
        self.assertIn("hash", records[0])
        self.assertIn("prev_hash", records[0])
        # A .db session reads the same way.
        db_path = os.path.join(self.tmp.name, "run.db")
        server = MCPServer(db_path, task="mcp session json db")
        try:
            server.handle_message(_request(
                1, "initialize",
                {"protocolVersion": "2024-11-05"}))
            server.recorder.record(
                "tool_call", {"tool": "search",
                              "args": {"query": "mcp"}})
            text = self._session_json(2, {}, server=server)
            resource = server.handle_message(_request(
                3, "resources/read",
                {"uri": "blackbox://session.json"}))
            self.assertEqual(
                text, resource["result"]["contents"][0]["text"])
            self.assertEqual(
                [r["type"] for r in json.loads(text)],
                ["tool_call"])
        finally:
            server.close()

    def test_session_json_tool_window(self):
        self._init()
        self._seed_trace_log()
        # From t1 the model call is outside the window.
        records = json.loads(
            self._session_json(2, {"since": self._t1}))
        self.assertEqual([r["seq"] for r in records], [1, 2])
        records = json.loads(
            self._session_json(3, {"until": self._t1}))
        self.assertEqual([r["seq"] for r in records], [0, 1])
        # The steps are an hour old.
        self.assertEqual(
            json.loads(self._session_json(4, {"last": "30m"})), [])
        records = json.loads(
            self._session_json(5, {"last": "2h"}))
        self.assertEqual(len(records), 3)
        # An empty window is not an error, and once the summary
        # exists it is kept untouched, like the resource: the
        # bookkeeping still describes the whole log.
        self.server.close()
        records = json.loads(self._session_json(
            6, {"since": "2999-01-01T00:00:00Z"}))
        self.assertEqual([r["type"] for r in records], ["summary"])
        self.assertEqual(records[0]["payload"]["events"], 3)
        resource = self.server.handle_message(_request(
            7, "resources/read",
            {"uri": "blackbox://session.json"
                    "?since=2999-01-01T00:00:00Z"}))
        self.assertEqual(
            records, json.loads(
                resource["result"]["contents"][0]["text"]))

    def test_session_json_tool_rejects_bad_arguments(self):
        self._init()
        self._seed_trace_log()
        for arguments in (
                {"since": 123}, {"until": True}, {"last": 10},
                {"since": ""}, {"until": ""}, {"last": ""},
                {"since": "not-a-time"},
                {"since": "2026-11-24T11:00:00"},  # no timezone
                {"since": self._t2, "until": self._t0},  # reversed
                {"last": "10m", "since": self._t0},
                {"last": "10m", "until": self._t0},
                {"last": "10x"},
        ):
            response = _call(self.server, 2,
                             "blackbox_session_json", arguments)
            self.assertEqual(response["error"]["code"], -32602,
                             arguments)

    def test_resources_read_before_initialize_is_rejected(self):
        response = self.server.handle_message(
            _request(1, "resources/read",
                     {"uri": "blackbox://session"}))
        self.assertEqual(response["error"]["code"], -32600)

    def test_unknown_method_is_an_error(self):
        self._init()
        response = self.server.handle_message(
            _request(2, "sampling/createMessage"))
        self.assertEqual(response["error"]["code"], -32601)

    def test_notification_gets_no_reply(self):
        self._init()
        notification = {"jsonrpc": "2.0",
                        "method": "notifications/initialized"}
        self.assertIsNone(self.server.handle_message(notification))

    def test_serve_loop_over_stdio(self):
        lines = [
            _request(1, "initialize", {}),
            {"jsonrpc": "2.0", "method": "notifications/initialized"},
            _request(2, "tools/call", {"name": "blackbox_record",
                                       "arguments": {
                                           "type": "note",
                                           "payload": {"text": "via stdio"}}}),
            _request(3, "tools/call", {"name": "blackbox_verify",
                                       "arguments": {}}),
            "not json at all",
        ]
        stdin = io.StringIO("\n".join(
            l if isinstance(l, str) else json.dumps(l) for l in lines) + "\n")
        stdout = io.StringIO()
        self.server.serve(stdin, stdout)
        responses = [json.loads(line) for line in
                     stdout.getvalue().splitlines()]
        # initialize, record, verify, parse error; the notification
        # gets no reply.
        self.assertEqual(len(responses), 4)
        self.assertEqual(responses[0]["id"], 1)
        self.assertIn("recorded step 0",
                      responses[1]["result"]["content"][0]["text"])
        self.assertIn("hash chain intact",
                      responses[2]["result"]["content"][0]["text"])
        self.assertEqual(responses[3]["error"]["code"], -32700)
        # EOF closed the recorder: a summary record was written.
        self.assertTrue(verify(self.path)["ok"])
        records = load_records(self.path)
        self.assertEqual(records[-1]["type"], "summary")

    def test_recorded_run_verifies_after_close(self):
        self._init()
        _call(self.server, 2, "blackbox_record",
              {"type": "model_call",
               "payload": {"model": "gpt-5", "prompt": "hi"},
               "tokens": {"input": 10, "output": 5}})
        self.server.close()
        result = verify(self.path)
        self.assertTrue(result["ok"], result)


if __name__ == "__main__":
    unittest.main()
