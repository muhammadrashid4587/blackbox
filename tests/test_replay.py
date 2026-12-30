"""Replay: every step appears in order. Diff: changed tool calls are
flagged, token totals are reported."""

import os
import tempfile
import unittest

from blackbox import Recorder
from blackbox.replay import (diff, diff_records, load_records,
                             model_usage, replay, session_diff,
                             session_replay,
                             session_transcript_step)


def _write_run(path, tool="search", query="first", tokens=100):
    with Recorder(path) as rec:
        rec.record("model_call", {"model": "m", "prompt": "plan"}, tokens=50)
        rec.record("tool_call", {"tool": tool, "args": {"query": query}})
        rec.record("tool_result", {"tool": tool, "result": "ok"})
        rec.record("model_call", {"model": "m", "prompt": "summarise"},
                   tokens=tokens)


class ReplayTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")

    def tearDown(self):
        self.tmp.cleanup()

    def test_replay_contains_every_step_in_order(self):
        _write_run(self.path)
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with redirect_stdout(buf):
            records = replay(self.path)
        out = buf.getvalue()
        self.assertEqual(len(records), 5)  # 4 steps + summary
        for needle in ("model_call", "tool_call", "tool_result", "summary",
                       "search", "plan", "summarise"):
            self.assertIn(needle, out)
        self.assertLess(out.index("plan"), out.index("search"))
        self.assertLess(out.index("search"), out.index("summarise"))

    def test_session_transcript_step_returns_one_lines(self):
        _write_run(self.path)
        records = load_records(self.path)
        line = session_transcript_step(records, 1)
        self.assertIn("tool_call", line)
        self.assertIn("search(query=first)", line)
        # The model_call line carries its prompt line, like the
        # transcript does.
        self.assertIn("prompt: plan",
                      session_transcript_step(records, 0))
        self.assertIsNone(session_transcript_step(records, 99))

    def test_diff_flags_changed_tool_call(self):
        path_a = os.path.join(self.tmp.name, "a.jsonl")
        path_b = os.path.join(self.tmp.name, "b.jsonl")
        _write_run(path_a, tool="search", query="first")
        _write_run(path_b, tool="fetch", query="first")
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with redirect_stdout(buf):
            result = diff(path_a, path_b)
        # Both the tool_call (step 1) and its tool_result (step 2) name
        # the tool, so both differ.
        self.assertEqual(result["changed"], [1, 2])
        self.assertEqual(result["added"], [])
        self.assertEqual(result["removed"], [])
        self.assertIn("CHANGED", buf.getvalue())

    def test_diff_identical_runs(self):
        path_a = os.path.join(self.tmp.name, "a.jsonl")
        path_b = os.path.join(self.tmp.name, "b.jsonl")
        _write_run(path_a)
        _write_run(path_b)
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with redirect_stdout(buf):
            result = diff(path_a, path_b)
        self.assertEqual(result["changed"], [])
        self.assertIn("IDENTICAL", buf.getvalue())

    def test_diff_token_totals(self):
        path_a = os.path.join(self.tmp.name, "a.jsonl")
        path_b = os.path.join(self.tmp.name, "b.jsonl")
        _write_run(path_a, tokens=100)
        _write_run(path_b, tokens=250)
        result = diff(path_a, path_b)
        self.assertEqual(result["tokens_a"], 150)
        self.assertEqual(result["tokens_b"], 300)
        self.assertEqual(result["changed"], [3])

    def test_diff_added_step(self):
        path_a = os.path.join(self.tmp.name, "a.jsonl")
        path_b = os.path.join(self.tmp.name, "b.jsonl")
        _write_run(path_a)
        with Recorder(path_b) as rec:
            rec.record("model_call", {"model": "m", "prompt": "plan"}, tokens=50)
            rec.record("tool_call", {"tool": "search", "args": {"query": "first"}})
            rec.record("tool_result", {"tool": "search", "result": "ok"})
            rec.record("model_call", {"model": "m", "prompt": "summarise"},
                       tokens=100)
            rec.record("note", {"text": "extra step"})
        result = diff(path_a, path_b)
        self.assertEqual(result["added"], [4])
        self.assertEqual(result["changed"], [])

    def test_diff_records_finds_without_printing(self):
        # The pure computation behind diff(): same findings, no
        # output, so the MCP prompt can format them itself instead
        # of printing onto the stdio channel.
        path_a = os.path.join(self.tmp.name, "a.jsonl")
        path_b = os.path.join(self.tmp.name, "b.jsonl")
        _write_run(path_a, tool="search", query="first")
        _write_run(path_b, tool="fetch", query="first")
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with redirect_stdout(buf):
            result = diff_records(load_records(path_a),
                                  load_records(path_b))
        self.assertEqual(buf.getvalue(), "")
        self.assertEqual(result["changed"], [1, 2])
        self.assertEqual(result["added"], [])
        self.assertEqual(result["removed"], [])
        self.assertEqual(result["tokens_a"], result["tokens_b"])

    def test_model_usage_splits_priced_tokens(self):
        records = [
            {"type": "model_call", "payload": {"model": "gpt-5"},
             "tokens": {"input": 1200, "output": 340}},
            {"type": "model_call", "payload": {"model": "gpt-5"},
             "tokens": 50},
            {"type": "model_call", "payload": {},
             "tokens": {"input": 10, "output": 5}},
            {"type": "tool_call", "payload": {"tool": "search"},
             "tokens": 99},
        ]
        usage = model_usage(records, default_model="gpt-5-mini")
        self.assertEqual(usage["gpt-5"],
                         {"input_tokens": 1200, "output_tokens": 340,
                          "tokens": 50})
        # No model in the payload falls back to the default model.
        self.assertEqual(usage["gpt-5-mini"],
                         {"input_tokens": 10, "output_tokens": 5,
                          "tokens": 0})
        # Tool calls are not model usage, whatever their tokens say.
        self.assertNotIn("search", usage)

    def test_session_diff_changed_added_per_model_new_error(self):
        # Run A: 4 steps, gpt-5 1300 in + 390 out = $0.005525.
        # Run B: same shape, a different query and an error result
        # at steps 1-2, plus one extra fetch call at the end.
        path_a = os.path.join(self.tmp.name, "a.jsonl")
        path_b = os.path.join(self.tmp.name, "b.jsonl")
        with Recorder(path_a) as rec:
            rec.record("model_call", {"model": "gpt-5",
                                      "prompt": "hi"},
                       tokens={"input": 1200, "output": 340})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "mcp"}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "3 results"})
            rec.record("model_call", {"model": "gpt-5",
                                      "prompt": "again"},
                       tokens={"input": 100, "output": 50})
        with Recorder(path_b) as rec:
            rec.record("model_call", {"model": "gpt-5",
                                      "prompt": "hi"},
                       tokens={"input": 1200, "output": 340})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "other"}})
            rec.record("tool_result", {"tool": "search",
                                       "error": "timed out"})
            rec.record("model_call", {"model": "gpt-5",
                                      "prompt": "again"},
                       tokens={"input": 100, "output": 50})
            rec.record("tool_call", {"tool": "fetch",
                                     "args": {"url":
                                              "https://example.com"}})
        result = session_diff(load_records(path_a),
                              load_records(path_b))
        self.assertEqual(result["run_a"], {"steps": 4, "tokens": 1690})
        self.assertEqual(result["run_b"], {"steps": 5, "tokens": 1690})
        self.assertEqual(result["tokens_diff"], 0)
        self.assertFalse(result["identical"])
        self.assertEqual([c["position"] for c in result["changed"]],
                         [1, 2])
        self.assertEqual(result["changed"][1]["step_a"]["type"],
                         "tool_result")
        self.assertEqual(result["changed"][1]["step_b"]["payload"],
                         {"tool": "search", "error": "timed out"})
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

    def test_session_diff_fixed_error_removed_step_unpriced(self):
        # Run A has an error step and a model call with a plain int
        # token count on an unknown model; run B fixes the error
        # and drops the model call.
        path_a = os.path.join(self.tmp.name, "a.jsonl")
        path_b = os.path.join(self.tmp.name, "b.jsonl")
        with Recorder(path_a) as rec:
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "mcp"}})
            rec.record("tool_result", {"tool": "search",
                                       "error": "upstream 500"})
            rec.record("model_call", {"model": "demo-model",
                                      "prompt": "again"}, tokens=100)
        with Recorder(path_b) as rec:
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "mcp"}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "3 results"})
        result = session_diff(load_records(path_a),
                              load_records(path_b))
        self.assertEqual(result["run_a"], {"steps": 3, "tokens": 100})
        self.assertEqual(result["run_b"], {"steps": 2, "tokens": 0})
        self.assertEqual(result["tokens_diff"], -100)
        self.assertEqual([c["position"] for c in result["changed"]],
                         [1])
        self.assertEqual(result["added"], [])
        self.assertEqual(len(result["removed"]), 1)
        self.assertEqual(result["removed"][0]["type"], "model_call")
        # Unknown model, plain int tokens: counted, never priced.
        demo = result["per_model"]["demo-model"]
        self.assertEqual(demo["tokens_a"], 100)
        self.assertEqual(demo["tokens_b"], 0)
        self.assertEqual(demo["tokens_delta"], -100)
        self.assertIsNone(demo["cost_usd_a"])
        self.assertIsNone(demo["cost_usd_b"])
        self.assertIsNone(demo["cost_usd_delta"])
        self.assertEqual(result["new_errors"], [])
        self.assertEqual(len(result["fixed_errors"]), 1)
        self.assertEqual(result["fixed_errors"][0]["payload"],
                         {"tool": "search", "error": "upstream 500"})
        self.assertEqual(result["errors_a"], 1)
        self.assertEqual(result["errors_b"], 0)

    def test_session_diff_identical_runs(self):
        path_a = os.path.join(self.tmp.name, "a.jsonl")
        path_b = os.path.join(self.tmp.name, "b.jsonl")
        _write_run(path_a)
        _write_run(path_b)
        result = session_diff(load_records(path_a),
                              load_records(path_b))
        self.assertTrue(result["identical"])
        self.assertEqual(result["changed"], [])
        self.assertEqual(result["added"], [])
        self.assertEqual(result["removed"], [])
        self.assertEqual(result["tokens_diff"], 0)
        self.assertEqual(result["new_errors"], [])
        self.assertEqual(result["fixed_errors"], [])

    def test_session_diff_empty_runs(self):
        result = session_diff([], [])
        self.assertTrue(result["identical"])
        self.assertEqual(result["run_a"], {"steps": 0, "tokens": 0})
        self.assertEqual(result["run_b"], {"steps": 0, "tokens": 0})
        self.assertEqual(result["per_model"], {})
        self.assertEqual(result["errors_a"], 0)
        self.assertEqual(result["errors_b"], 0)


def _record(seq, event_type, payload, ts="2026-11-22T10:00:00Z"):
    return {"seq": seq, "ts": ts, "type": event_type, "payload": payload,
            "tokens": None, "prev_hash": "0" * 64, "hash": "0" * 64}


def _demo_records():
    return [
        _record(0, "model_call", {"model": "gpt-5", "prompt": "plan"},
                "2026-11-22T10:00:00Z"),
        _record(1, "tool_call", {"tool": "search", "args": {"q": "x"}},
                "2026-11-22T10:01:00Z"),
        _record(2, "tool_result", {"tool": "search", "result": "ok"},
                "2026-11-22T10:02:00Z"),
        _record(3, "model_call", {"model": "gpt-5",
                                  "prompt": "summarise"},
                "2026-11-22T10:03:00Z"),
        _record(4, "tool_call", {"tool": "fetch", "args": {"url": "u"}},
                "2026-11-22T10:04:00Z"),
        _record(5, "tool_result", {"tool": "fetch", "result": "page"},
                "2026-11-22T10:05:00Z"),
        _record(6, "summary",
                {"events": 6, "total_tokens": 0,
                 "started": "2026-11-22T10:00:00Z",
                 "ended": "2026-11-22T10:06:00Z"},
                "2026-11-22T10:06:00Z"),
    ]


def _write_log(directory, records=None):
    """Write records as a .jsonl log and return its path."""
    import json
    path = os.path.join(directory, "run.jsonl")
    with open(path, "w") as handle:
        for record in records if records is not None else _demo_records():
            handle.write(json.dumps(record) + "\n")
    return path


class ReplayWindowTest(unittest.TestCase):
    def test_since_until_narrows_the_transcript(self):
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                records = replay(path, since="2026-11-22T10:02:00Z",
                                 until="2026-11-22T10:04:00Z")
        # Steps 2-4 only; the summary is bookkeeping about the
        # whole log, so it is kept even though its timestamp is
        # outside the window.
        self.assertEqual(buf.getvalue(),
                         "[2] 2026-11-22T10:02:00Z tool_result  "
                         "search -> ok\n"
                         "[3] 2026-11-22T10:03:00Z model_call  "
                         "model=gpt-5\n"
                         "    prompt: summarise\n"
                         "[4] 2026-11-22T10:04:00Z tool_call  "
                         "fetch(url=u)\n"
                         "[6] 2026-11-22T10:06:00Z summary\n"
                         "    events: 6  tokens: 0  "
                         "2026-11-22T10:00:00Z -> "
                         "2026-11-22T10:06:00Z\n")
        self.assertEqual([r["seq"] for r in records], [2, 3, 4, 6])

    def test_last_keeps_only_recent_steps(self):
        import io
        from contextlib import redirect_stdout
        from datetime import datetime, timezone
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            now = datetime(2026, 11, 22, 10, 6, tzinfo=timezone.utc)
            with redirect_stdout(buf):
                records = replay(path, last="3m", now=now)
        out = buf.getvalue()
        self.assertIn("[3] 2026-11-22T10:03:00Z model_call", out)
        self.assertIn("[4] 2026-11-22T10:04:00Z tool_call", out)
        self.assertIn("[5] 2026-11-22T10:05:00Z tool_result", out)
        self.assertNotIn("[0] ", out)
        self.assertNotIn("[1] ", out)
        self.assertNotIn("[2] ", out)
        self.assertEqual([r["seq"] for r in records], [3, 4, 5, 6])

    def test_step_with_unparseable_timestamp_never_matches(self):
        import io
        from contextlib import redirect_stdout
        records = _demo_records()
        records.insert(3, _record(99, "tool_call", {"tool": "search"},
                                  "not-a-time"))
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d, records)
            with redirect_stdout(buf):
                replay(path, since="2026-11-22T10:00:00Z")
        self.assertNotIn("[99]", buf.getvalue())
        self.assertIn("[5] 2026-11-22T10:05:00Z tool_result", buf.getvalue())

    def test_bad_last_value_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with self.assertRaises(ValueError):
                replay(path, last="soon")

    def test_since_after_until_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with self.assertRaises(ValueError):
                replay(path, since="2026-11-22T10:05:00Z",
                       until="2026-11-22T10:01:00Z")

    def test_last_combined_with_since_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with self.assertRaises(ValueError):
                replay(path, last="10m",
                       since="2026-11-22T10:00:00Z")

    def test_window_works_on_sqlite_store(self):
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "run.db")
            with Recorder(path) as rec:
                rec.record("model_call", {"model": "gpt-5",
                                          "prompt": "plan"},
                           ts="2026-11-22T10:00:00Z")
                rec.record("tool_call", {"tool": "search",
                                         "args": {"q": "x"}},
                           ts="2026-11-22T10:01:00Z")
                rec.record("tool_result", {"tool": "search",
                                           "result": "ok"},
                           ts="2026-11-22T10:02:00Z")
            with redirect_stdout(buf):
                records = replay(path, since="2026-11-22T10:01:00Z")
        out = buf.getvalue()
        self.assertNotIn("plan", out)
        self.assertIn("search", out)
        self.assertEqual([r["seq"] for r in records], [1, 2, 3])

    def test_cli_replay_window_and_bad_window_exit_code(self):
        import io
        from contextlib import redirect_stdout
        from blackbox.__main__ import main
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                self.assertEqual(main(["replay", path,
                                       "--since", "2026-11-22T10:02:00Z",
                                       "--until", "2026-11-22T10:04:00Z"]),
                                 0)
            out = buf.getvalue()
            self.assertIn("[2] 2026-11-22T10:02:00Z tool_result", out)
            self.assertIn("[4] 2026-11-22T10:04:00Z tool_call", out)
            self.assertNotIn("[0] ", out)
            self.assertNotIn("[5] ", out)
            self.assertEqual(main(["replay", path, "--last", "soon"]), 2)
            self.assertEqual(main(["replay", path, "--last", "10m",
                                   "--since", "2026-11-22T10:00:00Z"]), 2)
            self.assertEqual(main(["replay", path,
                                   "--since", "2026-11-22T10:05:00Z",
                                   "--until", "2026-11-22T10:01:00Z"]), 2)


def _write_named(directory, name, records):
    """Write records as a named .jsonl log and return its path."""
    import json
    path = os.path.join(directory, name)
    with open(path, "w") as handle:
        for record in records:
            handle.write(json.dumps(record) + "\n")
    return path


def _changed_records(seq, payload):
    """The demo records with one step's payload replaced."""
    records = _demo_records()
    records[seq] = _record(seq, records[seq]["type"], payload,
                           records[seq]["ts"])
    return records


class DiffWindowTest(unittest.TestCase):
    def test_since_until_hides_change_outside_window(self):
        import io
        from contextlib import redirect_stdout
        # Run B changes only the first step, at 10:00, outside the
        # 10:02-10:04 window — inside the window the runs match.
        records_b = _changed_records(
            0, {"model": "gpt-5", "prompt": "different plan"})
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", records_b)
            with redirect_stdout(buf):
                findings = diff(path_a, path_b,
                                since="2026-11-22T10:02:00Z",
                                until="2026-11-22T10:04:00Z")
        self.assertEqual(findings["changed"], [])
        self.assertEqual(findings["added"], [])
        self.assertEqual(findings["removed"], [])
        self.assertIn("IDENTICAL", buf.getvalue())
        # Without the window the same two runs do differ.
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", records_b)
            with redirect_stdout(io.StringIO()):
                findings = diff(path_a, path_b)
        self.assertEqual(findings["changed"], [0])

    def test_since_until_flags_change_inside_window(self):
        import io
        from contextlib import redirect_stdout
        # Run B changes the step at 10:03, inside the window: it is
        # the second step of the windowed runs (seqs 2, 3, 4).
        records_b = _changed_records(
            3, {"model": "gpt-5", "prompt": "different summary"})
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", records_b)
            with redirect_stdout(buf):
                findings = diff(path_a, path_b,
                                since="2026-11-22T10:02:00Z",
                                until="2026-11-22T10:04:00Z")
        self.assertEqual(findings["changed"], [1])
        self.assertIn("CHANGED step 1:", buf.getvalue())
        # The token totals count the windowed steps only: run B's
        # changed step carries no tokens, same as run A's.
        self.assertEqual(findings["tokens_a"], findings["tokens_b"])

    def test_last_keeps_only_recent_steps(self):
        import io
        from contextlib import redirect_stdout
        from datetime import datetime, timezone
        # Run B changes the step at 10:01, outside the last 3m.
        records_b = _changed_records(
            1, {"tool": "search", "args": {"q": "other"}})
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", records_b)
            now = datetime(2026, 11, 22, 10, 6, tzinfo=timezone.utc)
            with redirect_stdout(buf):
                findings = diff(path_a, path_b, last="3m", now=now)
        self.assertEqual(findings["changed"], [])
        self.assertIn("IDENTICAL", buf.getvalue())

    def test_bad_last_value_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", _demo_records())
            with self.assertRaises(ValueError):
                diff(path_a, path_b, last="soon")

    def test_since_after_until_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", _demo_records())
            with self.assertRaises(ValueError):
                diff(path_a, path_b,
                     since="2026-11-22T10:05:00Z",
                     until="2026-11-22T10:01:00Z")

    def test_last_combined_with_since_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", _demo_records())
            with self.assertRaises(ValueError):
                diff(path_a, path_b, last="10m",
                     since="2026-11-22T10:00:00Z")

    def test_step_with_unparseable_timestamp_never_matches(self):
        import io
        from contextlib import redirect_stdout
        # Both runs carry a step with an unparseable timestamp, with
        # different payloads — it is dropped from both, so the runs
        # still compare identical.
        bad_a = _record(99, "tool_call", {"tool": "search"}, "not-a-time")
        bad_b = _record(99, "tool_call", {"tool": "other"}, "not-a-time")
        records_a = _demo_records()
        records_a.insert(3, bad_a)
        records_b = _demo_records()
        records_b.insert(3, bad_b)
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_named(d, "run-a.jsonl", records_a)
            path_b = _write_named(d, "run-b.jsonl", records_b)
            with redirect_stdout(buf):
                findings = diff(path_a, path_b,
                                since="2026-11-22T10:00:00Z")
        self.assertEqual(findings["changed"], [])
        self.assertNotIn("[99]", buf.getvalue())

    def test_checkpoint_kept_outside_window(self):
        import io
        from contextlib import redirect_stdout
        # An identical checkpoint at 10:00, outside the window, is
        # kept in both runs — it still compares equal and does not
        # shift the windowed steps out of alignment.
        checkpoint = _record(7, "checkpoint",
                             {"compacted_count": 2,
                              "head_hash": "a" * 64,
                              "kept_count": 5}, "2026-11-22T10:00:00Z")
        records_a = _demo_records() + [checkpoint]
        records_b = _changed_records(
            3, {"model": "gpt-5", "prompt": "different summary"})
        records_b = records_b + [checkpoint]
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_named(d, "run-a.jsonl", records_a)
            path_b = _write_named(d, "run-b.jsonl", records_b)
            with redirect_stdout(buf):
                findings = diff(path_a, path_b,
                                since="2026-11-22T10:02:00Z",
                                until="2026-11-22T10:04:00Z")
        # Windowed steps are seqs 2, 3, 4 plus the kept checkpoint;
        # the changed step is still the second windowed step.
        self.assertEqual(findings["changed"], [1])

    def test_window_works_on_sqlite_store(self):
        import io
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = os.path.join(d, "run-a.db")
            path_b = os.path.join(d, "run-b.db")
            with Recorder(path_a) as rec:
                rec.record("model_call", {"model": "gpt-5",
                                          "prompt": "plan"},
                           ts="2026-11-22T10:00:00Z")
                rec.record("tool_call", {"tool": "search",
                                         "args": {"q": "x"}},
                           ts="2026-11-22T10:01:00Z")
                rec.record("tool_result", {"tool": "search",
                                           "result": "ok"},
                           ts="2026-11-22T10:02:00Z")
            with Recorder(path_b) as rec:
                rec.record("model_call", {"model": "gpt-5",
                                          "prompt": "plan"},
                           ts="2026-11-22T10:00:00Z")
                rec.record("tool_call", {"tool": "search",
                                         "args": {"q": "y"}},
                           ts="2026-11-22T10:01:00Z")
                rec.record("tool_result", {"tool": "search",
                                           "result": "ok"},
                           ts="2026-11-22T10:02:00Z")
            # The only difference is at 10:01, outside the window.
            with redirect_stdout(buf):
                findings = diff(path_a, path_b,
                                since="2026-11-22T10:02:00Z")
        self.assertEqual(findings["changed"], [])
        self.assertIn("IDENTICAL", buf.getvalue())

    def test_cli_diff_window_and_bad_window_exit_code(self):
        import io
        from contextlib import redirect_stdout
        from blackbox.__main__ import main
        records_b = _changed_records(
            0, {"model": "gpt-5", "prompt": "different plan"})
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", records_b)
            with redirect_stdout(buf):
                self.assertEqual(main(["diff", path_a, path_b,
                                       "--since", "2026-11-22T10:02:00Z",
                                       "--until", "2026-11-22T10:04:00Z"]),
                                 0)
            self.assertIn("IDENTICAL", buf.getvalue())
            self.assertEqual(main(["diff", path_a, path_b,
                                   "--last", "soon"]), 2)
            self.assertEqual(main(["diff", path_a, path_b,
                                   "--last", "10m",
                                   "--since", "2026-11-22T10:00:00Z"]), 2)
            self.assertEqual(main(["diff", path_a, path_b,
                                   "--since", "2026-11-22T10:05:00Z",
                                   "--until", "2026-11-22T10:01:00Z"]), 2)
            self.assertEqual(main(["diff", path_a, path_b,
                                   "--since", "not-a-time"]), 2)


class DiffJsonTest(unittest.TestCase):
    """`blackbox diff --json`: the session_diff the MCP tool,
    resource and prompt had, from the shell."""

    def test_cli_diff_json_matches_session_diff(self):
        import io
        import json
        from contextlib import redirect_stdout
        from blackbox.__main__ import main
        records_b = _changed_records(
            1, {"tool": "search", "args": {"q": "y"}})
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", records_b)
            with redirect_stdout(buf):
                self.assertEqual(
                    main(["diff", path_a, path_b, "--json"]), 0)
            expected = session_diff(load_records(path_a),
                                    load_records(path_b))
        self.assertEqual(json.loads(buf.getvalue()), expected)
        self.assertFalse(expected["identical"])
        self.assertEqual([c["position"] for c in expected["changed"]],
                         [1])

    def test_diff_as_json_returns_the_dict_it_prints(self):
        import io
        import json
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", _demo_records())
            with redirect_stdout(buf):
                result = diff(path_a, path_b, as_json=True)
        self.assertEqual(json.loads(buf.getvalue()), result)
        self.assertTrue(result["identical"])

    def test_cli_diff_json_window_and_bad_window_exit_code(self):
        import io
        import json
        from contextlib import redirect_stdout
        from blackbox.__main__ import main
        records_b = _changed_records(
            0, {"model": "gpt-5", "prompt": "different plan"})
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = _write_log(d)
            path_b = _write_named(d, "run-b.jsonl", records_b)
            # The only difference is at 10:00, outside the window.
            with redirect_stdout(buf):
                self.assertEqual(
                    main(["diff", path_a, path_b, "--json",
                          "--since", "2026-11-22T10:02:00Z",
                          "--until", "2026-11-22T10:04:00Z"]), 0)
            self.assertTrue(json.loads(buf.getvalue())["identical"])
            self.assertEqual(main(["diff", path_a, path_b, "--json",
                                   "--last", "soon"]), 2)
            self.assertEqual(main(["diff", path_a, path_b, "--json",
                                   "--since", "2026-11-22T10:05:00Z",
                                   "--until", "2026-11-22T10:01:00Z"]),
                             2)

    def test_cli_diff_json_works_on_sqlite_store(self):
        import io
        import json
        from contextlib import redirect_stdout
        from blackbox.__main__ import main
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path_a = os.path.join(d, "run-a.db")
            path_b = os.path.join(d, "run-b.db")
            for path, query in ((path_a, "x"), (path_b, "y")):
                with Recorder(path) as rec:
                    rec.record("tool_call",
                               {"tool": "search", "args": {"q": query}},
                               ts="2026-11-22T10:01:00Z")
            with redirect_stdout(buf):
                self.assertEqual(
                    main(["diff", path_a, path_b, "--json"]), 0)
        result = json.loads(buf.getvalue())
        self.assertFalse(result["identical"])
        self.assertEqual([c["position"] for c in result["changed"]],
                         [0])


class ReplayJsonTest(unittest.TestCase):
    """`blackbox replay --json`: the session_replay transcript the
    MCP tool, resource and prompt had, from the shell."""

    def test_cli_replay_json_matches_session_replay(self):
        import io
        import json
        from contextlib import redirect_stdout
        from blackbox.__main__ import main
        buf = io.StringIO()
        text_buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                self.assertEqual(main(["replay", path, "--json"]), 0)
            with redirect_stdout(text_buf):
                replay(path)
            expected = session_replay(load_records(path))
        result = json.loads(buf.getvalue())
        self.assertEqual(result, expected)
        self.assertEqual(result["count"], len(result["lines"]))
        self.assertEqual([entry["seq"] for entry in result["lines"]],
                         list(range(result["count"])))
        # The transcript field is the text replay, byte for byte
        # apart from the trailing newline print adds.
        self.assertEqual(result["transcript"] + "\n",
                         text_buf.getvalue())

    def test_replay_as_json_returns_the_dict_it_prints(self):
        import io
        import json
        from contextlib import redirect_stdout
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                result = replay(path, as_json=True)
        self.assertEqual(json.loads(buf.getvalue()), result)
        self.assertIn("search(q=x)", result["transcript"])

    def test_cli_replay_json_window_and_bad_window_exit_code(self):
        import io
        import json
        from contextlib import redirect_stderr, redirect_stdout
        from blackbox.__main__ import main
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                self.assertEqual(
                    main(["replay", path, "--json",
                          "--since", "2026-11-22T10:02:00Z",
                          "--until", "2026-11-22T10:04:00Z"]), 0)
            result = json.loads(buf.getvalue())
            # Steps 2-4 plus the summary, kept untouched.
            self.assertEqual([entry["seq"]
                              for entry in result["lines"]],
                             [2, 3, 4, 6])
            self.assertEqual(result["count"], 4)
            err = io.StringIO()
            with redirect_stderr(err):
                self.assertEqual(main(["replay", path, "--json",
                                       "--last", "soon"]), 2)
                self.assertEqual(
                    main(["replay", path, "--json",
                          "--since", "2026-11-22T10:05:00Z",
                          "--until", "2026-11-22T10:01:00Z"]), 2)

    def test_cli_replay_json_works_on_sqlite_store(self):
        import io
        import json
        from contextlib import redirect_stdout
        from blackbox.__main__ import main
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "run.db")
            with Recorder(path) as rec:
                rec.record("tool_call",
                           {"tool": "search", "args": {"q": "x"}},
                           ts="2026-11-22T10:01:00Z")
            with redirect_stdout(buf):
                self.assertEqual(main(["replay", path, "--json"]), 0)
            expected = session_replay(load_records(path))
        result = json.loads(buf.getvalue())
        self.assertEqual(result, expected)
        self.assertIn("search(q=x)", result["transcript"])

    def test_session_replay_empty_is_empty_transcript(self):
        self.assertEqual(session_replay([]),
                         {"count": 0, "lines": [], "transcript": ""})


if __name__ == "__main__":
    unittest.main()
