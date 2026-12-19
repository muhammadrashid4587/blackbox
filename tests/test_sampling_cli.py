"""Sampling decision CLI: `blackbox sampling` prints the same
tail-sampling decision the blackbox_sampling MCP tool returns,
through the shared session_sampling in tail_sampling.py."""

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone

from blackbox import Recorder
from blackbox.__main__ import main
from blackbox.replay import load_records
from blackbox.tail_sampling import (format_sampling, sampling_log,
                                    session_sampling)


def _record(seq, event_type, payload, ts, tokens=None):
    return {"seq": seq, "ts": ts, "type": event_type,
            "payload": payload, "tokens": tokens,
            "prev_hash": "0" * 64, "hash": "0" * 64}


class SessionSamplingTest(unittest.TestCase):
    def setUp(self):
        # One second apart: no slow span, no error, priced cost
        # far under $1 — a boring trace, sampled at keep rate 0.5.
        self.records = [
            _record(0, "model_call", {"model": "gpt-5"},
                    "2026-11-22T10:00:00Z",
                    tokens={"input": 100, "output": 20}),
            _record(1, "tool_call", {"tool": "search", "args": {}},
                    "2026-11-22T10:00:01Z"),
            _record(2, "tool_result",
                    {"tool": "search", "result": "ok"},
                    "2026-11-22T10:00:02Z"),
            _record(3, "tool_call", {"tool": "fetch", "args": {}},
                    "2026-11-22T10:00:03Z"),
            _record(4, "summary", {"events": 4},
                    "2026-11-22T10:00:04Z"),
        ]

    def test_sampled_decision_shape_and_breakdown(self):
        decision = session_sampling(self.records)
        self.assertEqual(decision["decision"], "sampled")
        self.assertEqual(decision["reasons"], [])
        self.assertEqual(decision["total_spans"], 4)
        self.assertEqual(decision["seed"], 0)
        self.assertEqual(
            sorted(decision["kept_seqs"]
                   + decision["dropped_seqs"]), [0, 1, 2, 3])
        self.assertEqual(
            sum(decision["dropped_by_label"].values()),
            decision["dropped_spans"])
        self.assertIsNotNone(decision["total_cost_usd"])
        # Reproducible: the same seed decides the same way.
        self.assertEqual(decision,
                         session_sampling(self.records))

    def test_error_keeps_all_and_format_lines(self):
        records = self.records + [
            _record(4, "tool_result",
                    {"tool": "fetch", "error": "boom"},
                    "2026-11-22T10:00:04Z"),
            _record(5, "summary", {"events": 5},
                    "2026-11-22T10:00:05Z"),
        ]
        decision = session_sampling(records)
        self.assertEqual(decision["decision"], "kept_all")
        self.assertEqual(decision["reasons"], ["error"])
        self.assertEqual(decision["dropped_seqs"], [])
        lines = format_sampling(decision)
        self.assertIn("Decision: kept_all", lines)
        self.assertIn("Nothing sampled out", lines)

    def test_empty_is_zeroed_and_says_so(self):
        decision = session_sampling([])
        self.assertEqual(decision["total_spans"], 0)
        self.assertEqual(format_sampling(decision),
                         "No steps recorded yet.")

    def test_bad_parameters_raise_even_when_empty(self):
        for kwargs in ({"keep_rate": 0}, {"keep_rate": 1.5},
                       {"keep_rate": float("nan")},
                       {"seed": 1.5}, {"seed": True},
                       {"slow_ms": float("inf")},
                       {"max_cost_usd": float("nan")}):
            with self.assertRaises(ValueError, msg=kwargs):
                session_sampling([], **kwargs)


class SamplingCliTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        with Recorder(self.path, task="sampling cli") as rec:
            rec.record("model_call", {"model": "gpt-5"},
                       tokens={"input": 100, "output": 20},
                       ts="2026-11-22T10:00:00Z")
            rec.record("tool_call", {"tool": "search", "args": {}},
                       ts="2026-11-22T10:00:01Z")
            rec.record("tool_result",
                       {"tool": "search", "result": "ok"},
                       ts="2026-11-22T10:00:02Z")
            rec.record("tool_result",
                       {"tool": "fetch", "error": "boom"},
                       ts="2026-11-22T10:00:03Z")

    def _run(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(argv)
        return code, out.getvalue(), err.getvalue()

    def test_cli_report_lines(self):
        code, out, _ = self._run(["sampling", self.path])
        self.assertEqual(code, 0)
        self.assertIn("Decision: kept_all", out)
        self.assertIn("Kept 4 of 4 spans, 0 sampled out", out)

    def test_cli_json_matches_shared_decision(self):
        code, out, _ = self._run(["sampling", self.path, "--json"])
        self.assertEqual(code, 0)
        self.assertEqual(
            json.loads(out),
            session_sampling(load_records(self.path)))

    def test_cli_window_judges_triggers_on_windowed_steps(self):
        # The error step is outside the window, so the windowed
        # decision is sampled, not kept_all. The slow threshold
        # is raised because the kept summary record's timestamp
        # (the real close time) times the last windowed step.
        code, out, _ = self._run(
            ["sampling", self.path, "--json",
             "--slow-ms", "999999999999",
             "--until", "2026-11-22T10:00:02Z"])
        self.assertEqual(code, 0)
        data = json.loads(out)
        self.assertEqual(data["decision"], "sampled")
        self.assertEqual(data["total_spans"], 3)

    def test_cli_decision_parameters(self):
        code, out, _ = self._run(
            ["sampling", self.path, "--json",
             "--keep-rate", "1", "--seed", "7",
             "--slow-ms", "60000", "--max-cost-usd", "2.5",
             "--since", "2026-11-22T10:00:00Z",
             "--until", "2026-11-22T10:00:02Z"])
        self.assertEqual(code, 0)
        data = json.loads(out)
        self.assertEqual(data["keep_rate"], 1.0)
        self.assertEqual(data["seed"], 7)
        self.assertEqual(data["slow_ms"], 60000.0)
        self.assertEqual(data["max_cost_usd"], 2.5)
        self.assertEqual(data["kept_spans"], 3)
        self.assertEqual(data["dropped_spans"], 0)

    def test_cli_bad_parameters_and_window_are_exit_2(self):
        for argv in (["sampling", self.path, "--keep-rate", "0"],
                     ["sampling", self.path, "--keep-rate", "nan"],
                     ["sampling", self.path, "--slow-ms", "inf"],
                     ["sampling", self.path, "--since", "nope"],
                     ["sampling", self.path, "--last", "10m",
                      "--since", "2026-11-22T10:00:00Z"],
                     ["sampling", self.path,
                      "--since", "2026-11-22T11:00:00Z",
                      "--until", "2026-11-22T10:00:00Z"]):
            code, _, err = self._run(argv)
            self.assertEqual(code, 2, argv)
            self.assertIn("sampling:", err)

    def test_sampling_log_last_window_and_db_store(self):
        out = io.StringIO()
        with redirect_stdout(out):
            decision = sampling_log(
                self.path, last="2s",
                now=datetime(2026, 11, 22, 10, 0, 3,
                             tzinfo=timezone.utc))
        # Steps at :01, :02, :03 are in the window; the error
        # keeps them all.
        self.assertEqual(decision["total_spans"], 3)
        self.assertEqual(decision["decision"], "kept_all")
        self.assertIn("Decision: kept_all", out.getvalue())
        db_path = os.path.join(self.tmp.name, "run.db")
        with Recorder(db_path, task="sampling db") as rec:
            rec.record("tool_call", {"tool": "fetch", "args": {}},
                       ts="2026-11-22T10:00:00Z")
        code, out, _ = self._run(["sampling", db_path, "--json"])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out)["total_spans"], 1)


if __name__ == "__main__":
    unittest.main()
