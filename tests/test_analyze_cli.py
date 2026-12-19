"""Analysis bundle CLI: `blackbox analyze` prints the same bundle
the blackbox_analyze MCP tool returns, through the shared
session_analyze in analyze.py."""

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone

from blackbox import Recorder
from blackbox.__main__ import main
from blackbox.analyze import analyze_log, format_analyze, session_analyze


class AnalyzeCliTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        with Recorder(self.path, task="analyze cli") as rec:
            rec.record("model_call", {"model": "gpt-5"},
                       tokens={"input": 100, "output": 20},
                       ts="2026-11-22T10:00:00Z")
            rec.record("tool_call", {"tool": "search", "args": {}},
                       ts="2026-11-22T10:00:01Z")
            rec.record("tool_result",
                       {"tool": "search", "result": "ok"},
                       ts="2026-11-22T10:00:02Z")

    def _run(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(argv)
        return code, out.getvalue(), err.getvalue()

    def test_bundle_shape_and_focus_lines(self):
        bundle = session_analyze(self.path)
        self.assertIsNone(bundle["focus"])
        self.assertIsNone(bundle["focus_line"])
        self.assertEqual(bundle["window"],
                         {"since": None, "until": None, "last": None})
        self.assertIn("[0]", bundle["transcript"])
        self.assertIn("search", bundle["transcript"])
        self.assertTrue(bundle["verification"]["ok"])
        # Known focus gets its canned line; anything else a plain
        # one; an empty focus is no focus, like the MCP tool.
        known = session_analyze(self.path, focus="errors")
        self.assertIn("Pay special attention to steps that look "
                      "like errors", known["focus_line"])
        other = session_analyze(self.path, focus="latency")
        self.assertEqual(other["focus_line"], "Focus on: latency.")
        empty = session_analyze(self.path, focus="")
        self.assertIsNone(empty["focus"])
        self.assertIsNone(empty["focus_line"])

    def test_cli_report_lines(self):
        code, out, _ = self._run(
            ["analyze", self.path, "--focus", "cost"])
        self.assertEqual(code, 0)
        self.assertIn("Pay special attention to cost", out)
        self.assertIn("[1]", out)
        self.assertIn("The session verifies as: OK:", out)
        self.assertIn("hash chain intact", out)

    def test_cli_json_matches_session_analyze(self):
        code, out, _ = self._run(
            ["analyze", self.path, "--json", "--focus", "latency"])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out),
                         session_analyze(self.path, focus="latency"))

    def test_window_narrows_transcript_not_verification(self):
        bundle = session_analyze(
            self.path, since="2026-11-22T10:00:01Z",
            until="2026-11-22T10:00:01Z")
        self.assertIn("[1]", bundle["transcript"])
        self.assertNotIn("[0]", bundle["transcript"])
        # The summary is kept untouched and verification still
        # covers the whole log.
        self.assertTrue(bundle["verification"]["ok"])
        self.assertGreater(bundle["verification"]["records"], 1)
        code, out, _ = self._run(
            ["analyze", self.path,
             "--since", "2026-11-22T10:00:01Z",
             "--until", "2026-11-22T10:00:01Z"])
        self.assertEqual(code, 0)
        self.assertIn("Window: since 2026-11-22T10:00:01Z", out)

    def test_last_window_with_fixed_now(self):
        now = datetime(2026, 11, 22, 10, 0, 2,
                       tzinfo=timezone.utc)
        bundle = session_analyze(self.path, last="1s", now=now)
        self.assertNotIn("[0]", bundle["transcript"])
        self.assertIn("[2]", bundle["transcript"])

    def test_empty_window_says_so(self):
        bundle = session_analyze(
            self.path, since="2027-01-01T00:00:00Z")
        # Only the summary record survives the window.
        self.assertNotIn("[0]", bundle["transcript"])
        text = format_analyze({
            "focus": None, "focus_line": None,
            "window": {"since": "2027-01-01T00:00:00Z",
                       "until": None, "last": None},
            "transcript": "",
            "verification": {"ok": False, "records": 0,
                             "error": "file not found: x"}})
        self.assertIn("No steps in the window.", text)
        self.assertIn("FAIL: file not found: x", text)

    def test_bad_window_is_exit_2(self):
        for argv in (
                ["analyze", self.path, "--since", "not-a-time"],
                ["analyze", self.path,
                 "--since", "2026-11-22T11:00:00Z",
                 "--until", "2026-11-22T10:00:00Z"],
                ["analyze", self.path, "--last", "10m",
                 "--since", "2026-11-22T10:00:00Z"],
                ["analyze", self.path, "--last", "soon"]):
            code, _, err = self._run(argv)
            self.assertEqual(code, 2, argv)
            self.assertTrue(err.startswith("analyze: "), argv)
        with self.assertRaises(ValueError):
            analyze_log(self.path, last="soon")

    def test_db_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        with Recorder(db_path, task="analyze cli db") as rec:
            rec.record("note", {"text": "hi"},
                       ts="2026-11-22T10:00:00Z")
        code, out, _ = self._run(["analyze", db_path, "--json"])
        self.assertEqual(code, 0)
        bundle = json.loads(out)
        self.assertIn("note", bundle["transcript"])
        self.assertTrue(bundle["verification"]["ok"])


if __name__ == "__main__":
    unittest.main()
