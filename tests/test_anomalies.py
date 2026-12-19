"""Session anomalies: the CLI prints the same findings the
blackbox_anomalies MCP tool returns, through the shared
session_anomalies in anomalies.py."""

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import datetime, timezone

from blackbox import Recorder
from blackbox.__main__ import main
from blackbox.anomalies import (anomalies_log, format_anomalies,
                                session_anomalies)


def _record(seq, event_type, payload, ts="2026-11-22T10:00:00Z"):
    return {"seq": seq, "ts": ts, "type": event_type,
            "payload": payload, "tokens": None,
            "prev_hash": "0" * 64, "hash": "0" * 64}


class SessionAnomaliesTest(unittest.TestCase):
    def setUp(self):
        self.records = [
            _record(0, "tool_call",
                    {"tool": "search", "args": {"q": "x"}}),
            _record(1, "tool_result",
                    {"tool": "search", "result": "error: 404"}),
            _record(2, "tool_call",
                    {"tool": "search", "args": {"q": "x"}}),
            _record(3, "tool_result",
                    {"tool": "search", "result": "ok"}),
            _record(4, "tool_call",
                    {"tool": "fetch",
                     "args": {"api_key": "[REDACTED]"}}),
            _record(5, "summary", {"events": 5}),
        ]

    def test_all_four_heuristics_in_order_summary_skipped(self):
        findings = session_anomalies(self.records)
        self.assertEqual(
            [f["kind"] for f in findings],
            ["error_result", "repeated_tool_call",
             "unanswered_tool_call", "redacted_secret"])
        self.assertEqual(findings[0]["seq"], 1)
        self.assertEqual(findings[1]["seqs"], [0, 2])
        self.assertEqual(findings[1]["count"], 2)
        self.assertEqual(findings[2]["seq"], 4)
        self.assertEqual(findings[3]["type"], "tool_call")

    def test_clean_session_is_empty_and_says_so(self):
        clean = [_record(0, "tool_call", {"tool": "search",
                                          "args": {}}),
                 _record(1, "tool_result", {"tool": "search",
                                            "result": "ok"})]
        self.assertEqual(session_anomalies(clean), [])
        self.assertIn("No anomalies found",
                      format_anomalies([]))

    def test_format_is_the_finding_messages(self):
        findings = session_anomalies(self.records)
        self.assertEqual(
            format_anomalies(findings),
            "\n".join(f["message"] for f in findings))


class AnomaliesCliTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        with Recorder(self.path, task="anomalies cli") as rec:
            rec.record("tool_call", {"tool": "search",
                                     "args": {"q": "x"}},
                       ts="2026-11-22T10:00:00Z")
            rec.record("tool_result", {"tool": "search",
                                       "result": "error: 404"},
                       ts="2026-11-22T10:01:00Z")
            rec.record("tool_call", {"tool": "search",
                                     "args": {"q": "x"}},
                       ts="2026-11-22T10:02:00Z")
            rec.record("tool_result", {"tool": "search",
                                       "result": "ok"},
                       ts="2026-11-22T10:03:00Z")

    def _run(self, argv):
        out, err = io.StringIO(), io.StringIO()
        with redirect_stdout(out), redirect_stderr(err):
            code = main(argv)
        return code, out.getvalue(), err.getvalue()

    def test_cli_report_lines(self):
        code, out, _ = self._run(["anomalies", self.path])
        self.assertEqual(code, 0)
        self.assertIn("step 1: search returned an error result",
                      out)
        self.assertIn("tool search called 2 times", out)

    def test_cli_json_matches_tool_shape(self):
        code, out, _ = self._run(["anomalies", self.path, "--json"])
        self.assertEqual(code, 0)
        data = json.loads(out)
        self.assertEqual(data["count"], len(data["findings"]))
        self.assertEqual(data["count"], 2)
        self.assertEqual(
            [f["kind"] for f in data["findings"]],
            ["error_result", "repeated_tool_call"])

    def test_cli_window_narrows_findings(self):
        code, out, _ = self._run(
            ["anomalies", self.path, "--json",
             "--since", "2026-11-22T10:02:00Z"])
        self.assertEqual(code, 0)
        # Only the second call/result pair is in the window: no
        # error result and no repeat.
        self.assertEqual(json.loads(out),
                         {"count": 0, "findings": []})

    def test_cli_clean_session_says_so(self):
        path = os.path.join(self.tmp.name, "clean.jsonl")
        with Recorder(path, task="clean") as rec:
            rec.record("tool_call", {"tool": "search", "args": {}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "ok"})
        code, out, _ = self._run(["anomalies", path])
        self.assertEqual(code, 0)
        self.assertIn("No anomalies found", out)

    def test_cli_bad_window_is_exit_2(self):
        for argv in (["anomalies", self.path, "--since", "nope"],
                     ["anomalies", self.path, "--last", "10m",
                      "--since", "2026-11-22T10:00:00Z"],
                     ["anomalies", self.path,
                      "--since", "2026-11-22T11:00:00Z",
                      "--until", "2026-11-22T10:00:00Z"]):
            code, _, err = self._run(argv)
            self.assertEqual(code, 2, argv)
            self.assertIn("anomalies:", err)

    def test_anomalies_log_last_window_and_db_store(self):
        out = io.StringIO()
        with redirect_stdout(out):
            findings = anomalies_log(
                self.path, last="90s",
                now=datetime(2026, 11, 22, 10, 3,
                             tzinfo=timezone.utc))
        self.assertEqual(findings, [])
        self.assertIn("No anomalies found", out.getvalue())
        db_path = os.path.join(self.tmp.name, "run.db")
        with Recorder(db_path, task="anomalies db") as rec:
            rec.record("tool_call", {"tool": "fetch", "args": {}})
        code, out, _ = self._run(["anomalies", db_path, "--json"])
        self.assertEqual(code, 0)
        data = json.loads(out)
        self.assertEqual([f["kind"] for f in data["findings"]],
                         ["unanswered_tool_call"])


if __name__ == "__main__":
    unittest.main()
