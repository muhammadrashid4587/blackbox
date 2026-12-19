"""Raw session records CLI: `blackbox session-json` prints the same
records the blackbox_session_json MCP tool returns and the
blackbox://session.json resource serves, through the shared
session_records in session_json.py."""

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
from blackbox.session_json import session_json_log, session_records


class SessionJsonCliTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        with Recorder(self.path, task="session-json cli") as rec:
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

    def test_cli_prints_every_record_hash_chain_included(self):
        code, out, _ = self._run(["session-json", self.path])
        self.assertEqual(code, 0)
        records = json.loads(out)
        self.assertEqual(records, load_records(self.path))
        self.assertEqual([r["type"] for r in records],
                         ["model_call", "tool_call", "tool_result",
                          "summary"])
        for record in records:
            self.assertIn("hash", record)
            self.assertIn("prev_hash", record)
        # Dumped the same way the tool and resource dump it.
        self.assertEqual(
            out, json.dumps(records, indent=2, sort_keys=True) + "\n")

    def test_window_narrows_steps_keeps_summary(self):
        records = session_records(
            self.path, since="2026-11-22T10:00:01Z",
            until="2026-11-22T10:00:01Z")
        self.assertEqual([r["type"] for r in records],
                         ["tool_call", "summary"])
        code, out, _ = self._run(
            ["session-json", self.path,
             "--since", "2026-11-22T10:00:01Z",
             "--until", "2026-11-22T10:00:01Z"])
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out), records)

    def test_last_window_with_fixed_now_and_empty_window(self):
        now = datetime(2026, 11, 22, 10, 0, 2,
                       tzinfo=timezone.utc)
        records = session_records(self.path, last="1s", now=now)
        self.assertNotIn("model_call",
                         [r["type"] for r in records])
        self.assertIn("tool_result", [r["type"] for r in records])
        # An empty window leaves just the summary, not an error.
        records = session_records(self.path,
                                  since="2027-01-01T00:00:00Z")
        self.assertEqual([r["type"] for r in records], ["summary"])

    def test_bad_window_is_exit_2(self):
        for argv in (
                ["session-json", self.path, "--since", "not-a-time"],
                ["session-json", self.path,
                 "--since", "2026-11-22T11:00:00Z",
                 "--until", "2026-11-22T10:00:00Z"],
                ["session-json", self.path, "--last", "10m",
                 "--since", "2026-11-22T10:00:00Z"],
                ["session-json", self.path, "--last", "soon"]):
            code, out, err = self._run(argv)
            self.assertEqual(code, 2, argv)
            self.assertEqual(out, "", argv)
            self.assertTrue(err.startswith("session-json: "), argv)
        with self.assertRaises(ValueError):
            session_json_log(self.path, last="soon")

    def test_db_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        with Recorder(db_path, task="session-json cli db") as rec:
            rec.record("note", {"text": "hi"},
                       ts="2026-11-22T10:00:00Z")
        code, out, _ = self._run(["session-json", db_path])
        self.assertEqual(code, 0)
        records = json.loads(out)
        self.assertEqual(records, load_records(db_path))
        self.assertEqual(records[0]["type"], "note")


if __name__ == "__main__":
    unittest.main()
