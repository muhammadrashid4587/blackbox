"""Compaction: retention with a hash-chain checkpoint, verify still passes."""

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone

from blackbox import Recorder, compact_log
from blackbox.__main__ import main
from blackbox.compact import (format_retention,
                              format_retention_projection,
                              retention_log, retention_slice,
                              session_retention)
from blackbox.mcp_server import MCPServer
from blackbox.recorder import GENESIS_PREV_HASH, _hash_record
from blackbox.replay import load_records
from blackbox.verify import verify


def _write_log(path, steps=5):
    with Recorder(path) as rec:
        for i in range(steps):
            rec.record("note", {"text": "step %d" % i})


def _write_dated_log(path, timestamps):
    """Write a valid chained log with the given ISO timestamps."""
    prev_hash = GENESIS_PREV_HASH
    last_hash = None
    with open(path, "w", encoding="utf-8") as f:
        for i, ts in enumerate(timestamps):
            record = {"seq": i, "ts": ts, "type": "note",
                      "payload": {"text": "step %d" % i}, "tokens": None,
                      "prev_hash": prev_hash}
            record["hash"] = _hash_record(record)
            f.write(json.dumps(record, sort_keys=True) + "\n")
            prev_hash = record["hash"]
            last_hash = record["hash"]
    return last_hash


def _tamper(path, position, mutate):
    with open(path) as f:
        lines = f.readlines()
    record = json.loads(lines[position])
    mutate(record)
    lines[position] = json.dumps(record, sort_keys=True) + "\n"
    with open(path, "w") as f:
        f.writelines(lines)


class CompactTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")

    def tearDown(self):
        self.tmp.cleanup()

    def test_keep_n_round_trip_verifies(self):
        _write_log(self.path, steps=5)
        original = load_records(self.path)
        removed_head = original[2]["hash"]  # last removed step
        result = compact_log(self.path, keep_n=2)
        self.assertTrue(result["changed"])
        self.assertEqual(result["compacted"], 3)
        self.assertEqual(result["kept"], 2)
        self.assertEqual(result["head_hash"], removed_head)

        records = load_records(self.path)
        self.assertEqual(len(records), 3)  # checkpoint + 2 kept
        checkpoint = records[0]
        self.assertEqual(checkpoint["type"], "checkpoint")
        self.assertEqual(checkpoint["seq"], 0)
        self.assertEqual(checkpoint["prev_hash"], GENESIS_PREV_HASH)
        self.assertEqual(checkpoint["payload"]["compacted_count"], 3)
        self.assertEqual(checkpoint["payload"]["head_hash"], removed_head)
        self.assertEqual(checkpoint["payload"]["original_events"], 5)
        self.assertEqual([r["payload"]["text"] for r in records[1:]],
                         ["step 3", "step 4"])
        self.assertEqual([r["seq"] for r in records], [0, 1, 2])

        check = verify(self.path)
        self.assertTrue(check["ok"], check)
        self.assertEqual(check["records"], 3)
        self.assertEqual(check["compacted"], 3)

    def test_keep_days_uses_timestamps(self):
        now = datetime.now(timezone.utc)
        stamps = [
            (now - timedelta(days=10)).isoformat().replace("+00:00", "Z"),
            (now - timedelta(days=5)).isoformat().replace("+00:00", "Z"),
            (now - timedelta(hours=1)).isoformat().replace("+00:00", "Z"),
            now.isoformat().replace("+00:00", "Z"),
        ]
        _write_dated_log(self.path, stamps)
        result = compact_log(self.path, keep_days=1)
        self.assertTrue(result["changed"])
        self.assertEqual(result["compacted"], 2)
        self.assertEqual(result["kept"], 2)
        self.assertTrue(verify(self.path)["ok"])

    def test_tamper_after_compaction_detected_at_that_seq(self):
        _write_log(self.path, steps=5)
        compact_log(self.path, keep_n=2)
        _tamper(self.path, 2, lambda r: r["payload"].update(
            {"text": "step 4, edited later"}))
        check = verify(self.path)
        self.assertFalse(check["ok"])
        self.assertEqual(check["first_bad_seq"], 2)

    def test_tampered_checkpoint_detected_at_seq_zero(self):
        _write_log(self.path, steps=5)
        compact_log(self.path, keep_n=2)
        _tamper(self.path, 0, lambda r: r["payload"].update(
            {"compacted_count": 999}))
        check = verify(self.path)
        self.assertFalse(check["ok"])
        self.assertEqual(check["first_bad_seq"], 0)

    def test_tampered_head_hash_detected(self):
        _write_log(self.path, steps=5)
        compact_log(self.path, keep_n=2)
        _tamper(self.path, 0, lambda r: r["payload"].update(
            {"head_hash": "0" * 64}))
        check = verify(self.path)
        self.assertFalse(check["ok"])
        self.assertEqual(check["first_bad_seq"], 0)

    def test_compact_twice_accumulates_count(self):
        _write_log(self.path, steps=5)
        compact_log(self.path, keep_n=3)
        # Recording resumes on the compacted log: new steps chain from
        # the kept records, and close writes a fresh summary.
        with Recorder(self.path) as rec:
            rec.record("note", {"text": "step 5"})
            rec.record("note", {"text": "step 6"})
        result = compact_log(self.path, keep_n=2)
        self.assertEqual(result["compacted"], 3)
        records = load_records(self.path)
        self.assertEqual(records[0]["payload"]["compacted_count"], 5)
        self.assertEqual([r["payload"]["text"] for r in records[1:]],
                         ["step 5", "step 6"])
        self.assertTrue(verify(self.path)["ok"])

    def test_nothing_to_remove_leaves_log_untouched(self):
        _write_log(self.path, steps=3)
        with open(self.path, "rb") as f:
            before = f.read()
        result = compact_log(self.path, keep_n=100)
        self.assertFalse(result["changed"])
        self.assertEqual(result["compacted"], 0)
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)
        self.assertTrue(verify(self.path)["ok"])

    def test_dry_run_reports_without_writing(self):
        _write_log(self.path, steps=5)
        with open(self.path, "rb") as f:
            before = f.read()
        result = compact_log(self.path, keep_n=2, dry_run=True)
        self.assertTrue(result["changed"])
        self.assertEqual(result["compacted"], 3)
        self.assertIsNone(result["checkpoint_hash"])
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)

    def test_compact_requires_a_criterion(self):
        _write_log(self.path, steps=2)
        with self.assertRaises(ValueError):
            compact_log(self.path)

    def test_compact_sqlite_round_trip(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        _write_log(db_path, steps=5)
        result = compact_log(db_path, keep_n=2)
        self.assertTrue(result["changed"])
        self.assertEqual(result["compacted"], 3)
        records = load_records(db_path)
        self.assertEqual(len(records), 3)
        self.assertEqual(records[0]["type"], "checkpoint")
        self.assertEqual([r["payload"]["text"] for r in records[1:]],
                         ["step 3", "step 4"])
        check = verify(db_path)
        self.assertTrue(check["ok"], check)
        self.assertEqual(check["compacted"], 3)

    def test_recorder_resumes_and_verifies_after_compact(self):
        _write_log(self.path, steps=5)
        compact_log(self.path, keep_n=2)
        with Recorder(self.path) as rec:
            rec.record("note", {"text": "step 5"})
        check = verify(self.path)
        self.assertTrue(check["ok"], check)
        self.assertEqual(check["records"], 5)  # checkpoint + 3 + summary

    def test_recorder_reopen_continues_on_compacted_chain(self):
        # The log is compacted while the Recorder is still open (the
        # MCP blackbox_compact tool's case): reopen() re-reads it, so
        # the next step chains from the checkpoint instead of
        # appending to the replaced file on the old chain.
        rec = Recorder(self.path, task="reopen test")
        for i in range(5):
            rec.record("note", {"text": "step %d" % i})
        result = compact_log(self.path, keep_n=2)
        self.assertTrue(result["changed"])
        rec.reopen()
        self.assertEqual(rec.task, "reopen test")
        seq = rec.record("note", {"text": "after compact"})
        self.assertEqual(seq, 3)  # checkpoint + 2 kept, then this
        rec.close()
        records = load_records(self.path)
        self.assertEqual([r["type"] for r in records],
                         ["checkpoint", "note", "note", "note",
                          "summary"])
        check = verify(self.path)
        self.assertTrue(check["ok"], check)
        self.assertEqual(check["compacted"], 3)
        with self.assertRaises(RuntimeError):
            rec.reopen()


class RetentionLogTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        _write_log(self.path, steps=5)

    def tearDown(self):
        self.tmp.cleanup()

    def test_text_report_never_compacted(self):
        out = io.StringIO()
        with redirect_stdout(out):
            data = retention_log(self.path)
        self.assertEqual(data["steps"], 5)
        self.assertFalse(data["compacted"])
        text = out.getvalue()
        self.assertIn("Never compacted: no checkpoint record", text)
        self.assertIn("Log now: 5 step(s)", text)
        self.assertIn("Retention projections (dry run", text)
        self.assertIn("--keep-days 30: would remove nothing", text)
        self.assertIn("--keep-n 1000: would remove nothing", text)

    def test_json_output_round_trips(self):
        out = io.StringIO()
        with redirect_stdout(out):
            retention_log(self.path, as_json=True)
        data = json.loads(out.getvalue())
        expected = session_retention(self.path)
        # oldest_days_ago is measured against now, so the two calls
        # differ in the last bits; everything else must match.
        data.pop("oldest_days_ago")
        expected.pop("oldest_days_ago")
        self.assertEqual(data, expected)
        self.assertEqual(data["steps"], 5)
        self.assertEqual(len(data["projections"]), 2)

    def test_retention_slice_picks_one_projection(self):
        # The slice is the one entry the full state carries for
        # that rule — keep-days 0 would remove all 5 steps,
        # keep-n 2 would remove 3 — and None for a limit the
        # state was not computed with.
        data = session_retention(self.path)
        self.assertEqual(
            retention_slice(data, "keep-days", 30),
            data["projections"][0])
        self.assertEqual(
            retention_slice(data, "keep-n", 1000),
            data["projections"][1])
        data = session_retention(self.path, keep_days=0, keep_n=2)
        self.assertEqual(
            retention_slice(data, "keep-days", 0),
            data["projections"][0])
        self.assertEqual(data["projections"][0]["would_remove"], 5)
        self.assertEqual(data["projections"][0]["kept"], 0)
        self.assertEqual(
            retention_slice(data, "keep-n", 2),
            data["projections"][1])
        self.assertEqual(data["projections"][1]["would_remove"], 3)
        self.assertEqual(data["projections"][1]["kept"], 2)
        self.assertIsNone(retention_slice(data, "keep-days", 30))
        self.assertIsNone(retention_slice(data, "keep-n", 1000))

    def test_retention_projection_keep_n(self):
        # One rule's dry run only: keep-n 2 would remove 3 of the
        # 5 steps, the same slice the keep-n template serves, and
        # the keep-days line is not printed.
        out = io.StringIO()
        with redirect_stdout(out):
            result = retention_log(self.path, keep_n=2,
                                   projection="keep-n")
        expected = retention_slice(
            session_retention(self.path, keep_n=2), "keep-n", 2)
        self.assertEqual(result, expected)
        self.assertEqual(result["would_remove"], 3)
        self.assertEqual(result["kept"], 2)
        text = out.getvalue()
        self.assertIn(format_retention_projection(expected), text)
        self.assertNotIn("--keep-days", text)
        self.assertNotIn("Never compacted", text)

    def test_retention_projection_keep_days_json(self):
        out = io.StringIO()
        with redirect_stdout(out):
            result = retention_log(self.path, as_json=True,
                                   keep_days=0,
                                   projection="keep-days")
        self.assertEqual(json.loads(out.getvalue()), result)
        self.assertEqual(result["rule"], "--keep-days 0")
        self.assertEqual(result["would_remove"], 5)
        self.assertEqual(result["kept"], 0)

    def test_retention_projection_line_agrees_with_full_report(self):
        data = session_retention(self.path, keep_n=2)
        full = format_retention(data)
        for projection in data["projections"]:
            self.assertIn(format_retention_projection(projection),
                          full)

    def test_retention_projection_bad_value(self):
        with self.assertRaises(ValueError):
            retention_log(self.path, projection="keep-weeks")
        with self.assertRaises(ValueError):
            retention_log(self.path, projection="")

    def test_cli_retention_projection(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["retention", self.path, "--projection",
                      "keep-n", "--keep-n", "2"]), 0)
        self.assertIn("--keep-n 2: would remove 3 record(s)",
                      out.getvalue())
        self.assertNotIn("--keep-days", out.getvalue())
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["retention", self.path, "--projection",
                      "keep-days", "--json"]), 0)
        data = json.loads(out.getvalue())
        self.assertEqual(data["rule"], "--keep-days 30")
        self.assertEqual(data["would_remove"], 0)

    def test_cli_retention_projection_window_and_sqlite(self):
        # The window is validated the same way while the
        # projection still describes the whole log; works on .db.
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["retention", self.path, "--projection",
                      "keep-n", "--keep-n", "2", "--last", "1d"]), 0)
            self.assertEqual(
                main(["retention", self.path, "--projection",
                      "keep-n", "--last", "10"]), 2)
        db_path = os.path.join(self.tmp.name, "run.db")
        _write_log(db_path, steps=5)
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["retention", db_path, "--projection",
                      "keep-n", "--keep-n", "2"]), 0)
        self.assertIn("--keep-n 2: would remove 3 record(s)",
                      out.getvalue())

    def test_cli_retention_command(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["retention", self.path]), 0)
        self.assertIn("Never compacted", out.getvalue())
        self.assertIn("Log now: 5 step(s)", out.getvalue())

    def test_cli_retention_json(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["retention", self.path, "--json"]), 0)
        data = json.loads(out.getvalue())
        self.assertEqual(data["steps"], 5)

    def test_cli_retention_window(self):
        # The log was just recorded, so --last 1d matches every step
        # but counts it as a window; a bare number, a reversed
        # window, and --last combined with --since are all errors.
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["retention", self.path, "--last", "1d"]), 0)
        self.assertIn("Log in window: 5 step(s)", out.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["retention", self.path, "--last", "10"]), 2)
            self.assertEqual(
                main(["retention", self.path, "--since",
                      "2027-01-01T00:00:00Z", "--until",
                      "2026-01-01T00:00:00Z"]), 2)
            self.assertEqual(
                main(["retention", self.path, "--last", "1d",
                      "--since", "2026-11-01T00:00:00Z"]), 2)

    def test_cli_retention_negative_limits(self):
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["retention", self.path, "--keep-days", "-1"]), 2)
            self.assertEqual(
                main(["retention", self.path, "--keep-n", "-1"]), 2)

    def test_compacted_log_reports_checkpoint(self):
        compact_log(self.path, keep_n=2)
        out = io.StringIO()
        with redirect_stdout(out):
            data = retention_log(self.path)
        self.assertTrue(data["compacted"])
        self.assertEqual(data["compacted_count"], 3)
        self.assertEqual(data["steps"], 2)
        text = out.getvalue()
        self.assertIn("Already compacted: 3 record(s) were removed",
                      text)
        self.assertIn("Log now: 2 step(s)", text)

    def test_prompt_tool_and_cli_agree(self):
        # The prompt's lines, the tool's dict and the CLI's report
        # are the same computation: the server's _retention_lines
        # must equal what retention_log prints, and format_retention
        # over session_retention must equal both.
        server = MCPServer(self.path, task="retention test")
        try:
            prompt_lines = server._retention_lines()
        finally:
            server.close()
        out = io.StringIO()
        with redirect_stdout(out):
            retention_log(self.path)
        self.assertEqual(out.getvalue().strip(), prompt_lines)
        self.assertEqual(
            format_retention(session_retention(self.path)),
            prompt_lines)

    def test_cli_compact_json_dry_run(self):
        # --json prints the full compact_log result the
        # blackbox_compact tool returns; a dry run writes nothing.
        original = load_records(self.path)
        with open(self.path, "rb") as f:
            before = f.read()
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["compact", self.path, "--keep-n", "2",
                      "--dry-run", "--json"]), 0)
        data = json.loads(out.getvalue())
        self.assertTrue(data["changed"])
        self.assertEqual(data["compacted"], 3)
        self.assertEqual(data["kept"], 2)
        self.assertEqual(data["head_hash"], original[2]["hash"])
        self.assertIsNone(data["checkpoint_hash"])
        self.assertEqual(data["path"], self.path)
        with open(self.path, "rb") as f:
            self.assertEqual(f.read(), before)

    def test_cli_compact_json_real_compaction(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["compact", self.path, "--keep-n", "2",
                      "--json"]), 0)
        data = json.loads(out.getvalue())
        self.assertTrue(data["changed"])
        self.assertEqual(len(data["checkpoint_hash"]), 64)
        self.assertEqual(len(data["head_hash"]), 64)
        records = load_records(self.path)
        self.assertEqual(records[0]["type"], "checkpoint")
        self.assertEqual(records[0]["hash"], data["checkpoint_hash"])
        self.assertTrue(verify(self.path)["ok"])

    def test_cli_compact_json_nothing_to_remove(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["compact", self.path, "--keep-n", "100",
                      "--json"]), 0)
        data = json.loads(out.getvalue())
        self.assertFalse(data["changed"])
        self.assertEqual(data["compacted"], 0)
        self.assertEqual(data["kept"], 5)
        self.assertIsNone(data["head_hash"])
        self.assertIsNone(data["checkpoint_hash"])

    def test_cli_compact_json_error_prints_no_json(self):
        # No limit is still exit code 2, with nothing on stdout.
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["compact", self.path, "--json"]), 2)
        self.assertEqual(out.getvalue(), "")

    def test_cli_compact_json_sqlite_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        _write_log(db_path, steps=5)
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["compact", db_path, "--keep-n", "2",
                      "--json"]), 0)
        data = json.loads(out.getvalue())
        self.assertTrue(data["changed"])
        self.assertEqual(data["compacted"], 3)
        self.assertTrue(verify(db_path)["ok"])

    def test_works_on_sqlite_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        _write_log(db_path, steps=5)
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["retention", db_path]), 0)
        self.assertIn("Log now: 5 step(s)", out.getvalue())


if __name__ == "__main__":
    unittest.main()
