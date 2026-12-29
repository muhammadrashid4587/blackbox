"""Verify: tampering, truncation and torn writes are caught at the
exact record."""

import json
import os
import tempfile
import unittest

from blackbox import Recorder
from blackbox.verify import verify


def _write_log(path, steps=5):
    with Recorder(path) as rec:
        for i in range(steps):
            rec.record("note", {"text": "step %d" % i})


class VerifyTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")

    def tearDown(self):
        self.tmp.cleanup()

    def test_clean_log_ok(self):
        _write_log(self.path)
        result = verify(self.path)
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["records"], 6)  # 5 steps + summary
        self.assertIsNone(result["first_bad_seq"])

    def test_tampered_middle_record_caught_at_that_seq(self):
        _write_log(self.path)
        with open(self.path) as f:
            lines = f.readlines()
        record = json.loads(lines[2])
        record["payload"]["text"] = "step 2, edited later"
        lines[2] = json.dumps(record, sort_keys=True) + "\n"
        with open(self.path, "w") as f:
            f.writelines(lines)
        result = verify(self.path)
        self.assertFalse(result["ok"])
        self.assertEqual(result["first_bad_seq"], 2)

    def test_tampered_hash_field_caught(self):
        _write_log(self.path)
        with open(self.path) as f:
            lines = f.readlines()
        record = json.loads(lines[1])
        record["hash"] = "0" * 64
        lines[1] = json.dumps(record, sort_keys=True) + "\n"
        with open(self.path, "w") as f:
            f.writelines(lines)
        result = verify(self.path)
        self.assertFalse(result["ok"])
        self.assertEqual(result["first_bad_seq"], 1)

    def test_truncated_log_caught_by_summary_count(self):
        _write_log(self.path)
        with open(self.path) as f:
            lines = f.readlines()
        # Delete a middle record and keep the summary: the record after
        # the gap now sits at the wrong position, so its seq no longer
        # matches, and the summary's event count is off too.
        del lines[3]
        with open(self.path, "w") as f:
            f.writelines(lines)
        result = verify(self.path)
        self.assertFalse(result["ok"])
        # The chain breaks at the record after the deletion (seq 4 was
        # at position 3, and its prev_hash points at the deleted record).
        self.assertEqual(result["first_bad_seq"], 3)

    def test_torn_final_line_caught(self):
        _write_log(self.path)
        with open(self.path, "rb") as f:
            data = f.read()
        # Chop the file mid-line, as a crash during a write would.
        cut = data.rfind(b"\n", 0, len(data) - 10)
        with open(self.path, "wb") as f:
            f.write(data[:cut + 5])
        result = verify(self.path)
        self.assertFalse(result["ok"])
        self.assertIsNotNone(result["first_bad_seq"])

    def test_missing_file(self):
        result = verify(os.path.join(self.tmp.name, "nope.jsonl"))
        self.assertFalse(result["ok"])
        self.assertIn("not found", result["error"])



class VerifyJsonTest(unittest.TestCase):
    """`blackbox verify --json`: the shared verify result the MCP
    tool, resource and prompt had, from the shell."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")

    def tearDown(self):
        self.tmp.cleanup()

    def _run_cli(self, *argv):
        import io
        from contextlib import redirect_stdout
        from blackbox.__main__ import main
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = main(list(argv))
        return code, buf.getvalue()

    def test_cli_verify_json_matches_verify(self):
        _write_log(self.path)
        code, out = self._run_cli("verify", self.path, "--json")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out), verify(self.path))
        self.assertTrue(json.loads(out)["ok"])

    def test_cli_verify_json_tampered_is_exit_1_with_fail_json(self):
        _write_log(self.path)
        with open(self.path) as f:
            lines = f.readlines()
        record = json.loads(lines[2])
        record["payload"]["text"] = "edited later"
        lines[2] = json.dumps(record, sort_keys=True) + "\n"
        with open(self.path, "w") as f:
            f.writelines(lines)
        code, out = self._run_cli("verify", self.path, "--json")
        self.assertEqual(code, 1)
        result = json.loads(out)
        self.assertEqual(result, verify(self.path))
        self.assertFalse(result["ok"])
        self.assertEqual(result["first_bad_seq"], 2)

    def test_cli_verify_json_missing_file_is_exit_1_with_fail_json(self):
        missing = os.path.join(self.tmp.name, "nope.jsonl")
        code, out = self._run_cli("verify", missing, "--json")
        self.assertEqual(code, 1)
        self.assertEqual(json.loads(out), verify(missing))
        self.assertFalse(json.loads(out)["ok"])

    def test_cli_verify_json_works_on_sqlite_and_compacted(self):
        from blackbox import compact_log
        db = os.path.join(self.tmp.name, "run.db")
        _write_log(db)
        code, out = self._run_cli("verify", db, "--json")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(out), verify(db))
        _write_log(self.path, steps=10)
        compact_log(self.path, keep_n=2)
        code, out = self._run_cli("verify", self.path, "--json")
        self.assertEqual(code, 0)
        result = json.loads(out)
        self.assertEqual(result, verify(self.path))
        self.assertGreater(result["compacted"], 0)
        self.assertIsNotNone(result["checkpoint_hash"])

if __name__ == "__main__":
    unittest.main()
