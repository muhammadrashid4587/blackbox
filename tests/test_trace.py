"""Trace: tool_results pair with their tool_calls (FIFO per tool),
tool_calls hang off the model that decided them, model_calls hang
off the previous step, orphans fall back to the previous step, and
the summary is never a node."""

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout

from blackbox import Recorder
from blackbox.__main__ import main
from blackbox.trace import (build_trace, link_parents, trace_log,
                            trace_subtree)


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
        _record(3, "model_call", {"model": "gpt-5", "prompt": "summarise"},
                "2026-11-22T10:03:00Z"),
        _record(4, "tool_call", {"tool": "fetch", "args": {"url": "u"}},
                "2026-11-22T10:04:00Z"),
        _record(5, "tool_result", {"tool": "fetch", "result": "page"},
                "2026-11-22T10:05:00Z"),
        _record(6, "summary", {"events": 6, "total_tokens": 0},
                "2026-11-22T10:06:00Z"),
    ]


class LinkParentsTest(unittest.TestCase):
    def test_agent_loop_is_a_chain_of_parents(self):
        parents = link_parents(_demo_records())
        self.assertEqual(parents, {0: None, 1: 0, 2: 1, 3: 2, 4: 3, 5: 4})

    def test_parallel_calls_to_same_tool_pair_fifo(self):
        records = [
            _record(0, "model_call", {"model": "gpt-5"}),
            _record(1, "tool_call", {"tool": "search", "args": {"q": "a"}}),
            _record(2, "tool_call", {"tool": "search", "args": {"q": "b"}}),
            _record(3, "tool_result", {"tool": "search", "result": "ra"}),
            _record(4, "tool_result", {"tool": "search", "result": "rb"}),
        ]
        parents = link_parents(records)
        self.assertEqual(parents[3], 1)
        self.assertEqual(parents[4], 2)

    def test_tool_result_for_other_tool_pairs_with_its_own_call(self):
        records = [
            _record(0, "model_call", {"model": "gpt-5"}),
            _record(1, "tool_call", {"tool": "search"}),
            _record(2, "tool_call", {"tool": "fetch"}),
            _record(3, "tool_result", {"tool": "fetch", "result": "page"}),
            _record(4, "tool_result", {"tool": "search", "result": "ok"}),
        ]
        parents = link_parents(records)
        self.assertEqual(parents[3], 2)
        self.assertEqual(parents[4], 1)

    def test_orphan_tool_result_falls_back_to_previous_step(self):
        records = [
            _record(0, "model_call", {"model": "gpt-5"}),
            _record(1, "tool_result", {"tool": "search", "result": "ok"}),
        ]
        self.assertEqual(link_parents(records), {0: None, 1: 0})

    def test_tool_call_before_any_model_call_falls_back(self):
        records = [_record(0, "tool_call", {"tool": "search"})]
        self.assertEqual(link_parents(records), {0: None})

    def test_second_model_call_after_first_hangs_off_previous(self):
        records = [
            _record(0, "model_call", {"model": "gpt-5"}),
            _record(1, "model_call", {"model": "gpt-5"}),
        ]
        self.assertEqual(link_parents(records), {0: None, 1: 0})

    def test_empty_and_summary_only_have_no_parents(self):
        self.assertEqual(link_parents([]), {})
        self.assertEqual(link_parents([_record(0, "summary", {})]), {})

    def test_unknown_type_falls_back_to_previous_step(self):
        records = [
            _record(0, "model_call", {"model": "gpt-5"}),
            _record(1, "custom_step", {"note": "hi"}),
        ]
        self.assertEqual(link_parents(records), {0: None, 1: 0})


class BuildTraceTest(unittest.TestCase):
    def test_demo_run_is_one_tree(self):
        roots = build_trace(_demo_records())
        self.assertEqual(len(roots), 1)
        self.assertEqual(roots[0]["seq"], 0)
        self.assertEqual(roots[0]["label"], "model_call gpt-5")
        # model -> tool_call -> tool_result -> model -> tool_call -> result
        chain = [roots[0]]
        while chain[-1]["children"]:
            chain.append(chain[-1]["children"][0])
        self.assertEqual([n["seq"] for n in chain], [0, 1, 2, 3, 4, 5])

    def test_model_call_after_tool_call_hangs_off_it(self):
        records = [
            _record(0, "tool_call", {"tool": "search"}),
            _record(1, "model_call", {"model": "gpt-5"}),
        ]
        roots = build_trace(records)
        # seq 1 is a child of seq 0 (previous step), so one root.
        self.assertEqual(len(roots), 1)
        self.assertEqual(roots[0]["seq"], 0)

    def test_children_are_in_log_order(self):
        records = [
            _record(0, "model_call", {"model": "gpt-5"}),
            _record(1, "tool_call", {"tool": "search"}),
            _record(2, "tool_call", {"tool": "fetch"}),
        ]
        roots = build_trace(records)
        self.assertEqual([c["seq"] for c in roots[0]["children"]], [1, 2])


class TraceSubtreeTest(unittest.TestCase):
    def test_root_subtree_is_the_whole_tree(self):
        node = trace_subtree(_demo_records(), 0)
        self.assertEqual(node["seq"], 0)
        chain = [node]
        while chain[-1]["children"]:
            chain.append(chain[-1]["children"][0])
        self.assertEqual([n["seq"] for n in chain], [0, 1, 2, 3, 4, 5])

    def test_middle_subtree_is_that_branch_only(self):
        node = trace_subtree(_demo_records(), 2)
        self.assertEqual(node["seq"], 2)
        self.assertEqual(node["type"], "tool_result")
        chain = [node]
        while chain[-1]["children"]:
            chain.append(chain[-1]["children"][0])
        self.assertEqual([n["seq"] for n in chain], [2, 3, 4, 5])

    def test_leaf_subtree_has_no_children(self):
        node = trace_subtree(_demo_records(), 5)
        self.assertEqual(node["seq"], 5)
        self.assertEqual(node["children"], [])

    def test_unknown_seq_is_none(self):
        self.assertIsNone(trace_subtree(_demo_records(), 99))

    def test_empty_session_is_none(self):
        self.assertIsNone(trace_subtree([], 0))
        self.assertIsNone(trace_subtree(
            [_record(0, "summary", {"events": 0})], 0))


class TraceLogTest(unittest.TestCase):
    def test_printed_tree_is_indented_by_depth(self):
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "run.jsonl")
            with Recorder(path, task="t") as rec:
                rec.record("model_call", {"model": "gpt-5", "prompt": "p"},
                           tokens=10)
                rec.record("tool_call", {"tool": "search", "args": {}})
                rec.record("tool_result", {"tool": "search", "result": "ok"})
            with redirect_stdout(buf):
                trace_log(path)
        self.assertEqual(buf.getvalue(),
                         "[0] model_call gpt-5\n"
                         "  [1] tool_call search\n"
                         "    [2] tool_result search\n")

    def test_json_output_is_the_nested_tree(self):
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "run.db")
            with Recorder(path, task="t") as rec:
                rec.record("model_call", {"model": "gpt-5", "prompt": "p"},
                           tokens=10)
                rec.record("tool_call", {"tool": "search", "args": {}})
            with redirect_stdout(buf):
                trace_log(path, as_json=True)
        tree = json.loads(buf.getvalue())
        self.assertEqual(tree[0]["seq"], 0)
        self.assertEqual(tree[0]["children"][0]["seq"], 1)

    def test_cli_trace_command(self):
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "run.jsonl")
            with Recorder(path, task="t") as rec:
                rec.record("model_call", {"model": "gpt-5", "prompt": "p"},
                           tokens=10)
            with redirect_stdout(buf):
                self.assertEqual(main(["trace", path]), 0)
        self.assertEqual(buf.getvalue(), "[0] model_call gpt-5\n")


def _write_log(directory, records=None):
    """Write records as a .jsonl log and return its path."""
    path = os.path.join(directory, "run.jsonl")
    with open(path, "w") as handle:
        for record in records if records is not None else _demo_records():
            handle.write(json.dumps(record) + "\n")
    return path


class TraceLogWindowTest(unittest.TestCase):
    def test_since_until_narrows_the_tree(self):
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                trace_log(path, since="2026-11-22T10:02:00Z",
                        until="2026-11-22T10:04:00Z")
        # Steps 2-4 only; step 2's tool_call fell outside the window,
        # so it becomes a root instead of pointing at a missing step.
        self.assertEqual(buf.getvalue(),
                         "[2] tool_result search\n"
                         "  [3] model_call gpt-5\n"
                         "    [4] tool_call fetch\n")

    def test_since_until_json_is_the_windowed_tree(self):
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                trace_log(path, since="2026-11-22T10:03:00Z",
                        as_json=True)
        tree = json.loads(buf.getvalue())
        self.assertEqual([n["seq"] for n in tree], [3])
        self.assertEqual([n["seq"] for n in tree[0]["children"]], [4])

    def test_last_keeps_only_recent_steps(self):
        from datetime import datetime, timezone
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            now = datetime(2026, 11, 22, 10, 6, tzinfo=timezone.utc)
            with redirect_stdout(buf):
                trace_log(path, last="3m", now=now)
        self.assertEqual(buf.getvalue(),
                         "[3] model_call gpt-5\n"
                         "  [4] tool_call fetch\n"
                         "    [5] tool_result fetch\n")

    def test_step_with_unparseable_timestamp_never_matches(self):
        records = _demo_records()
        records.insert(3, _record(99, "tool_call", {"tool": "search"},
                                  "not-a-time"))
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d, records)
            with redirect_stdout(buf):
                trace_log(path, since="2026-11-22T10:00:00Z")
        self.assertNotIn("[99]", buf.getvalue())
        self.assertIn("[5] tool_result fetch", buf.getvalue())

    def test_bad_last_value_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with self.assertRaises(ValueError):
                trace_log(path, last="soon")

    def test_since_after_until_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with self.assertRaises(ValueError):
                trace_log(path, since="2026-11-22T10:05:00Z",
                        until="2026-11-22T10:01:00Z")

    def test_last_combined_with_since_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with self.assertRaises(ValueError):
                trace_log(path, last="10m",
                        since="2026-11-22T10:00:00Z")

    def test_cli_trace_window_and_bad_window_exit_code(self):
        buf = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                self.assertEqual(main(["trace", path,
                                       "--since", "2026-11-22T10:02:00Z",
                                       "--until", "2026-11-22T10:04:00Z"]),
                                 0)
            self.assertEqual(buf.getvalue(),
                             "[2] tool_result search\n"
                             "  [3] model_call gpt-5\n"
                             "    [4] tool_call fetch\n")
            self.assertEqual(main(["trace", path, "--last", "soon"]), 2)
            self.assertEqual(main(["trace", path, "--last", "10m",
                                   "--since", "2026-11-22T10:00:00Z"]), 2)


class TraceLogFilterTest(unittest.TestCase):
    """--type / --model / --tool: the same slice the trace
    resource's ?type= / ?model= / ?tool= filters return and the
    summarize_trace prompt's arguments summarise."""

    def _trace(self, path, **kwargs):
        buf = io.StringIO()
        with redirect_stdout(buf):
            trace_log(path, **kwargs)
        return buf.getvalue()

    def test_type_filter_traces_only_that_type(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            # Only the tool_calls; their model_call parents were
            # filtered out, so the links rebuild among the kept
            # steps: the second hangs off the previous kept step.
            self.assertEqual(self._trace(path, type="tool_call"),
                             "[1] tool_call search\n"
                             "  [4] tool_call fetch\n")

    def test_model_filter_traces_only_that_model(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            self.assertEqual(self._trace(path, model="gpt-5"),
                             "[0] model_call gpt-5\n"
                             "  [3] model_call gpt-5\n")

    def test_tool_filter_traces_only_that_tool(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            self.assertEqual(self._trace(path, tool="search"),
                             "[1] tool_call search\n"
                             "  [2] tool_result search\n")
            self.assertEqual(self._trace(path, tool="fetch"),
                             "[4] tool_call fetch\n"
                             "  [5] tool_result fetch\n")

    def test_tool_filter_json_is_the_filtered_tree(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            tree = json.loads(self._trace(path, tool="search",
                                          as_json=True))
        self.assertEqual([n["seq"] for n in tree], [1])
        self.assertEqual([n["seq"] for n in tree[0]["children"]], [2])

    def test_filter_and_window_combine(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            # The window drops the search call; the known tool
            # still traces, with its result as a root.
            self.assertEqual(
                self._trace(path, tool="search",
                            since="2026-11-22T10:02:00Z",
                            until="2026-11-22T10:03:00Z"),
                "[2] tool_result search\n")

    def test_known_name_windowed_out_is_the_empty_trace(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            # Checked against the whole session before the window,
            # like the resource and the prompt: not an error.
            self.assertEqual(
                self._trace(path, tool="search",
                            since="2026-11-22T11:00:00Z"),
                "\n")
            self.assertEqual(
                json.loads(self._trace(path, model="gpt-5",
                                       since="2026-11-22T11:00:00Z",
                                       as_json=True)),
                [])

    def test_unknown_and_empty_names_raise(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            for kwargs in ({"type": "nope"}, {"model": "nope"},
                           {"tool": "nope"}, {"type": ""},
                           {"model": ""}, {"tool": ""}):
                with self.assertRaises(ValueError):
                    trace_log(path, **kwargs)

    def test_summary_type_and_session_model_do_not_count(self):
        records = _demo_records()
        records[-1]["payload"] = {"events": 6, "model": "session-only",
                                  "tool": "summary-tool"}
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d, records)
            for kwargs in ({"type": "summary"},
                           {"model": "session-only"},
                           {"tool": "summary-tool"}):
                with self.assertRaises(ValueError):
                    trace_log(path, **kwargs)

    def test_more_than_one_filter_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            for kwargs in ({"type": "tool_call", "model": "gpt-5"},
                           {"type": "tool_call", "tool": "search"},
                           {"model": "gpt-5", "tool": "search"}):
                with self.assertRaises(ValueError):
                    trace_log(path, **kwargs)

    def test_filter_works_on_a_db_store(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "run.db")
            with Recorder(path, task="t") as rec:
                rec.record("model_call", {"model": "gpt-5"})
                rec.record("tool_call", {"tool": "search", "args": {}})
                rec.record("tool_result",
                           {"tool": "search", "result": "ok"})
            self.assertEqual(self._trace(path, tool="search"),
                             "[1] tool_call search\n"
                             "  [2] tool_result search\n")

    def test_cli_trace_filters_and_bad_filter_exit_code(self):
        buf = io.StringIO()
        err = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                self.assertEqual(main(["trace", path,
                                       "--tool", "search"]), 0)
            self.assertEqual(buf.getvalue(),
                             "[1] tool_call search\n"
                             "  [2] tool_result search\n")
            buf = io.StringIO()
            with redirect_stdout(buf):
                self.assertEqual(main(["trace", path,
                                       "--type", "model_call",
                                       "--json"]), 0)
            tree = json.loads(buf.getvalue())
            self.assertEqual([n["seq"] for n in tree], [0])
            self.assertEqual([n["seq"] for n in tree[0]["children"]],
                             [3])
            with redirect_stderr(err):
                self.assertEqual(main(["trace", path,
                                       "--model", "nope"]), 2)
                self.assertEqual(main(["trace", path, "--tool", ""]), 2)
                self.assertEqual(main(["trace", path,
                                       "--type", "tool_call",
                                       "--tool", "search"]), 2)
        self.assertIn("no model 'nope' in this session",
                      err.getvalue())


class TraceLogSeqTest(unittest.TestCase):
    """--seq: the subtree the blackbox_trace_tree tool's seq
    argument returns and the trace/{seq} template serves, from
    the shell."""

    def _trace(self, path, **kwargs):
        buf = io.StringIO()
        with redirect_stdout(buf):
            trace_log(path, **kwargs)
        return buf.getvalue()

    def test_seq_prints_only_that_subtree(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            self.assertEqual(self._trace(path, seq=2),
                             "[2] tool_result search\n"
                             "  [3] model_call gpt-5\n"
                             "    [4] tool_call fetch\n"
                             "      [5] tool_result fetch\n")

    def test_seq_json_is_the_subtree_node(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            node = json.loads(self._trace(path, seq=1, as_json=True))
            self.assertEqual(node, trace_subtree(_demo_records(), 1))

    def test_unknown_and_summary_seq_raise(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            for seq in (99, 6, -1):
                with self.assertRaises(ValueError):
                    trace_log(path, seq=seq)

    def test_non_integer_seq_raises(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            for seq in ("1", 1.0, True):
                with self.assertRaises(ValueError):
                    trace_log(path, seq=seq)

    def test_seq_read_after_window_and_filter(self):
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            # The window drops seq 1; the slice keeps it.
            with self.assertRaises(ValueError):
                trace_log(path, seq=1,
                          since="2026-11-22T10:03:00Z")
            self.assertEqual(
                self._trace(path, seq=1, tool="search"),
                "[1] tool_call search\n  [2] tool_result search\n")
            with self.assertRaises(ValueError):
                trace_log(path, seq=4, tool="search")

    def test_seq_works_on_a_db_store(self):
        with tempfile.TemporaryDirectory() as d:
            path = os.path.join(d, "run.db")
            with Recorder(path, task="t") as rec:
                rec.record("model_call", {"model": "gpt-5"})
                rec.record("tool_call", {"tool": "search", "args": {}})
                rec.record("tool_result",
                           {"tool": "search", "result": "ok"})
            self.assertEqual(self._trace(path, seq=1),
                             "[1] tool_call search\n"
                             "  [2] tool_result search\n")

    def test_cli_trace_seq_and_bad_seq_exit_code(self):
        buf = io.StringIO()
        err = io.StringIO()
        with tempfile.TemporaryDirectory() as d:
            path = _write_log(d)
            with redirect_stdout(buf):
                self.assertEqual(main(["trace", path, "--seq", "3"]), 0)
            self.assertTrue(buf.getvalue().startswith(
                "[3] model_call gpt-5\n"))
            with redirect_stderr(err):
                self.assertEqual(main(["trace", path, "--seq", "99"]), 2)
                self.assertEqual(main(["trace", path, "--seq", "6"]), 2)
        self.assertIn("no step 99 in this session", err.getvalue())


if __name__ == "__main__":
    unittest.main()
