"""Session aggregates: per-session totals are computed from the
records, read-only, and the CLI prints them as a report or JSON."""

import io
import json
import os
import tempfile
import unittest
from contextlib import redirect_stdout
from datetime import datetime, timezone

from blackbox import Recorder
from blackbox.__main__ import main
from blackbox.aggregates import (aggregates_log, cost_slice,
                                  cost_totals, cost_totals_log,
                                  errors_log, errors_slice,
                                  format_cost_slice, format_errors,
                                  limit_errors,
                                  session_aggregates, session_errors)


def _record(seq, event_type, payload, tokens=None, ts="2026-11-22T10:00:00Z"):
    return {"seq": seq, "ts": ts, "type": event_type, "payload": payload,
            "tokens": tokens, "prev_hash": "0" * 64, "hash": "0" * 64}


class SessionAggregatesTest(unittest.TestCase):
    def setUp(self):
        self.records = [
            _record(0, "model_call", {"model": "gpt-5", "prompt": "plan"},
                    {"input": 1000, "output": 500}, "2026-11-22T10:00:00Z"),
            _record(1, "tool_call", {"tool": "search", "args": {"q": "x"}},
                    None, "2026-11-22T10:01:00Z"),
            _record(2, "tool_result", {"tool": "search", "result": "ok"},
                    None, "2026-11-22T10:01:30Z"),
            _record(3, "tool_result", {"tool": "fetch",
                                       "result": "error: 404"},
                    None, "2026-11-22T10:04:00Z"),
            _record(4, "model_call", {"model": "unknown-model",
                                      "prompt": "p"},
                    {"input": 9000, "output": 9000}, "2026-11-22T10:04:30Z"),
            _record(5, "model_call", {"model": "gpt-5", "prompt": "small"},
                    50, "2026-11-22T10:05:00Z"),
            _record(6, "summary", {"events": 6, "total_tokens": 19550},
                    None, "2026-11-22T10:06:00Z"),
        ]

    def test_steps_exclude_summary_and_duration_is_first_to_last(self):
        agg = session_aggregates(self.records)
        self.assertEqual(agg["steps"], 6)
        self.assertEqual(agg["started"], "2026-11-22T10:00:00Z")
        self.assertEqual(agg["ended"], "2026-11-22T10:05:00Z")
        self.assertEqual(agg["duration_seconds"], 300.0)

    def test_by_type_and_by_tool_counts(self):
        agg = session_aggregates(self.records)
        self.assertEqual(agg["by_type"],
                         {"model_call": 3, "tool_call": 1,
                          "tool_result": 2})
        self.assertEqual(agg["by_tool"], {"search": 1})

    def test_by_model_costs_priced_calls_and_never_guesses_unpriced(self):
        agg = session_aggregates(self.records)
        gpt5 = agg["by_model"]["gpt-5"]
        self.assertEqual(gpt5["calls"], 2)
        self.assertEqual(gpt5["input_tokens"], 1000)
        self.assertEqual(gpt5["output_tokens"], 500)
        self.assertEqual(gpt5["tokens"], 50)
        # 1000 in at $1.25/1M + 500 out at $10/1M = $0.00625; the
        # plain-int 50 tokens are counted but not priced.
        self.assertEqual(gpt5["cost_usd"], 0.00625)
        unknown = agg["by_model"]["unknown-model"]
        self.assertEqual(unknown["cost_usd"], None)
        self.assertEqual(agg["total_tokens"], 19550)
        self.assertEqual(agg["total_cost_usd"], 0.00625)
        # Unpriced: the unknown model, and the gpt-5 call with a plain
        # int token count (no input/output split to price).
        self.assertEqual(agg["unpriced_model_calls"], 2)

    def test_errors_list_the_error_seqs(self):
        agg = session_aggregates(self.records)
        self.assertEqual(agg["errors"], 1)
        self.assertEqual(agg["error_seqs"], [3])

    def test_slowest_step_is_the_longest_gap_to_the_next_step(self):
        agg = session_aggregates(self.records)
        # seq 2 waits 150s for seq 3; seq 3 waits 30s; seq 0 waits 60s.
        self.assertEqual(agg["slowest_step"],
                         {"seq": 2, "type": "tool_result",
                          "latency_seconds": 150.0})

    def test_checkpoint_counts_compacted_records_and_excludes_them(self):
        records = ([_record(0, "checkpoint",
                            {"compacted_count": 40,
                             "head_hash": "ab" * 32},
                            None, "2026-11-22T09:00:00Z")]
                   + self.records)
        agg = session_aggregates(records)
        self.assertEqual(agg["steps"], 6)
        self.assertEqual(agg["compacted_count"], 40)

    def test_sampled_out_comes_from_the_summary(self):
        records = self.records[:-1] + [
            _record(6, "summary", {"events": 6, "total_tokens": 19550,
                                   "sampled_out": 3},
                    None, "2026-11-22T10:06:00Z")]
        agg = session_aggregates(records)
        self.assertEqual(agg["sampled_out"], 3)

    def test_empty_log_has_no_duration_or_slowest_step(self):
        agg = session_aggregates([])
        self.assertEqual(agg["steps"], 0)
        self.assertIsNone(agg["started"])
        self.assertIsNone(agg["duration_seconds"])
        self.assertIsNone(agg["slowest_step"])
        self.assertEqual(agg["total_cost_usd"], 0.0)


class AggregatesLogTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        with Recorder(self.path, task="test") as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "plan"},
                       tokens={"input": 1000, "output": 500})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "x"}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "error: timeout"})

    def tearDown(self):
        self.tmp.cleanup()

    def test_report_names_steps_tokens_cost_and_error(self):
        out = io.StringIO()
        with redirect_stdout(out):
            agg = aggregates_log(self.path)
        text = out.getvalue()
        self.assertEqual(agg["steps"], 3)
        self.assertIn("session: 3 steps", text)
        self.assertIn("tokens: 1500", text)
        self.assertIn("cost: $0.006250", text)
        self.assertIn("errors: 1", text)

    def test_json_output_round_trips(self):
        out = io.StringIO()
        with redirect_stdout(out):
            aggregates_log(self.path, as_json=True)
        data = json.loads(out.getvalue())
        self.assertEqual(data["steps"], 3)
        self.assertEqual(data["by_model"]["gpt-5"]["cost_usd"], 0.00625)

    def test_cli_aggregates_command(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["aggregates", self.path]), 0)
        self.assertIn("session: 3 steps", out.getvalue())

    def test_cli_aggregates_json(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["aggregates", self.path, "--json"]), 0)
        data = json.loads(out.getvalue())
        self.assertEqual(data["steps"], 3)

    def test_cli_aggregates_last(self):
        # The log was just recorded, so --last 1d (and the compound
        # 1h30m) matches every step; a bare number is an error.
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["aggregates", self.path, "--last", "1d"]), 0)
        self.assertIn("session: 3 steps", out.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["aggregates", self.path, "--last", "1h30m"]), 0)
            self.assertEqual(
                main(["aggregates", self.path, "--last", "10"]), 2)

    def test_cli_aggregates_since_until(self):
        # The log was just recorded, so a wide absolute window
        # matches every step; a bad bound, a reversed window, and
        # --last combined with --since are all errors, exit code 2.
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["aggregates", self.path, "--since",
                      "2026-11-01T00:00:00Z", "--until",
                      "2027-01-01T00:00:00Z"]), 0)
        self.assertIn("session: 3 steps", out.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["aggregates", self.path, "--since",
                      "tomorrow"]), 2)
            self.assertEqual(
                main(["aggregates", self.path, "--since",
                      "2027-01-01T00:00:00Z", "--until",
                      "2026-01-01T00:00:00Z"]), 2)
            self.assertEqual(
                main(["aggregates", self.path, "--last", "1d",
                      "--since", "2026-11-01T00:00:00Z"]), 2)

    def test_works_on_sqlite_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        with Recorder(db_path, task="test") as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "plan"},
                       tokens={"input": 1000, "output": 500})
        out = io.StringIO()
        with redirect_stdout(out):
            agg = aggregates_log(db_path)
        self.assertEqual(agg["steps"], 1)
        self.assertEqual(agg["total_cost_usd"], 0.00625)


class AggregatesSliceLogTest(unittest.TestCase):
    # `blackbox aggregates --model` / `--tool`: the slice every
    # other aggregates surface already had (the blackbox_aggregates
    # tool's model/tool argument, the summarize_aggregates prompt,
    # the aggregates/model and aggregates/tool templates and the
    # ?model= / ?tool= resource query), through the shared
    # cost_slice — so it is the same entry `blackbox costs
    # --model` / `--tool` prints.
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        with Recorder(self.path, task="test") as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "plan"},
                       tokens={"input": 1000, "output": 500})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "x"}})
            rec.record("tool_call", {"tool": "fetch",
                                     "args": {"url": "y"}})

    def tearDown(self):
        self.tmp.cleanup()

    def test_model_report_prints_only_that_model(self):
        out = io.StringIO()
        with redirect_stdout(out):
            entry = aggregates_log(self.path, model="gpt-5")
        text = out.getvalue()
        self.assertEqual(entry,
                         {"model": "gpt-5", "calls": 1,
                          "input_tokens": 1000, "output_tokens": 500,
                          "tokens": 0, "cost_usd": 0.00625})
        self.assertIn("aggregates for model gpt-5:", text)
        self.assertIn("gpt-5: 1 calls, 1000 in / 500 out / 0 tokens "
                      "-> $0.006250", text)
        self.assertNotIn("session:", text)
        self.assertNotIn("search:", text)

    def test_tool_json_round_trips_and_matches_costs(self):
        out = io.StringIO()
        with redirect_stdout(out):
            aggregates_log(self.path, tool="search", as_json=True)
        data = json.loads(out.getvalue())
        self.assertEqual(data, {"tool": "search", "calls": 1,
                                "input_tokens": 1000,
                                "output_tokens": 500, "tokens": 0,
                                "cost_usd": 0.00625,
                                "unpriced_calls": 0})
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                data, cost_totals_log(self.path, tool="search",
                                      as_json=True))

    def test_unknown_or_empty_name_is_an_error(self):
        for kwargs in ({"model": "nope"}, {"model": ""},
                       {"tool": "nope"}, {"tool": ""}):
            with self.assertRaises(ValueError):
                aggregates_log(self.path, **kwargs)

    def test_model_and_tool_cannot_be_combined(self):
        with self.assertRaises(ValueError):
            aggregates_log(self.path, model="gpt-5", tool="search")

    def test_window_that_drops_the_slice_is_an_error(self):
        # The window is applied before the slice is read, like the
        # aggregates templates: a window after the run drops every
        # step, so the model and the tool are not in the session.
        with self.assertRaises(ValueError):
            aggregates_log(self.path, model="gpt-5",
                           since="2027-01-01T00:00:00Z")
        with self.assertRaises(ValueError):
            aggregates_log(self.path, tool="search",
                           since="2027-01-01T00:00:00Z")
        out = io.StringIO()
        with redirect_stdout(out):
            entry = aggregates_log(
                self.path, model="gpt-5",
                since="2026-11-01T00:00:00Z",
                until="2027-01-01T00:00:00Z")
        self.assertEqual(entry["cost_usd"], 0.00625)

    def test_unpriced_model_says_unpriced_never_a_guess(self):
        path = os.path.join(self.tmp.name, "unpriced.jsonl")
        with Recorder(path, task="test") as rec:
            rec.record("model_call", {"model": "unknown-model",
                                      "prompt": "p"},
                       tokens={"input": 100, "output": 50})
        out = io.StringIO()
        with redirect_stdout(out):
            entry = aggregates_log(path, model="unknown-model")
        self.assertIsNone(entry["cost_usd"])
        self.assertIn("unknown-model: 1 calls, 100 in / 50 out / "
                      "0 tokens -> unpriced", out.getvalue())

    def test_cli_aggregates_model_and_tool(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["aggregates", self.path, "--model", "gpt-5"]), 0)
        self.assertIn("aggregates for model gpt-5:", out.getvalue())
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["aggregates", self.path, "--tool", "search",
                      "--json"]), 0)
        self.assertEqual(json.loads(out.getvalue())["tool"], "search")
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["aggregates", self.path, "--model", "nope"]), 2)
            self.assertEqual(
                main(["aggregates", self.path, "--tool", ""]), 2)
            self.assertEqual(
                main(["aggregates", self.path, "--model", "gpt-5",
                      "--tool", "search"]), 2)

    def test_works_on_sqlite_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        with Recorder(db_path, task="test") as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "plan"},
                       tokens={"input": 1000, "output": 500})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "x"}})
        with redirect_stdout(io.StringIO()):
            entry = aggregates_log(db_path, tool="search")
        self.assertEqual(entry["cost_usd"], 0.00625)


class CostTotalsTest(unittest.TestCase):
    def setUp(self):
        # seq 0: an orphan tool_call with no model call before it.
        # seq 1 -> seq 2: gpt-5 calls search. seq 4 -> seq 5: an
        # unknown model calls fetch (unpriced). seq 6: a plain-int
        # gpt-5 call that invokes no tool. seq 7 -> seqs 8, 9: one
        # gpt-5-mini call invoking two tools at once.
        self.records = [
            _record(0, "tool_call", {"tool": "lookup", "args": {}},
                    None, "2026-11-22T10:00:00Z"),
            _record(1, "model_call", {"model": "gpt-5", "prompt": "plan"},
                    {"input": 1000, "output": 500},
                    "2026-11-22T10:01:00Z"),
            _record(2, "tool_call", {"tool": "search",
                                     "args": {"q": "x"}},
                    None, "2026-11-22T10:01:30Z"),
            _record(3, "tool_result", {"tool": "search", "result": "ok"},
                    None, "2026-11-22T10:02:00Z"),
            _record(4, "model_call", {"model": "unknown-model",
                                      "prompt": "p"},
                    {"input": 9000, "output": 9000},
                    "2026-11-22T10:03:00Z"),
            _record(5, "tool_call", {"tool": "fetch",
                                     "args": {"url": "u"}},
                    None, "2026-11-22T10:03:30Z"),
            _record(6, "model_call", {"model": "gpt-5", "prompt": "small"},
                    50, "2026-11-22T10:04:00Z"),
            _record(7, "model_call", {"model": "gpt-5-mini",
                                      "prompt": "both"},
                    {"input": 4000, "output": 1000},
                    "2026-11-22T10:05:00Z"),
            _record(8, "tool_call", {"tool": "search",
                                     "args": {"q": "y"}},
                    None, "2026-11-22T10:05:30Z"),
            _record(9, "tool_call", {"tool": "fetch",
                                     "args": {"url": "v"}},
                    None, "2026-11-22T10:06:00Z"),
            _record(10, "summary", {"events": 10, "total_tokens": 24550},
                    None, "2026-11-22T10:07:00Z"),
        ]

    def test_per_model_reuses_model_usage_and_never_guesses(self):
        totals = cost_totals(self.records)
        gpt5 = totals["per_model"]["gpt-5"]
        self.assertEqual(gpt5["calls"], 2)
        self.assertEqual(gpt5["input_tokens"], 1000)
        self.assertEqual(gpt5["output_tokens"], 500)
        self.assertEqual(gpt5["tokens"], 50)
        self.assertEqual(gpt5["cost_usd"], 0.00625)
        mini = totals["per_model"]["gpt-5-mini"]
        # 4000 in at $0.25/1M + 1000 out at $2.00/1M = $0.003.
        self.assertEqual(mini["cost_usd"], 0.003)
        unknown = totals["per_model"]["unknown-model"]
        self.assertEqual(unknown["cost_usd"], None)

    def test_total_and_unpriced_agree_with_session_aggregates(self):
        totals = cost_totals(self.records)
        agg = session_aggregates(self.records)
        self.assertEqual(totals["total_cost_usd"],
                         agg["total_cost_usd"])
        self.assertEqual(totals["unpriced_model_calls"],
                         agg["unpriced_model_calls"])
        # Priced: gpt-5 $0.00625 + gpt-5-mini $0.003. Unpriced: the
        # unknown model and the plain-int gpt-5 call.
        self.assertEqual(totals["total_cost_usd"], 0.00925)
        self.assertEqual(totals["unpriced_model_calls"], 2)

    def test_per_tool_charges_the_invoking_model_call(self):
        totals = cost_totals(self.records)
        search = totals["per_tool"]["search"]
        # Called twice: once by the gpt-5 call ($0.00625), once by
        # the gpt-5-mini call ($0.003).
        self.assertEqual(search["calls"], 2)
        self.assertEqual(search["input_tokens"], 5000)
        self.assertEqual(search["output_tokens"], 1500)
        self.assertEqual(search["cost_usd"], 0.00925)
        self.assertEqual(search["unpriced_calls"], 0)

    def test_per_tool_partial_cost_reports_the_unpriced_share(self):
        totals = cost_totals(self.records)
        fetch = totals["per_tool"]["fetch"]
        # Once by the unknown model (unpriced), once by gpt-5-mini.
        self.assertEqual(fetch["calls"], 2)
        self.assertEqual(fetch["input_tokens"], 13000)
        self.assertEqual(fetch["output_tokens"], 10000)
        self.assertEqual(fetch["cost_usd"], 0.003)
        self.assertEqual(fetch["unpriced_calls"], 1)

    def test_orphan_tool_call_is_counted_but_unpriced(self):
        totals = cost_totals(self.records)
        lookup = totals["per_tool"]["lookup"]
        self.assertEqual(lookup,
                         {"calls": 1, "input_tokens": 0,
                          "output_tokens": 0, "tokens": 0,
                          "cost_usd": None, "unpriced_calls": 0})

    def test_one_call_invoking_two_tools_counts_in_full_under_both(self):
        totals = cost_totals(self.records)
        # The seq 7 call is charged in full to search and to fetch,
        # so the per-tool costs sum to more than the session total.
        per_tool_total = sum(
            (entry["cost_usd"] or 0.0)
            for entry in totals["per_tool"].values())
        self.assertGreater(per_tool_total, totals["total_cost_usd"])

    def test_default_model_prices_a_modelless_call(self):
        records = [_record(0, "model_call", {"prompt": "p"},
                           {"input": 100, "output": 50}),
                   _record(1, "tool_call", {"tool": "search",
                                            "args": {}})]
        totals = cost_totals(records, default_model="gpt-5-mini")
        # 100 in at $0.25/1M + 50 out at $2.00/1M = $0.000125.
        self.assertEqual(
            totals["per_model"]["gpt-5-mini"]["cost_usd"], 0.000125)
        self.assertEqual(totals["total_cost_usd"], 0.000125)
        self.assertEqual(totals["unpriced_model_calls"], 0)
        self.assertEqual(totals["per_tool"]["search"]["cost_usd"],
                         0.000125)

    def test_empty_log_has_empty_breakdowns(self):
        totals = cost_totals([])
        self.assertEqual(totals["per_model"], {})
        self.assertEqual(totals["per_tool"], {})
        self.assertEqual(totals["total_cost_usd"], 0.0)
        self.assertEqual(totals["unpriced_model_calls"], 0)


class SessionErrorsTest(unittest.TestCase):
    def setUp(self):
        # seq 2: a search result mentioning an error. seqs 4 and 5:
        # two fetch failures (an explicit error field, and a result
        # mentioning an error). seq 6: a model_call with an error
        # status. seq 7: a summary — bookkeeping, never an error.
        self.records = [
            _record(0, "model_call", {"model": "gpt-5", "prompt": "plan"},
                    {"input": 1000, "output": 500},
                    "2026-11-22T10:00:00Z"),
            _record(1, "tool_call", {"tool": "search", "args": {"q": "x"}},
                    None, "2026-11-22T10:01:00Z"),
            _record(2, "tool_result", {"tool": "search",
                                       "result": "error: timeout"},
                    None, "2026-11-22T10:01:30Z"),
            _record(3, "tool_call", {"tool": "fetch", "args": {}},
                    None, "2026-11-22T10:02:00Z"),
            _record(4, "tool_result", {"tool": "fetch",
                                       "error": "connection refused"},
                    None, "2026-11-22T10:02:30Z"),
            _record(5, "tool_result", {"tool": "fetch",
                                       "result": "Error: 500"},
                    None, "2026-11-22T10:03:00Z"),
            _record(6, "model_call", {"model": "other-model",
                                      "prompt": "p", "status": "error"},
                    {"input": 100, "output": 50},
                    "2026-11-22T10:04:00Z"),
            _record(7, "summary", {"events": 7, "total_tokens": 1650},
                    None, "2026-11-22T10:05:00Z"),
        ]

    def test_groups_by_type_tool_and_model_newest_first(self):
        data = session_errors(self.records)
        self.assertEqual(data["errors"], 4)
        self.assertEqual(data["error_seqs"], [2, 4, 5, 6])
        # Groups newest first by their newest step; the step
        # numbers inside a group newest first too.
        self.assertEqual(data["groups"], [
            {"type": "model_call", "tool": "", "model": "other-model",
             "count": 1, "seqs": [6]},
            {"type": "tool_result", "tool": "fetch", "model": "",
             "count": 2, "seqs": [5, 4]},
            {"type": "tool_result", "tool": "search", "model": "",
             "count": 1, "seqs": [2]},
        ])

    def test_agrees_with_session_aggregates_error_count(self):
        data = session_errors(self.records)
        agg = session_aggregates(self.records)
        self.assertEqual(data["errors"], agg["errors"])
        self.assertEqual(data["error_seqs"], agg["error_seqs"])

    def test_clean_session_has_no_groups(self):
        records = [r for r in self.records
                   if r["seq"] not in (2, 4, 5, 6)]
        data = session_errors(records)
        self.assertEqual(data, {"errors": 0, "groups": [],
                                "error_seqs": []})

    def test_empty_log_has_no_errors(self):
        data = session_errors([])
        self.assertEqual(data, {"errors": 0, "groups": [],
                                "error_seqs": []})

    def test_limit_keeps_newest_groups_and_reports_omitted(self):
        # The summarize_errors prompt's limit bound, shared:
        # newest groups kept, total error count kept, omitted
        # groups/errors reported, error_seqs narrowed to the
        # kept groups in log order.
        data = limit_errors(session_errors(self.records), 2)
        self.assertEqual(data["errors"], 4)
        self.assertEqual([g["type"] for g in data["groups"]],
                         ["model_call", "tool_result"])
        self.assertEqual(data["groups"][1]["tool"], "fetch")
        self.assertEqual(data["error_seqs"], [4, 5, 6])
        self.assertEqual(data["limit"], 2)
        self.assertEqual(data["groups_total"], 3)
        self.assertEqual(data["groups_omitted"], 1)
        self.assertEqual(data["errors_omitted"], 1)
        text = format_errors(data)
        self.assertIn("4 error steps in 3 groups:", text)
        self.assertIn("  ... and 1 more error steps in 1 more "
                      "groups", text)
        self.assertNotIn("search", text)

    def test_limit_at_or_above_group_count_omits_nothing(self):
        data = limit_errors(session_errors(self.records), 10)
        self.assertEqual(len(data["groups"]), 3)
        self.assertEqual(data["error_seqs"], [2, 4, 5, 6])
        self.assertEqual(data["groups_omitted"], 0)
        self.assertEqual(data["errors_omitted"], 0)
        self.assertNotIn("more error steps", format_errors(data))

    def test_limit_rejects_non_positive_and_wrong_types(self):
        data = session_errors(self.records)
        for bad in (0, -1, True, "2", 2.0, None):
            with self.assertRaises(ValueError, msg=repr(bad)):
                limit_errors(data, bad)


class CostTotalsLogTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        with Recorder(self.path, task="test") as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "plan"},
                       tokens={"input": 1000, "output": 500})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "x"}})
            rec.record("tool_call", {"tool": "fetch",
                                     "args": {"url": "y"}})
            rec.record("tool_result", {"tool": "search",
                                       "result": "error: timeout"})

    def tearDown(self):
        self.tmp.cleanup()

    def test_report_names_total_per_model_and_per_tool(self):
        out = io.StringIO()
        with redirect_stdout(out):
            totals = cost_totals_log(self.path)
        text = out.getvalue()
        self.assertEqual(totals["total_cost_usd"], 0.00625)
        self.assertEqual(totals["per_tool"]["search"]["cost_usd"],
                         0.00625)
        self.assertIn("cost totals: $0.006250 priced "
                      "(0 unpriced model calls)", text)
        self.assertIn("gpt-5: 1 calls, 1000 in / 500 out / 0 tokens "
                      "-> $0.006250", text)
        self.assertIn("search: 1 calls, 1000 in / 500 out / 0 tokens "
                      "-> $0.006250", text)

    def test_json_output_round_trips(self):
        out = io.StringIO()
        with redirect_stdout(out):
            cost_totals_log(self.path, as_json=True)
        data = json.loads(out.getvalue())
        self.assertEqual(data["per_model"]["gpt-5"]["cost_usd"], 0.00625)
        self.assertEqual(data["per_tool"]["search"]["cost_usd"], 0.00625)

    def test_cli_costs_command(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["costs", self.path]), 0)
        self.assertIn("cost totals: $0.006250 priced", out.getvalue())

    def test_cli_costs_json(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["costs", self.path, "--json"]), 0)
        data = json.loads(out.getvalue())
        self.assertEqual(data["total_cost_usd"], 0.00625)

    def test_cli_costs_last(self):
        # The log was just recorded, so --last 1d (and the compound
        # 1h30m) matches every step; a bare number is an error.
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["costs", self.path, "--last", "1d"]), 0)
        self.assertIn("cost totals: $0.006250 priced", out.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["costs", self.path, "--last", "1h30m"]), 0)
            self.assertEqual(
                main(["costs", self.path, "--last", "10"]), 2)

    def test_cli_costs_since_until(self):
        # The log was just recorded, so a wide absolute window
        # matches every step; a bad bound, a reversed window, and
        # --last combined with --until are all errors, exit code 2.
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["costs", self.path, "--since",
                      "2026-11-01T00:00:00Z", "--until",
                      "2027-01-01T00:00:00Z"]), 0)
        self.assertIn("cost totals: $0.006250 priced", out.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["costs", self.path, "--since",
                      "2026-11-22T10:00:00"]), 2)
            self.assertEqual(
                main(["costs", self.path, "--since",
                      "2027-01-01T00:00:00Z", "--until",
                      "2026-01-01T00:00:00Z"]), 2)
            self.assertEqual(
                main(["costs", self.path, "--last", "1d",
                      "--until", "2027-01-01T00:00:00Z"]), 2)


    def test_costs_tool_report_prints_only_that_tool(self):
        # The same model call invoked both tools, so each is charged
        # the full $0.006250; the filtered report names only fetch.
        out = io.StringIO()
        with redirect_stdout(out):
            entry = cost_totals_log(self.path, tool="fetch")
        text = out.getvalue()
        self.assertEqual(entry,
                         {"tool": "fetch", "calls": 1,
                          "input_tokens": 1000, "output_tokens": 500,
                          "tokens": 0, "cost_usd": 0.00625,
                          "unpriced_calls": 0})
        self.assertIn("cost totals for tool fetch:", text)
        self.assertIn("fetch: 1 calls, 1000 in / 500 out / 0 tokens "
                      "-> $0.006250", text)
        self.assertNotIn("search:", text)
        self.assertNotIn("per model:", text)

    def test_costs_tool_json_round_trips(self):
        out = io.StringIO()
        with redirect_stdout(out):
            cost_totals_log(self.path, tool="search", as_json=True)
        data = json.loads(out.getvalue())
        self.assertEqual(data, {"tool": "search", "calls": 1,
                                "input_tokens": 1000,
                                "output_tokens": 500, "tokens": 0,
                                "cost_usd": 0.00625,
                                "unpriced_calls": 0})

    def test_costs_tool_unknown_or_empty_is_an_error(self):
        for bad in ("nope", ""):
            with self.assertRaises(ValueError):
                cost_totals_log(self.path, tool=bad)

    def test_costs_tool_window_that_drops_the_tool_is_an_error(self):
        # A window after the run drops every step, so the tool is
        # not in the session — the same rule as the costs/tool
        # template.
        with self.assertRaises(ValueError):
            cost_totals_log(self.path, tool="search",
                            since="2027-01-01T00:00:00Z")

    def test_costs_tool_unpriced_call_says_unpriced_never_a_guess(self):
        # A tool invoked by an unknown model has no price: the
        # slice is still there, with cost None and the line saying
        # unpriced.
        path = os.path.join(self.tmp.name, "unpriced.jsonl")
        with Recorder(path, task="test") as rec:
            rec.record("model_call", {"model": "unknown-model",
                                      "prompt": "p"},
                       tokens={"input": 100, "output": 50})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "x"}})
        out = io.StringIO()
        with redirect_stdout(out):
            entry = cost_totals_log(path, tool="search")
        self.assertIsNone(entry["cost_usd"])
        self.assertEqual(entry["unpriced_calls"], 1)
        self.assertIn("search: 1 calls, 100 in / 50 out / 0 tokens "
                      "-> unpriced (1 unpriced)", out.getvalue())

    def test_cost_slice_matches_the_full_totals(self):
        with redirect_stdout(io.StringIO()):
            totals = cost_totals_log(self.path)
        self.assertEqual(cost_slice(totals, "tool", "search"),
                         {"tool": "search", "calls": 1,
                          "input_tokens": 1000, "output_tokens": 500,
                          "tokens": 0, "cost_usd": 0.00625,
                          "unpriced_calls": 0})
        self.assertEqual(cost_slice(totals, "model", "gpt-5"),
                         {"model": "gpt-5", "calls": 1,
                          "input_tokens": 1000, "output_tokens": 500,
                          "tokens": 0, "cost_usd": 0.00625})
        self.assertIsNone(cost_slice(totals, "tool", "nope"))
        self.assertIsNone(cost_slice(totals, "model", "nope"))

    def test_format_cost_slice_is_the_line_the_full_report_prints(self):
        with redirect_stdout(io.StringIO()):
            totals = cost_totals_log(self.path)
        full = io.StringIO()
        with redirect_stdout(full):
            cost_totals_log(self.path)
        line = format_cost_slice(
            "tool", "search", totals["per_tool"]["search"])
        self.assertIn(line, full.getvalue())

    def test_cli_costs_tool(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["costs", self.path, "--tool", "search"]), 0)
        self.assertIn("cost totals for tool search:", out.getvalue())
        self.assertIn("search: 1 calls, 1000 in / 500 out / 0 tokens "
                      "-> $0.006250", out.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["costs", self.path, "--tool", "search",
                      "--json"]), 0)
            self.assertEqual(
                main(["costs", self.path, "--tool", "nope"]), 2)
            self.assertEqual(
                main(["costs", self.path, "--tool", ""]), 2)


class CostTotalsModelLogTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        with Recorder(self.path, task="test") as rec:
            rec.record("model_call", {"model": "gpt-5", "prompt": "plan"},
                       tokens={"input": 1000, "output": 500})
            rec.record("tool_call", {"tool": "search",
                                     "args": {"query": "x"}})
            rec.record("model_call", {"model": "gpt-5-mini",
                                      "prompt": "draft"},
                       tokens={"input": 2000, "output": 1000})

    def tearDown(self):
        self.tmp.cleanup()

    def test_costs_model_report_prints_only_that_model(self):
        # gpt-5-mini: 2000 * $0.25 + 1000 * $2.00 per 1M tokens.
        out = io.StringIO()
        with redirect_stdout(out):
            entry = cost_totals_log(self.path, model="gpt-5-mini")
        text = out.getvalue()
        self.assertEqual(entry,
                         {"model": "gpt-5-mini", "calls": 1,
                          "input_tokens": 2000, "output_tokens": 1000,
                          "tokens": 0, "cost_usd": 0.0025})
        self.assertIn("cost totals for model gpt-5-mini:", text)
        self.assertIn("gpt-5-mini: 1 calls, 2000 in / 1000 out / 0 "
                      "tokens -> $0.002500", text)
        self.assertNotIn("  gpt-5: 1 calls", text)
        self.assertNotIn("per tool:", text)

    def test_costs_model_json_round_trips(self):
        out = io.StringIO()
        with redirect_stdout(out):
            cost_totals_log(self.path, model="gpt-5", as_json=True)
        data = json.loads(out.getvalue())
        self.assertEqual(data, {"model": "gpt-5", "calls": 1,
                                "input_tokens": 1000,
                                "output_tokens": 500, "tokens": 0,
                                "cost_usd": 0.00625})

    def test_costs_model_unknown_or_empty_is_an_error(self):
        for bad in ("nope", ""):
            with self.assertRaises(ValueError):
                cost_totals_log(self.path, model=bad)

    def test_costs_model_window_that_drops_the_model_is_an_error(self):
        # A window after the run drops every step, so the model is
        # not in the session — the same rule as the costs/model
        # template.
        with self.assertRaises(ValueError):
            cost_totals_log(self.path, model="gpt-5",
                            since="2027-01-01T00:00:00Z")

    def test_costs_model_unpriced_says_unpriced_never_a_guess(self):
        # A call from an unknown model has no price: the slice is
        # still there, with cost None and the line saying unpriced.
        path = os.path.join(self.tmp.name, "unpriced.jsonl")
        with Recorder(path, task="test") as rec:
            rec.record("model_call", {"model": "unknown-model",
                                      "prompt": "p"},
                       tokens={"input": 100, "output": 50})
        out = io.StringIO()
        with redirect_stdout(out):
            entry = cost_totals_log(path, model="unknown-model")
        self.assertIsNone(entry["cost_usd"])
        self.assertIn("unknown-model: 1 calls, 100 in / 50 out / 0 "
                      "tokens -> unpriced", out.getvalue())

    def test_costs_model_and_tool_together_is_an_error(self):
        with self.assertRaises(ValueError):
            cost_totals_log(self.path, model="gpt-5", tool="search")

    def test_cli_costs_model(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["costs", self.path, "--model", "gpt-5-mini"]), 0)
        self.assertIn("cost totals for model gpt-5-mini:",
                      out.getvalue())
        self.assertIn("gpt-5-mini: 1 calls, 2000 in / 1000 out / 0 "
                      "tokens -> $0.002500", out.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["costs", self.path, "--model", "gpt-5-mini",
                      "--json"]), 0)
            self.assertEqual(
                main(["costs", self.path, "--model", "nope"]), 2)
            self.assertEqual(
                main(["costs", self.path, "--model", ""]), 2)
            self.assertEqual(
                main(["costs", self.path, "--model", "gpt-5",
                      "--tool", "search"]), 2)


NOW = datetime(2026, 11, 22, 10, 6, tzinfo=timezone.utc)


class AggregatesLastTest(unittest.TestCase):
    """--last narrows aggregates and costs to the recent past.

    now is 10:06, so last 5m keeps seqs 1-5 (bound 10:01); seq 0,
    the priced gpt-5 call at 10:00, falls outside the window.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        records = [
            _record(0, "model_call", {"model": "gpt-5", "prompt": "plan"},
                    {"input": 1000, "output": 500},
                    "2026-11-22T10:00:00Z"),
            _record(1, "tool_call", {"tool": "search", "args": {"q": "x"}},
                    None, "2026-11-22T10:01:00Z"),
            _record(2, "tool_result", {"tool": "search", "result": "ok"},
                    None, "2026-11-22T10:01:30Z"),
            _record(3, "tool_result", {"tool": "fetch",
                                       "result": "error: 404"},
                    None, "2026-11-22T10:04:00Z"),
            _record(4, "model_call", {"model": "unknown-model",
                                      "prompt": "p"},
                    {"input": 9000, "output": 9000},
                    "2026-11-22T10:04:30Z"),
            _record(5, "model_call", {"model": "gpt-5", "prompt": "small"},
                    50, "2026-11-22T10:05:00Z"),
            _record(6, "summary", {"events": 6, "total_tokens": 19550,
                                   "sampled_out": 2},
                    None, "2026-11-22T10:06:00Z"),
            _record(7, "checkpoint", {"compacted_count": 3,
                                      "head_hash": "ab" * 32},
                    None, "2026-11-22T09:00:00Z"),
        ]
        with open(self.path, "w", encoding="utf-8") as f:
            for record in records:
                f.write(json.dumps(record) + "\n")

    def tearDown(self):
        self.tmp.cleanup()

    def test_aggregates_last_keeps_only_recent_steps(self):
        out = io.StringIO()
        with redirect_stdout(out):
            agg = aggregates_log(self.path, last="5m", now=NOW)
        self.assertEqual(agg["steps"], 5)
        self.assertEqual(agg["started"], "2026-11-22T10:01:00Z")
        self.assertEqual(agg["ended"], "2026-11-22T10:05:00Z")
        self.assertEqual(agg["duration_seconds"], 240.0)
        # seq 4 (18000 tokens) + seq 5 (50); the priced seq 0 call
        # is outside the window, so nothing is priced.
        self.assertEqual(agg["total_tokens"], 18050)
        self.assertEqual(agg["total_cost_usd"], 0.0)
        self.assertEqual(agg["unpriced_model_calls"], 2)
        self.assertEqual(agg["errors"], 1)
        self.assertEqual(agg["by_model"]["gpt-5"]["calls"], 1)
        self.assertIn("session: 5 steps", out.getvalue())

    def test_aggregates_last_keeps_whole_log_bookkeeping(self):
        # The summary and checkpoint are bookkeeping about the whole
        # log, so sampled_out and compacted_count survive the window.
        out = io.StringIO()
        with redirect_stdout(out):
            agg = aggregates_log(self.path, last="5m", now=NOW)
        self.assertEqual(agg["sampled_out"], 2)
        self.assertEqual(agg["compacted_count"], 3)

    def test_aggregates_last_rejects_bad_duration(self):
        for bad in ("10", "1.5m", "0m", "", "next week"):
            with self.assertRaises(ValueError):
                aggregates_log(self.path, last=bad, now=NOW)

    def test_costs_last_keeps_only_recent_steps(self):
        out = io.StringIO()
        with redirect_stdout(out):
            totals = cost_totals_log(self.path, last="5m", now=NOW)
        self.assertEqual(totals["total_cost_usd"], 0.0)
        self.assertEqual(totals["unpriced_model_calls"], 2)
        self.assertEqual(totals["per_model"]["gpt-5"]["calls"], 1)
        self.assertIsNone(totals["per_model"]["gpt-5"]["cost_usd"])
        self.assertEqual(totals["per_model"]["unknown-model"]["calls"], 1)
        # The search tool_call is in the window, but the model_call
        # that invoked it is not, so it is counted as an orphan with
        # no tokens and no cost.
        self.assertEqual(totals["per_tool"]["search"]["calls"], 1)
        self.assertIsNone(totals["per_tool"]["search"]["cost_usd"])
        self.assertIn("cost totals: $0.000000 priced", out.getvalue())

    def test_costs_last_rejects_bad_duration(self):
        for bad in ("10", "1.5m", "0m", "", "next week"):
            with self.assertRaises(ValueError):
                cost_totals_log(self.path, last=bad, now=NOW)


class AggregatesSinceUntilTest(unittest.TestCase):
    """--since / --until narrow aggregates and costs to an absolute
    window.

    Same fixture as AggregatesLastTest, plus a step stamped with a
    naive timestamp (seq 8, no timezone) that never matches a window.
    The closed window [10:01:00Z, 10:04:30Z] keeps seqs 1-4: the
    priced gpt-5 call at 10:00 and the small gpt-5 call at 10:05
    fall outside it.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        records = [
            _record(0, "model_call", {"model": "gpt-5", "prompt": "plan"},
                    {"input": 1000, "output": 500},
                    "2026-11-22T10:00:00Z"),
            _record(1, "tool_call", {"tool": "search", "args": {"q": "x"}},
                    None, "2026-11-22T10:01:00Z"),
            _record(2, "tool_result", {"tool": "search", "result": "ok"},
                    None, "2026-11-22T10:01:30Z"),
            _record(3, "tool_result", {"tool": "fetch",
                                       "result": "error: 404"},
                    None, "2026-11-22T10:04:00Z"),
            _record(4, "model_call", {"model": "unknown-model",
                                      "prompt": "p"},
                    {"input": 9000, "output": 9000},
                    "2026-11-22T10:04:30Z"),
            _record(5, "model_call", {"model": "gpt-5", "prompt": "small"},
                    50, "2026-11-22T10:05:00Z"),
            _record(6, "summary", {"events": 6, "total_tokens": 19550,
                                   "sampled_out": 2},
                    None, "2026-11-22T10:06:00Z"),
            _record(7, "checkpoint", {"compacted_count": 3,
                                      "head_hash": "ab" * 32},
                    None, "2026-11-22T09:00:00Z"),
            _record(8, "tool_call", {"tool": "search", "args": {}},
                    None, "2026-11-22T10:02:00"),
        ]
        with open(self.path, "w", encoding="utf-8") as f:
            for record in records:
                f.write(json.dumps(record) + "\n")

    def tearDown(self):
        self.tmp.cleanup()

    def test_aggregates_window_keeps_only_in_window_steps(self):
        out = io.StringIO()
        with redirect_stdout(out):
            agg = aggregates_log(
                self.path, since="2026-11-22T10:01:00Z",
                until="2026-11-22T10:04:30Z")
        self.assertEqual(agg["steps"], 4)
        self.assertEqual(agg["started"], "2026-11-22T10:01:00Z")
        self.assertEqual(agg["ended"], "2026-11-22T10:04:30Z")
        self.assertEqual(agg["duration_seconds"], 210.0)
        # Only seq 4 carries tokens (18000); the priced seq 0 call
        # is outside the window, so nothing is priced.
        self.assertEqual(agg["total_tokens"], 18000)
        self.assertEqual(agg["total_cost_usd"], 0.0)
        self.assertEqual(agg["unpriced_model_calls"], 1)
        self.assertEqual(agg["errors"], 1)
        self.assertNotIn("gpt-5", agg["by_model"])
        # The naive-timestamp step sits inside the window's span but
        # carries no timezone, so it never matches.
        self.assertEqual(agg["by_tool"], {"search": 1})
        self.assertIn("session: 4 steps", out.getvalue())

    def test_aggregates_window_keeps_whole_log_bookkeeping(self):
        # The summary and checkpoint are bookkeeping about the whole
        # log, so sampled_out and compacted_count survive the window.
        out = io.StringIO()
        with redirect_stdout(out):
            agg = aggregates_log(
                self.path, since="2026-11-22T10:01:00Z",
                until="2026-11-22T10:04:30Z")
        self.assertEqual(agg["sampled_out"], 2)
        self.assertEqual(agg["compacted_count"], 3)

    def test_aggregates_since_only_and_until_only(self):
        out = io.StringIO()
        with redirect_stdout(out):
            agg = aggregates_log(self.path,
                                 since="2026-11-22T10:04:00Z")
        self.assertEqual(agg["steps"], 3)
        self.assertEqual(agg["total_tokens"], 18050)
        self.assertEqual(agg["errors"], 1)
        with redirect_stdout(out):
            agg = aggregates_log(self.path,
                                 until="2026-11-22T10:01:00Z")
        self.assertEqual(agg["steps"], 2)
        self.assertEqual(agg["duration_seconds"], 60.0)
        self.assertEqual(agg["total_tokens"], 1500)
        self.assertEqual(agg["total_cost_usd"], 0.00625)

    def test_aggregates_window_compares_as_datetimes(self):
        # A fractional-second bound keeps seq 3 (10:04:00) but drops
        # seq 2 (10:01:30), which a plain string comparison against
        # the whole-second bound would get wrong.
        out = io.StringIO()
        with redirect_stdout(out):
            agg = aggregates_log(
                self.path, since="2026-11-22T10:01:30.500Z",
                until="2026-11-22T10:04:00Z")
        self.assertEqual(agg["steps"], 1)
        self.assertEqual(agg["error_seqs"], [3])

    def test_aggregates_window_accepts_a_timezone_offset(self):
        # 12:01:00+02:00 is 10:01:00Z, so the window is the same one.
        out = io.StringIO()
        with redirect_stdout(out):
            agg = aggregates_log(
                self.path, since="2026-11-22T12:01:00+02:00",
                until="2026-11-22T10:04:30Z")
        self.assertEqual(agg["steps"], 4)

    def test_aggregates_window_rejects_bad_bounds(self):
        for bad in ("tomorrow", "2026-11-22T10:00:00", "", "10m"):
            with self.assertRaises(ValueError):
                aggregates_log(self.path, since=bad)
            with self.assertRaises(ValueError):
                aggregates_log(self.path, until=bad)
        with self.assertRaises(ValueError):
            aggregates_log(self.path,
                           since="2026-11-22T10:05:00Z",
                           until="2026-11-22T10:01:00Z")
        with self.assertRaises(ValueError):
            aggregates_log(self.path, last="5m",
                           since="2026-11-22T10:01:00Z", now=NOW)
        with self.assertRaises(ValueError):
            aggregates_log(self.path, last="5m",
                           until="2026-11-22T10:04:30Z", now=NOW)

    def test_costs_window_keeps_only_in_window_steps(self):
        out = io.StringIO()
        with redirect_stdout(out):
            totals = cost_totals_log(
                self.path, since="2026-11-22T10:01:00Z",
                until="2026-11-22T10:04:30Z")
        self.assertEqual(totals["total_cost_usd"], 0.0)
        self.assertEqual(totals["unpriced_model_calls"], 1)
        self.assertEqual(totals["per_model"]["unknown-model"]["calls"], 1)
        self.assertNotIn("gpt-5", totals["per_model"])
        # The search tool_call is in the window, but the model_call
        # that invoked it is not, so it is counted as an orphan with
        # no tokens and no cost.
        self.assertEqual(totals["per_tool"]["search"]["calls"], 1)
        self.assertIsNone(totals["per_tool"]["search"]["cost_usd"])
        self.assertIn("cost totals: $0.000000 priced", out.getvalue())

    def test_costs_window_rejects_bad_bounds(self):
        for bad in ("tomorrow", "2026-11-22T10:00:00", ""):
            with self.assertRaises(ValueError):
                cost_totals_log(self.path, since=bad)
        with self.assertRaises(ValueError):
            cost_totals_log(self.path,
                            since="2026-11-22T10:05:00Z",
                            until="2026-11-22T10:01:00Z")
        with self.assertRaises(ValueError):
            cost_totals_log(self.path, last="5m",
                            since="2026-11-22T10:01:00Z", now=NOW)


class ErrorsLogTest(unittest.TestCase):
    """`blackbox errors` prints the grouped errors as a report or
    JSON, through the shared `session_errors` — the same
    computation the blackbox://session/errors resource and the
    summarize_errors prompt use, so the three always agree.
    """

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "run.jsonl")
        records = [
            _record(0, "model_call", {"model": "gpt-5", "prompt": "plan"},
                    {"input": 1000, "output": 500},
                    "2026-11-22T10:00:00Z"),
            _record(1, "tool_call", {"tool": "search", "args": {"q": "x"}},
                    None, "2026-11-22T10:01:00Z"),
            _record(2, "tool_result", {"tool": "search",
                                       "result": "error: timeout"},
                    None, "2026-11-22T10:01:30Z"),
            _record(3, "tool_result", {"tool": "fetch",
                                       "result": "error: 404"},
                    None, "2026-11-22T10:04:00Z"),
            _record(4, "tool_result", {"tool": "fetch",
                                       "result": "Error: 500"},
                    None, "2026-11-22T10:04:30Z"),
            _record(5, "model_call", {"model": "other-model",
                                      "prompt": "p", "status": "error"},
                    {"input": 100, "output": 50},
                    "2026-11-22T10:05:00Z"),
            _record(6, "summary", {"events": 6, "total_tokens": 1650},
                    None, "2026-11-22T10:06:00Z"),
        ]
        with open(self.path, "w", encoding="utf-8") as f:
            for record in records:
                f.write(json.dumps(record) + "\n")

    def tearDown(self):
        self.tmp.cleanup()

    def test_report_groups_newest_first_with_seqs_newest_first(self):
        out = io.StringIO()
        with redirect_stdout(out):
            data = errors_log(self.path)
        self.assertEqual(data["errors"], 4)
        self.assertEqual(data["error_seqs"], [2, 3, 4, 5])
        text = out.getvalue()
        self.assertIn("4 error steps in 3 groups:", text)
        # Groups newest first; step numbers inside a group newest
        # first too.
        self.assertIn("  model_call other-model: 1 error (seqs 5)",
                      text)
        self.assertIn("  tool_result fetch: 2 errors (seqs 4, 3)", text)
        self.assertIn("  tool_result search: 1 error (seqs 2)", text)
        self.assertLess(text.index("other-model"),
                        text.index("tool_result fetch"))
        self.assertLess(text.index("tool_result fetch"),
                        text.index("tool_result search"))

    def test_json_output_round_trips(self):
        out = io.StringIO()
        with redirect_stdout(out):
            errors_log(self.path, as_json=True)
        data = json.loads(out.getvalue())
        self.assertEqual(data["errors"], 4)
        self.assertEqual(data["groups"][1],
                         {"type": "tool_result", "tool": "fetch",
                          "model": "", "count": 2, "seqs": [4, 3]})

    def test_clean_session_says_so(self):
        clean = os.path.join(self.tmp.name, "clean.jsonl")
        with open(clean, "w", encoding="utf-8") as f:
            for record in [_record(0, "tool_call",
                                   {"tool": "search", "args": {}},
                                   None, "2026-11-22T10:00:00Z"),
                          _record(1, "summary", {"events": 1},
                                  None, "2026-11-22T10:01:00Z")]:
                f.write(json.dumps(record) + "\n")
        out = io.StringIO()
        with redirect_stdout(out):
            data = errors_log(clean)
        self.assertEqual(data, {"errors": 0, "groups": [],
                                "error_seqs": []})
        self.assertEqual(out.getvalue().strip(),
                         "No error steps recorded yet.")
        self.assertEqual(format_errors(data),
                         "No error steps recorded yet.")

    def test_last_keeps_only_recent_errors(self):
        # NOW is 10:06, so --last 5m keeps steps from 10:01 on —
        # the 10:00 model call is out, all four errors are in.
        out = io.StringIO()
        with redirect_stdout(out):
            data = errors_log(self.path, last="5m", now=NOW)
        self.assertEqual(data["errors"], 4)
        with redirect_stdout(io.StringIO()):
            data = errors_log(self.path, last="2m", now=NOW)
        # From 10:04 on: the two fetch errors and the model error.
        self.assertEqual(data["errors"], 3)
        self.assertEqual(data["error_seqs"], [3, 4, 5])
        self.assertNotIn("search", [g["tool"] for g in data["groups"]])

    def test_since_until_narrows_to_the_window(self):
        out = io.StringIO()
        with redirect_stdout(out):
            data = errors_log(self.path,
                              since="2026-11-22T10:01:00Z",
                              until="2026-11-22T10:04:30Z")
        self.assertEqual(data["errors"], 3)
        self.assertEqual(data["error_seqs"], [2, 3, 4])
        self.assertEqual(data["groups"][0]["tool"], "fetch")
        self.assertIn("3 error steps in 2 groups:", out.getvalue())

    def test_window_rejects_bad_bounds(self):
        for bad in ("10", "1.5m", "0m", "", "next week"):
            with self.assertRaises(ValueError):
                errors_log(self.path, last=bad, now=NOW)
        for bad in ("tomorrow", "2026-11-22T10:00:00", "", "10m"):
            with self.assertRaises(ValueError):
                errors_log(self.path, since=bad)
            with self.assertRaises(ValueError):
                errors_log(self.path, until=bad)
        with self.assertRaises(ValueError):
            errors_log(self.path, since="2026-11-22T10:05:00Z",
                       until="2026-11-22T10:01:00Z")
        with self.assertRaises(ValueError):
            errors_log(self.path, last="5m",
                       since="2026-11-22T10:01:00Z", now=NOW)

    def test_cli_errors_command(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["errors", self.path]), 0)
        self.assertIn("4 error steps in 3 groups:", out.getvalue())

    def test_cli_errors_json(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(main(["errors", self.path, "--json"]), 0)
        data = json.loads(out.getvalue())
        self.assertEqual(data["errors"], 4)

    def test_errors_limit_bounds_groups_like_the_prompt(self):
        out = io.StringIO()
        with redirect_stdout(out):
            data = errors_log(self.path, limit=1)
        self.assertEqual(data["errors"], 4)
        self.assertEqual(len(data["groups"]), 1)
        self.assertEqual(data["error_seqs"], [5])
        self.assertEqual(data["groups_total"], 3)
        self.assertEqual(data["groups_omitted"], 2)
        self.assertEqual(data["errors_omitted"], 3)
        text = out.getvalue()
        self.assertIn("4 error steps in 3 groups:", text)
        self.assertIn("  ... and 3 more error steps in 2 more "
                      "groups", text)
        self.assertNotIn("fetch", text)
        # JSON carries the same bounded dict, and a slice keeps
        # its kind entry under the bound.
        out = io.StringIO()
        with redirect_stdout(out):
            result = errors_log(self.path, type="tool_result",
                                limit=1, as_json=True)
        self.assertEqual(json.loads(out.getvalue()), result)
        self.assertEqual(result["type"], "tool_result")
        self.assertEqual(result["errors"], 3)
        self.assertEqual(result["error_seqs"], [3, 4])
        self.assertEqual(result["groups_omitted"], 1)
        for bad in (0, -2, True, "1"):
            with self.assertRaises(ValueError, msg=repr(bad)):
                errors_log(self.path, limit=bad)

    def test_cli_errors_limit(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["errors", self.path, "--limit", "2"]), 0)
        self.assertIn("4 error steps in 3 groups:", out.getvalue())
        self.assertIn("... and 1 more error steps in 1 more groups",
                      out.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["errors", self.path, "--limit", "0"]), 2)
            self.assertEqual(
                main(["errors", self.path, "--limit", "-1"]), 2)

    def test_cli_errors_bad_window_exits_2(self):
        # A bad --last value, a reversed window, and --last
        # combined with --since are all usage errors, exit code 2.
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["errors", self.path, "--last", "10"]), 2)
            self.assertEqual(
                main(["errors", self.path, "--since",
                      "2027-01-01T00:00:00Z", "--until",
                      "2026-01-01T00:00:00Z"]), 2)
            self.assertEqual(
                main(["errors", self.path, "--last", "1d",
                      "--since", "2026-11-01T00:00:00Z"]), 2)

    def test_errors_slice_matches_the_full_errors(self):
        # The slice is the full grouping filtered to one type: the
        # same groups `session_errors` computes, so the CLI slice,
        # the template slice and the full report always agree.
        from blackbox.replay import load_records
        full = session_errors(load_records(self.path))
        out = io.StringIO()
        with redirect_stdout(out):
            result = errors_log(self.path, type="tool_result")
        self.assertEqual(result,
                         errors_slice(full, "type", "tool_result"))
        self.assertEqual(result["errors"], 3)
        self.assertEqual(result["error_seqs"], [2, 3, 4])
        self.assertEqual(result["groups"],
                         [g for g in full["groups"]
                          if g["type"] == "tool_result"])

    def test_errors_type_report_prints_only_that_type(self):
        out = io.StringIO()
        with redirect_stdout(out):
            result = errors_log(self.path, type="tool_result")
        text = out.getvalue()
        self.assertEqual(result,
                         {"type": "tool_result", "errors": 3,
                          "groups": [
                              {"type": "tool_result", "tool": "fetch",
                               "model": "", "count": 2,
                               "seqs": [4, 3]},
                              {"type": "tool_result", "tool": "search",
                               "model": "", "count": 1, "seqs": [2]}],
                          "error_seqs": [2, 3, 4]})
        self.assertIn("error steps for type tool_result:", text)
        self.assertIn("3 error steps in 2 groups:", text)
        self.assertIn("  tool_result fetch: 2 errors (seqs 4, 3)",
                      text)
        self.assertNotIn("model_call", text)

    def test_errors_type_json_round_trips(self):
        out = io.StringIO()
        with redirect_stdout(out):
            errors_log(self.path, type="model_call", as_json=True)
        data = json.loads(out.getvalue())
        self.assertEqual(data, {"type": "model_call", "errors": 1,
                                "groups": [
                                    {"type": "model_call",
                                     "tool": "",
                                     "model": "other-model",
                                     "count": 1, "seqs": [5]}],
                                "error_seqs": [5]})

    def test_errors_type_unknown_or_empty_is_an_error(self):
        for bad in ("nope", "", "summary"):
            with self.assertRaises(ValueError):
                errors_log(self.path, type=bad)

    def test_errors_type_with_no_errors_prints_empty_groups(self):
        # tool_call ran but never errored: the empty groups, not
        # an error — the same rule as the errors/type template.
        out = io.StringIO()
        with redirect_stdout(out):
            result = errors_log(self.path, type="tool_call")
        self.assertEqual(result, {"type": "tool_call", "errors": 0,
                                  "groups": [], "error_seqs": []})
        self.assertIn("error steps for type tool_call:",
                      out.getvalue())
        self.assertIn("No error steps recorded yet.",
                      out.getvalue())

    def test_errors_type_window_that_drops_the_errors(self):
        # A window after the run drops every error, so the type
        # has no errors in the window — the empty groups, not an
        # error, the same rule as the errors/type template.
        out = io.StringIO()
        with redirect_stdout(out):
            result = errors_log(self.path, type="tool_result",
                                since="2027-01-01T00:00:00Z")
        self.assertEqual(result, {"type": "tool_result",
                                  "errors": 0, "groups": [],
                                  "error_seqs": []})
        with redirect_stdout(io.StringIO()):
            result = errors_log(self.path, type="tool_result",
                                last="2m", now=NOW)
        # From 10:04 on: the two fetch errors only.
        self.assertEqual(result["errors"], 2)
        self.assertEqual(result["error_seqs"], [3, 4])

    def test_cli_errors_type(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["errors", self.path, "--type", "tool_result"]),
                0)
        self.assertIn("error steps for type tool_result:",
                      out.getvalue())
        self.assertIn("tool_result fetch: 2 errors (seqs 4, 3)",
                      out.getvalue())
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["errors", self.path, "--type", "tool_result",
                      "--json"]), 0)
            self.assertEqual(
                main(["errors", self.path, "--type", "nope"]), 2)
            self.assertEqual(
                main(["errors", self.path, "--type", ""]), 2)
            self.assertEqual(
                main(["errors", self.path, "--type", "tool_call"]),
                0)

    def test_errors_tool_report_prints_only_that_tool(self):
        # The same slice the errors/tool template and the
        # ?tool= resource serve, through the shared errors_slice.
        from blackbox.replay import load_records
        full = session_errors(load_records(self.path))
        out = io.StringIO()
        with redirect_stdout(out):
            result = errors_log(self.path, tool="fetch")
        self.assertEqual(result, errors_slice(full, "tool", "fetch"))
        self.assertEqual(result,
                         {"tool": "fetch", "errors": 2,
                          "groups": [
                              {"type": "tool_result", "tool": "fetch",
                               "model": "", "count": 2,
                               "seqs": [4, 3]}],
                          "error_seqs": [3, 4]})
        text = out.getvalue()
        self.assertIn("error steps for tool fetch:", text)
        self.assertIn("2 error steps in 1 groups:", text)
        self.assertNotIn("search", text)
        self.assertNotIn("other-model", text)

    def test_errors_model_report_and_json(self):
        out = io.StringIO()
        with redirect_stdout(out):
            result = errors_log(self.path, model="other-model")
        self.assertEqual(result,
                         {"model": "other-model", "errors": 1,
                          "groups": [
                              {"type": "model_call", "tool": "",
                               "model": "other-model", "count": 1,
                               "seqs": [5]}],
                          "error_seqs": [5]})
        self.assertIn("error steps for model other-model:",
                      out.getvalue())
        out = io.StringIO()
        with redirect_stdout(out):
            errors_log(self.path, tool="search", as_json=True)
        self.assertEqual(json.loads(out.getvalue()),
                         {"tool": "search", "errors": 1,
                          "groups": [
                              {"type": "tool_result", "tool": "search",
                               "model": "", "count": 1, "seqs": [2]}],
                          "error_seqs": [2]})

    def test_errors_tool_model_unknown_or_empty_is_an_error(self):
        for kwargs in ({"tool": "nope"}, {"tool": ""},
                       {"model": "nope"}, {"model": ""}):
            with self.assertRaises(ValueError):
                errors_log(self.path, **kwargs)

    def test_errors_summary_model_does_not_count(self):
        # The summary is bookkeeping, not a step: a model only it
        # names is not a model the session has.
        path = os.path.join(self.tmp.name, "summary-model.jsonl")
        with open(path, "w", encoding="utf-8") as f:
            for record in [
                    _record(0, "tool_call",
                            {"tool": "search", "args": {}},
                            None, "2026-11-22T10:00:00Z"),
                    _record(1, "summary",
                            {"events": 1, "model": "gpt-5"},
                            None, "2026-11-22T10:01:00Z")]:
                f.write(json.dumps(record) + "\n")
        with self.assertRaises(ValueError):
            errors_log(path, model="gpt-5")

    def test_errors_model_with_no_errors_prints_empty_groups(self):
        # gpt-5 ran but never errored: the empty groups, not an
        # error — the same rule as the errors/model template.
        out = io.StringIO()
        with redirect_stdout(out):
            result = errors_log(self.path, model="gpt-5")
        self.assertEqual(result, {"model": "gpt-5", "errors": 0,
                                  "groups": [], "error_seqs": []})
        self.assertIn("error steps for model gpt-5:",
                      out.getvalue())
        self.assertIn("No error steps recorded yet.",
                      out.getvalue())

    def test_errors_tool_model_window_that_drops_the_errors(self):
        # Validated against the whole session before the window,
        # so a window after the run leaves the empty groups.
        with redirect_stdout(io.StringIO()):
            result = errors_log(self.path, tool="fetch",
                                since="2027-01-01T00:00:00Z")
        self.assertEqual(result, {"tool": "fetch", "errors": 0,
                                  "groups": [], "error_seqs": []})
        with redirect_stdout(io.StringIO()):
            result = errors_log(self.path, model="other-model",
                                last="2m", now=NOW)
        self.assertEqual(result["error_seqs"], [5])

    def test_errors_filters_cannot_be_combined(self):
        for kwargs in ({"type": "tool_result", "tool": "fetch"},
                       {"type": "model_call", "model": "gpt-5"},
                       {"tool": "fetch", "model": "other-model"},
                       {"type": "tool_result", "tool": "fetch",
                        "model": "other-model"}):
            with self.assertRaises(ValueError):
                errors_log(self.path, **kwargs)

    def test_cli_errors_tool_and_model(self):
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["errors", self.path, "--tool", "fetch"]), 0)
        self.assertIn("error steps for tool fetch:", out.getvalue())
        self.assertIn("tool_result fetch: 2 errors (seqs 4, 3)",
                      out.getvalue())
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(
                main(["errors", self.path, "--model", "other-model",
                      "--json"]), 0)
        self.assertEqual(json.loads(out.getvalue())["error_seqs"],
                         [5])
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                main(["errors", self.path, "--tool", "nope"]), 2)
            self.assertEqual(
                main(["errors", self.path, "--model", ""]), 2)
            self.assertEqual(
                main(["errors", self.path, "--tool", "fetch",
                      "--model", "other-model"]), 2)
            self.assertEqual(
                main(["errors", self.path, "--type", "tool_result",
                      "--tool", "fetch"]), 2)
            self.assertEqual(
                main(["errors", self.path, "--model", "gpt-5"]), 0)

    def test_works_on_sqlite_store(self):
        db_path = os.path.join(self.tmp.name, "run.db")
        with Recorder(db_path, task="test") as rec:
            rec.record("tool_result", {"tool": "fetch",
                                       "result": "error: 404"})
        out = io.StringIO()
        with redirect_stdout(out):
            data = errors_log(db_path)
        self.assertEqual(data["errors"], 1)
        self.assertIn("1 error steps in 1 groups:", out.getvalue())


if __name__ == "__main__":
    unittest.main()
