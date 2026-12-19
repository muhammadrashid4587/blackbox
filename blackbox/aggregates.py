"""Session aggregates: per-session totals for one recorded run.

    python -m blackbox aggregates data/run.jsonl

A session is more than its steps in order: how long it ran, how many
tokens and dollars each model burned, which tools it used, and how
many steps look like errors. `session_aggregates` computes all of
that from the records, read-only — it removes or changes nothing —
so a later MCP prompt can hand the client the session at a glance
instead of the whole transcript. It works on .jsonl logs and .db
stores, and on compacted logs too: a checkpoint's compacted count
is reported separately, since the removed records are gone and
cannot be re-aggregated. --last keeps only steps from the last N
seconds/minutes/hours/days (e.g. 10m), the same relative window as
`blackbox query --last`, and --since / --until keep only steps in
an absolute window, the same window as `blackbox query
--since` / `--until`, so a finished session's totals can be
narrowed to the recent past or to an absolute window the same way
its steps can.
"""

import json
from datetime import datetime

from .costs import cost_for
from .query import (_is_error, _parse_bound, _parse_record_ts,
                    _record_cost, query_records)
from .recorder import _tokens_total
from .replay import load_records, model_usage
from .trace import link_parents


def _parse_ts(ts):
    """An ISO timestamp to a datetime, or None if it does not parse."""
    if not isinstance(ts, str):
        return None
    try:
        return datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        return None


def _window_records(records, last=None, since=None, until=None,
                    now=None):
    """The records inside a --last relative window or a --since /
    --until absolute window.

    Steps are filtered through the shared `query_records` filter for
    --last, so the duration parsing and the timestamp strictness are
    the same as `blackbox query --last`: a value that is not a
    duration raises ValueError, and a step whose timestamp does not
    parse, or carries no timezone, never matches. --since / --until
    are parsed by the shared `_parse_bound`, the same way `blackbox
    watch` parses them, and compared as datetimes through
    `_parse_record_ts`, so a record stamped with fractional seconds
    compares correctly against a whole-second bound and a step whose
    timestamp does not parse, or carries no timezone, never matches.
    --last cannot be combined with --since or --until, because it
    sets the lower bound itself, and --since after --until raises
    ValueError, the same conflict rules as `blackbox query --last`.
    The summary and checkpoint records are kept untouched — they are
    bookkeeping about the whole log, so `sampled_out` and
    `compacted_count` still describe the log, not just the window —
    and the original order is preserved, so started/ended are still
    the window's first and last steps. With no window the records
    come back unchanged.
    """
    if last is not None and (since is not None or until is not None):
        raise ValueError("--last cannot be combined with --since or "
                         "--until — it sets the lower bound itself")
    if last is None and since is None and until is None:
        return records
    steps = [r for r in records
             if r["type"] not in ("summary", "checkpoint")]
    if last is not None:
        kept = query_records(steps, last=last, now=now)
    else:
        since_dt = (_parse_bound(since, "--since")
                    if since is not None else None)
        until_dt = (_parse_bound(until, "--until")
                    if until is not None else None)
        if (since_dt is not None and until_dt is not None
                and since_dt > until_dt):
            raise ValueError("--since must be at or before --until")
        kept = []
        for record in steps:
            ts = _parse_record_ts(record.get("ts"))
            if ts is None:
                continue
            if since_dt is not None and ts < since_dt:
                continue
            if until_dt is not None and ts > until_dt:
                continue
            kept.append(record)
    kept_ids = {id(record) for record in kept}
    return [r for r in records
            if r["type"] in ("summary", "checkpoint")
            or id(r) in kept_ids]


def session_aggregates(records):
    """Per-session totals for a list of records.

    Steps are every record except the summary and any checkpoint:
    the summary is bookkeeping about the run, the checkpoint
    certifies records that were compacted away. Returns a dict:
    step count, start/end timestamps, duration in seconds (None
    when the timestamps do not parse), per-type and per-tool counts,
    per-model calls/tokens/cost (cost None for a model with no known
    price or no input/output split, never a guessed number), total
    tokens and priced cost, error steps, the slowest step (time
    until the next step), and how many records an earlier compaction
    removed, if any.
    """
    steps = [r for r in records
             if r["type"] not in ("summary", "checkpoint")]
    by_type = {}
    by_tool = {}
    by_model = {}
    total_tokens = 0
    total_cost = 0.0
    unpriced_model_calls = 0
    error_seqs = []
    for record in steps:
        event_type = record["type"]
        by_type[event_type] = by_type.get(event_type, 0) + 1
        total_tokens += _tokens_total(record.get("tokens"))
        payload = record.get("payload") or {}
        if event_type == "tool_call" and payload.get("tool"):
            tool = payload["tool"]
            by_tool[tool] = by_tool.get(tool, 0) + 1
        if event_type == "model_call":
            model = payload.get("model") or "?"
            entry = by_model.setdefault(
                model, {"calls": 0, "input_tokens": 0,
                        "output_tokens": 0, "tokens": 0,
                        "cost_usd": None})
            entry["calls"] += 1
            tokens = record.get("tokens")
            if isinstance(tokens, dict):
                if isinstance(tokens.get("input"), int):
                    entry["input_tokens"] += tokens["input"]
                if isinstance(tokens.get("output"), int):
                    entry["output_tokens"] += tokens["output"]
            elif isinstance(tokens, int):
                entry["tokens"] += tokens
            cost = _record_cost(record)
            if cost is None:
                unpriced_model_calls += 1
            else:
                total_cost += cost
        if _is_error(record):
            error_seqs.append(record["seq"])
    for model, entry in by_model.items():
        if entry["input_tokens"] or entry["output_tokens"]:
            entry["cost_usd"] = cost_for(
                model, entry["input_tokens"], entry["output_tokens"])

    started = steps[0]["ts"] if steps else None
    ended = steps[-1]["ts"] if steps else None
    duration_seconds = None
    start_dt = _parse_ts(started)
    end_dt = _parse_ts(ended)
    if start_dt is not None and end_dt is not None:
        duration_seconds = round((end_dt - start_dt).total_seconds(), 3)

    slowest_step = None
    for i in range(len(steps) - 1):
        this_dt = _parse_ts(steps[i]["ts"])
        next_dt = _parse_ts(steps[i + 1]["ts"])
        if this_dt is None or next_dt is None:
            continue
        latency = round((next_dt - this_dt).total_seconds(), 3)
        if slowest_step is None or latency > slowest_step["latency_seconds"]:
            slowest_step = {"seq": steps[i]["seq"],
                            "type": steps[i]["type"],
                            "latency_seconds": latency}

    compacted = 0
    for record in records:
        if record["type"] == "checkpoint":
            compacted += (record.get("payload") or {}).get(
                "compacted_count") or 0
    sampled_out = 0
    for record in records:
        if record["type"] == "summary":
            sampled_out = (record.get("payload") or {}).get(
                "sampled_out") or 0

    return {"steps": len(steps),
            "started": started,
            "ended": ended,
            "duration_seconds": duration_seconds,
            "by_type": by_type,
            "by_tool": by_tool,
            "by_model": by_model,
            "total_tokens": total_tokens,
            "total_cost_usd": round(total_cost, 6),
            "unpriced_model_calls": unpriced_model_calls,
            "errors": len(error_seqs),
            "error_seqs": error_seqs,
            "slowest_step": slowest_step,
            "compacted_count": compacted,
            "sampled_out": sampled_out}


def cost_totals(records, default_model=None):
    """Cost totals broken down per model and per tool, as JSON-able data.

    Per model reuses `model_usage` from replay.py and `cost_for`, so
    it agrees with the cost summary, the diff prompt and the diff
    resource: a plain int token count has no input/output split and
    is not priced, and an unknown model costs None, never a guessed
    number. Per tool attributes a model call to the tool it decided
    to invoke, using the same causal rule as `link_parents` in
    trace.py — a tool_call hangs off the most recent model_call, so
    the model spend that produced a tool call is charged to that
    tool, in full. A model call invoking several tools is counted
    in full under each of them, so per-tool totals can exceed the
    session total; use per_model for totals that sum. A tool with
    no invoking model call (an orphaned tool_call, e.g. at the
    start of a resumed log) is still counted, with no tokens and
    cost None. Per-tool cost sums the priced attributions only and
    reports how many attributed calls were unpriced, the same
    pattern as the session total — cost None means no attributed
    call had a price. The summary record is not a step and is
    skipped. Read-only — it removes or changes nothing.
    """
    usage = model_usage(records, default_model)
    per_model = {}
    for model, entry in usage.items():
        cost = None
        if entry["input_tokens"] or entry["output_tokens"]:
            cost = cost_for(model, entry["input_tokens"],
                            entry["output_tokens"])
        per_model[model] = {"calls": 0,
                            "input_tokens": entry["input_tokens"],
                            "output_tokens": entry["output_tokens"],
                            "tokens": entry["tokens"],
                            "cost_usd": cost}
    # A model_call's children in the causal trace are the tool_calls
    # it decided to invoke: invert the parent map, keeping only
    # tool_call children.
    parents = link_parents(records)
    by_seq = {r["seq"]: r for r in records
              if r["type"] != "summary"}
    invoked = {}
    for record in records:
        if record["type"] != "tool_call":
            continue
        parent = parents.get(record["seq"])
        if parent is not None and parent in by_seq:
            invoked.setdefault(parent, []).append(record)
    per_tool = {}
    total_cost = 0.0
    unpriced_model_calls = 0
    for record in records:
        if record["type"] == "tool_call":
            tool = (record.get("payload") or {}).get("tool") or "?"
            per_tool.setdefault(
                tool, {"calls": 0, "input_tokens": 0,
                       "output_tokens": 0, "tokens": 0,
                       "cost_usd": None, "unpriced_calls": 0})
            per_tool[tool]["calls"] += 1
            continue
        if record["type"] != "model_call":
            continue
        model = ((record.get("payload") or {}).get("model")
                 or default_model)
        if not model or model not in per_model:
            continue
        per_model[model]["calls"] += 1
        # Price this call with the resolved model, not _record_cost:
        # a model_call with no model in its payload still counts
        # under default_model in per_model, so its cost must use
        # the same model here or the total would disagree.
        tokens = record.get("tokens")
        cost = None
        if isinstance(tokens, dict):
            cost = cost_for(model, tokens.get("input"),
                            tokens.get("output"))
        if cost is None:
            unpriced_model_calls += 1
        else:
            total_cost += cost
        for tool_call in invoked.get(record["seq"], []):
            tool = (tool_call.get("payload") or {}).get("tool") or "?"
            entry = per_tool.setdefault(
                tool, {"calls": 0, "input_tokens": 0,
                       "output_tokens": 0, "tokens": 0,
                       "cost_usd": None, "unpriced_calls": 0})
            if isinstance(tokens, dict):
                if isinstance(tokens.get("input"), int):
                    entry["input_tokens"] += tokens["input"]
                if isinstance(tokens.get("output"), int):
                    entry["output_tokens"] += tokens["output"]
            elif isinstance(tokens, int):
                entry["tokens"] += tokens
            if cost is None:
                entry["unpriced_calls"] += 1
            else:
                entry["cost_usd"] = round(
                    (entry["cost_usd"] or 0.0) + cost, 6)
    return {"per_model": per_model,
            "per_tool": per_tool,
            "total_cost_usd": round(total_cost, 6),
            "unpriced_model_calls": unpriced_model_calls}


def cost_slice(totals, kind, name):
    """One model's or one tool's cost totals, as JSON-able data.

    The same entry `cost_totals` computes for the `blackbox costs`
    report — the `blackbox://session/costs/model/{model}` and
    `blackbox://session/costs/tool/{tool}` templates, the
    `blackbox_cost` tool, the `blackbox_aggregates` tool's
    `model` / `tool` slice, the `summarize_aggregates`
    prompt's `model` / `tool` argument, the
    `blackbox://session/aggregates?model=` / `?tool=` query
    and the `blackbox://session/costs?model=` / `?tool=`
    query read it through this
    helper, and
    `blackbox costs --tool` and `blackbox aggregates --tool`
    print it, so the report, the
    templates, the tools and the commands always agree; an unpriced
    call costs None, never a guessed number. kind is "model" or
    "tool". Returns {"model": name, ...} or {"tool": name, ...},
    or None when the session has no such model or tool. Read-only
    — it removes or changes nothing.
    """
    section = "per_model" if kind == "model" else "per_tool"
    entry = totals[section].get(name)
    if entry is None:
        return None
    result = {kind: name}
    result.update(entry)
    return result


def format_cost_slice(kind, name, entry):
    """One model's or one tool's cost totals as a one-line report.

    The same line `format_cost_totals` prints for that model or
    tool in the full breakdown — a tool line adds how many
    attributed calls were unpriced — so the single-slice report
    `blackbox costs --tool` prints and the full report always
    agree. Returns the line as one string."""
    cost = entry["cost_usd"]
    cost_text = "$%.6f" % cost if cost is not None else "unpriced"
    if kind == "tool" and entry.get("unpriced_calls"):
        cost_text += " (%d unpriced)" % entry["unpriced_calls"]
    return ("  %s: %d calls, %d in / %d out / %d tokens -> %s"
            % (name, entry["calls"], entry["input_tokens"],
               entry["output_tokens"], entry["tokens"], cost_text))


def session_errors(records):
    """The session's error steps, grouped, as JSON-able data.

    The same error rule as `blackbox query --errors-only`,
    through the shared `query_records` from query.py — an
    explicit error field, a status of "error", or a tool result
    mentioning an error — so the resource, the summarize_errors
    prompt and the CLI always agree. The summary record is never
    an error step: it is bookkeeping, not agent behaviour.
    Errors are grouped by (type, tool, model) with counts and
    step numbers, groups newest first and the step numbers inside
    a group newest first too, the same grouping the
    summarize_errors prompt prints. Read-only — it removes or
    changes nothing.
    """
    errors = query_records(records, errors_only=True)
    groups = {}
    for record in errors:
        payload = record.get("payload") or {}
        key = (record["type"],
               str(payload.get("tool", "") or ""),
               str(payload.get("model", "") or ""))
        groups.setdefault(key, []).append(record["seq"])
    ordered = sorted(groups.items(),
                     key=lambda item: max(item[1]), reverse=True)
    return {"errors": len(errors),
            "groups": [{"type": step_type, "tool": tool,
                        "model": model, "count": len(seqs),
                        "seqs": sorted(seqs, reverse=True)}
                       for (step_type, tool, model), seqs in ordered],
            "error_seqs": [r["seq"] for r in errors]}


def errors_slice(data, kind, name):
    """One type's, one tool's or one model's error steps, as
    JSON-able data.

    The same groups `session_errors` computes, filtered to that
    type, tool or model — the slice the
    `blackbox://session/errors/type/{type}` template serves,
    `blackbox errors --type` prints and the
    `blackbox://session/errors?type=` / `?tool=` /
    `?model=` resource returns, so the
    template, the resource, the `blackbox_errors` tool, the
    summarize_errors prompt and the command always agree. kind is
    "type", "tool" or "model". Returns {kind: name, "errors": ...,
    "groups": [...], "error_seqs": [...]} with the error step
    numbers in log order, or the empty groups when that type,
    tool or model has no error steps. Read-only — it removes or
    changes nothing.
    """
    groups = [group for group in data["groups"]
              if group[kind] == name]
    return {kind: name,
            "errors": sum(group["count"] for group in groups),
            "groups": groups,
            "error_seqs": sorted(
                seq for group in groups for seq in group["seqs"])}


def limit_errors(data, limit):
    """Bound grouped errors to the newest `limit` groups.

    The same bound the summarize_errors prompt applies (its
    `limit` argument, default 10 groups), shared so the prompt,
    `blackbox errors --limit`, the blackbox_errors tool's
    `limit` argument and the errors resource's `?limit=` always
    agree on which groups are shown. Groups are already newest
    first, so the kept groups are the first `limit`. The result
    keeps the total `errors` count and adds `limit`,
    `groups_total`, `groups_omitted` and `errors_omitted`, so a
    bounded result never claims the session was cleaner than it
    is; `error_seqs` narrows to the kept groups' step numbers,
    in log order. Works on a whole-session dict and on an
    `errors_slice` dict alike (the slice's kind/name entry is
    kept). A limit that is not a positive integer raises
    ValueError, the prompt's rule. Read-only.
    """
    if (isinstance(limit, bool) or not isinstance(limit, int)
            or limit < 1):
        raise ValueError("limit must be a positive integer")
    groups = data["groups"][:limit]
    shown = sum(group["count"] for group in groups)
    result = dict(data)
    result["groups"] = groups
    result["error_seqs"] = sorted(
        seq for group in groups for seq in group["seqs"])
    result["limit"] = limit
    result["groups_total"] = len(data["groups"])
    result["groups_omitted"] = len(data["groups"]) - len(groups)
    result["errors_omitted"] = data["errors"] - shown
    return result


def format_cost_totals(totals):
    """A cost totals dict as a short human-readable report.

    The same report `cost_totals_log` prints: the priced session
    total and how many model calls were unpriced, then the per-model
    and per-tool breakdowns. Returns the report as one string."""
    lines = []
    lines.append("cost totals: $%.6f priced (%d unpriced model calls)"
                 % (totals["total_cost_usd"],
                    totals["unpriced_model_calls"]))
    lines.append("per model:")
    for model in sorted(totals["per_model"]):
        lines.append(format_cost_slice(
            "model", model, totals["per_model"][model]))
    lines.append("per tool (cost of the model call that invoked it):")
    for tool in sorted(totals["per_tool"]):
        lines.append(format_cost_slice(
            "tool", tool, totals["per_tool"][tool]))
    return "\n".join(lines)


def cost_totals_log(path, as_json=False, last=None, since=None,
                    until=None, tool=None, model=None, now=None):
    """Compute a log's cost totals and print them.

    --json prints the cost totals dict as JSON; otherwise a short
    human-readable report. last is a relative window — a duration
    string like "10m" or a timedelta — keeping only steps from the
    last that long, as a lower bound of now minus the duration (now
    defaults to the current UTC time, and is a parameter so tests can
    fix it); a value that is not a duration raises ValueError.
    since / until are ISO 8601 timestamps with a timezone, keeping
    only steps in the closed window [since, until], the same window
    as `blackbox query --since` / `--until`; a value that does not
    parse or carries no timezone raises ValueError, as does --since
    after --until, and --last cannot be combined with --since or
    --until. tool narrows the report to one tool — the same entry
    the `blackbox://session/costs/tool/{tool}` template serves,
    through the shared `cost_slice`, so the command and the
    template always agree; a tool the session does not have, or
    an empty name, raises ValueError, and a tool with no steps in
    the window is not in the session. model narrows the report to
    one model the same way — the same entry the
    `blackbox://session/costs/model/{model}` template serves,
    through the shared `cost_slice`; a model the session does not
    have, or an empty name, raises ValueError, and a model with
    no steps in the window is not in the session. model and tool
    cannot be combined. The summary and checkpoint records are
    kept, so `sampled_out` and `compacted_count` still describe
    the whole log. Returns the cost totals dict, or the one
    tool's or one model's slice dict when tool or model is
    given."""
    records = load_records(path)
    records = _window_records(records, last=last, since=since,
                              until=until, now=now)
    totals = cost_totals(records)
    if tool is not None and model is not None:
        raise ValueError("--model and --tool cannot be combined")
    if tool is not None:
        entry = cost_slice(totals, "tool", tool)
        if entry is None:
            raise ValueError("no tool %r in this session" % tool)
        if as_json:
            print(json.dumps(entry, indent=2, sort_keys=True))
            return entry
        print("cost totals for tool %s:" % tool)
        print(format_cost_slice("tool", tool, entry))
        return entry
    if model is not None:
        entry = cost_slice(totals, "model", model)
        if entry is None:
            raise ValueError("no model %r in this session" % model)
        if as_json:
            print(json.dumps(entry, indent=2, sort_keys=True))
            return entry
        print("cost totals for model %s:" % model)
        print(format_cost_slice("model", model, entry))
        return entry
    if as_json:
        print(json.dumps(totals, indent=2, sort_keys=True))
        return totals
    print(format_cost_totals(totals))
    return totals


def format_errors(data):
    """A session errors dict as a short human-readable report.

    The same report `errors_log` prints: the error count and how
    many groups, then each group — type, tool and model with its
    count and step numbers, newest first — in the same order
    `session_errors` returns them. A `limit_errors` result
    reports the total group count and ends with how many error
    steps in how many more groups were left out, the same line
    the summarize_errors prompt prints. A session with no errors
    says so instead of printing an empty list. Returns the
    report as one string."""
    if not data["errors"]:
        return "No error steps recorded yet."
    lines = ["%d error steps in %d groups:"
             % (data["errors"],
                data.get("groups_total", len(data["groups"])))]
    for group in data["groups"]:
        name = group["type"]
        if group["tool"]:
            name += " " + group["tool"]
        if group["model"]:
            name += " " + group["model"]
        lines.append("  %s: %d error%s (seqs %s)"
                     % (name, group["count"],
                        "s" if group["count"] != 1 else "",
                        ", ".join(str(s) for s in group["seqs"])))
    if data.get("groups_omitted"):
        lines.append("  ... and %d more error steps in %d more "
                     "groups" % (data["errors_omitted"],
                                 data["groups_omitted"]))
    return "\n".join(lines)


def errors_log(path, as_json=False, last=None, since=None,
               until=None, type=None, tool=None, model=None,
               limit=None, now=None):
    """Compute a log's error steps and print them.

    --json prints the errors dict as JSON; otherwise a short
    human-readable report. last is a relative window — a duration
    string like "10m" or a timedelta — keeping only steps from the
    last that long, as a lower bound of now minus the duration (now
    defaults to the current UTC time, and is a parameter so tests can
    fix it); a value that is not a duration raises ValueError.
    since / until are ISO 8601 timestamps with a timezone, keeping
    only steps in the closed window [since, until], the same window
    as `blackbox query --since` / `--until`; a value that does not
    parse or carries no timezone raises ValueError, as does --since
    after --until, and --last cannot be combined with --since or
    --until. type, tool or model narrows the report to one step
    type, tool or model — the same slice the matching
    `blackbox://session/errors/type/{type}`,
    `.../tool/{tool}` or `.../model/{model}` template serves
    and `blackbox://session/errors?type=` / `?tool=` /
    `?model=` returns, through the shared `errors_slice` over
    `session_errors`, so the command, the templates and the
    resource always agree; at most one of the three may be
    given, since each names one slice. A name the session does
    not have (the summary record is not a step, so its type and
    its session model do not count), or an empty name, raises
    ValueError, and a known name with no error steps prints the
    empty groups — a window that drops every error still leaves
    the name with the empty groups, not an error, the same rule
    as the templates. The summary and checkpoint records are
    kept, so `sampled_out` and `compacted_count` still describe
    the whole log. limit bounds the report to the newest that
    many groups — the same bound the summarize_errors prompt's
    `limit` argument applies, through the shared `limit_errors`
    — keeping the total error count and reporting how many
    groups were omitted; without it every group is printed, as
    before. A limit that is not a positive integer raises
    ValueError. Returns the errors dict, or the one slice
    dict when type, tool or model is given."""
    filters = [(kind, name) for kind, name in
               (("type", type), ("tool", tool), ("model", model))
               if name is not None]
    if len(filters) > 1:
        raise ValueError(
            "--type, --tool and --model cannot be combined")
    records = load_records(path)
    kind = name = None
    if filters:
        kind, name = filters[0]
        if kind == "type":
            known = any(
                record.get("type") != "summary"
                and record.get("type") == name
                for record in records)
        else:
            known = any(
                record.get("type") != "summary"
                and str((record.get("payload") or {}).get(kind, "")
                        or "") == name
                for record in records)
        if not name or not known:
            raise ValueError("no %s %r in this session"
                             % (kind, name))
    records = _window_records(records, last=last, since=since,
                              until=until, now=now)
    data = session_errors(records)
    if kind is not None:
        result = errors_slice(data, kind, name)
        if limit is not None:
            result = limit_errors(result, limit)
        if as_json:
            print(json.dumps(result, indent=2, sort_keys=True))
            return result
        print("error steps for %s %s:" % (kind, name))
        print(format_errors(result))
        return result
    if limit is not None:
        data = limit_errors(data, limit)
    if as_json:
        print(json.dumps(data, indent=2, sort_keys=True))
        return data
    print(format_errors(data))
    return data


def format_aggregates(agg):
    """A session aggregates dict as a short human-readable report.

    The same report `aggregates_log` prints: step count and
    duration, total tokens and priced cost, per-type and per-tool
    counts, per-model calls/tokens/cost, error steps, the slowest
    step, and how many records an earlier compaction removed or
    sampling dropped. Returns the report as one string."""
    lines = []
    first = "session: %d steps" % agg["steps"]
    if agg["duration_seconds"] is not None:
        first += " in %.3fs" % agg["duration_seconds"]
    first += "  (%s -> %s)" % (agg["started"], agg["ended"])
    lines.append(first)
    lines.append("tokens: %d  cost: $%.6f (%d unpriced model calls)"
                 % (agg["total_tokens"], agg["total_cost_usd"],
                    agg["unpriced_model_calls"]))
    for event_type in sorted(agg["by_type"]):
        lines.append("  %s: %d" % (event_type, agg["by_type"][event_type]))
    for tool in sorted(agg["by_tool"]):
        lines.append("  tool %s: %d calls" % (tool, agg["by_tool"][tool]))
    for model in sorted(agg["by_model"]):
        entry = agg["by_model"][model]
        cost = entry["cost_usd"]
        cost_text = "$%.6f" % cost if cost is not None else "unpriced"
        lines.append("  model %s: %d calls, %d in / %d out / %d tokens "
                     "-> %s"
                     % (model, entry["calls"], entry["input_tokens"],
                        entry["output_tokens"], entry["tokens"],
                        cost_text))
    if agg["errors"]:
        lines.append("errors: %d (seqs %s)"
                     % (agg["errors"],
                        ", ".join(str(s) for s in agg["error_seqs"])))
    if agg["slowest_step"] is not None:
        slowest = agg["slowest_step"]
        lines.append("slowest step: seq %d (%s), %.3fs until the next "
                     "step" % (slowest["seq"], slowest["type"],
                               slowest["latency_seconds"]))
    if agg["compacted_count"]:
        lines.append("compacted away earlier: %d records (not in these "
                     "totals)" % agg["compacted_count"])
    if agg["sampled_out"]:
        lines.append("sampled out: %d steps (not in these totals)"
                     % agg["sampled_out"])
    return "\n".join(lines)


def aggregates_log(path, as_json=False, last=None, since=None,
                   until=None, model=None, tool=None, now=None):
    """Compute a log's session aggregates and print them.

    --json prints the aggregates dict as JSON; otherwise a short
    human-readable report. last is a relative window — a duration
    string like "10m" or a timedelta — keeping only steps from the
    last that long, as a lower bound of now minus the duration (now
    defaults to the current UTC time, and is a parameter so tests can
    fix it); a value that is not a duration raises ValueError.
    since / until are ISO 8601 timestamps with a timezone, keeping
    only steps in the closed window [since, until], the same window
    as `blackbox query --since` / `--until`; a value that does not
    parse or carries no timezone raises ValueError, as does --since
    after --until, and --last cannot be combined with --since or
    --until. model or tool narrows the report to that model's or
    tool's slice — the same entry the
    `blackbox://session/aggregates/model/{model}` /
    `.../tool/{tool}` template serves, the `blackbox_aggregates`
    tool's `model` / `tool` argument returns, the
    `summarize_aggregates` prompt's `model` / `tool` argument
    summarises, `blackbox://session/aggregates?model=` / `?tool=`
    returns and `blackbox costs --model` / `--tool` prints, through
    the shared `cost_slice` over `cost_totals`, so the command, the
    templates, the tool, the prompt and the resource always agree
    and an unpriced call costs None, never a guessed number; the
    window is applied before the slice is read, like the templates,
    so a model or tool with no steps in the window is not in the
    session. A model or tool the session does not have, an empty
    name, or both model and tool raises ValueError. The summary and
    checkpoint records are kept, so `sampled_out` and
    `compacted_count` still describe the whole log. Returns the
    aggregates dict, or the one model's or one tool's slice dict
    when model or tool is given."""
    if model is not None and tool is not None:
        raise ValueError("--model and --tool cannot be combined")
    records = load_records(path)
    records = _window_records(records, last=last, since=since,
                              until=until, now=now)
    if model is not None or tool is not None:
        kind, name = (("model", model) if model is not None
                      else ("tool", tool))
        entry = cost_slice(cost_totals(records), kind, name)
        if entry is None:
            raise ValueError("no %s %r in this session"
                             % (kind, name))
        if as_json:
            print(json.dumps(entry, indent=2, sort_keys=True))
            return entry
        print("aggregates for %s %s:" % (kind, name))
        print(format_cost_slice(kind, name, entry))
        return entry
    agg = session_aggregates(records)
    if as_json:
        print(json.dumps(agg, indent=2, sort_keys=True))
        return agg
    print(format_aggregates(agg))
    return agg
