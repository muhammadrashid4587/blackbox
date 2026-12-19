"""Session anomalies: suspicious steps in one recorded run.

    python -m blackbox anomalies data/run.jsonl

Four heuristics, computed from the log read-only: tool results that
look like errors, the same tool called with identical arguments more
than once, tool calls with no matching result, and steps that had a
secret redacted before writing. `session_anomalies` is the pure
computation over a list of records; the `blackbox anomalies` command,
the `blackbox_anomalies` MCP tool, the
`blackbox://session/anomalies` resource and the
`summarize_anomalies` prompt all read through it, so every surface
agrees. A repeated call may be a legitimate retry, so findings are
leads, not verdicts. Works on .jsonl logs and .db stores, and
--last / --since / --until narrow the checked steps to one window,
the same window as `blackbox query`.
"""

import json
import re

from .aggregates import _window_records
from .redact import REDACTED
from .replay import _short, load_records


def session_anomalies(records):
    """Suspicious steps in a list of records, as finding dicts.

    The summary record is skipped — it is bookkeeping, not agent
    behaviour. Each finding carries its `kind`, the step number(s)
    (`seq`, or `seqs` with `count` and `args` for a repeated call),
    the tool or step type where the heuristic names one, and a
    readable `message` — the line `format_anomalies` prints and the
    summarize_anomalies prompt lists. Findings are ordered by
    heuristic: error results, repeated tool calls, unanswered tool
    calls, then redacted secrets, each in log order. A clean
    session is an empty list, not an error.
    """
    records = [r for r in records if r.get("type") != "summary"]
    findings = []
    for record in records:
        if record.get("type") != "tool_result":
            continue
        payload = record.get("payload") or {}
        result = payload.get("result", "")
        if "error" in payload:
            findings.append({
                "kind": "error_result",
                "seq": record["seq"],
                "tool": payload.get("tool", "?"),
                "message": (
                    "step %d: %s returned a result with an "
                    "'error' field"
                    % (record["seq"], payload.get("tool", "?"))),
            })
        elif (isinstance(result, str)
                and re.search(r"error|fail", result, re.IGNORECASE)):
            findings.append({
                "kind": "error_result",
                "seq": record["seq"],
                "tool": payload.get("tool", "?"),
                "message": (
                    "step %d: %s returned an error result: %s"
                    % (record["seq"], payload.get("tool", "?"),
                       _short(result))),
            })
    calls = {}
    for record in records:
        if record.get("type") != "tool_call":
            continue
        payload = record.get("payload") or {}
        key = json.dumps({"tool": payload.get("tool"),
                          "args": payload.get("args", {})},
                         sort_keys=True)
        calls.setdefault(key, []).append(record["seq"])
    for key, seqs in calls.items():
        if len(seqs) > 1:
            signature = json.loads(key)
            findings.append({
                "kind": "repeated_tool_call",
                "seqs": seqs,
                "count": len(seqs),
                "tool": signature.get("tool"),
                "args": signature.get("args"),
                "message": (
                    "tool %s called %d times with identical "
                    "arguments %s (steps %s) — possible retry "
                    "loop"
                    % (signature.get("tool"), len(seqs),
                       json.dumps(signature.get("args"),
                                  sort_keys=True),
                       ", ".join(str(s) for s in seqs))),
            })
    pending = {}
    for record in records:
        payload = record.get("payload") or {}
        tool = payload.get("tool")
        if record.get("type") == "tool_call":
            pending.setdefault(tool, []).append(record["seq"])
        elif record.get("type") == "tool_result":
            queue = pending.get(tool)
            if queue:
                queue.pop(0)
                if not queue:
                    del pending[tool]
    for tool in sorted(pending, key=lambda t: pending[t][0]):
        for seq in pending[tool]:
            findings.append({
                "kind": "unanswered_tool_call",
                "seq": seq,
                "tool": tool,
                "message": (
                    "step %d: tool_call %s has no matching "
                    "tool_result" % (seq, tool)),
            })
    for record in records:
        payload = record.get("payload") or {}
        if REDACTED in json.dumps(payload):
            findings.append({
                "kind": "redacted_secret",
                "seq": record["seq"],
                "type": record.get("type"),
                "message": (
                    "step %d: %s contained a secret that was "
                    "redacted before writing"
                    % (record["seq"], record.get("type"))),
            })
    return findings


def format_anomalies(findings):
    """Anomaly findings as readable lines, one per finding.

    The `message` of each finding, in the same order
    `session_anomalies` returns them — the same lines the
    summarize_anomalies prompt lists, so the command and the
    prompt always agree; a clean session says so instead of
    printing nothing. Returns the report as one string.
    """
    if not findings:
        return ("No anomalies found: no error results, no repeated "
                "tool calls, no unanswered tool calls, and no "
                "redacted secrets.")
    return "\n".join(finding["message"] for finding in findings)


def anomalies_log(path, as_json=False, last=None, since=None,
                  until=None, now=None):
    """Compute a log's anomaly findings and print them.

    --json prints {"count": ..., "findings": [...]} as JSON — the
    same dict the `blackbox_anomalies` MCP tool returns and the
    `blackbox://session/anomalies` resource serves; otherwise the
    readable `format_anomalies` lines the summarize_anomalies
    prompt lists, through the shared `session_anomalies`, so the
    command, the tool, the resource and the prompt always agree.
    last is a relative window — a duration string like "10m" or a
    timedelta — keeping only steps from the last that long (now
    defaults to the current UTC time, and is a parameter so tests
    can fix it); since / until are ISO 8601 timestamps with a
    timezone, keeping only steps in the closed window
    [since, until], the same window as `blackbox query
    --since` / `--until`, through the shared `_window_records`, so
    a suspicious step outside the window is not in these findings.
    A value that does not parse, a reversed window, or --last
    combined with --since or --until raises ValueError. A clean
    session or an empty window is an empty findings list, not an
    error. Returns the findings list.
    """
    records = _window_records(load_records(path), last=last,
                              since=since, until=until, now=now)
    findings = session_anomalies(records)
    if as_json:
        print(json.dumps({"count": len(findings),
                          "findings": findings},
                         indent=2, sort_keys=True))
        return findings
    print(format_anomalies(findings))
    return findings
