"""Session analysis bundle: focus, windowed transcript, verification.

    python -m blackbox analyze data/run.jsonl --focus errors

The bundle an analysis starts from, computed read-only: an optional
focus and its readable focus line, the window asked for, the
transcript of the steps in that window, and the hash-chain
verification of the whole log. `session_analyze` is the shared
computation; the `blackbox analyze` command, the `blackbox_analyze`
MCP tool, the `blackbox://session/analyze` resource and the
`analyze_session` prompt all read through it, so every surface
agrees. It calls no model: analysing the bundle is the reader's
(or the MCP client's) job. Works on .jsonl logs and .db stores,
and --last / --since / --until narrow the transcript to one
window, the same window as `blackbox replay` — narrowing the
analysis never narrows the chain check.
"""

import json

from .aggregates import _window_records
from .replay import format_record, load_records
from .verify import verify

FOCUS_LINES = {
    "errors": ("Pay special attention to steps that look like errors or "
               "failures: tool results reporting failure, retries, and "
               "any step whose payload mentions an error."),
    "cost": ("Pay special attention to cost: total tokens per model, "
             "which model calls were the most expensive, and whether "
             "any call looks wasteful."),
    "tool usage": ("Pay special attention to tool usage: which tools "
                   "were called, with what arguments, and whether any "
                   "call looks redundant or wrong."),
}


def session_analyze(path, focus=None, since=None, until=None,
                    last=None, now=None):
    """The session's analysis bundle, as JSON-able data.

    The focus and its readable focus line (a known focus — errors,
    cost, tool usage — gets its canned line, anything else a plain
    "Focus on: ..." line, and no focus or an empty focus no line at
    all), the window asked for, the transcript of the steps in that
    window (the same since / until / last window as `blackbox
    replay`, through the shared `_window_records`, so the summary
    and checkpoint records are kept untouched and the transcript
    still ends with the whole log's totals), and the shared
    `verify` result for the whole log. Read-only. A bad bound, a
    reversed window, or last combined with since / until raises
    ValueError; an empty window is an empty transcript, not an
    error.
    """
    focus_line = None
    if focus:
        focus_line = FOCUS_LINES.get(focus, "Focus on: %s." % focus)
    records = _window_records(load_records(path), last=last,
                              since=since, until=until, now=now)
    return {
        "focus": focus or None,
        "focus_line": focus_line,
        "window": {"since": since, "until": until, "last": last},
        "transcript": "\n".join(format_record(r) for r in records),
        "verification": verify(path),
    }


def format_analyze(summary):
    """An analysis bundle as readable lines.

    The focus line when there is one, the window when one was
    asked for, the transcript, and the verification line — the
    same focus line, transcript and verification the
    analyze_session prompt formats, so the command and the prompt
    always agree. An empty transcript says so instead of printing
    a blank section. Returns the report as one string.
    """
    lines = []
    if summary["focus_line"]:
        lines.append(summary["focus_line"])
    window = summary["window"]
    if any(window.values()):
        parts = ["%s %s" % (name, window[name])
                 for name in ("since", "until", "last")
                 if window[name] is not None]
        lines.append("Window: %s" % ", ".join(parts))
    if lines:
        lines.append("")
    lines.append(summary["transcript"] or "No steps in the window.")
    result = summary["verification"]
    if result["ok"]:
        verification = ("OK: %d records, hash chain intact"
                        % result["records"])
    else:
        verification = "FAIL: %s" % result["error"]
    lines.extend(["", "The session verifies as: %s" % verification])
    return "\n".join(lines)


def analyze_log(path, as_json=False, focus=None, last=None,
                since=None, until=None, now=None):
    """Compute a log's analysis bundle and print it.

    --json prints the bundle as JSON — the same dict the
    `blackbox_analyze` MCP tool returns and the
    `blackbox://session/analyze` resource serves; otherwise the
    readable `format_analyze` lines, through the shared
    `session_analyze`, so the command, the tool, the resource and
    the prompt always agree. last is a relative window — a
    duration string like "10m" or a timedelta — keeping only steps
    from the last that long (now defaults to the current UTC
    time, and is a parameter so tests can fix it); since / until
    are ISO 8601 timestamps with a timezone, keeping only steps in
    the closed window [since, until], the same window as
    `blackbox replay`, through the shared `_window_records`, while
    the verification still covers the whole log. A value that does
    not parse, a reversed window, or --last combined with --since
    or --until raises ValueError. Returns the bundle dict.
    """
    summary = session_analyze(path, focus=focus, since=since,
                              until=until, last=last, now=now)
    if as_json:
        print(json.dumps(summary, indent=2, sort_keys=True))
        return summary
    print(format_analyze(summary))
    return summary
