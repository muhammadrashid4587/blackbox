"""Retention / compaction: drop old records, anchor them with a checkpoint.

A log grows forever; compaction keeps it bounded. `compact_log` drops
the records older than a cutoff (by timestamp, `--keep-days`) or
beyond the newest N (`--keep-n`), and writes a checkpoint record in
their place:

    {"seq": 0, "ts": "<now>", "type": "checkpoint",
     "payload": {"head_hash": "<hash of the last removed record>",
                 "compacted_count": 42, "cutoff_ts": "<ISO cutoff or null>",
                 "kept_count": 3, ...},
     "prev_hash": "0000...", "hash": "<sha256 of the checkpoint>"}

The checkpoint is the new genesis of the hash chain: the kept records
are renumbered from seq 1 with their prev_hash/hash recomputed so the
chain runs checkpoint -> kept records. `verify` still passes on a
compacted log, because it replays the chain from the checkpoint
forward — and tampering with a kept record, or with the checkpoint
itself, is still caught at the exact seq, because every hash after
the change stops matching.

What the checkpoint proves, and what it does not: it certifies that N
records existed up to head_hash H and were removed at the cutoff — so
a compacted log cannot silently pretend the old records never
existed, and the count of removed records is on the record. It does
not let anyone re-verify the removed records themselves; they are
gone. Compaction is a deliberate, destructive retention decision,
not a free lunch.

Rules:
- A trailing summary is dropped, not compacted: a compacted log gets
  a fresh summary when the Recorder next closes, the same as a
  resumed log. Its event/token totals are copied into the checkpoint
  payload so the information is not silently lost.
- Compacting a log that already starts with a checkpoint replaces
  that checkpoint: the new compacted_count adds the newly removed
  records to the old count, and head_hash moves to the newest removed
  record, so the chain of custody survives repeated compactions.
- Nothing to remove means no rewrite: the log is left byte-identical.
- JSONL writes go through a temp file + os.replace, so a crash
  mid-compaction leaves the old log intact. SQLite replaces all rows
  in one transaction.
"""

import json
import os
from datetime import datetime, timedelta, timezone

from .aggregates import _window_records
from .recorder import GENESIS_PREV_HASH, _hash_record, _now_iso
from .replay import load_records
from .sqlite_store import SQLiteStore, is_sqlite_path


def _parse_ts(ts, seq):
    """Parse an ISO timestamp to an aware datetime, or raise ValueError."""
    if not isinstance(ts, str):
        raise ValueError("record seq %d has no timestamp: %r" % (seq, ts))
    try:
        parsed = datetime.fromisoformat(ts.replace("Z", "+00:00"))
    except ValueError:
        raise ValueError("record seq %d has unparseable timestamp: %r"
                         % (seq, ts)) from None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed


def session_retention(path, keep_days=30, keep_n=1000, last=None,
                      since=None, until=None):
    """The session's retention / compaction state, as JSON-able data.

    What earlier compactions already removed (and what the checkpoint
    certifies about them — the removed count and the head hash, never
    the removed records themselves), how much history is still in the
    log and how old it is, and what `compact_log` with `--keep-days`
    / `--keep-n` would remove next, as dry runs — asking for the
    state removes nothing. With last / since / until only the steps
    in that window are counted in "steps" — the same window as
    `blackbox replay`, through the shared `_window_records` — while
    the checkpoint line and the projections still describe the whole
    log, because the projections are dry runs of `compact_log` on
    the log itself, the same dry runs `blackbox compact --dry-run`
    prints. The checkpoint and the summary record are bookkeeping,
    not steps. A bad bound, a reversed window, or --last combined
    with --since / --until raises ValueError. A step whose timestamp
    does not parse raises ValueError, like `compact_log` itself.
    """
    records = _window_records(load_records(path),
                              last=last, since=since, until=until)
    windowed = (last is not None or since is not None
                or until is not None)
    checkpoint = (records[0]
                  if records and records[0].get("type") == "checkpoint"
                  else None)
    steps = [r for r in records
             if r["type"] not in ("summary", "checkpoint")]
    payload = (checkpoint.get("payload") or {}) if checkpoint else {}
    oldest = newest = None
    span_days = None
    oldest_days_ago = None
    if steps:
        oldest = _parse_ts(steps[0]["ts"], steps[0]["seq"])
        newest = _parse_ts(steps[-1]["ts"], steps[-1]["seq"])
        span_days = (newest - oldest).total_seconds() / 86400
        oldest_days_ago = (datetime.now(timezone.utc) - oldest) \
            .total_seconds() / 86400
    projections = []
    for label, kwargs in (
            ("--keep-days %d" % keep_days, {"keep_days": keep_days}),
            ("--keep-n %d" % keep_n, {"keep_n": keep_n})):
        result = compact_log(path, dry_run=True, **kwargs)
        projections.append({
            "rule": label,
            "would_remove": result["compacted"] if result["changed"] else 0,
            "kept": result["kept"],
            "head_hash": result["head_hash"],
        })
    return {
        "compacted": checkpoint is not None,
        "compacted_count": payload.get("compacted_count", 0),
        "head_hash": payload.get("head_hash"),
        "cutoff_ts": payload.get("cutoff_ts"),
        "kept_count": payload.get("kept_count"),
        "original_events": payload.get("original_events"),
        "original_total_tokens": payload.get("original_total_tokens"),
        "windowed": windowed,
        "steps": len(steps),
        "oldest_ts": steps[0]["ts"] if steps else None,
        "newest_ts": steps[-1]["ts"] if steps else None,
        "span_days": span_days,
        "oldest_days_ago": oldest_days_ago,
        "projections": projections,
    }


def retention_slice(data, kind, value):
    """One retention projection, as JSON-able data.

    The same projection `session_retention` computes for the
    `blackbox://session/retention` resource — the dry-run result
    of `compact_log` with `--keep-days {value}` or `--keep-n
    {value}` — the slice the
    `blackbox://session/retention/keep-days/{days}` and
    `blackbox://session/retention/keep-n/{n}` templates
    serve, `blackbox retention --projection` prints, the
    `blackbox_retention` tool's 'projection' argument returns,
    the `summarize_retention` prompt's 'projection'
    argument summarises and the retention resource's
    `?projection=` query returns, so the templates, the resource, the
    command, the tool and the prompt always agree. kind is "keep-days"
    or "keep-n". Returns {"rule", "would_remove", "kept",
    "head_hash"} for that rule, or None when the dict carries no
    projection for it (which happens only when the dict was
    computed with a different limit). Read-only — it removes or
    changes nothing.
    """
    label = ("--keep-days %d" % value if kind == "keep-days"
             else "--keep-n %d" % value)
    for projection in data["projections"]:
        if projection["rule"] == label:
            return projection
    return None


def format_retention_projection(projection):
    """One retention projection as a one-line report.

    The same line `format_retention` prints for that rule in the
    full retention state — so the single-projection report
    `blackbox retention --projection` prints, the
    `summarize_retention` prompt's 'projection' summary and the
    full report always agree. Returns the line as one string."""
    if not projection["would_remove"]:
        return ("  %s: would remove nothing (%d step(s) kept)"
                % (projection["rule"], projection["kept"]))
    return ("  %s: would remove %d record(s), keep %d; the new "
            "checkpoint would certify head hash %s..."
            % (projection["rule"], projection["would_remove"],
               projection["kept"],
               (projection["head_hash"] or "")[:16]))


def format_retention(data):
    """Format a `session_retention` dict as readable lines.

    The same lines the `summarize_retention` prompt prints and the
    `blackbox_retention` tool returns as JSON — the checkpoint line,
    the log-in-window (or log-now) line, and the dry-run retention
    projections — so the prompt, the tool and `blackbox retention`
    always agree. Pure formatting over the dict: no reading, no
    writing.
    """
    windowed = data["windowed"]
    if not data["steps"] and not data["compacted"]:
        return ("No steps in this window." if windowed
                else "No steps recorded yet.")
    lines = []
    if data["compacted"]:
        head = data["head_hash"] or "?"
        lines.append(
            "Already compacted: %d record(s) were removed by "
            "earlier compaction(s), certified by a checkpoint "
            "(head hash %s..., cutoff %s, %s kept at the time)"
            % (data["compacted_count"], head[:16],
               data["cutoff_ts"] or "no date cutoff",
               data["kept_count"]
               if data["kept_count"] is not None else "?"))
        if data["original_events"] is not None:
            lines.append(
                "  The checkpoint carries the dropped run's "
                "totals: %s events, %s tokens"
                % (data["original_events"],
                   data["original_total_tokens"]
                   if data["original_total_tokens"] is not None
                   else "?"))
    else:
        lines.append(
            "Never compacted: no checkpoint record — the full "
            "history is still in the log.")
    if data["steps"]:
        lines.append(
            "%s: %d step(s), oldest %s (%.1f days ago), "
            "newest %s, spanning %.1f day(s)"
            % ("Log in window" if windowed else "Log now",
               data["steps"], data["oldest_ts"],
               data["oldest_days_ago"], data["newest_ts"],
               data["span_days"]))
    else:
        if windowed:
            lines.append("Log in window: no steps — only the "
                         "checkpoint.")
        else:
            lines.append("Log now: no steps left — only the "
                         "checkpoint.")
    lines.append("Retention projections (dry run — nothing is "
                 "removed):")
    for projection in data["projections"]:
        lines.append(format_retention_projection(projection))
    lines.append(
        "Removed records are gone: the checkpoint certifies "
        "only how many were removed and the head hash up to "
        "which they existed — it cannot re-verify them.")
    return "\n".join(lines)


def retention_log(path, as_json=False, keep_days=30, keep_n=1000,
                  last=None, since=None, until=None, projection=None):
    """Compute a log's retention state and print it.

    --json prints the `session_retention` dict as JSON — the same
    dict the `blackbox_retention` tool returns; otherwise the same
    retention lines the `summarize_retention` prompt prints
    (`format_retention` over `session_retention`), so the CLI, the
    tool and the prompt always agree. keep_days / keep_n set the
    limits the projections dry-run against (defaults 30 days /
    1000 records, the same defaults as the tool); last / since /
    until narrow only the step count to one window, the same
    window as `blackbox replay`, while the checkpoint line and the
    projections still describe the whole log. projection narrows
    the report to one rule's dry run — "keep-days" or "keep-n",
    the same projection the
    `blackbox://session/retention/keep-days/{days}` and
    `blackbox://session/retention/keep-n/{n}` templates serve,
    through the shared `retention_slice` over `session_retention`
    and the same `format_retention_projection` line the full
    report prints for that rule — so the command and the
    templates always agree; any other value raises ValueError,
    and --json then prints the same slice dict the template
    serves. A negative keep_days
    or keep_n, a bad bound, a reversed window, or --last combined
    with --since / --until raises ValueError. Read-only: asking
    for the state removes nothing. Returns the retention dict,
    or the one projection's slice dict when projection is given.
    """
    if keep_days < 0:
        raise ValueError("keep_days must be a non-negative integer")
    if keep_n < 0:
        raise ValueError("keep_n must be a non-negative integer")
    if projection is not None and projection not in ("keep-days",
                                                     "keep-n"):
        raise ValueError(
            "projection must be 'keep-days' or 'keep-n', got %r"
            % (projection,))
    data = session_retention(path, keep_days=keep_days, keep_n=keep_n,
                             last=last, since=since, until=until)
    if projection is not None:
        value = keep_days if projection == "keep-days" else keep_n
        result = retention_slice(data, projection, value)
        if as_json:
            print(json.dumps(result, indent=2, sort_keys=True))
            return result
        print("retention projection (dry run — nothing is "
              "removed):")
        print(format_retention_projection(result))
        return result
    if as_json:
        print(json.dumps(data, indent=2, sort_keys=True))
        return data
    print(format_retention(data))
    return data


def compact_log(path, keep_days=None, keep_n=None, dry_run=False):
    """Compact a log, keeping recent records and checkpointing the rest.

    keep_days: keep records at or after now minus this many days.
    keep_n: keep the newest this many records. At least one must be
    given; when both are given, a record must satisfy both to be kept.

    Returns a dict: {"changed", "compacted", "kept", "head_hash",
    "checkpoint_hash", "cutoff_ts", "path"}. With dry_run, nothing is
    written and checkpoint_hash is None. When nothing would be
    removed, changed is False and the log is untouched.
    """
    if keep_days is None and keep_n is None:
        raise ValueError("compact needs --keep-days or --keep-n")
    if keep_days is not None and keep_days < 0:
        raise ValueError("keep_days must be >= 0")
    if keep_n is not None and keep_n < 0:
        raise ValueError("keep_n must be >= 0")

    records = load_records(path)
    if not records:
        return {"changed": False, "compacted": 0, "kept": 0,
                "head_hash": None, "checkpoint_hash": None,
                "cutoff_ts": None, "path": path}

    # A trailing summary describes the run up to the last close; it is
    # dropped, like on resume, and its totals are carried into the
    # checkpoint instead of being silently lost.
    summary = None
    if records[-1].get("type") == "summary":
        summary = records[-1].get("payload") or {}
        records = records[:-1]

    # An existing checkpoint is superseded by the new one: its count
    # carries forward, its own record is not counted as compacted.
    old_compacted = 0
    if records and records[0].get("type") == "checkpoint":
        old_compacted = (records[0].get("payload") or {}).get(
            "compacted_count", 0) or 0
        records = records[1:]

    cutoff = None
    if keep_days is not None:
        cutoff = datetime.now(timezone.utc) - timedelta(days=keep_days)

    # A record is kept only if it is new enough (when a cutoff applies)
    # and within the newest keep_n (when a count applies).
    newest_start = len(records) - keep_n if keep_n is not None else 0
    kept = []
    kept_positions = set()
    for position, record in enumerate(records):
        if cutoff is not None and _parse_ts(record["ts"],
                                            record["seq"]) < cutoff:
            continue
        if position < newest_start:
            continue
        kept.append(record)
        kept_positions.add(position)

    removed = [r for position, r in enumerate(records)
               if position not in kept_positions]
    if not removed:
        return {"changed": False, "compacted": 0, "kept": len(kept),
                "head_hash": None, "checkpoint_hash": None,
                "cutoff_ts": cutoff.isoformat().replace("+00:00", "Z")
                if cutoff is not None else None,
                "path": path}

    head_hash = removed[-1]["hash"]
    compacted_count = old_compacted + len(removed)
    payload = {
        "head_hash": head_hash,
        "compacted_count": compacted_count,
        "cutoff_ts": cutoff.isoformat().replace("+00:00", "Z")
        if cutoff is not None else None,
        "keep_n": keep_n,
        "kept_count": len(kept),
    }
    if summary is not None:
        if summary.get("events") is not None:
            payload["original_events"] = summary["events"]
        if summary.get("total_tokens") is not None:
            payload["original_total_tokens"] = summary["total_tokens"]

    checkpoint = {
        "seq": 0,
        "ts": _now_iso(),
        "type": "checkpoint",
        "payload": payload,
        "tokens": None,
        "prev_hash": GENESIS_PREV_HASH,
    }
    checkpoint["hash"] = _hash_record(checkpoint)

    # Kept records are renumbered from seq 1 and re-chained from the
    # checkpoint: the checkpoint is the new genesis.
    new_records = [checkpoint]
    prev_hash = checkpoint["hash"]
    for position, record in enumerate(kept, start=1):
        new_record = {
            "seq": position,
            "ts": record["ts"],
            "type": record["type"],
            "payload": record["payload"],
            "tokens": record.get("tokens"),
            "prev_hash": prev_hash,
        }
        new_record["hash"] = _hash_record(new_record)
        new_records.append(new_record)
        prev_hash = new_record["hash"]

    result = {"changed": True, "compacted": len(removed),
              "kept": len(kept), "head_hash": head_hash,
              "checkpoint_hash": checkpoint["hash"],
              "cutoff_ts": payload["cutoff_ts"], "path": path}
    if dry_run:
        result["checkpoint_hash"] = None
        return result

    if is_sqlite_path(path):
        store = SQLiteStore(path)
        try:
            store.replace_all(new_records)
        finally:
            store.close()
    else:
        _write_jsonl_atomic(path, new_records)
    return result


def _write_jsonl_atomic(path, records):
    """Rewrite a .jsonl log via temp file + replace, fsynced."""
    tmp_path = path + ".compact-tmp"
    with open(tmp_path, "w", encoding="utf-8") as f:
        for record in records:
            f.write(json.dumps(record, sort_keys=True) + "\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp_path, path)
