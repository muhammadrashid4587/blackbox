"""Raw session records as JSON: the whole log, hash chain included.

    python -m blackbox session-json data/run.jsonl

The session's raw records as a JSON array, in log order — every
record, summary and checkpoint included. `session_records` is the
shared computation; the `blackbox session-json` command, the
`blackbox_session_json` MCP tool, the `blackbox://session.json`
resource and the `summarize_session_json` MCP prompt all read
through it, so every surface agrees byte for byte. Works on
.jsonl logs and .db stores, and --last / --since /
--until narrow the steps to one window, the same window as
`blackbox replay` — the summary and checkpoint records are kept
untouched, so the bookkeeping still describes the whole log, and
an empty window leaves just those records, not an error.
Read-only: it removes or changes nothing.
"""

import json

from .aggregates import _window_records
from .replay import load_records


def session_records(path, since=None, until=None, last=None,
                    now=None):
    """The session's raw records, hash chain included, in log order.

    since / until / last are the same window as `blackbox
    replay`, applied through the shared `_window_records`, so
    only the steps in that window are returned while the summary
    and checkpoint records are kept untouched and the bookkeeping
    still describes the whole log; an empty window leaves just
    those records, not an error. A bad bound, a reversed window,
    or last combined with since / until raises ValueError.
    Read-only, and works on `.jsonl` logs and `.db` stores.
    """
    return _window_records(load_records(path), last=last,
                           since=since, until=until, now=now)


def session_json_log(path, last=None, since=None, until=None,
                     now=None):
    """Print a log's raw records as a JSON array.

    The same records, dumped the same way, as the
    `blackbox_session_json` MCP tool returns and the
    `blackbox://session.json` resource serves, through the shared
    `session_records`, so the command, the tool and the resource
    always agree byte for byte. last is a relative window — a
    duration string like "10m" or a timedelta — keeping only steps
    from the last that long (now defaults to the current UTC
    time, and is a parameter so tests can fix it); since / until
    are ISO 8601 timestamps with a timezone, keeping only steps in
    the closed window [since, until], the same window as
    `blackbox replay`. A value that does not parse, a reversed
    window, or --last combined with --since or --until raises
    ValueError. Returns the records list.
    """
    records = session_records(path, since=since, until=until,
                              last=last, now=now)
    print(json.dumps(records, indent=2, sort_keys=True))
    return records
