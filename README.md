# blackbox

A flight recorder for AI agents.

Every step an agent takes — model calls, tool calls with arguments, tool
results, timestamps, token counts — is written to a tamper-evident
append-only log you can verify and replay.

## Why

When an agent does something wrong, the question is always the same:
what exactly did it do, in what order, with what inputs? Chat
transcripts don't answer that — they are a summary, not a record.
blackbox keeps the record: one JSON line per step, hash-chained so any
later edit is detectable, with secrets redacted before anything is
written.

It is a small local tool, not a platform. It has no server, no account,
no dependencies — pure Python 3 standard library. The optional SQLite
backend is the stdlib `sqlite3` module, still no server.

## Quickstart

```bash
# Record a run (see scripts/demo.py for a scripted example)
make demo

# Record one step from the shell (no Python script, no MCP server)
python -m blackbox record data/run.jsonl --type tool_call \
    --payload '{"tool": "search", "args": {"query": "mcp"}}'

# Record a whole run from a pipeline, one JSON step per line
printf '%s\n' \
    '{"type": "model_call", "payload": {"model": "gpt-5"}, "tokens": {"input": 100, "output": 20}}' \
    '{"type": "tool_call", "payload": {"tool": "search"}}' \
    | python -m blackbox record data/run.jsonl --stdin

# Or record a whole run from a file, same step JSON
python -m blackbox record data/run.jsonl --file steps.jsonl

# ... or get the recording result as JSON, for a pipeline
python -m blackbox record data/run.jsonl --type tool_call --json

# Check the log: OK, or the exact seq of the first broken record
python -m blackbox verify data/demo.jsonl
# OK: 9 records, hash chain intact

# ... or as JSON, the same result the MCP tool/resource/prompt serve
python -m blackbox verify data/demo.jsonl --json

# Read the run back as a transcript
python -m blackbox replay data/demo.jsonl

# ... or as JSON, the same transcript the MCP tool/resource/prompt serve
python -m blackbox replay data/demo.jsonl --json

# Read one step's raw record, hash chain included
python -m blackbox show data/demo.jsonl 1

# ... or a window of records around it
python -m blackbox show data/demo.jsonl 1 --before 1 --after 1

# Follow a live run as it happens
python -m blackbox watch data/run.jsonl
python -m blackbox watch data/run.jsonl --json  # one JSON record per line

# Compare two runs of the same task
python -m blackbox diff data/run-a.jsonl data/run-b.jsonl

# ... or as JSON, the same diff the MCP tool/resource/prompt serve
python -m blackbox diff data/run-a.jsonl data/run-b.jsonl --json
```

Record from your own code:

```python
from blackbox import Recorder

with Recorder("data/run.jsonl", task="research topic", model="gpt-x") as rec:
    rec.record("model_call", {"model": "gpt-x", "prompt": "..."}, tokens=120)
    rec.record("tool_call", {"tool": "search", "args": {"query": "..."}})
    rec.record("tool_result", {"tool": "search", "result": "3 results"})
```

`close()` (or exiting the `with` block) writes a summary record with
the event count, start/end time and total tokens. If the file already
exists, recording resumes after its last record without breaking the
chain.

Record one step from the shell:

```bash
python -m blackbox record data/run.jsonl --type model_call \
    --payload '{"model": "gpt-5", "prompt": "..."}' \
    --tokens '{"input": 1200, "output": 340}' \
    --ts 2026-11-24T01:00:00Z
```

It appends exactly the step the Recorder writes — same redaction,
hash chain and fsync, so the step agrees with `blackbox span`, the
MCP templates and the full export — and then closes the log with a
fresh summary, so the log is always left valid. `--ts` is optional:
without it the step is stamped with the current time, and a
timestamp that does not parse, or carries no timezone, is an error
instead of a guessed time. `--tokens` takes a plain int or an
input/output split as JSON; `--task` / `--model` name the session,
defaulting to the log's existing values. Bad input exits non-zero
and leaves the log untouched.

Record steps in bulk from a pipeline:

```bash
printf '%s\n' \
    '{"type": "model_call", "payload": {"model": "gpt-5"}, "tokens": {"input": 100, "output": 20}}' \
    '{"type": "tool_call", "payload": {"tool": "search"}}' \
    | python -m blackbox record data/run.jsonl --stdin
# recorded 2 steps (seqs 0-1)
```

`--stdin` reads one JSON object per line (blank lines are skipped),
or a single JSON array of step objects — each step carries its own
`type`, and optionally `payload` (a JSON object, default `{}`),
`tokens` (a plain int or an input/output split) and `ts` (ISO 8601
with a timezone, default now). Every step goes through the same
Recorder path as `blackbox record` — redacted, hash-chained and
fsynced — and the log is closed once with a fresh summary covering
all of them, so a shell pipeline can log a whole run without one
process per step. All steps are validated before the log is opened,
so a bad line, a reserved type (`summary` / `checkpoint`), bad
tokens or a bad timestamp exits non-zero and leaves the log
untouched; `--stdin` cannot be combined with `--type`, `--payload`,
`--tokens` or `--ts`. It works on `.jsonl` logs and `.db` stores,
and `--task` / `--model` still name the session.

`--file steps.jsonl` reads the same step JSON as `--stdin` from a
file instead of a pipe — one JSON object per line (blank lines
skipped) or a single JSON array — for runs too big to pipe. The
same all-or-nothing validation applies: a bad line, a reserved
type, bad tokens or a bad timestamp exits non-zero and leaves the
log untouched, and `--file` cannot be combined with `--stdin` or
the single-step flags. A missing or unreadable file is an error,
and `--task` / `--model` still name the session.

`--json` prints the recording result as JSON instead of the text
line — `recorded`, `sampled_out`, `seqs`, `types` and the `steps`
(seq and type per recorded step) — the shared `record_result` dict
the text line the `blackbox_record` MCP tool returns is formatted
from, so the command and the tool always agree. It works for a
single step and for `--stdin` / `--file` bulk steps; bad input is
still exit code 2 with no JSON printed and the log untouched.

SQLite backend: pass a `.db` path instead of `.jsonl` and records go
to a SQLite table instead of a text log. Same API, same records, same
hash chain — `verify`, `replay` and `diff` work on either, and `diff`
can compare a `.jsonl` run against a `.db` run:

```python
with Recorder("data/run.db", task="research topic") as rec:
    rec.record("model_call", {"model": "gpt-x", "prompt": "..."}, tokens=120)
```

```bash
python -m blackbox verify data/run.db
# OK: 4 records, hash chain intact

python -m blackbox replay data/run.db

# Query runs with plain SQL
sqlite3 data/run.db "SELECT type, COUNT(*) FROM records GROUP BY type"
```

## How it works

**Hash chain.** Each record carries `prev_hash` (the previous record's
hash, 64 zeros for the first) and `hash`, a SHA-256 over the canonical
JSON of everything else in the record. Edit any record and its hash
stops matching; every record after it stops matching too. `verify`
replays the chain from scratch and reports the first broken seq, and
checks the summary's event count, so deleted records are caught as
well. A torn final line from a crashed write fails to parse and is
reported at its position.

**Redaction before write.** Secrets are replaced before a record is
hashed or written, so the log itself never contains them. A value is
redacted if its key is a sensitive word (`api_key`, `token`, `password`,
`secret`, `authorization`, `private_key`, `access_key`, `session`,
`cookie`, `bearer`, … — matched on whole words, so a metadata key like
`total_tokens` is not redacted) or if the value matches a known secret
pattern (`sk-…` keys, `Bearer` tokens, GitHub PATs, AWS access key ids,
Slack tokens).

**Durability.** Every record is flushed and fsynced as it is written
(JSONL), or committed with `synchronous=FULL` in WAL journal mode
(SQLite). A flight recorder that loses the last seconds of a crashed
run is not much use.

**SQLite backend.** A `.db` (or `.sqlite`/`.sqlite3`) path selects the
SQLite store: one `records` table with the same fields as the JSONL
record (`seq`, `ts`, `type`, `payload`, `tokens`, `prev_hash`,
`hash`), payload and tokens stored as JSON text. The hash is computed
over the same canonical JSON as the JSONL record, so the chain is
identical and a record verifies the same way in either backend.
`close()` checkpoints the WAL into the `.db` file, so the file alone
holds the whole run.

**Cost tracking.** Each `model_call` accrues its tokens against its
model, and `close()` writes `cost_usd` and a per-model breakdown into
the summary. Pass tokens as a dict to get a price — a plain int count
has no input/output split, so it is counted but not priced:

```python
rec.record("model_call", {"model": "gpt-5", "prompt": "..."},
           tokens={"input": 1200, "output": 340})
# summary: cost_usd 0.0049, cost_by_model {"gpt-5": {"input_tokens": 1200,
#   "output_tokens": 340, "tokens": 0, "cost_usd": 0.0049}}
```

Prices are the providers' published list prices per 1M tokens,
checked 2026-11-22, for gpt-5 / gpt-5-mini / gpt-5-nano, Claude
Opus 4.1 / 4.5, Sonnet 4.5, Haiku 4.5, and Gemini 2.5 Pro / Flash /
Flash-Lite. They change often, so treat them as an estimate:
`register_pricing("gpt-5", 1.25, 10.00)` overrides a rate, and an
unknown model costs `None`, never a guessed number. `replay` prints
the run's cost under the summary.

**MCP server.** `python -m blackbox mcp data/run.jsonl` starts a
minimal MCP server on stdio (newline-delimited JSON-RPC 2.0, no
dependencies), so any MCP client can record through blackbox. It
exposes twenty-five tools: `blackbox_record` (append one step, or a
whole run at once with a bulk `steps` array — each step carrying its
own type, payload, tokens and ts, the same steps `blackbox record
--stdin` / `--file` reads as a JSON array, validated all-or-nothing
before any is recorded and never combined with the single-step
arguments — same redaction, hash chain and fsync as the library; with
`ts` the step
carries that timestamp instead of now, the same `--ts` `blackbox
record` takes, normalised to UTC, and a timestamp that does not
parse or carries no timezone is an INVALID_PARAMS error with nothing
recorded; with `task` / `model` the session is named for this and
later steps, the same `--task` / `--model` `blackbox record` takes —
the summary carries them and a `model_call` with no model of its
own is priced against `model` — while without them the session
keeps its current names, like the CLI defaulting to the log's
existing values, and an empty or wrongly typed name is an
INVALID_PARAMS error with nothing recorded and nothing renamed;
the `summarize_record` prompt previews the same append without
recording anything), `blackbox_verify`
(check the chain — the same shared `verify` result the
`blackbox://session/verify` resource serves as JSON and the
`summarize_verify` prompt lists; takes no arguments, the whole
log is verified), `blackbox_replay` (read the transcript back — with `since` /
`until` / `last` only the steps in that time window, the same
window as `blackbox replay`, through the shared `_transcript`
over `_window_records`, so the tool, the command, the
`blackbox://session` resource and the `summarize_replay` prompt
always agree; the summary and checkpoint records are kept
untouched, so the transcript still ends with the whole log's
totals, and an empty window is an empty transcript, not an
error; a bad bound, a reversed window, `last` combined with
`since` / `until`, or a wrongly typed argument is an
INVALID_PARAMS error, the tool-call analogue of the CLI's exit
code 2),
`blackbox_query` (filter the session's steps — by type, model,
tool, minimum tokens, minimum USD cost, errors only, and time range
— the same filter as `blackbox query`, returning the matching raw
records as JSON with the match count, token total and priced cost
total, through the shared `_query_summary`, so the tool, the
`blackbox://session/query` resource and the `summarize_query`
prompt always agree; `countOnly` returns only the match count,
like `blackbox query --count`; a bad bound, a reversed window, `--last` combined with
`--since` / `--until`, or a wrongly typed argument is an
INVALID_PARAMS error, the tool-call analogue of the CLI's exit
code 2), `blackbox_cost` (cost totals per model and per tool —
the same breakdown `blackbox costs` prints, through the shared
`cost_totals` from `aggregates.py`, so the tool and the command
always agree; with no arguments the whole breakdown, with
`model` or `tool` just that model's or tool's slice, the same
entry the aggregates/model and aggregates/tool templates serve;
a model or tool the session does not have, an empty name, or a
wrongly typed argument is an INVALID_PARAMS error, and an
unpriced call costs `None`, never a guessed number), and
`blackbox_aggregates` (session totals — step count and duration,
per-type and per-tool counts, per-model tokens and cost, error
steps, the slowest step, and how many records an earlier
compaction removed or sampling dropped, the same totals
`blackbox aggregates` prints, through the shared
`session_aggregates` over `_window_records` from
`aggregates.py`, so the tool, the command and the
`blackbox://session/aggregates` resource always agree; with no
arguments the whole session, with `model` or `tool` just that
model's or tool's slice — the same entry the
`blackbox://session/aggregates/model/{model}` /
`.../tool/{tool}` template serves and `blackbox aggregates
--model` / `--tool --json` prints, through the shared
`cost_slice` over `cost_totals`, so the tool, the templates
and the command
always agree and an unpriced call costs `None`, never a guessed
number; at most one of `model` / `tool` may be given, since
each names one slice, the same rule as `blackbox costs --model`
/ `--tool` and the `summarize_costs` prompt — and with `since` /
`until` / `last` only the steps in that window, the same window
as `blackbox aggregates`, applied before the slice is read like
the aggregates templates, so a model or tool with no steps in
the window is not in the session; a model or tool the session
does not have, an empty name, both `model` and `tool`, a bad
bound, a reversed window, `--last` combined with `--since` /
`--until`, or a wrongly typed argument is an INVALID_PARAMS
error, the tool-call analogue of the CLI's exit code 2),
`blackbox_errors` (the session's error
steps as JSON — the error count, the error steps grouped by type,
tool and model with counts and step numbers, groups newest first,
step numbers newest first, and the error step numbers in log
order, the same errors `blackbox query --errors-only` finds,
through the shared `session_errors` from `aggregates.py`, so the
tool, the `blackbox://session/errors` resource, the
`summarize_errors` prompt and `blackbox errors` always agree; with
no arguments the whole session, with `type` only that step type's
error steps — the same slice `blackbox errors --type --json`
prints and the `blackbox://session/errors/type/{type}` template
serves, through the shared `errors_slice` — with `tool` or
`model` only that tool's or model's error steps, the same slice
`blackbox errors --tool` / `--model --json` prints and the
`blackbox://session/errors/tool/{tool}` / `.../model/{model}`
template serves, through the same `errors_slice`; at most one
of `type` / `tool` / `model` may be given, since each names one
slice, so a type, tool or model the session does not have (the
summary record is not a step, so its type and its session model
do not count), an empty name, or more than one filter is an
INVALID_PARAMS error and a known name with no errors returns
the empty groups — with `since` /
`until` / `last`
only the steps in that window, the same window as `blackbox
errors`; with `limit` only the newest that many groups — the
same bound the `summarize_errors` prompt's `limit` argument
applies (default 10 there; unbounded here), through the shared
`limit_errors`, keeping the total error count and reporting
`groups_total`, `groups_omitted` and `errors_omitted`, with
`error_seqs` narrowed to the kept groups; a session with no
errors returns the empty groups, not an
error; a bad bound, a reversed window, `--last` combined with
`--since` / `--until`, a limit that is not a positive integer,
or a wrongly typed argument is an
INVALID_PARAMS error, the tool-call analogue of the CLI's exit
code 2), and `blackbox_trace` (one step's full record as JSON — the record for step `seq`, the same record the
`blackbox://session/record/{seq}` template serves, so the tool
and the template always agree — or with `before` / `after` a
bounded window of consecutive steps around it, in log order,
clamped at the session's ends and at most 100 steps; with
`since` / `until` / `last` only the steps in that window, the
same window as `blackbox trace` and the trace resource, so a
step the window dropped is not in the session; with `type` /
`model` / `tool` the record and its window are read within
only that step type's, model's or tool's steps — the same
exact name match as the `blackbox://session/record/{seq}` and
`trace/{seq}` templates' `?type=` / `?model=` / `?tool=` filters,
through
the shared `filter_trace_records` after the window, so
`before` / `after` count neighbours in that slice, `total`
is the slice's step count, the result names the slice under
its filter kind, and a step the filter drops is not in the
session; at most one of the three filters may be given, the
name is checked against the whole session before the window
like the template, and a type, model or tool the session
does not have (the summary record is not a step, so its type
and its session model do not count), an empty filter, or
more than one filter is an error; a missing `seq`,
a `seq` that is not an integer, a step the session does not
have — including the summary record, which is bookkeeping, not
a step — a negative `before` / `after`, a window over 100
steps, a bad bound, a reversed window, `--last` combined with
`--since` / `--until`, or a wrongly typed argument is an
INVALID_PARAMS error, the tool-call analogue of the CLI's exit
code 2; read-only, it removes or changes nothing), and
`blackbox_diff` (what changed between this session and another
run — changed, added and removed steps position by position,
per-model token and cost deltas, and new vs fixed errors, the
same diff `blackbox diff` prints and the
`blackbox://session/diff` resource serves, through the shared
`session_diff` from `replay.py`, so the tool, the command, the
resource and the template always agree; with `since` / `until` /
`last` only the steps in that window are compared, the same
window as `blackbox diff`, applied to both runs, so two windows
of one session can be compared by naming the same log as the
other run; a missing or empty `otherPath`, a run that cannot be
read, a bad bound, a reversed window, `--last` combined with
`--since` / `--until`, or a wrongly typed argument is an
INVALID_PARAMS error, the tool-call analogue of the CLI's exit
code 2; read-only, it removes or changes nothing), and
`blackbox_span` (one step as a single OTLP span — the same span
the `blackbox://session/span/{seq}` template serves, through the
shared `session_span` from `otel.py`, so the tool and the
template always agree — or with `before` / `after` a bounded
window of consecutive spans around it, in log order, clamped at
the session's ends and at most 100 spans; with `since` / `until` /
`last` only the steps in that window, the same window as
`blackbox trace` and the trace resource, so a step the window
dropped is not in the session; with `type` / `model` / `tool`
the span and its window are read within only that step type's,
model's or tool's steps — the same exact name match as the
`blackbox://session/span/{seq}` template's `?type=` / `?model=`
/ `?tool=` filters, through the shared `filter_trace_records`
after the window, so `before` / `after` count neighbours in
that slice, `total` is the slice's step count, the result names
the slice under its filter kind, and a step the filter drops is
not in the session — the same slice `blackbox span --type` /
`--model` / `--tool` prints, through the shared `span_window`,
so the command, the tool and the template always agree; at most
one of the three filters may be
given, the name is checked against the whole session before the
window like the template, the filter only selects steps (each
span is still built from the windowed session, so its end time
and causal parent are the unfiltered span's), and a type, model
or tool the session does not have (the summary record is not a
step, so its type and its session model do not count), an empty
filter, or more than one filter is an error; with `causal` true
each span's parent comes from the causal trace reconstruction
instead of the hash chain, the same tree `blackbox trace`
prints, and each span carries a `blackbox.causal_parent`
attribute; a missing `seq`, a
`seq` that is not an integer, a step the session does not have —
including the summary record, which is bookkeeping, not a step —
a negative `before` / `after`, a window over 100 spans, a bad
bound, a reversed window, `--last` combined with `--since` /
`--until`, a wrongly typed argument, or a step with no usable
timestamp is an INVALID_PARAMS error, the tool-call analogue of
the CLI's exit code 2; read-only, it removes or changes
nothing), and
`blackbox_transcript` (one step's formatted transcript line —
the same line the `blackbox://session/transcript/{seq}` template
serves, through the shared `session_transcript_step` from
`replay.py`, so the tool and the template always agree — or with
`before` / `after` a bounded window of consecutive lines around
it, in log order, clamped at the session's ends and at most 100
lines; with `since` / `until` / `last` only the steps in that
window, the same window as `blackbox replay` and the transcript
resource, so a step the window dropped is not in the session;
with `type` / `model` / `tool` the line and its window are read
within only that step type's, model's or tool's steps — the same
exact name match as the `blackbox://session/transcript/{seq}`
template's `?type=` / `?model=` / `?tool=` filters, through the
shared `filter_trace_records` after the window, so `before` /
`after` count neighbours in that slice, `total` is the slice's
step count, the result names the slice under its filter kind,
and a step the filter drops is not in the session; at most one
of the three filters may be given, the name is checked against
the whole session before the window like the template, and a
type, model or tool the session does not have (the summary
record is not a step, so its type and its session model do not
count), an empty filter, or more than one filter is an error; a
missing `seq`, a `seq` that is not an integer, a step the session
does not have — including the summary record, which is
bookkeeping, not a step — a negative `before` / `after`, a window
over 100 steps, a bad bound, a reversed window, `--last` combined
with `--since` / `--until`, or a wrongly typed argument is an
INVALID_PARAMS error, the tool-call analogue of the CLI's exit
code 2; read-only, it removes or changes nothing), and
`blackbox_show` (one step's raw record as JSON —
the same record the `blackbox://session/record/{seq}` template
serves and `blackbox show` prints, hash chain included, through
the shared `show_window` from `replay.py`, so the tool, the
template and the command always agree, field for field — or with
`before` / `after` a bounded window of consecutive records
around it, in log order, clamped at the session's ends and at
most 100 records; with `since` / `until` / `last` only the steps
in that window, the same window as `blackbox show`, so a step the
window dropped is not in the session; with `type` / `model` /
`tool` the record and its window are read within only that step
type's, model's or tool's steps — the same exact name match as
the `blackbox://session/record/{seq}` template's `?type=` /
`?model=` / `?tool=` filters, through the shared
`filter_trace_records` after the window, so `before` / `after`
count neighbours in that slice, `total` is the slice's step
count, the result names the slice under its filter kind, and a
step the filter drops is not in the session; at most one of the
three filters may be given, the name is checked against the
whole session before the window like the template, and a type,
model or tool the session does not have (the summary record is
not a step, so its type and its session model do not count), an
empty filter, or more than one filter is an error; unfiltered,
the window is over all records, so the summary and checkpoint
records can be shown too — they are records in the log, even
though they are bookkeeping, not steps — while a filtered read
never serves them; a missing `seq`, a `seq` that is not an
integer, a step the session does not have, a negative `before` /
`after`, a window over 100 records, a bad bound, a reversed
window, `--last` combined with `--since` / `--until`, or a
wrongly typed argument is an INVALID_PARAMS error, the tool-call
analogue of the CLI's exit code 2; read-only, it removes or
changes nothing),
`blackbox_watch` (the records recorded after a given `afterSeq`
as JSON — one poll of `blackbox watch`, through the shared
`watch_since` from `watch.py` and the same `_matches_filter` the
tail prints by, so a poll and the command always agree on which
steps pass — so a client can follow a live session without
holding a tail open; with no `afterSeq` the whole log is polled
from the start, at most `limit` records come back (default and
maximum 100) in log order, and the result carries the match
count, whether more were left over, the log's latest seq and
`next_after_seq`, the cursor to poll from next — the last
returned record's seq when matched records were left over,
otherwise past every non-summary record scanned, filtered out
or not, but never past the summary record, whose seq a resumed
log reuses for its next step, so polling again returns the
summary until the log resumes and then the step that took its
place; with `type` (a list of step types, like the repeatable
`--type`), `model`, `tool`, `errorsOnly`, `minTokens` or
`minCost` only the steps passing those filters are returned,
combining with AND, the same match and cost rules as
`blackbox watch` and `blackbox query` — model and tool match
case-insensitively, and a plain int token count or an unknown
model has no cost and never matches `minCost` — and with
`since` / `until` / `last` only the steps in that time window,
the same window as `blackbox watch`: `since` / `until` ISO 8601
timestamps with a timezone keeping the closed window
[since, until], `last` a duration like `10m` keeping the steps
from the last that long, a lower bound fixed when the poll
runs; the summary is returned only when `type` lists `summary`,
or with no filter at all, like the tail; a type, model or tool
the session does not have yet is an empty poll, not an error,
since it may be recorded later, which is the point of polling,
unlike the slice tools, which name a step that must already
exist; an `afterSeq` that is not an integer of -1 or more, a
`limit` outside 1 to 100, an empty or wrongly typed `type`
list, a bad bound, a reversed window, `last` combined with
`since` / `until`, or a wrongly typed argument is an
INVALID_PARAMS error, the tool-call analogue of the CLI's exit
code 2; works on `.jsonl` logs and `.db` stores, read-only, it
removes or changes nothing), and
`blackbox_retention` (the session's retention state as JSON —
whether an earlier compaction removed records and what the
checkpoint certifies about them, how many steps are in the log
and how old they are, and what `blackbox compact --keep-days`
and `--keep-n` would remove next, as dry runs — the same
`session_retention` from `compact.py` the
`summarize_retention` prompt formats and `blackbox retention`
prints, so the tool, the prompt and the CLI always agree; with optional `keepDays` / `keepN` the
projections use those limits, and with `since` / `until` /
`last` only the steps in that window are counted, the same
window as `blackbox replay`, while the checkpoint line and the
projections still describe the whole log; with optional
`projection` (`keep-days` or `keep-n`) only that rule's dry-run
projection is returned — the same slice dict `blackbox
retention --projection --json` prints and the
`blackbox://session/retention/keep-days/{days}` /
`.../keep-n/{n}` templates serve, through the shared
`retention_slice`, with `keepDays` / `keepN` still setting the
limit it dry-runs against; a bad bound, a
reversed window, `--last` combined with `--since` / `--until`,
an unknown `projection`, or a wrongly typed argument is an
INVALID_PARAMS error, the
tool-call analogue of the CLI's exit code 2; read-only, it
removes or changes nothing),
`blackbox_compact` (compact the log itself, like `blackbox
compact` — the write side of `blackbox_retention`'s dry-run
projections: `keepDays` keeps records from the last that many
days (like `--keep-days`), `keepN` keeps the newest that many
records (like `--keep-n`), at least one is required and with
both a record must satisfy both to be kept, and `dryRun` true
reports what would be removed without writing anything, like
`--dry-run` — through the shared `compact_log`, so the tool and
the command always agree, returning the compaction result as
JSON, the same result `blackbox compact --json` prints; nothing
to remove means `changed` is false and the log is
left byte-identical, and after a real compaction the Recorder
reopens on the compacted log (`Recorder.reopen`), so recording
continues on the new chain instead of appending to the old one;
the removed records are gone, the checkpoint certifying only how
many were removed and the head hash; no limit, a negative,
non-finite or wrongly typed limit, or a non-boolean `dryRun` is
an INVALID_PARAMS error and nothing is removed; works on
`.jsonl` logs and `.db` stores; the `summarize_compact` prompt
previews the same dry run without removing anything), and
`blackbox_tail_sample` (the session's tail-sampled OTLP span
export as JSON — only the spans the tail decision keeps, with
the `tail_sampling` decision recorded alongside — the same
dict `blackbox tail-sample` exports, the
`blackbox://session/tail-sample` resource serves and the
`summarize_tail_sample` prompt summarises, through the shared
`export_tail_sampled_otlp` from `tail_sampling.py`, so the
tool, the resource, the prompt and the CLI always agree; with
optional `serviceName` (default `blackbox`, like
`--service-name`), `keepRate` (default 0.5), `seed` (default
0, so the choice is reproducible rather than the CLI's random
default, like the prompt and the resource), `slowMs` (default
5000) and `maxCostUsd` (default 1.0) as the decision
parameters, `causal` true pulling in a kept span's causal
ancestors and taking parents from the causal trace
reconstruction, and `since` / `until` / `last` narrowing the
session before the tail decision, the same window as
`blackbox tail-sample`, so the triggers are judged on the
windowed steps only; an empty window is an empty span list
with a zeroed decision, not an error; an empty `serviceName`,
a `keepRate` outside (0, 1], a non-integer `seed`, a decision
parameter that is not a finite number, a bad bound, a
reversed window, `--last` combined with `--since` /
`--until`, or a wrongly typed argument is an INVALID_PARAMS
error, the tool-call analogue of the CLI's exit code 2;
works on `.jsonl` logs and `.db` stores, read-only, it
removes or changes nothing), and
`blackbox_metrics` (the session's OTLP metrics export as
JSON — per-model calls, input/output tokens, latency and
USD cost where priced, and per-tool calls — the same dict
`blackbox metrics` exports, the
`blackbox://session/metrics` resource serves and the
`summarize_metrics` prompt summarises, through the shared
`export_otlp_metrics` from `otel.py`, so the tool, the
resource, the prompt and the CLI always agree; with
optional `serviceName` (default `blackbox`, like
`--service-name`) and `since` / `until` / `last`
narrowing the session before the metrics are computed,
the same window as `blackbox metrics`, latency measured
between the kept steps; an empty window is an empty
metrics list, not an error, and a signal with no data
points is absent, not zero; an empty `serviceName`, a
bad bound, a reversed window, `--last` combined with
`--since` / `--until`, or a wrongly typed argument is
an INVALID_PARAMS error, the tool-call analogue of the
CLI's exit code 2; works on `.jsonl` logs and `.db`
stores, read-only, it removes or changes nothing), and
`blackbox_otel` (the session's OTLP span export as JSON —
one span per step in a single trace — the same dict
`blackbox otel` exports, the
`blackbox://session/otel` resource serves and the
`summarize_otel` prompt summarises, through the shared
`export_otlp` from `otel.py`, so the tool, the resource,
the prompt and the CLI always agree; with optional
`serviceName` (default `blackbox`, like
`--service-name`), `causal` true taking span parents
from the causal trace reconstruction instead of the hash
chain (like `--causal`), and `since` / `until` / `last`
narrowing the session before spans are built, the same
window as `blackbox otel`, the last kept step still
running to the summary timestamp; an empty window is an
empty span list, not an error; an empty `serviceName`, a
non-boolean `causal`, a bad bound, a reversed window,
`--last` combined with `--since` / `--until`, or a
wrongly typed argument is an INVALID_PARAMS error, the
tool-call analogue of the CLI's exit code 2; works on
`.jsonl` logs and `.db` stores, read-only, it removes or
changes nothing),
`blackbox_export` (POST the session's OTLP spans to a
collector, like `blackbox export --live` — the live half of
`blackbox export`, whose file/stdout half is
`blackbox_otel`, through the shared
`OtlpHttpExporter.export_log`, so the tool and the command
post the same spans and retry the same way: connection
errors and 429 / 5xx with backoff, other 4xx not retried.
`endpoint` is the collector URL (default
`http://localhost:4318/v1/traces`, like `--otlp-endpoint`;
http or https with a host only), `serviceName` names the
resource `service.name` (default `blackbox`, like
`--service-name`), `causal` true takes span parents from
the causal trace reconstruction (like `--causal`),
`maxRetries` (default 3, like `--max-retries`) and
`timeout` seconds per POST (default 10, like `--timeout`)
bound the delivery, and `since` / `until` / `last` narrow
the exported steps, the same window as `blackbox export`.
Returns the result as JSON — `ok`, `endpoint`,
`exported_spans`, `dropped_spans`, `posts`,
`failed_posts`, `error`; a collector that rejects or
never answers is an `ok`-false result with `isError` set,
not a protocol error, like the CLI's "export failed"
line. A non-http(s) or hostless `endpoint`, an empty
`serviceName`, a non-boolean `causal`, a negative or
non-integer `maxRetries`, a non-positive or non-finite
`timeout`, a bad bound, a reversed window, `last`
combined with `since` / `until`, or a wrongly typed
argument is an INVALID_PARAMS error and nothing is
posted; works on `.jsonl` logs and `.db` stores, and the
log itself is only read; the `summarize_export` prompt
previews the same export without posting), and `blackbox_anomalies` (the session's
suspicious steps as JSON — error results, the same tool
called with identical arguments more than once, tool calls
with no matching result, and steps that had a secret
redacted before writing — the same findings the
`summarize_anomalies` prompt lists and the
`blackbox://session/anomalies` resource serves, through
the shared `_anomaly_findings`, so the tool, the
resource and the prompt always agree; each finding carries its `kind`, the step
number(s) and the prompt's readable `message`, and a
repeated call may be a legitimate retry, so these are
leads, not verdicts; with `since` / `until` / `last` only
the steps in that window are checked, the same window as
`blackbox query` and the prompt; a clean session or an
empty window is an empty findings list, not an error; a
bad bound, a reversed window, `last` combined with
`since` / `until`, or a wrongly typed argument is an
INVALID_PARAMS error, the tool-call analogue of the CLI's
exit code 2; works on `.jsonl` logs and `.db` stores,
read-only, it removes or changes nothing), and
`blackbox_sampling` (the session's tail-sampling decision as
JSON — kept vs sampled-out spans, which triggers fired,
parent gaps, the kept and sampled-out step numbers, and a
per-model / per-type breakdown of the sampled-out spans —
the same decision the `summarize_sampling` prompt lists and
the `blackbox://session/sampling` resource serves,
through the shared `_sampling_summary` over
`tail_sample_records`, so the tool, the resource and the
prompt always agree; with optional `keepRate` (default 0.5), `seed`
(default 0, so the choice is reproducible rather than the
CLI's random default, like the prompt), `slowMs` (default
5000) and `maxCostUsd` (default 1.0) as the decision
parameters, and `since` / `until` / `last` narrowing the
session before the decision, the same window as `blackbox
tail-sample`, so the triggers are judged on the windowed
steps only; an empty session or window is a zeroed
decision, not an error, and an unpriced session costs
`None`, never a guessed number; the decision describes an
export only, sampled-out spans are still in the log; a
`keepRate` outside (0, 1], a non-integer `seed`, a decision
parameter that is not a finite number, a bad bound, a
reversed window, `last` combined with `since` / `until`,
or a wrongly typed argument is an INVALID_PARAMS error,
the tool-call analogue of the CLI's exit code 2; works on
`.jsonl` logs and `.db` stores, read-only, it removes or
changes nothing; not `blackbox_sample`, which asks the
client for an LLM completion), and
`blackbox_analyze` (the session's analysis bundle as JSON —
the focus and its readable focus line, the transcript, and
the whole log's hash-chain verification — the same bundle
the `analyze_session` prompt formats and the
`blackbox://session/analyze` resource serves, through the
shared `_analyze_summary`, so the tool, the resource and
the prompt always agree; the last report that had a prompt
but no tool. With
optional `focus` (`errors`, `cost`, `tool usage`, or
anything else) the bundle carries that focus line — a
known focus its canned line, anything else a plain
"Focus on: ..." line, and no focus or an empty focus no
line at all, like the prompt — and with `since` / `until`
/ `last` only the steps in that window are in the
transcript, the same window as `blackbox replay`, the
summary and checkpoint records kept untouched so the
transcript still ends with the whole log's totals, while
the verification still covers the whole log, so narrowing
the analysis never narrows the chain check. It calls no
model — the client analyses the bundle; `blackbox_sample`
is the tool that asks the client for a completion. An
empty window is an empty transcript, not an error; a bad
bound, a reversed window, `last` combined with `since` /
`until`, or a wrongly typed argument is an INVALID_PARAMS
error, the tool-call analogue of the CLI's exit code 2;
works on `.jsonl` logs and `.db` stores, read-only, it
removes or changes nothing), and `blackbox_trace_tree`
(the session's reconstructed causal trace as JSON — step
count, root count and max depth, per-type counts, the
slowest steps, error steps, parent gaps and the nested
parent-child tree — the same trace `blackbox trace
--json` prints, the `blackbox://session/trace` resource
serves and the `summarize_trace` prompt summarises,
through the shared `session_trace`, so the tool, the
command, the resource and the prompt always agree;
`blackbox_trace` is one step's record, not the tree, so
the whole trace had a command, a resource and a prompt
but no tool. With `seq` just the subtree rooted at that
step, the same node the `blackbox://session/trace/{seq}`
template serves, through the shared `trace_subtree`.
With `type` / `model` / `tool` only that step type's,
model's or tool's steps are traced — the same exact
name match as `blackbox trace --type` / `--model` /
`--tool`, through the shared `filter_trace_records`,
links rebuilt among the kept steps, at most one filter,
the name checked against the whole session before the
window like the trace resource — and with `since` /
`until` / `last` only the steps in that window, the
same window as `blackbox trace`. An empty window is an
empty trace, not an error; a `seq` that is not an
integer, a step the session does not have (including
the summary record, and a step the window or filter
dropped), a type, model or tool the session does not
have, an empty filter, more than one filter, a bad
bound, a reversed window, `last` combined with `since`
/ `until`, or a wrongly typed argument is an
INVALID_PARAMS error, the tool-call analogue of the
CLI's exit code 2; works on `.jsonl` logs and `.db`
stores, read-only, it removes or changes nothing), and
`blackbox_session_json` (the session's raw records as a
JSON array, hash chain included, in log order — the same
records the `blackbox://session.json` resource serves,
`blackbox session-json` prints and the
`summarize_session_json` prompt lists, through the shared
`session_records`, so the tool, the resource, the command
and the prompt always agree; it was the one
resource with no tool, so a client that only speaks tools
could read the transcript (`blackbox_replay`), one step's
record or a bounded window around it (`blackbox_show`),
and one bounded poll after a cursor (`blackbox_watch`),
but not the whole raw session. With `since` / `until` /
`last` only the steps in that window, the same window as
`blackbox replay`; the summary and checkpoint records are
kept untouched, so the bookkeeping still describes the
whole log, and an empty window leaves just those records,
not an error; a bad bound, a reversed window, `last`
combined with `since` / `until`, or a wrongly typed
argument is an INVALID_PARAMS error, the tool-call
analogue of the CLI's exit code 2; works on `.jsonl` logs
and `.db` stores, read-only, it removes or changes
nothing).
The session is also readable as seventeen resources:
`blackbox://session` (the transcript — the same `--since` /
`--until` / `--last` window as `blackbox replay` rides in the
query string too, e.g.
`blackbox://session?since=2026-11-24T01:00:00Z
&until=2026-11-24T02:00:00Z`, and narrows the session before
the transcript is built; a bad bound, a reversed window, or
`--last` combined with `--since` / `--until` is an error),
`blackbox://session.json`
(the raw records, hash chain included — the same records
the `blackbox_session_json` tool returns, `blackbox
session-json` prints and the `summarize_session_json`
prompt lists), and the same `--since` /
`--until` / `--last` window as `blackbox replay` rides in the
query string too, e.g.
`blackbox://session.json?since=2026-11-24T01:00:00Z
&until=2026-11-24T02:00:00Z`, and narrows the records before
they are returned; a bad bound, a reversed window, or `--last`
combined with `--since` / `--until` is an error — the summary
and checkpoint records are kept untouched, so the bookkeeping
still describes the whole log, not just the window,
`blackbox://session/aggregates` (the session totals as JSON —
step count and duration, per-type and per-tool counts, per-model
tokens and cost, error steps, the slowest step, and how many
records an earlier compaction removed or sampling dropped, the
same totals `blackbox aggregates` prints — the same `--since` /
`--until` / `--last` window as `blackbox aggregates` rides in
the query string too, e.g.
`blackbox://session/aggregates?since=2026-11-24T01:00:00Z
&until=2026-11-24T02:00:00Z`, and narrows the session before
the totals are computed; `?model=` / `?tool=` returns only
that model's or tool's totals, the same slice the matching
aggregates template serves, the `blackbox_aggregates` tool's
`model` / `tool` argument returns, the
`summarize_aggregates` prompt summarises and `blackbox
aggregates --model` / `--tool --json` prints, through the
shared
`cost_slice` over `cost_totals`, with the window applied
before the slice is read, so a model or tool with no steps
in the window is not in the session; a model or tool the
session does not have, an empty `?model=` / `?tool=`, both
filters, a bad bound, a reversed window, or `--last`
combined with `--since` / `--until` is an error), and
`blackbox://session/retention` (the session's retention state as
JSON — what earlier compactions removed, how many steps are in
the log and how old they are, and what `blackbox compact
--keep-days` / `--keep-n` would remove next, as dry runs — the
same state `blackbox retention` prints and the
`blackbox_retention` tool returns, through the shared
`session_retention` from `compact.py`, so the resource, the
tool, the prompt and the CLI always agree. The same `--since` /
`--until` / `--last` window as `blackbox replay` rides in the
query string too, e.g.
`blackbox://session/retention?since=2026-11-24T01:00:00Z
&until=2026-11-24T02:00:00Z`, and narrows only the step count
to that window, while the checkpoint line and the projections
still describe the whole log; `?keep_days=` / `?keep_n=` set
the limits the projections dry-run against, defaults 30 /
1000, and `?projection=keep-days` / `?projection=keep-n`
returns only that rule's dry-run projection — the same slice
dict `blackbox retention --projection --json` prints, the
`blackbox_retention` tool's `projection` argument returns
and the retention templates serve, through the shared
`retention_slice`, with `?keep_days=` / `?keep_n=` still
setting the limit it dry-runs against. A bad bound, a
reversed window, `--last` combined with `--since` /
`--until`, an unknown `?projection=`, or a limit that is
not a non-negative integer is an error),
`blackbox://session/costs` (the session's
cost totals as JSON — per-model and per-tool calls, input /
output tokens and USD cost, the same totals `blackbox costs`
prints and the `blackbox_cost` tool returns, through the shared
`cost_totals` from `aggregates.py`, so the resource, the tool,
the prompt and the CLI always agree. The same `--since` /
`--until` / `--last` window as `blackbox costs` rides in the
query string too, e.g.
`blackbox://session/costs?since=2026-11-24T01:00:00Z
&until=2026-11-24T02:00:00Z`, and narrows the session before
the totals are computed; `?model=` / `?tool=` returns only
that model's or tool's totals, the same slice the matching
costs template serves, the `blackbox_cost` tool's `model` /
`tool` argument returns and the `summarize_costs` prompt
summarises, through the shared `cost_slice` over
`cost_totals`, with the window applied before the slice is
read, so a model or tool with no steps in the window is not
in the session; a model or tool the session does not have,
an empty `?model=` / `?tool=`, both filters, a bad bound, a
reversed window, or `--last` combined with `--since` /
`--until` is an error),
`blackbox://session/errors` (the session's error steps as JSON —
the error count, the error steps grouped by type, tool and model
with counts and step numbers, groups newest first and step
numbers newest first, and the error step numbers in log order —
the same errors `blackbox query --errors-only` finds and the
`summarize_errors` prompt groups, through the shared
`session_errors` from `aggregates.py`, so the resource, the
`blackbox_errors` tool, the prompt, `blackbox errors` and
`blackbox query --errors-only` always agree. The same `--since` / `--until` /
`--last` window as `blackbox query` rides in the query string
too, e.g.
`blackbox://session/errors?since=2026-11-24T01:00:00Z
&until=2026-11-24T02:00:00Z`, and narrows the session before
the errors are grouped. With `?type=tool_result`,
`?tool=fetch` or `?model=gpt-5` only that step type's, tool's or
model's error steps are returned — the same slice the matching
`blackbox://session/errors/type/{type}`, `.../tool/{tool}` or
`.../model/{model}` template serves and
`blackbox errors --type` / `--tool` / `--model --json` prints,
the `blackbox_errors` tool's `type` / `tool` / `model`
argument returns and the `summarize_errors` prompt's `type` /
`tool` / `model` argument summarises, through the shared
`errors_slice`; the name is checked against the whole session
before the window, so a window that drops every error still
leaves a known type, tool or model with the empty groups, and a
known name with no error steps returns the empty groups. With
`?limit=` only the newest that many groups are returned — the
same bound the `summarize_errors` prompt's `limit` argument
applies, through the shared `limit_errors`, keeping the total
error count and reporting how many groups were omitted; the
errors templates take the same `?limit=` after the name. A type,
tool or model the session does not have (the summary record is
not a step, so its type and its session model do not count), an
empty `?type=` / `?tool=` / `?model=`, more than one of the
three filters, a bad bound, a reversed window, `--last`
combined with `--since` / `--until`, or a limit that is not a
positive integer is an error), and
`blackbox://session/trace` (the reconstructed causal trace as
JSON — step count, span-type breakdown, the slowest steps, error
steps, parent gaps, and the parent-child tree, the same trace
`blackbox trace` prints) — the same `--since` / `--until` /
`--last` window as `blackbox trace` rides in the query string
too, e.g. `blackbox://session/trace?since=2026-11-24T01:00:00Z
&until=2026-11-24T02:00:00Z`, and narrows the session before
the trace is built. With `?type=model_call`, `?model=gpt-5` or
`?tool=search` only that step type's, model's or tool's steps
are traced — the same exact name match the errors resource's
filters use, through the shared `filter_trace_records` over
`session_trace`, with the links rebuilt among the kept steps, so
a kept step whose parent was filtered out falls back to the
previous kept step or becomes a root, exactly as a windowed
trace behaves; the name is checked against the whole session
before the window, like the errors resource, so a window that
drops every matching step still leaves a known name with the
empty trace. A type, model or tool the session does not have
(the summary record is not a step, so its type and its session
model do not count), an empty `?type=` / `?model=` / `?tool=`,
more than one of the three filters, a bad bound, a reversed
window, or `--last` combined with `--since` / `--until` is an
error — all read from
the same log the tools write to, so a client always sees the
current session. An eighth resource, `blackbox://session/diff`, exposes
what changed between this session and another run as JSON —
changed, added and removed steps (position by position, like
`blackbox diff`), per-model token and cost deltas, and new vs
fixed errors, the same diff the `summarize_diff` prompt
summarises; read it as
`blackbox://session/diff?other_path=<path to the other run's
log>` — a resource read takes no arguments, so the other run's
path rides in the URI as a query parameter, and reading the
resource without it is an error. The same `--since` / `--until`
/ `--last` window as `blackbox diff` rides in the query string
too — `?other_path=<path>&since=2026-11-24T01:00:00Z&until=
2026-11-24T02:00:00Z` — and narrows both runs before they are
compared; a bad bound, a reversed window, or `--last` combined
with `--since` / `--until` is an error. The same diff is also a resource
template, `blackbox://session/diff/{other_path}`, listed by
`resources/templates/list`: a client expands the template with the
other run's log path — `blackbox://session/diff/data/run-b.jsonl`
— so the other run is named in the URI itself instead of a query
string, and the window rides in the query string after the path
(`.../run-b.jsonl?since=...`); the template, the `summarize_diff` prompt and the
resource all read the same diff, so they always agree.
A ninth resource, `blackbox://session/watch`, serves one poll of
the session as JSON — the records recorded after a cursor, the
same poll the `blackbox_watch` tool returns and `blackbox watch`
tails, through the shared `watch_since`, so the resource, the
tool and the tail always agree. The cursor and filters ride in
the query string: `?after_seq=` (default -1, the whole log),
`?limit=` (1 to 100, default 100), repeatable `?type=` (like the
repeatable `--type`), `?model=`, `?tool=`, `?errors_only=true`,
`?min_tokens=`, `?min_cost=` and the `?since=` / `?until=` /
`?last=` time window, combining with AND, model and tool matched
case-insensitively; the result carries the match count, whether
more were left over, the log's latest seq and `next_after_seq`,
the cursor to read from next, which advances past filtered-out
steps but never past the summary record, whose seq a resumed log
reuses, and the summary is returned only when `?type=` lists
`summary`, or with no filter at all. A type, model or tool the
session does not have yet is an empty poll, not an error — it may
be recorded later, which is the point of polling. An
`?after_seq=` that is not an integer of -1 or more, a `?limit=`
outside 1 to 100, an empty `?type=` / `?model=` / `?tool=`, an
`?errors_only=` that is not true/false, a `?min_tokens=` that is
not an integer, a `?min_cost=` that is not a finite number, a
bad bound, a reversed window, or `?last=` combined with
`?since=` / `?until=` is an error. Works on `.jsonl` logs and
`.db` stores, read-only.
A tenth resource, `blackbox://session/metrics`, serves the
session's OTLP metrics export as JSON — per-model calls,
input/output tokens, latency and USD cost where priced, and
per-tool calls, the same dict `blackbox metrics` exports and
the `summarize_metrics` prompt summarises, through the shared
`export_otlp_metrics`, so the resource, the prompt and the CLI
always agree. `?service_name=` names the resource
`service.name` (default `blackbox`, the same name as
`blackbox metrics --service-name` and the prompt's
`service_name` argument), and the same `--since` / `--until` /
`--last` window as `blackbox metrics` rides in the query
string too, narrowing the session before the metrics are
computed with latency measured between the kept steps; an
empty window is an empty metrics list, not an error, and a
signal with no data points is absent, not zero. An empty
`?service_name=`, a bad bound, a reversed window, or `?last=`
combined with `?since=` / `?until=` is an error. Works on
`.jsonl` logs and `.db` stores, read-only.
An eleventh resource, `blackbox://session/otel`, serves the
session's OTLP span export as JSON — one span per step, trace
and span ids from the hash chain, span attributes for model
and tool calls and a USD cost attribute on a priced
`model_call`, never a guessed number — the same dict
`blackbox otel` exports and the `summarize_otel` prompt
summarises, through the shared `export_otlp`, so the
resource, the prompt and the CLI always agree.
`?service_name=` names the resource `service.name` (default
`blackbox`, the same name as `blackbox otel --service-name`
and the prompt's `service_name` argument), `?causal=true`
takes each span's parentSpanId from the causal trace
reconstruction instead of the hash chain, the same tree
`blackbox trace` prints, like `blackbox otel --causal` and
the prompt's `causal` argument, and the same `--since` /
`--until` / `--last` window as `blackbox otel` rides in the
query string too, narrowing the session before the spans are
built; an empty window is an empty span list, not an error.
An empty `?service_name=`, a `?causal=` that is not
true/false, a bad bound, a reversed window, or `?last=`
combined with `?since=` / `?until=` is an error. Works on
`.jsonl` logs and `.db` stores, read-only.
A twelfth resource, `blackbox://session/tail-sample`, serves
the session's tail-sampled OTLP span export as JSON — only
the spans the tail decision keeps (a trace with an error, a
slow span or a high cost kept whole, a boring trace sampled
down), with the `tail_sampling` decision recorded alongside
so the export is honest about what it kept and why — the
same dict `blackbox tail-sample` exports and the
`summarize_tail_sample` prompt summarises, through the
shared `export_tail_sampled_otlp`, so the resource, the
prompt and the CLI always agree. `?service_name=` names the
resource `service.name` (default `blackbox`, like
`--service-name`), `?keep_rate=` (default 0.5), `?seed=`
(default 0, so the choice is reproducible rather than the
CLI's random default, like the prompt's `seed` argument),
`?slow_ms=` (default 5000) and `?max_cost_usd=` (default
1.0) are the decision parameters, `?causal=true` pulls in a
kept span's causal ancestors and takes parents from the
causal trace reconstruction, and the same `--since` /
`--until` / `--last` window as `blackbox tail-sample` rides
in the query string too, narrowing the session before the
tail decision so the triggers are judged on the windowed
steps only; an empty window is an empty span list with a
zeroed decision, not an error. An empty `?service_name=`, a
`?causal=` that is not true/false, a `?keep_rate=` outside
(0, 1], a `?seed=` that is not an integer, a decision
parameter that is not a finite number, a bad bound, a
reversed window, or `?last=` combined with `?since=` /
`?until=` is an error. Works on `.jsonl` logs and `.db`
stores, read-only.
A thirteenth resource, `blackbox://session/anomalies`,
serves the session's suspicious steps as JSON — error
results, the same tool called with identical arguments
more than once, tool calls with no matching result, and
steps that had a secret redacted before writing — the
same findings the `blackbox_anomalies` tool returns and
the `summarize_anomalies` prompt lists, through the
shared `_anomaly_findings`, so the resource, the tool
and the prompt always agree; each finding carries its
`kind`, the step number(s) and the prompt's readable
`message`, and a repeated call may be a legitimate
retry, so these are leads, not verdicts. The same
`--since` / `--until` / `--last` window as
`blackbox query` rides in the query string too, e.g.
`blackbox://session/anomalies?since=2026-11-24T01:00:00Z
&until=2026-11-24T02:00:00Z`, and narrows the session
before the heuristics run; a clean session or an empty
window is an empty findings list, not an error. A bad
bound, a reversed window, or `?last=` combined with
`?since=` / `?until=` is an error. Works on `.jsonl`
logs and `.db` stores, read-only.
A fourteenth resource, `blackbox://session/sampling`,
serves the session's tail-sampling decision as JSON —
kept vs sampled-out spans, which triggers fired, parent
gaps, the kept and sampled-out step numbers, and a
per-model / per-type breakdown of the sampled-out spans
— the same decision the `blackbox_sampling` tool returns
and the `summarize_sampling` prompt lists, through the
shared `_sampling_summary`, so the resource, the tool
and the prompt always agree. `?keep_rate=` (default
0.5), `?seed=` (default 0, so the choice is reproducible
rather than the CLI's random default, like the prompt),
`?slow_ms=` (default 5000) and `?max_cost_usd=` (default
1.0) are the decision parameters, and the same
`--since` / `--until` / `--last` window as `blackbox
tail-sample` rides in the query string too, e.g.
`blackbox://session/sampling?since=2026-11-24T01:00:00Z
&until=2026-11-24T02:00:00Z`, narrowing the session
before the decision so the triggers are judged on the
windowed steps only; an empty session or window is a
zeroed decision, not an error, and an unpriced session
costs `None`, never a guessed number. The decision
describes an export only: sampled-out spans are still in
the log. A `?keep_rate=` outside (0, 1], a `?seed=` that
is not an integer, a decision parameter that is not a
finite number, a bad bound, a reversed window, or
`?last=` combined with `?since=` / `?until=` is an error.
Works on `.jsonl` logs and `.db` stores, read-only.
A fifteenth resource, `blackbox://session/query`, serves the
steps matching a query as JSON — the matching raw records with
the match count, token total, priced cost total and unpriced
count — the same dict the `blackbox_query` tool returns and the
`summarize_query` prompt lists, through the shared
`_query_summary`, so the resource, the tool and the prompt
always agree; the next report that had a tool and a prompt but
no resource after sampling (v0.164.0). The filters ride in the
query string: repeatable `?type=` (like the repeatable
`--type`), `?model=`, `?tool=`, `?errors_only=true`,
`?count_only=true` (only the match count, like `blackbox query
--count`), `?min_tokens=`, `?min_cost=` and the `?since=` / `?until=` /
`?last=` window, e.g.
`blackbox://session/query?type=model_call&model=gpt-5`, all
combining with AND, model and tool matched case-insensitively.
The summary record is excluded unless `?type=` lists summary,
an unpriced call never matches `?min_cost=` and costs `None`,
never a guessed number, and a type, model or tool the session
does not have is an empty match, not an error. An empty
`?type=` / `?model=` / `?tool=`, an `?errors_only=` /
`?count_only=` that is not true/false, a `?min_tokens=` that
is not an integer, a `?min_cost=` that is not a finite
number, a bad bound, a reversed window, or `?last=` combined
with `?since=` / `?until=` is an error. Works on `.jsonl`
logs and `.db` stores, read-only.
A sixteenth resource, `blackbox://session/verify`, serves the
session's hash-chain verification as JSON — whether the chain
is intact (`ok`), the record count, the first broken seq and
why, and for a compacted log how many records the checkpoint
removed and its head hash — the same shared `verify` result
the `blackbox_verify` tool reports and the `summarize_verify`
prompt lists, so the resource, the tool and the prompt always
agree; the next report that had a tool and a prompt but no
resource after query (v0.165.0). It takes no query parameters:
the whole log is verified, like the tool and the prompt, so a
`?since=` / `?until=` / `?last=` window, or any other
parameter, is an error, not a narrowed check. A tampered or
torn log is a FAIL result (`ok` false, `first_bad_seq` set),
not a resource error, and an empty log verifies with zero
records. Works on `.jsonl` logs and `.db` stores, read-only.
A seventeenth resource, `blackbox://session/analyze`, serves
the session's analysis bundle as JSON — the focus and its
readable focus line, the windowed transcript, and the whole
log's hash-chain verification — the same bundle the
`blackbox_analyze` tool returns and the `analyze_session`
prompt formats, through the shared `_analyze_summary`, so
the resource, the tool and the prompt always agree; the
next parity gap after the analyze tool (v0.167.0).
`?focus=` (`errors`, `cost`, `tool usage`, or anything
else; a known focus gets its canned line, anything else a
plain "Focus on: ..." line, and no `?focus=` or an empty
`?focus=` no line at all, like the tool) and the same
`--since` / `--until` / `--last` window as `blackbox
replay` ride in the query string too, e.g.
`blackbox://session/analyze?focus=errors
&since=2026-11-24T01:00:00Z&until=2026-11-24T02:00:00Z`,
and narrow the transcript only — the summary and
checkpoint records are kept untouched, so the transcript
still ends with the whole log's totals, while the
verification still covers the whole log, so narrowing the
analysis never narrows the chain check. It calls no model:
the client analyses the bundle (`blackbox_sample` asks the
client for a completion). An empty window is an empty
transcript, not an error. A bad bound, a reversed window,
or `?last=` combined with `?since=` / `?until=` is an
error. Works on `.jsonl` logs and `.db` stores, read-only.
A second resource template, `blackbox://session/trace/{seq}`,
exposes one branch of the session's causal trace: the subtree
rooted at step seq — the same node the
`blackbox://session/trace` resource carries for that step, with
its children in log order — so a client can read one branch
without the whole tree, e.g. `blackbox://session/trace/2`.
The same `--since` / `--until` / `--last` window as
`blackbox trace` rides in the query string after the step number
too, e.g. `blackbox://session/trace/2?since=2026-11-24T01:00:00Z`,
and narrows the session before the subtree is built; a bad
bound, a reversed window, or `--last` combined with `--since` /
`--until` is an error. With `?type=model_call`, `?model=gpt-5`
or `?tool=search` only that step type's, model's or tool's
steps are traced before the subtree is read, so the node is
the one that filtered trace carries for the step — the same
exact name match and rebuilt links as the trace resource's
filters, through the shared `filter_trace_records`, with the
name checked against the whole session before the window; a
step the filter drops is not in the session, and a type, model
or tool the session does not have (the summary record is not
a step, so its type and its session model do not count), an
empty `?type=` / `?model=` / `?tool=`, or more than one of the
three filters is an error.
Reading it with a step number that is not an integer, or a step
the session does not have, is an error. Five more resource
templates name one slice each:
`blackbox://session/aggregates/model/{model}` and
`blackbox://session/aggregates/tool/{tool}` (one model's or one
tool's totals — the same slice the `blackbox_aggregates` tool's
`model` / `tool` argument returns and `blackbox aggregates
--model` / `--tool` prints; with `?since=` / `?until=` /
`?last=` in the query string the session is narrowed first, the
same window as `blackbox aggregates`, so a model or tool with no
steps in the window is not in the session), `blackbox://session/record/{seq}` (one step's raw
record — with `?before=` / `?after=` in the query string it returns
a bounded window of consecutive records around the step instead, the
same window dict `blackbox show` returns and the
`blackbox_show` tool returns, and with `?since=` /
`?until=` / `?last=` the session is narrowed first, so a step the
window dropped is not in the session; with `?type=` / `?model=` /
`?tool=` the record and its window are read within only that step
type's, model's or tool's steps — the same exact name match as the
`blackbox_trace` tool's `type` / `model` / `tool` arguments, through
the shared `filter_trace_records` after the window, so a filtered
read returns the same window dict the tool returns, `?before=` /
`?after=` count neighbours in that slice, `total` is the slice's
step count, the result names the slice, and a step the filter drops
is not in the session; at most one filter, the name is checked
against the whole session before the window, and a type, model or
tool the session does not have, an empty filter, or more than one
filter is an error), `blackbox://session/transcript/{seq}` (one step's
formatted line — with `?before=` / `?after=` in the query string it returns
a bounded window of consecutive lines around the step instead, the
same window dict `blackbox transcript` returns, and with `?since=` /
`?until=` / `?last=` the session is narrowed first, so a step the
window dropped is not in the session; with `?type=` / `?model=` /
`?tool=` the line and its window are read within only that step
type's, model's or tool's steps — the same exact name match as the
record template's filters, through the shared `filter_trace_records`
after the window, so a filtered read returns the window dict (even
with no `?before=` / `?after=`), `?before=` / `?after=` count
neighbours in that slice, `total` is the slice's step count, the
result names the slice, and a step the filter drops is not in the
session; at most one filter, the name is checked against the whole
session before the window, and a type, model or tool the session
does not have, an empty filter, or more than one filter is an
error), and `blackbox://session/span/{seq}` (one step as
a single OTLP span — the step kind as the span name, the step
number as the span id, start/end times from the record's
timestamps, and a USD cost attribute on a priced model_call,
never a guessed number — with `?causal=true` the span's parent
comes from the causal trace reconstruction instead of the hash
chain, the same parent `blackbox trace` prints for the step, and
the span carries a `blackbox.causal_parent` attribute — and with
`?before=` / `?after=` in the query string it returns a bounded
window of consecutive spans around the step instead, the same
window dict the `blackbox_span` tool returns, clamped at the
session's ends and at most 100 spans, so the template, the tool
and the `blackbox span` command always agree; with `?since=` /
`?until=` / `?last=` the session is narrowed first — the same
window as `blackbox span`, the `blackbox_span` tool and the
record/transcript templates — so a step the window dropped is
not in the session; with `?type=` /
`?model=` / `?tool=` the span and its window are read within
only that step type's, model's or tool's steps — the same exact
name match as the record template's filters, through the shared
`filter_trace_records` after the window, so a filtered read
returns the window dict
(even with no `?before=` / `?after=`), `?before=` /
`?after=` count neighbours in that slice, `total` is the
slice's step count, the result names the slice, and a step the
filter drops is not in the session; the filter only selects
steps, so each span is still built from the windowed session
and its trace id, end time and causal parent are the unfiltered
span's; at most one filter, the name is checked against the
whole session before the window, and a type, model or tool the
session does not have, an empty filter, more than one filter, a
bad bound, a reversed window, or `?last=` combined with
`?since=` / `?until=` is an error). Each
reuses the same computation as the resource or report it mirrors,
so the template and the original always agree; a step number that
is not an integer, or a step the session does not have, is an
error.
One prompt template, `analyze_session`, hands the client a prompt
for analysing the session, with an optional `focus` argument
(`errors`, `cost`, `tool usage`, or anything else); the prompt
includes the transcript and the chain-verification result —
the same bundle the `blackbox_analyze` tool returns as JSON
and the `blackbox://session/analyze` resource serves,
through the shared `_analyze_summary`, so the prompt, the
tool and the resource always agree. It
takes optional `since` / `until` / `last` arguments that narrow
the analysis to one window — the same window as `blackbox
replay`, through the shared `_transcript` over
`_window_records`, so the prompt, the `blackbox_replay` tool,
the command and the `summarize_replay` prompt always agree —
so a client can analyse one window of the run; the prompt says
it covers only the window, the transcript in it is the
window's steps, the summary line at its end still totals the
whole log, and the verification result still covers the whole
log, not just the window, so narrowing the analysis never
narrows the chain check. An empty window is an empty analysis,
not an error; a bad bound, a reversed window, `last` combined
with `since` / `until`, or a wrongly typed argument is an
INVALID_PARAMS error. A second
prompt, `summarize_costs`, hands the client a prompt for the
session's cost: per-model token usage and USD from the published
list prices, with unpriced calls (no input/output split, or an
unknown model) listed as unpriced, never guessed. It takes
optional `since` / `until` / `last` arguments that narrow the
summary to one window — the same window as `blackbox costs` —
so a client can summarise one window's spend; the prompt says
it covers only the window, and the transcript in it is the
window's steps. It takes an optional `model` argument that
narrows the summary to one model's calls — the same slice
`blackbox costs --model` prints, through the shared
`cost_slice` — so a client can summarise one model's spend;
the prompt says it covers only that model, the transcript in
it is that model's steps, and a model the session does not
have, an empty name, or a wrongly typed argument is an
INVALID_PARAMS error. It also takes an optional `tool`
argument that narrows the summary to one tool's attributed
cost — the same slice `blackbox costs --tool` prints,
through the shared `cost_slice`, charging the model call
that invoked the tool in full — so a client can summarise
one tool's spend; the prompt says it covers only that tool,
the transcript in it is that tool's steps, and a tool the
session does not have, an empty name, a wrongly typed
argument, or `model` and `tool` combined (like the CLI) is
an INVALID_PARAMS error. A third prompt,
`summarize_anomalies`, hands the client a prompt for the session's
suspicious steps: error results, repeated identical tool calls,
tool calls with no result, and steps where a secret was redacted
before writing. It takes optional `since` / `until` / `last`
arguments that narrow the findings to one window — the same window
as `blackbox query` — so a client can summarise one window's
suspicious steps; the prompt says it covers only the window, and
the transcript in it is the window's steps. The findings are
heuristics computed from the log, and the prompt says to treat them
as leads, not verdicts — a repeated call may be a legitimate retry.
A fourth prompt,
`summarize_sampling`, hands the client a prompt for the session's
tail-sampling decisions: kept vs sampled-out counts, which
triggers fired, parent gaps, and a per-model / per-type breakdown
of the sampled-out spans. It takes the command's decision
parameters as optional `keep_rate` / `seed` / `slow_ms` /
`max_cost_usd` arguments (the CLI's `--keep-rate` / `--seed` /
`--slow-ms` / `--max-cost-usd`, the same arguments
`summarize_tail_sample` takes), defaulting to keep rate 0.5 with
seed 0 so the decision is reproducible rather than the CLI's
random default seed, a 5000 ms slow-span threshold and a $1 cost
threshold, through the shared `tail_sample_records`; the prompt
names the effective parameters and the decision lines name the
effective thresholds. The same decision is the
`blackbox_sampling` tool's JSON, through the shared
`_sampling_summary` the prompt's lines now format, so the
tool and the prompt always agree. It takes
optional `since` / `until` / `last` arguments that narrow the
decision to one window — the same window as `blackbox tail-sample`
(triggers judged on the windowed steps only)
— so a client can summarise one window's tail-sampling decisions;
the prompt says it covers only the window, and the transcript in
it is the window's steps. A `keep_rate` outside (0, 1], a
non-integer `seed`, or a wrongly typed or non-finite parameter
is an INVALID_PARAMS error, even on an empty session. The prompt says the sampled-out spans
are still in the log — the decision describes what an export
would keep, it never deletes steps. A fifth prompt, `summarize_trace`, hands the client a prompt for
the session's reconstructed causal trace: step count, span-type
breakdown, slowest steps, error steps, parent gaps, and per-tool
/ per-model cost and token totals, with the trace tree itself
printed so the parent-child shape is visible, not just the
counts. A parent gap here is a kept span whose causal parent
would be sampled out by the tail-sample defaults, so a sampled
export would leave it dangling. It takes an optional `type`,
`model` or `tool` argument summarising only that slice's
trace — the same exact name match and rebuilt links as the
trace resource's `?type=` / `?model=` / `?tool=` filters,
through the shared `filter_trace_records`, so the prompt and
the resource always agree; the cost lines price only the
kept steps and the transcript is that slice's steps, at most
one of the three may be given, the name is checked against
the whole session before the window, and a type, model or
tool the session does not have (the summary record is not a
step, so its type and its session model do not count), an
empty name, more than one filter, or a wrongly typed
argument is an INVALID_PARAMS error. It also takes an
optional `seq` argument summarising only the subtree rooted
at that step — the same node `blackbox trace --seq` prints,
through the shared `trace_subtree`, read after any slice and
window, so the counts, cost lines and transcript cover only
the subtree's steps, and a non-integer `seq`, a step dropped
by the slice or window, a step the session does not have, or
the summary record is an INVALID_PARAMS error. It also takes
optional `since` / `until` / `last` arguments that narrow the trace to
one window — the same window as `blackbox trace` — so a
client can summarise one window's causal trace; the prompt
says it covers only the window, and the transcript in it is
the window's steps. A sixth prompt, `summarize_diff`,
hands the client a prompt for what changed between this session
and another run: changed, added and removed steps (position by
position, like `blackbox diff`), per-model token and cost deltas,
and new vs fixed errors, with both transcripts included so the
client can see the change in context. It takes the other run's
log path as its `other_path` argument (.jsonl or .db). It takes
optional `since` / `until` / `last` arguments that narrow the
diff to one window — the same window as `blackbox diff`, applied
to both runs — so a client can summarise one window's diff; the
prompt says it covers only the window, and the transcripts in it
are the window's steps.
A seventh prompt, `summarize_retention`, hands the client a
prompt for the session's retention state: what earlier
compactions already removed (and what the checkpoint certifies
about them — the removed count and the head hash, never the
removed records themselves), how much history is still in the
log and how old it is, and what `blackbox compact --keep-days`
and `--keep-n` would remove next, as dry runs — asking for the
prompt removes nothing. It takes optional `keep_days` (default
30) and `keep_n` (default 1000) arguments for the projections,
an optional `projection` argument (`keep-days` or `keep-n`)
that summarises only that rule's dry-run projection — the same
slice the `blackbox_retention` tool's `projection` argument
returns and `blackbox retention --projection` prints, through
the shared `retention_slice` and `format_retention_projection`
line, with `keep_days` / `keep_n` still setting the limit it
dry-runs against and any other value an INVALID_PARAMS error —
and optional `since` / `until` / `last` arguments that narrow
the "Log in window" line and the transcript to one window —
the same window as `blackbox replay` — while the checkpoint
line and the projections still describe the whole log, and
the summary line at the transcript's end still totals the
whole log.
An eighth prompt, `summarize_aggregates`, hands the client a
prompt for the session at a glance: the same totals `blackbox
aggregates` prints — step count and duration, per-type and
per-tool counts, per-model tokens and cost, error steps, the
slowest step, and how many records an earlier compaction
removed or sampling dropped — with the transcript included so
the client can see the totals in context. It takes an optional
`model` or `tool` argument summarising only that model's or
tool's totals — the same slice the `blackbox_aggregates`
tool's `model` / `tool` argument returns, the
`blackbox://session/aggregates/model/{model}` /
`.../tool/{tool}` template serves and `blackbox aggregates
--model` / `--tool` prints, through the shared `cost_slice`
over
`cost_totals`, so the prompt, the tool, the templates and the
command always agree; the transcript is that model's or
tool's steps, at most one of `model` / `tool` may be given,
since each names one slice, and a model or tool the session
does not have, an empty name, both arguments, or a wrongly
typed argument is an INVALID_PARAMS error. It also takes
optional `since` / `until` / `last` arguments that narrow the summary
to one window — the same window as `blackbox aggregates` —
so a client can summarise one window's totals at a glance;
the prompt says it covers only the window, and the transcript
in it is the window's steps. The totals count
steps only, so compacted-away records and sampled-out steps
are reported separately, and asking for the prompt removes
nothing. A ninth prompt, `summarize_errors`, hands the client
a prompt for the session's recent error steps: the error
steps from `blackbox query --errors-only`, grouped by type,
tool and model with counts, newest first, bounded to a
`limit` argument (default 10 groups), with the transcript
included so the client can see the failures in context. It takes
an optional `type` argument summarising only that step type's
error steps — the same slice `blackbox errors --type` prints,
the `blackbox_errors` tool's `type` argument returns and the
`blackbox://session/errors/type/{type}` template serves, through
the shared `errors_slice` over `session_errors`, so the prompt,
the command, the tool and the template always agree; the
transcript is that type's steps, a type the session does not
have (the summary record is not a step type), an empty name, or
a wrongly typed argument is an INVALID_PARAMS error, and a type
with no error steps returns the empty groups. It takes an
optional `tool` or `model` argument summarising only that
tool's or model's error steps the same way — the same slice
`blackbox errors --tool` / `--model` prints, the
`blackbox_errors` tool's `tool` / `model` argument returns and
the `blackbox://session/errors/tool/{tool}` /
`.../model/{model}` template serves, through the same
`errors_slice`; the transcript is that tool's or model's steps,
at most one of `type` / `tool` / `model` may be given, since
each names one slice, a tool or model the session does not
have (the summary record is not a step, so its session model
does not count), an empty name, more than one filter, or a
wrongly typed argument is an INVALID_PARAMS error, and a known
tool or model with no error steps returns the empty groups. It
also takes
optional `since` / `until` / `last` arguments that narrow the
summary to one window — the same window as `blackbox query
--errors-only` — so a client can summarise one window's recent
errors; the prompt says it covers only the window, and the
transcript in it is the window's steps. The `type` / `tool` /
`model` name is checked against the whole session before the
window, so a window that drops every error still leaves a
known name with the empty groups, like the CLI, the templates
and the tool. The
prompt says the groups are leads, not verdicts — a repeated
failure may be a legitimate retry — and that a bounded summary
only covers the newest groups, so it never claims a session
was clean when older failures were left out.
A tenth prompt, `summarize_watch`, hands the client a prompt
for one poll of the session: the records recorded after an
`after_seq` cursor (default -1, the whole log), at most
`limit` of them (1 to 100, default 100), with the match count,
whether more matched records were left for the next poll, the
log's latest seq and `next_after_seq`, the cursor to poll from
next — the same poll the `blackbox_watch` tool returns and
the `blackbox://session/watch` resource serves, through the
shared `watch_since`, so the prompt, the tool, the resource
and the `blackbox watch` tail always agree. It takes the same
optional filters as the tool, combining with AND: `type` (one
step type name, or a list of them, like the tool's list),
`model`, `tool`, `errors_only`, `min_tokens` and `min_cost`,
and optional `since` / `until` / `last` arguments that narrow
the poll to one window — the same window as `blackbox watch`.
The prompt says it covers only one bounded poll, not the
whole session, that an empty poll means nothing new matched
yet (a type, model or tool not recorded yet is an empty poll,
not an error), and that the cursor never advances past the
summary record, whose seq a resumed log reuses. A bad cursor
or limit, an empty or wrongly typed filter, a non-finite
`min_cost`, a bad bound, a reversed window, or `last`
combined with `since` / `until` is an INVALID_PARAMS error.
An eleventh prompt, `summarize_query`, hands the client a prompt
for the steps matching a query: the records passing the filter,
in log order, with the match count, token total, priced cost
total and unpriced count — the same filter the `blackbox_query`
tool returns, the `blackbox://session/query` resource serves and
`blackbox query` prints, through the shared `_query_summary` over
`query_records`, so the prompt, the tool, the resource and the
command always agree. It takes the same optional filters as the tool, combining
with AND: `type` (one step type name, or a list of them, like
the tool's list; the summary record is included only when
`summary` is listed), `model`, `tool`, `errors_only`,
`count_only` (only the match count is listed, like `blackbox
query --count`), `min_tokens` and `min_cost` (an unpriced call — a plain int
token count or an unknown model — has no cost, never a guessed
number, so it never matches), and optional `since` / `until` /
`last` arguments that narrow the query to one window — the same
window as `blackbox query`. The prompt says it covers only the
matching steps, not the whole session, and that an empty match
means no step passed the filter — a type, model or tool the
session does not have is an empty match, not an error. An empty
or wrongly typed filter, a non-finite `min_cost`, a bad bound,
a reversed window, or `last` combined with `since` / `until`
is an INVALID_PARAMS error.
A twelfth prompt, `summarize_verify`, hands the client a prompt
for the session's hash-chain verification: whether the chain is
intact, or the first broken record and why — the same shared
`verify` the `blackbox_verify` tool returns, the
`blackbox://session/verify` resource serves and `blackbox verify`
prints, so the prompt, the tool, the resource and the command
always agree,
headline and full result (`ok`, `records`, `first_bad_seq`,
`error`, and for a compacted log `compacted` and
`checkpoint_hash`). It takes no arguments — the whole log is
verified, and any argument is an INVALID_PARAMS error. The
prompt says what verification replays (seq as position,
`prev_hash` linkage, the recomputed hash, the summary's event
count, torn lines), that records after `first_bad_seq` were not
cleared, that a log with no summary still verifies (the run
never closed cleanly, which is not tampering), that an empty
log verifies with zero records, and that a checkpoint's
removed records are gone and cannot be re-verified. It carries
the verification result only, no transcript, so it still works
on a log too broken to replay; a tampered or torn log is a FAIL
in the prompt, not a prompt error. Works on `.jsonl` logs and
`.db` stores.
A thirteenth prompt, `summarize_replay`, hands the client a
prompt for the session itself: what the agent was trying to
do, the steps it took in order, and how it ended, from the
same transcript the `blackbox_replay` tool returns and
`blackbox replay` prints — one line per record in log order,
through the shared `format_record` — so the prompt, the tool
and the command always agree. It takes optional `since` /
`until` / `last` arguments that narrow the transcript to one
window — the same window as `blackbox replay` — so a client
can summarise one window of the run; the prompt says it
covers only the window, and the summary line at the
transcript's end still totals the whole log. The prompt says
to read the transcript as the record (a step not in it did
not happen, so no invented steps or outcome), that long
prompts, arguments and results are truncated and secrets
were redacted before writing, that no summary line means the
run never closed cleanly rather than a failure, that a
checkpoint line means earlier records were compacted away,
and that an empty transcript means no steps recorded yet,
not an error. It carries the transcript only, no
verification result — `summarize_verify` checks the chain.
A bad bound, a reversed window, `last` combined with
`since` / `until`, or a wrongly typed argument is an
INVALID_PARAMS error. Works on `.jsonl` logs and `.db`
stores.
A fourteenth prompt, `summarize_span`, hands the client a
prompt for one step as an OTLP span — what the step was, how
long it ran, what it cost where priced, and where it sits in
the trace — from the same window dict the `blackbox_span`
tool returns and `blackbox span` prints, through the shared
`span_window`, so the prompt, the tool, the command and the
`blackbox://session/span/{seq}` template always agree. It
takes a required `seq`, optional `before` / `after` for a
bounded window of consecutive spans around it (at most 100),
at most one of `type` / `model` / `tool` to read the window
within only that slice's steps (exact match, checked against
the whole session before any time window), optional `since`
/ `until` / `last` for the same time window as `blackbox
span`, and `causal` to take each span's parent from the
causal trace reconstruction instead of the hash chain. The
prompt says a span's name is the step kind alone, its spanId
is the step number itself, an unpriced call carries no cost
attribute (never a guessed number), the duration is the gap
to the next recorded step rather than a measured execution
time, a chain parent is not causation and a causal parent is
not the chain, the summary and checkpoint records have no
span, and it covers only the bounded window, not the whole
session. A missing or non-integer `seq`, a step the session
does not have, a negative `before` / `after`, a window over
100 spans, a type, model or tool the session does not have,
more than one slice filter, a bad bound, a reversed window,
`last` combined with `since` / `until`, or a wrongly typed
argument is an INVALID_PARAMS error. Works on `.jsonl` logs
and `.db` stores.
A fifteenth prompt, `summarize_show`, hands the client a
prompt for one step's raw record — what the step was, when it
was recorded, what its payload and token counts say, and where
it sits in the log — from the same window dict the
`blackbox_show` tool returns and `blackbox show` prints,
through the shared `show_window`, so the prompt, the tool,
the command and the `blackbox://session/record/{seq}`
template always agree. It takes a required `seq`, optional
`before` / `after` for a bounded window of consecutive
records around it (at most 100), at most one of `type` /
`model` / `tool` to read the window within only that slice's
steps (exact match, checked against the whole session before
any time window), and optional `since` / `until` / `last`
for the same time window as `blackbox show`. The prompt says
each record is the raw record as written — seq, timestamp,
type, payload, tokens and the hash chain — so long prompts,
arguments and results are not truncated (secrets were still
redacted before writing, and a redacted value is gone, not
hidden), tokens are a plain int count or an input/output
split and a raw record carries no cost (never a guessed
number), `prev_hash` is the previous record in the chain, not
a causal parent, and seeing a hash does not prove the chain
is intact — it carries the window only, no verification
result. Unfiltered, the summary and checkpoint records can
be shown too, since they are records in the log; a slice
never serves them. It covers only the bounded window, not
the whole session. A missing or non-integer `seq`, a record
the session does not have, a negative `before` / `after`, a
window over 100 records, a type, model or tool the session
does not have, more than one slice filter, a bad bound, a
reversed window, `last` combined with `since` / `until`, or
a wrongly typed argument is an INVALID_PARAMS error. Works
on `.jsonl` logs and `.db` stores.
A sixteenth prompt, `summarize_transcript`, hands the client a
prompt for one step's formatted transcript line — what the step
was, when it was recorded, and what the line says it did — from
the same window dict the `blackbox_transcript` tool returns and
`blackbox transcript` prints, through the shared
`transcript_window`, so the prompt, the tool, the command and
the `blackbox://session/transcript/{seq}` template always
agree. It takes a required `seq`, optional `before` / `after`
for a bounded window of consecutive lines around it (at most
100), at most one of `type` / `model` / `tool` to read the
window within only that slice's steps (exact match, checked
against the whole session before any time window), and optional
`since` / `until` / `last` for the same time window as
`blackbox transcript`. The prompt says each line is the
formatted transcript line `blackbox replay` prints — not the raw
record, so long prompts, arguments and results are truncated in
the line and secrets were redacted before writing (never guess
what was cut or redacted; `summarize_show` has the untruncated
raw record), a transcript line carries no hash and no cost
(never a guessed number), and seeing a line does not prove the
chain is intact — it carries the window only, no verification
result. The summary and checkpoint records are bookkeeping, not
steps, so they have no transcript line. It covers only the
bounded window, not the whole session. A missing or non-integer
`seq`, a step the session does not have, a negative `before` /
`after`, a window over 100 lines, a type, model or tool the
session does not have, more than one slice filter, a bad bound,
a reversed window, `last` combined with `since` / `until`, or a
wrongly typed argument is an INVALID_PARAMS error. Works on
`.jsonl` logs and `.db` stores.
A seventeenth prompt, `summarize_metrics`, hands the client a
prompt for the session's OTLP metrics — per-model calls,
input/output tokens, latency and cost where priced, and
per-tool calls — from the same dict `blackbox metrics`
exports, through the shared `export_otlp_metrics`, so the
prompt and the command always agree. It takes an optional
`service_name` argument (default `blackbox`) — the same
resource `service.name` as the command's `--service-name` —
and optional `since` / `until` / `last` for the same time
window as `blackbox metrics`. The prompt says a signal with
no data points is absent, not zero, a plain int token count or an
unknown model is never priced (never a guessed number),
latency is the gap to the next recorded step, not a measured
execution time, and the summary and checkpoint records
contribute no counts; it carries the metrics only, no
transcript and no verification result. An empty metrics list
means no model or tool calls are in scope, not an error. A
bad bound, a reversed window, `last` combined with `since` /
`until`, an empty or wrongly typed `service_name`, or a
wrongly typed argument is an INVALID_PARAMS error. Works on
`.jsonl` logs and `.db` stores.
An eighteenth prompt, `summarize_otel`, hands the client a
prompt for the session as an OpenTelemetry trace — one span
per step in a single trace, with model/tool/token
attributes — from the same dict `blackbox otel` exports,
through the shared `export_otlp`, so the prompt and the
command always agree. It takes an optional `service_name`
argument (default `blackbox`) — the same resource
`service.name` as the command's `--service-name` — optional
`since` / `until` / `last` for the same time window as
`blackbox otel`, and optional `causal` for parents from the
causal trace reconstruction instead of the hash chain. The
prompt says a span id is its record's hash prefix (blackbox.seq is the
step number), a chain parent is not causation, causal
links are inferred from step order, a span's duration is
the gap to the next recorded step, not a measured
execution time, each span carries its step's full payload
redacted before recording, and the summary and checkpoint
records are not spans; it carries the span export only, no
transcript and no verification result. An empty spans list
means no steps are in scope, not an error. A bad bound, a
reversed window, `last` combined with `since` / `until`,
an empty or wrongly typed `service_name`, or a wrongly
typed argument (including a non-boolean `causal`) is an
INVALID_PARAMS error. Works on `.jsonl` logs and `.db`
stores.
A nineteenth prompt, `summarize_tail_sample`, hands the
client a prompt for the session's tail-sampled OTLP export
— only the spans the tail decision keeps, with the
decision recorded alongside — from the same dict
`blackbox tail-sample` exports, through the shared
`export_tail_sampled_otlp`, so the prompt and the command
always agree. It takes an optional `service_name`
argument (default `blackbox`) — the same resource
`service.name` as the command's `--service-name` — and
the command's decision parameters as optional
`keep_rate` / `seed` / `slow_ms` / `max_cost_usd`
arguments (the CLI's `--keep-rate` / `--seed` /
`--slow-ms` / `--max-cost-usd`), defaulting to keep rate 0.5
with seed 0 (like `summarize_sampling`) so the choice is
reproducible rather than the CLI's random default
seed, a 5000 ms slow-span threshold and a $1 cost
threshold; the prompt names the effective parameters,
since the decision dict records the keep rate but not
the seed or thresholds. It takes
optional `since` / `until` / `last` for the same time
window as `blackbox tail-sample` (triggers judged on the
windowed steps only), and optional `causal` to pull in a
kept span's causal ancestors and take parents from the
causal trace reconstruction instead of the hash chain.
The prompt says sampled-out spans are absent from the
export but still in the log (never judge the whole run
from the kept spans alone when sampled;
`summarize_sampling` has the sampled-out breakdown,
`summarize_otel` every span), kept spans keep their
original ids (blackbox.seq is the step number), a chain
parent is not causation and a kept span whose parent was
sampled out is marked `blackbox.parent_sampled_out` and
counted in `parent_gaps`, causal links are inferred from
step order, a span's duration is the gap to the next kept
step (which may span sampled-out steps), each span
carries its step's full payload redacted before
recording, and the summary and checkpoint records are
not spans; it carries the tail-sampled export only, no
transcript and no verification result. An empty spans
list means no steps are in scope or every step was
sampled out, not an error — the `tail_sampling` counts
say which. A bad bound, a reversed window, `last`
combined with `since` / `until`, an empty or wrongly
typed `service_name`, or a wrongly typed argument
(including a non-boolean `causal`, a `keep_rate` outside
(0, 1], a non-integer `seed`, or a non-finite threshold)
is an INVALID_PARAMS error. Works on `.jsonl` logs and
`.db` stores.
A twentieth prompt, `summarize_session_json`, hands the
client a prompt for the session itself from its raw
records: what the agent was trying to do, the steps it
took in order, and how it ended, from the same records
the `blackbox_session_json` tool returns, `blackbox
session-json` prints and the `blackbox://session.json`
resource serves — a JSON array in log order, through the
shared `session_records` — so the prompt, the tool, the
command and the resource always agree. It takes optional
`since` / `until` / `last` arguments that narrow the
steps to one window — the same window as `blackbox
session-json` — so a client can summarise one window of
the run; the prompt says it covers only the window, and
the summary and checkpoint records are kept untouched,
so the bookkeeping still describes the whole log, and an
empty window leaves just those records, not an error.
The prompt says to read the records as the record (a step
not in them did not happen, so no invented steps or
outcome), that each record is raw as written — seq,
timestamp, type, payload, tokens and the hash chain — so
long prompts, arguments and results are not truncated
and secrets were redacted before writing (a redacted
value is gone, not hidden), that tokens are a plain int
count or an input/output split and a raw record carries
no cost (never a guessed number), that `prev_hash` is
the previous record in the chain, not a causal parent,
and seeing a hash does not prove the chain is intact —
it carries the records only, no verification result;
`summarize_verify` checks the chain. A summary record
totals the whole log; no summary record means the run
never closed cleanly rather than a failure, a checkpoint
record means earlier records were compacted away, and an
empty list means no records recorded yet, not an error.
A bad bound, a reversed window, `last` combined with
`since` / `until`, or a wrongly typed argument is an
INVALID_PARAMS error. Works on `.jsonl` logs and `.db`
stores.
Point a client at that command as a stdio server. Closing the server
(EOF / Ctrl-C) writes the summary record, like closing a Recorder.

**Sampling.** A fourth tool, `blackbox_sample`, asks the connected
client for an LLM completion (MCP `sampling/createMessage`): the
server sends the messages and gets the sampled text back, without
ever holding a model API key itself. The prompt is redacted before
it is sent, and the sampled completion is recorded in the log as a
`model_call` step, like any other model call. If the client declines
or does not support sampling, the tool reports an error instead of
failing the server. The `summarize_sample` prompt previews the
same request — the same `sampling/createMessage` params, redacted,
through the shared `sampling_params` — without sampling or
recording anything. The `Sampler` class in `sampling.py` is the same
request as a clean Python API — `sample()` returns the text, model
and stop reason, `sample_or_none()` returns None on a decline
instead of raising — over any transport with a `request()` method;
`StdioTransport` is the stdio one, and `scripts/demo_sampling.py`
shows the whole flow against a fake client, no real model needed.

**Sampling.** `Recorder(path, sample_rate=0.5, sample_seed=7)` keeps
each step with probability 0.5 — probabilistic head-based sampling
for long runs where recording every step is too much. The choice is
made by a seeded RNG, so the same seed keeps the same steps. A
dropped step is never written and never enters the hash chain, so
the chain covers exactly what is in the log and `verify` still
passes; the summary records `sample_rate` and `sampled_out`, so a
sampled log is honest about what it skipped. Tokens and cost in the
summary count only kept steps. The default rate is 1.0: everything
kept, no sampling fields in the summary.

**Tail-based sampling.** `blackbox tail-sample data/run.jsonl --out
spans.json` exports the session as OTLP spans, decided after the
full trace is known: a trace with an error step, a span slower than
5 s (`--slow-ms`) or a cost over $1 (`--max-cost-usd`) keeps every
span; a boring trace keeps each span with probability `--keep-rate`
(default 0.5, `--seed` makes the choice reproducible). The decision
is recorded in the export summary: `kept_all` or `sampled`, which
triggers fired, the rate, and how many spans were kept and dropped.
Kept spans keep their original ids, so they still point at the
records they came from. With `--causal`, a sampled span pulls in
its causal ancestors from the trace reconstruction, so the sampled
trace stays connected — a tool_result keeps its tool_call, a
tool_call keeps the model_call that decided it — and the spans'
parents come from that same causal tree instead of the hash chain,
so every non-root kept span's parent is a span in the export. The
ancestors pulled in are counted separately in the decision
(`causal_ancestors_kept`), so the export stays honest about which
spans the RNG chose and which were added to keep the tree
connected. Without `--causal` a kept span's chain parent may name a
dropped record, as before. `--since` / `--until` (and `--last`)
narrow the sampled export to a window, the same window as
`blackbox otel --since` / `--until`, applied before the tail
decision, so the triggers are judged on the windowed steps only —
an error outside the window does not keep the trace whole.

**OpenTelemetry export.** `python -m blackbox otel data/run.jsonl`
writes the session as OTLP/JSON spans, one per step, in a single
trace — no OpenTelemetry SDK needed, the exporter only builds dicts.
The trace id comes from the first record's hash, each span id from
its own record's hash, and each span's parent from the previous
record's hash, so the span tree is the hash chain. Span attributes
carry the seq, type, hashes, tokens, model/tool names and the full
payload, and each span runs from its step's timestamp to the next
step's. The summary record is not a span. `spans_to_records` in
`otel.py` rebuilds the steps from the spans, so an exported trace
can be checked back against the log it came from. With `--causal`
(`blackbox otel --causal`, `blackbox export --causal`, also for
`--live`), each span's parent comes from the causal trace
reconstruction instead of the hash chain, so the exported trace
reconstructs the same parent-child tree as `blackbox trace` —
tool_results hang off their tool_calls, tool_calls off the
model_call that decided them — and each span carries a
`blackbox.causal_parent` attribute marking the parent as
reconstructed. The default export is unchanged. The limits are the
trace reconstruction's: the links are inferred from step order, not
recorded, so a result for a tool called twice in a row pairs with
the earlier call by FIFO order, and an orphaned result falls back
to the previous step. Note the background `LiveExporter` (spans
sent as they are recorded) still uses chain parents: a causal
parent needs the full trace, which is only known after the run.
With `--since` / `--until` (or `--last 10m`) the export narrows to
a window — the same closed window as `blackbox query --since` /
`--until`, so a bad bound, a reversed window, or `--last` combined
with `--since` / `--until` is an error, exit code 2 — and the last
kept step runs to the summary timestamp, as in the unwindowed
export. The same flags work on `blackbox export`, file export and
`--live`.

**Live OTLP export.** `python -m blackbox export data/run.jsonl
--live` POSTs the same spans to an OTLP/HTTP collector instead of
writing a file (default `http://localhost:4318/v1/traces`, override
with `--otlp-endpoint`). Connection errors and 429 / 5xx responses
are retried with exponential backoff (`--max-retries`, default 3);
other 4xx responses are not retried, and a failed export exits 1
with the error on stderr instead of pretending it worked. Through
MCP the same live export is the `blackbox_export` tool
(`endpoint` / `serviceName` / `causal` / `maxRetries` / `timeout`
and the `since` / `until` / `last` window), returning the result
as JSON with `isError` set when the collector rejects or never
answers. For
recording-time export, pass `otlp_endpoint` to the Recorder (a URL,
or `True` for the default endpoint) and each kept step is sent by a
background thread as it is recorded — `LiveExporter` in
`live_export.py` batches up to 100 spans or 5 seconds, and
`close()` flushes the queue before returning. A live span ends 1 ms
after it starts (there is no next step yet to look ahead to), and a
failed batch is counted as dropped, never retried forever: a
collector being down must not block the agent being recorded. The
summary record is never exported.

**Query.** `python -m blackbox query data/run.jsonl --model gpt-5
--min-cost 0.01` prints only the steps matching every filter given:
`--type` (repeatable), `--model`, `--tool`, `--min-tokens`,
`--min-cost` (USD, from the published list prices — a call with a
plain int token count or an unknown model has no cost and never
matches), `--errors-only` (an error field, a status of "error", or a
tool result mentioning an error), `--since` / `--until` ISO
timestamps, and `--last 10m` (a relative window — a duration like
30s, 2h, 1d or 1h30m — keeping only steps from the last that long,
as a lower bound of now minus the duration, the same window as
`blackbox watch --last`, so a finished session can be narrowed to
the recent past the same way a live tail can; --last cannot be
combined with --since or --until, because it sets the lower bound
itself, and a value that is not a duration is an error, exit code
2). The summary record is never a match unless `--type
summary` is given. `--json` prints each match as one raw JSON record
per line, `--count` prints only the number of matches — the same
count the `blackbox_query` tool's `countOnly`, the
`blackbox://session/query` resource's `?count_only=` and the
`summarize_query` prompt's `count_only` return, through the shared
`_query_summary`, so a caller that only needs how many steps match
does not pay for the records — and the default transcript output
ends with a footer: matches, token total, priced cost total, and
how many matched model calls were unpriced.
`query_records` / `query_log` in `query.py` are the same filter as a
Python API, and both work on `.jsonl` logs and `.db` stores.

**Causal trace reconstruction.** `python -m blackbox trace
data/run.jsonl` prints the session as a parent-child tree instead
of a flat list: a tool_result hangs off the tool_call it answers
(matched first-in first-out per tool, so parallel calls to the same
tool pair with their results in order), a tool_call hangs off the
model_call that decided to call it, and a model_call hangs off the
step before it — usually the tool_result it is reacting to. A rule
that finds nothing falls back to the previous step, so an orphaned
result from a resumed or truncated log still lands somewhere instead
of being dropped. `--json` prints the nested tree as JSON.
`--seq N` prints only the subtree rooted at step N — the same node
the `blackbox_trace_tree` tool's `seq` argument returns and the
`blackbox://session/trace/{seq}` template serves, through the shared
`trace_subtree`, read after the `--since` / `--until` / `--last`
window and any `--type` / `--model` / `--tool` slice, so a step
either dropped, a step the session does not have, or the summary
record (bookkeeping, not a step) exits with code 2, like the tool's
INVALID_PARAMS error; `--seq N --json` prints that one node as JSON.
`blackbox trace data/run.jsonl --type tool_call` (or `--model
gpt-5`, or `--tool search`) traces only that step type's, model's
or tool's steps — the same exact name match and rebuilt links as
the trace resource's `?type=` / `?model=` / `?tool=` filters and
the `summarize_trace` prompt's `type` / `model` / `tool`
arguments, through the shared `filter_trace_records`, so the
command, the resource and the prompt always agree; a kept step
whose parent was filtered out falls back to the previous kept
step or becomes a root, exactly as a windowed trace behaves. At
most one of the three filters may be given, since each names one
slice, and the name is checked against the whole session before
the `--since` / `--until` / `--last` window, like the resource
and the prompt, so a window that drops every matching step still
leaves a known name with the empty trace. A type, model or tool
the session does not have (the summary record is not a step, so
its type and its session model do not count), an empty name, or
more than one filter exits with code 2.
`link_parents` / `build_trace` in `trace.py` are the same
reconstruction as a Python API, and both work on `.jsonl` logs and
`.db` stores. The links are a reconstruction, not a claim about
intent: the log records no parent pointers, so a result for a tool
called twice in a row pairs with the earlier call by FIFO order.

**Retention / compaction.** `python -m blackbox compact data/run.jsonl
--keep-days 30` (or `--keep-n 1000`) drops the records older than the
cutoff and writes a checkpoint record in their place: the hash of the
last removed record, how many were removed, and the cutoff. The
checkpoint is the new genesis of the hash chain — the kept records
are renumbered from seq 1 and re-chained from it — so `verify` still
passes on a compacted log, and tampering with a kept record, or with
the checkpoint itself, is still caught at the exact seq. A trailing
summary is dropped (a fresh one is written on the next close, as on
resume) and its event/token totals are copied into the checkpoint.
Compacting twice accumulates the count, and `--dry-run` reports what
would be removed without writing. `--json` prints the full
`compact_log` result as JSON — changed, compacted, kept, the full
head and checkpoint hashes, cutoff and path — the same result the
`blackbox_compact` tool returns, instead of the text report's
truncated hashes. The checkpoint certifies that N
records existed up to a given head hash and were removed — it does
not let anyone re-verify the removed records themselves; they are
gone. Compaction works on `.jsonl` logs and `.db` stores, and
through MCP as the `blackbox_compact` tool (`keepDays` / `keepN` /
`dryRun`, the same limits and result as the CLI); after a real
compaction the server's Recorder reopens on the compacted log, so
recording continues on the new chain.

**Retention state.** `python -m blackbox retention data/run.jsonl`
prints the session's retention state without an MCP client: whether
an earlier compaction removed records and what the checkpoint
certifies about them, how many steps are in the log and how old
they are, and what `blackbox compact --keep-days` / `--keep-n`
would remove next, as dry runs — the same retention lines the
`summarize_retention` prompt prints, through the shared
`format_retention` over `session_retention` from `compact.py`, so
the CLI, the `blackbox_retention` tool and the prompt always agree.
`--json` prints the same dict the tool returns instead of the
report. `--keep-days` / `--keep-n` (defaults 30 / 1000) set the
limits the projections dry-run against, and `--since` / `--until` /
`--last` narrow only the step count to one window — the same window
as `blackbox replay` — while the checkpoint line and the
projections still describe the whole log. A negative limit, a bad
bound, a reversed window, or `--last` combined with `--since` /
`--until` exits with code 2. `blackbox retention --projection
keep-n` (or `keep-days`) prints only that rule's dry-run
projection — the same projection the
`blackbox://session/retention/keep-n/{n}` and
`.../keep-days/{days}` templates serve, through the shared
`retention_slice` over `session_retention` and the same
`format_retention_projection` line the full report prints for
that rule — so the command and the templates always agree;
`--json` then prints the same slice dict the template serves,
and `--keep-days` / `--keep-n` still set the limit it dry-runs
against. Read-only: asking for the state
removes nothing. It works on `.jsonl` logs and `.db` stores.

**Session aggregates.** `python -m blackbox aggregates data/run.jsonl`
prints the session at a glance: step count, start/end and duration,
per-type and per-tool counts, per-model calls, tokens and cost (cost
`None` for a model with no known price or no input/output split,
never a guessed number), total tokens and priced cost, error steps,
the slowest step (time until the next step), and how many records an
earlier compaction removed. `--json` prints the same totals as JSON.
`blackbox aggregates --model gpt-5` prints only that model's
totals — the same slice the
`blackbox://session/aggregates/model/{model}` template serves,
the `blackbox_aggregates` tool's `model` argument returns, the
`summarize_aggregates` prompt's `model` argument summarises and
`blackbox://session/aggregates?model=` returns, through the
shared `cost_slice` over `cost_totals`, so the command, the
template, the tool, the prompt and the resource always agree —
and `blackbox aggregates --tool search` prints only that tool's
totals the same way, charging the model call that invoked it in
full; `--since` / `--until` / `--last` narrow the session before
the slice is read, like the templates, so a model or tool with
no steps in the window is not in the session. A model or tool
the session does not have, an empty name, or `--model` combined
with `--tool` is an error, exit code 2, and a model whose calls
are all unpriced prints `unpriced`.
`session_aggregates` in `aggregates.py` is the same computation as a
pure function over a list of records, read-only — it removes or
changes nothing — so a later MCP prompt can hand the client the
session summary instead of the whole transcript. It works on
`.jsonl` logs and `.db` stores.

**Cost totals.** `python -m blackbox costs data/run.jsonl` breaks
the session's cost down per model and per tool: per model reuses the
shared `model_usage` from `replay.py`, so it agrees with the cost
summary and the diff; per tool charges a model call to the tool it
decided to invoke, using the same causal rule as the trace
reconstruction — a tool_call hangs off the most recent model_call.
A model call invoking several tools is counted in full under each
of them, so per-tool totals can exceed the session total; a tool
with no invoking model call is counted with no cost. `--json`
prints the same breakdown as JSON. `blackbox costs --tool
search` prints only that tool's totals — the same entry the
`blackbox://session/costs/tool/{tool}` template serves, through
the shared `cost_slice`, so the command and the template always
agree; a tool the session does not have is an error, exit code 2.
`blackbox costs --model gpt-5` prints only that model's totals
the same way — the same entry the
`blackbox://session/costs/model/{model}` template serves, through
the shared `cost_slice`; a model the session does not have is an
error, exit code 2, and a model whose calls are all unpriced
prints `unpriced`. `--model` and `--tool` cannot be combined.
`cost_totals` in `aggregates.py`
is the same computation as a pure function over a list of records,
read-only.

**Error steps.** `python -m blackbox errors data/run.jsonl` prints
the session's error steps grouped by type, tool and model, with
counts and step numbers — groups newest first, step numbers newest
first — the same grouping `blackbox query --errors-only` finds,
through the shared `session_errors` from `aggregates.py`, so the
command, the `blackbox://session/errors` resource, the
`blackbox_errors` tool and the
`summarize_errors` prompt always agree. `--json` prints the same
grouping as JSON, and `--since` / `--until` / `--last` narrow the
groups to one window, the same window as `blackbox query`. A
session with no errors says so instead of printing an empty list.
`blackbox errors --type tool_result` prints only that step type's
error steps the same way — the same groups the
`blackbox://session/errors/type/{type}` template serves, the
`blackbox_errors` tool's `type` argument returns, the
`summarize_errors` prompt's `type` argument summarises and
`blackbox://session/errors?type=tool_result` returns, through
the shared `errors_slice` over `session_errors` — so the command,
the template, the resource, the prompt and the `blackbox_errors`
tool always agree; a type the session does not have is an error,
exit code 2, and a type with no errors prints the empty groups.
`--tool fetch` and `--model gpt-5` print only that tool's or
model's error steps the same way — the same groups the
`blackbox://session/errors/tool/{tool}` /
`.../model/{model}` template serves,
`blackbox://session/errors?tool=fetch` / `?model=gpt-5`
returns, the `blackbox_errors` tool's `tool` / `model`
argument returns and the `summarize_errors` prompt's `tool` /
`model` argument summarises, through the shared
`errors_slice`. At most one of
`--type` / `--tool` / `--model` may be given, since each names
one slice; the name is checked against the whole session
before the window (the summary record is not a step, so its
type and its session model do not count), so a window that
drops every error still leaves a known name with the empty
groups, and a known tool or model with no error steps prints
the empty groups. A name the session does not have, an empty
name, or more than one filter is an error, exit code 2.
`--limit N` prints only the newest N groups — the same bound
the `summarize_errors` prompt's `limit` argument applies
(default 10 there; unbounded here), through the shared
`limit_errors` — keeping the total error count in the header
and ending with how many more error steps in how many more
groups were left out; `--json` carries the same bounded dict
(`limit`, `groups_total`, `groups_omitted`, `errors_omitted`,
`error_seqs` narrowed to the kept groups), and a limit that is
not a positive integer is an error, exit code 2.
`session_errors` is the same computation as a pure function over a
list of records, read-only, and `limit_errors` bounds its
result the same way.

**Anomalies.** `python -m blackbox anomalies data/run.jsonl`
prints the session's suspicious steps: tool results that look
like errors, the same tool called with identical arguments more
than once, tool calls with no matching result, and steps that
had a secret redacted before writing — the same findings the
`blackbox_anomalies` tool returns, the
`blackbox://session/anomalies` resource serves and the
`summarize_anomalies` prompt lists, through the shared
`session_anomalies` in `anomalies.py`, so the command, the tool,
the resource and the prompt always agree. `--json` prints the
same `{"count": ..., "findings": [...]}` dict the tool returns,
and `--since` / `--until` / `--last` narrow the checked steps to
one window, the same window as `blackbox query`, so a suspicious
step outside the window is not in the findings. A clean session
or an empty window says no anomalies were found instead of
printing nothing, and a bad bound, a reversed window or
`--last` combined with `--since` / `--until` is an error, exit
code 2. A repeated call may be a legitimate retry, so findings
are leads, not verdicts. `session_anomalies` is the same
computation as a pure function over a list of records, read-only.
It works on `.jsonl` logs and `.db` stores.

**Sampling decision.** `python -m blackbox sampling
data/run.jsonl` prints the session's tail-sampling decision
without exporting anything: kept vs sampled-out spans, which
triggers fired (error, slow span, high cost), parent gaps, and
the sampled-out spans grouped by type, naming the model or tool
— the same decision the `blackbox_sampling` tool returns, the
`blackbox://session/sampling` resource serves and the
`summarize_sampling` prompt lists, through the shared
`session_sampling` in `tail_sampling.py`, so the command, the
tool, the resource and the prompt always agree. `--json` prints
the same decision dict the tool returns, including the kept and
sampled-out step numbers. `--keep-rate` (default 0.5), `--seed`
(default 0, so the choice is reproducible like the tool, the
resource and the prompt — unlike `blackbox tail-sample`, whose
export seed is random by default), `--slow-ms` (default 5000)
and `--max-cost-usd` (default 1.0) are the decision parameters,
and `--since` / `--until` / `--last` narrow the session before
the decision, the same window as `blackbox tail-sample`, so the
triggers are judged on the windowed steps only. An empty
session or window says no steps were recorded yet instead of
printing a zeroed decision (the `--json` dict is still the
zeroed decision), an unpriced session costs `None`, never a
guessed number, and a keep rate outside (0, 1], a decision
parameter that is not a finite number, a bad bound, a reversed
window or `--last` combined with `--since` / `--until` is an
error, exit code 2. Read-only: the decision describes an export
only, sampled-out spans are still in the log, and `blackbox
tail-sample` is the export itself. `session_sampling` is the
same computation as a pure function over a list of records. It
works on `.jsonl` logs and `.db` stores.


**Analysis bundle.** `python -m blackbox analyze data/run.jsonl`
prints the bundle an analysis starts from: an optional focus
line, the transcript of the steps in the window, and the whole
log's verification — the same bundle the `blackbox_analyze` tool
returns, the `blackbox://session/analyze` resource serves and the
`analyze_session` prompt formats, through the shared
`session_analyze` in `analyze.py`, so the command, the tool, the
resource and the prompt always agree. `--focus errors` / `cost` /
`tool usage` get their canned focus line, any other focus a plain
"Focus on: ..." line, and no focus no line at all, like the tool.
`--json` prints the same bundle dict the tool returns, and
`--since` / `--until` / `--last` narrow the transcript to one
window, the same window as `blackbox replay` (the summary and
checkpoint records are kept untouched, so the transcript still
ends with the whole log's totals), while the verification still
covers the whole log — narrowing the analysis never narrows the
chain check. An empty window says no steps were in it instead of
printing a blank section, and a bad bound, a reversed window or
`--last` combined with `--since` / `--until` is an error, exit
code 2. It calls no model: analysing the bundle is the reader's
job. `session_analyze` is the same bundle as a Python API,
read-only. It works on `.jsonl` logs and `.db` stores.

**Raw session JSON.** `python -m blackbox session-json
data/run.jsonl` prints the session's raw records as a JSON
array, hash chain included, in log order — the same records
the `blackbox_session_json` tool returns, the
`blackbox://session.json` resource serves and the
`summarize_session_json` prompt lists, through the shared
`session_records` in `session_json.py`, so the command, the
tool, the resource and the prompt always agree byte for byte.
`--since` / `--until` / `--last` narrow the steps to one
window, the same window as `blackbox replay`; the summary and
checkpoint records are kept untouched, so the bookkeeping
still describes the whole log, and an empty window leaves just
those records, not an error. A bad bound, a reversed window or
`--last` combined with `--since` / `--until` is an error, exit
code 2. Read-only. It works on `.jsonl` logs and `.db` stores.

**Live tail.** `python -m blackbox watch data/run.jsonl` follows a
live log and prints each new step as it lands, in the same format as
the `blackbox replay` transcript, so a running agent's flight
recorder can be followed in real time. By default watching starts at
the end of the log and prints only new steps; `--from-start`
replays the existing steps first, then follows. It works on `.jsonl`
logs and `.db` stores, waits for a log that does not exist yet
instead of erroring, and stops cleanly on Ctrl-C (exit 0). A log
that shrinks while it is watched — a Recorder resuming drops the
trailing summary, a rotation replaces the file — is re-read from the
start, and steps already printed are skipped by record hash (a
resumed step reuses the dropped summary's seq, so the seq alone
cannot tell a new step from an old one), so nothing is printed twice
and nothing new is missed. A malformed appended line is reported on
stderr and skipped, never a crash — and a line that fails to parse
is treated as a possible desync first (a resume that rewrites and
re-appends between two polls leaves the file larger than the old
offset, so the byte offset goes stale and the next read starts
mid-line), so the log is re-read and the missed steps still land.
`watch_log` in `watch.py` is the same tail as a Python API, with
`stop_after` / `max_records` test hooks for stopping without a
signal. `--json` prints each step as one JSON object per line —
the raw record, hash chain included, the same record dicts a
`blackbox_watch` MCP poll returns and the same
one-object-per-line form as `blackbox query --json` — flushed as
it lands, so a pipeline can follow a live run without scraping
the transcript; filters still apply and diagnostics stay on
stderr, so stdout is pure JSON lines. `--type` (repeatable) keeps only steps of that type and
`--errors-only` only steps that look like errors — the same error
rule as `blackbox query`, so the two commands always agree — and
`--model` keeps only model_call steps for one model and `--tool`
keeps only tool_call / tool_result steps for one tool, both
matched case-insensitively on the payload, the same rules as
`blackbox query`, so a live tail can be narrowed to one model or
one tool. `--min-tokens` keeps only steps with at least that many
tokens and `--min-cost` only model_call steps costing at least
that many USD, by the query's cost rule — a call with a plain int
token count or an unknown model has no cost and never matches
--min-cost — so a live tail can be narrowed to heavy or expensive
steps like `blackbox query` can. `--since` / `--until` keep only
steps whose timestamp falls in the closed window [since, until],
the same window as `blackbox query`, parsed the way `blackbox
record --ts` parses a timestamp — ISO 8601 with a timezone,
normalised to UTC, and a value that does not parse or carries no
timezone is an error, exit code 2 — so a live tail can be narrowed
to a time window like `blackbox query` can. `--last 10m` keeps
only steps from the last 10 minutes (30s, 2h, 1d, 1h30m — a
duration, not a timestamp), as a lower bound of now minus that
duration, fixed when watching starts, so a live tail can be
narrowed to the recent past without computing an absolute
timestamp; a step that lands later is stamped later than the bound
and always passes, so --last only narrows the --from-start replay
of what is already in the log. --last cannot be combined with
--since or --until, because it sets the lower bound itself, and a
value that is not a duration is an error, exit code 2. The summary is kept only when
`--type summary` is given, and never under `--errors-only`,
`--model`, `--tool`, `--min-tokens`, `--min-cost`, `--since`,
`--until` or `--last`. Filters combine with AND, a filtered step is still
marked seen (so a re-read after a shrink does not re-check it),
and `max_records` counts printed steps, not skipped ones.
A twenty-first prompt, `summarize_export`, previews a live
export: the same OTLP spans the `blackbox_export` tool /
`blackbox export --live` would POST, through the shared
`export_otlp` the exporter posts (the same spans
`blackbox_otel` returns), so the prompt and the export
always agree — but asking for it posts nothing and changes
nothing. It takes the export's own settings as arguments
(`endpoint`, `service_name`, `causal`, `max_retries`,
`timeout`, plus the `since` / `until` / `last` window),
validates them the same way the tool does, and names the
effective settings in the prompt, so a quoted preview says
where the export would go and how it would be delivered;
the prompt says plainly that nothing has been posted and
delivery must not be reported as having happened, that a
chain parent is not causation, span duration is the gap
to the next recorded step, and the redacted payload is
what an export would send. An empty window would export
no spans, not an error, and a bad endpoint, an empty
`service_name`, a non-boolean `causal`, a negative or
non-integer `max_retries`, a non-positive or non-finite
`timeout`, a bad bound, a reversed window, `last`
combined with `since` / `until`, or a wrongly typed
argument is an INVALID_PARAMS error. Works on `.jsonl`
logs and `.db` stores.
A twenty-second prompt, `summarize_compact`, previews a
compaction: the same dry-run result the
`blackbox_compact` tool / `blackbox compact --dry-run`
would report, through the shared `compact_log`, so the
prompt and the compaction always agree — but asking
for it removes nothing and changes nothing. It takes
the compaction's own limits as arguments (`keep_days`
/ `keep_n`, at least one required, both combined so a
record must satisfy both to be kept, unlike
`summarize_retention`, which projects each rule
separately), validates them the same way the tool
does, and names them in the prompt, so a quoted
preview says which compaction it previews; the prompt
says plainly that nothing has been removed and a
compaction must not be reported as having happened,
that `checkpoint_hash` is null because no checkpoint
has been written, and that the removed records would
be gone, certified only by count and head hash. An
empty log, or nothing to remove, is a no-change
preview, not an error, and no limit, a negative,
non-finite or wrongly typed limit is an
INVALID_PARAMS error. Works on `.jsonl` logs and
`.db` stores.
A twenty-third prompt, `summarize_record`, previews an
append: the same records the `blackbox_record` tool /
`blackbox record` would write, through the shared
`Recorder.preview_records` over the same record
construction, so the prompt and the append always agree
— but asking for it records nothing and renames
nothing. It takes the record's own arguments as
arguments (one step's `type` / `payload` / `tokens` /
`ts`, or a bulk `steps` array never combined with the
single-step arguments, plus `task` / `model` session
names), validates them the same way the tool does
through the shared `_validate_record_arguments`, and
names the effective task and model in the prompt, so a
quoted preview says which append it previews; the
payload is shown redacted, as it would be written, and
the prompt says plainly that nothing has been recorded
and a step must not be reported as recorded, that
`prev_hash` is the chain head, not causation, and that
a would-be hash proves nothing is recorded. With a
`ts` on every step the previewed records are exact —
recording them now appends them byte for byte; a step
with no `ts` is stamped at preview time, so recording
it later would stamp and hash it differently. An empty
log previews seq 0 on the genesis hash, not an error,
and a missing or reserved `type`, a non-object
`payload`, bad `tokens`, a bad `ts`, an empty or
wrongly typed `task` / `model`, a bad or mixed-in
`steps` batch is an INVALID_PARAMS error. Works on
`.jsonl` logs and `.db` stores.
A twenty-fourth prompt, `summarize_sample`, previews a
sampling request: the same `sampling/createMessage`
params the `blackbox_sample` tool would send, through
the shared `sampling_params`, so the prompt and the
request always agree — but asking for it samples
nothing and records nothing. It takes the tool's own
arguments under the snake_case names every prompt uses
(`messages`, plus `system_prompt` /
`model_preferences` / `max_tokens` (default 1024) /
`include_context` / `temperature` /
`stop_sequences` for the tool's camelCase), validates
them the same way the tool does through the shared
`_validate_sample_arguments`, and names the effective
settings in the prompt, so a quoted preview says which
request it previews; the messages are shown normalised
to text blocks and redacted, as they would be sent,
and the prompt says plainly that nothing has been
sampled and a completion must not be reported as
having happened, that model preferences are not a
model choice, and that `include_context` may let the
client see context beyond the preview. The preview
works whether or not the client supports sampling —
it proves neither support nor a decline — and a
missing or empty `messages`, a bad role or content, a
bad `max_tokens`, an unknown `include_context`, a
boolean or non-finite `temperature` or priority, or a
wrongly typed setting is an INVALID_PARAMS error,
rejected by the tool before anything is sampled too.
Works on `.jsonl` logs and `.db` stores.

## What it is not

- Not a hosted platform. There is nothing to sign up for and nowhere
  your logs go unless you put them there.
- Not an eval framework. It records what happened; judging whether it
  was good is a different tool. (Diffing two runs is a start, not an
  eval.)
- Not a model. The demo is a scripted fake run with no model calls and
  no API keys.

## Measured

- 1197 tests, all passing (`make test`).
- Demo run: 8 steps + summary, 9 records, 510 tokens
  (`make demo`, then `verify` and `replay`).

## Roadmap

- MCP server wrapper: stdio server with record/verify/replay tools
  done (v0.4.0); resources and prompts done (v0.5.0); second prompt
  (`summarize_costs`) done (v0.6.0); third prompt
  (`summarize_anomalies`) done (v0.7.0); sampling done (v0.8.0).
- Span/trace export to OpenTelemetry: OTLP/JSON exporter in `otel.py`
  (trace/span ids from the hash chain, span attributes for model/tool
  calls, `spans_to_records` round-trip) and an `otel` CLI command,
  done (v0.9.0).
- Span sampling: probabilistic head-based sampling in the Recorder
  (`sample_rate`, seeded RNG, dropped steps counted in the summary,
  hash chain covers only what is kept), done (v0.10.0).
- Live OTLP export: `OtlpHttpExporter` POSTs OTLP/JSON spans to a
  collector with retry/backoff, `LiveExporter` batches spans on a
  background thread, `Recorder(otlp_endpoint=...)` exports live as
  it records, and `blackbox export --live` posts a whole log,
  done (v0.11.0).
- OTLP metrics signals: per-model call counts, input/output token
  totals, latency (time until the next step) and cost in USD where
  the model has a known price, plus per-tool call counts, as OTLP
  Sum metrics (`records_to_metrics`, `export_otlp_metrics`, and a
  `blackbox metrics` CLI command), done (v0.12.0).
- Tail-based sampling: keep all error/anomalous traces, sample the
  rest, so a busy session still exports a useful subset, done
  (v0.13.0); `tail_sample_records` keeps every span of a trace with
  an error, a slow span (>5 s) or high cost (>$1) and samples the
  rest at a configurable rate with a seed, the decision (kept_all /
  sampled, triggers that fired, rate, kept/dropped counts) is
  recorded in the export summary, and `blackbox tail-sample` writes
  the sampled OTLP export.
- Query CLI: `blackbox query` filters a session's steps by type,
  model, tool, minimum tokens, minimum USD cost, errors only, and
  time range (filters combine with AND, summary excluded unless
  asked for), with `--json` and `--count` output modes and a footer
  reporting matches, token total and priced cost, done (v0.14.0).
- Causal trace reconstruction: `blackbox trace` rebuilds the
  parent-child tree of a session — tool_results hang off their
  tool_calls (FIFO per tool), tool_calls off the model_call that
  decided them, model_calls off the previous step — as an indented
  tree or nested JSON (`link_parents` / `build_trace` in `trace.py`),
  done (v0.15.0).
- Retention / compaction: `blackbox compact` drops records older
  than a cutoff (`--keep-days`) or beyond the newest N (`--keep-n`)
  and anchors them with a checkpoint record (head hash, removed
  count, cutoff) that becomes the new genesis of the hash chain, so
  `verify` still passes and tampering after compaction is still
  caught; `--dry-run` reports without writing, done (v0.16.0).
- Causal parents in the OTLP export: `blackbox otel --causal` /
  `blackbox export --causal` sets each span's parentSpanId from the
  causal trace reconstruction (`link_parents`) instead of the hash
  chain, so the exported trace is the same parent-child tree
  `blackbox trace` prints, with a `blackbox.causal_parent`
  attribute on each span marking the parent as reconstructed; the
  default export is unchanged, done (v0.17.0).
- Causal tail sampling: `blackbox tail-sample --causal` closes a
  sampled trace under its causal ancestors — a kept span pulls in
  the tool_call / model_call above it, counted separately as
  `causal_ancestors_kept` in the decision — and takes span parents
  from the causal tree of the full log, so every non-root kept
  span's parent is a span in the export; the plain (non-causal)
  export is unchanged, done (v0.18.0).
- Parent gaps in tail sampling: in a plain (non-causal) sampled
  export a kept span whose chain parent was dropped keeps its
  parentSpanId naming the real dropped parent and is marked with a
  `blackbox.parent_sampled_out` attribute, and the decision counts
  them as `parent_gaps` (0 for kept-all traces and for `--causal`
  sampling, where closure guarantees every kept span's parent is
  in the export); a full export has no gaps and is unchanged, done
  (v0.19.0).
- Fourth MCP prompt: `summarize_sampling` hands the client a prompt
  for the session's tail-sampling decisions — kept vs sampled-out
  counts, which triggers fired, parent gaps, and a per-model /
  per-type breakdown of the sampled-out spans — computed with the
  tail-sample defaults (keep rate 0.5, seed 0 so the decision is
  reproducible); the prompt says the sampled-out spans are still
  in the log, done (v0.20.0).
- Fifth MCP prompt: `summarize_trace` hands the client a prompt
  for the session's reconstructed causal trace — step count,
  span-type breakdown, slowest steps, error steps, parent gaps
  (a kept span whose causal parent would be sampled out by the
  tail-sample defaults), and per-tool / per-model cost and token
  totals, with the trace tree printed so the shape is visible —
  done (v0.21.0).
- Sixth MCP prompt: `summarize_diff` hands the client a prompt
  for what changed between this session and another run —
  changed, added and removed steps (position by position, like
  `blackbox diff`), per-model token and cost deltas, and new vs
  fixed errors — with both transcripts included; it takes the
  other run's log path as its `other_path` argument, and
  `diff_records` in `replay.py` is the same comparison as a
  pure function with no printing, done (v0.22.0).
- Seventh MCP prompt: `summarize_retention` hands the client a
  prompt for the session's retention state — what earlier
  compactions removed (certified by the checkpoint: removed
  count, head hash, cutoff, kept count, and the dropped run's
  event/token totals), how much history is still in the log and
  how old it is, and what `blackbox compact --keep-days` and
  `--keep-n` would remove next, computed as dry runs of
  `compact_log` so asking for the prompt removes nothing; it
  takes optional `keep_days` (default 30) and `keep_n`
  (default 1000) arguments, done (v0.23.0).
- Session aggregates: `session_aggregates` in `aggregates.py`
  computes per-session totals from the records — step count,
  duration, per-type and per-tool counts, per-model calls, tokens
  and cost, error steps, the slowest step, and how many records an
  earlier compaction removed — read-only, with a `blackbox
  aggregates` CLI command (report or `--json`), done (v0.24.0).
- Eighth MCP prompt: `summarize_aggregates` hands the client a
  prompt for the session at a glance — the same totals
  `session_aggregates` computes (step count and duration,
  per-type and per-tool counts, per-model calls, tokens and
  cost, error steps, the slowest step, compacted-away and
  sampled-out counts) — via a shared `format_aggregates`
  report, read-only, with the transcript included; no
  arguments, done (v0.25.0).
- Aggregates resource: `blackbox://session/aggregates` exposes
  the same totals as JSON — step count and duration, per-type
  and per-tool counts, per-model calls, tokens and cost, error
  steps, the slowest step, compacted-away and sampled-out
  counts — so any client can read the session at a glance
  without a prompt round-trip, reusing `session_aggregates`
  from `aggregates.py`, done (v0.26.0).
- Trace resource: `blackbox://session/trace` exposes the
  reconstructed causal trace as JSON — step count, span-type
  breakdown, the slowest steps, error steps, parent gaps, and
  the parent-child tree — so any client can read the trace
  shape without a prompt round-trip, reusing `build_trace`
  and `link_parents` from `trace.py` through a shared
  `session_trace` (step latencies and error steps use the
  same helpers as the `summarize_trace` prompt, so the
  resource and the prompt always agree), done (v0.27.0).
- Diff resource: `blackbox://session/diff` exposes what
  changed between this session and another run as JSON —
  changed, added and removed steps (position by position,
  like `blackbox diff`), per-model token and cost deltas, and
  new vs fixed errors — so any client can read the diff
  without a prompt round-trip, reusing `diff_records` and a
  shared `session_diff` from `replay.py` (per-model usage
  and pricing use the same rules as the `summarize_diff`
  prompt, so the resource and the prompt always agree).
  A resource read takes no arguments, so the other run's
  log path rides in the URI as a query parameter —
  `blackbox://session/diff?other_path=<path>` — and reading
  it without one, or with an unreadable log, is an error,
  done (v0.28.0).
- Cost totals: `cost_totals` in `aggregates.py` breaks the session's
  cost down per model and per tool as JSON-able data — per model
  reuses the shared `model_usage` from `replay.py` and `cost_for`,
  so it agrees with the cost summary, the diff prompt and the diff
  resource (a plain int token count is not priced, an unknown model
  costs None, never a guessed number); per tool charges a model
  call to the tool it decided to invoke, using the same causal rule
  as `link_parents` in `trace.py`, in full under each tool it
  invoked, with how many attributed calls were unpriced reported
  alongside — with a `blackbox costs` CLI command (report or
  `--json`), done (v0.29.0).
- MCP resource template for the diff: `blackbox://session/diff/
  {other_path}`, listed by `resources/templates/list`, so a
  client can read the diff against any named run by expanding
  the template instead of building a query string — the other
  run's log path is the URI path after the prefix (an absolute
  path keeps its leading slash, a path with special characters
  is percent-encoded and decoded on read). It reuses the same
  `session_diff` as the `blackbox://session/diff?other_path=...`
  resource and the `summarize_diff` prompt, so the template, the
  prompt and the resource always agree (cost None for an
  unpriced call, never a guessed number); reading the template
  without a path, or with an unreadable log, is an error, done
  (v0.30.0).
  Next: resource templates for the other session resources, so a
  client can discover the whole session surface from
  `resources/templates/list`.
- MCP resource template for a trace subtree:
  `blackbox://session/trace/{seq}`, listed by
  `resources/templates/list`, so a client can read one branch of
  the session's causal trace — the subtree rooted at step seq —
  without the whole tree. It reuses the same `trace_subtree`
  over `build_trace` as the `blackbox://session/trace`
  resource, so the template and the resource always agree; a
  step number that is not an integer, or a step the session
  does not have, is an error, done (v0.31.0).
- MCP resource templates for the session aggregates:
  `blackbox://session/aggregates/model/{model}` and
  `blackbox://session/aggregates/tool/{tool}`, listed by
  `resources/templates/list`, so a client can read one model's
  or one tool's totals — calls, input/output tokens and USD
  cost — without the whole breakdown. They reuse the same
  `cost_totals` as the `blackbox costs` report, so the
  template and the report always agree; a model or tool the
  session does not have, or an empty name, is an error, done
  (v0.32.0).
- MCP resource template for one step's raw record:
  `blackbox://session/record/{seq}`, listed by
  `resources/templates/list`, so a client can read one step's
  record — seq, timestamp, type, payload, tokens and the hash
  chain — without the whole log. It reuses the same
  `load_records` as the `blackbox://session.json` resource,
  so the template and the resource always agree; a step number
  that is not an integer, or a step the session does not have,
  is an error, done (v0.33.0).
- MCP resource template for one step's transcript line:
  `blackbox://session/transcript/{seq}`, listed by
  `resources/templates/list`, so a client can read one step's
  formatted line — the same line the `blackbox://session`
  resource carries for that step, including the prompt line of
  a model_call — without the whole transcript. It reuses the
  same `format_record` from `replay.py` as the transcript
  resource, so the template and the resource always agree; a
  step number that is not an integer, or a step the session
  does not have, is an error, done (v0.34.0).
- MCP resource template for one step's OTLP span:
  `blackbox://session/span/{seq}`, listed by
  `resources/templates/list`, so a client can read one step as
  a single OTLP span without exporting the whole trace. It
  reuses the same `record_to_span` from `otel.py` as the full
  `blackbox otel` export, so the span agrees with the export,
  the transcript and the raw record — with the step number as
  the span id and the step kind as the span name, start/end
  times from the record's timestamps (the next step's, or the
  summary's for the last step; 1 ms if there is no later
  timestamp), and a `blackbox.cost_usd` attribute on a
  model_call with an input/output split and a known price; an
  unpriced call carries none, never a guessed number, and a
  step with no usable timestamp is an error instead of a span
  with invented times. The summary record is not a step, so it
  has no span, done (v0.35.0).
- `blackbox span` CLI command: prints one step as an OTLP span —
  the same span the `blackbox://session/span/{seq}` template
  serves (`session_span` from `otel.py`, so the command, the
  template and the full `blackbox otel` export always agree) —
  as a readable report (name, span/trace/parent ids, start/end
  times, duration, one `key: value` line per attribute) or as
  JSON with `--json`, so the span is readable without an MCP
  client; an unknown step, the summary record, or a step with
  no usable timestamp is an error, done (v0.36.0).
- `blackbox record` CLI command: appends one step to a log from
  the shell — type, payload JSON and token counts as flags, an
  optional `--ts` (taken as given, normalised to UTC, or the
  current time when omitted; an unparseable or timezone-less
  timestamp is an error, never a guessed time) — reusing the
  Recorder, so the step is redacted, hash-chained and fsynced
  exactly like a step recorded from code or the MCP server, and
  agrees with `blackbox span`, the MCP templates and the full
  export; it closes the log with a fresh summary (keeping the
  log's existing task/model unless `--task` / `--model`
  override them), works on `.jsonl` logs and `.db` stores, and
  bad input exits non-zero without touching the log, done
  (v0.37.0).
  Next: record steps in bulk from stdin — pipe JSONL steps into
  `blackbox record --stdin` so a shell pipeline can log a whole
  run without one process per step.
- `blackbox record --stdin`: reads steps from stdin — one JSON
  object per line (blank lines skipped) or a single JSON array of
  step objects, each step carrying its own type, payload, tokens
  and ts — and appends them through the same Recorder path as
  `blackbox record` (redacted, hash-chained, fsynced, one fresh
  summary for the whole batch), so a shell pipeline can log a
  whole run without one process per step; every step is validated
  before the log is opened, so a bad line, a reserved type, bad
  tokens or a bad timestamp exits non-zero and leaves the log
  untouched, and it works on `.jsonl` logs and `.db` stores,
  done (v0.38.0).
- `blackbox record --file`: reads steps from a file — the same
  step JSON as `--stdin` (one JSON object per line, blank lines
  skipped, or a single JSON array of step objects, each carrying
  its own type, payload, tokens and ts) — and appends them through
  the same Recorder path (redacted, hash-chained, fsynced, one
  fresh summary for the whole batch), for runs too big to pipe;
  every step is validated before the log is opened, so a bad line,
  a reserved type, bad tokens or a bad timestamp exits non-zero
  and leaves the log untouched; `--file` cannot be combined with
  `--stdin` or the single-step flags, and a missing or unreadable
  file is an error; it works on `.jsonl` logs and `.db` stores,
  done (v0.39.0).
- `blackbox watch`: tails a live log and prints each new step as it
  lands, in the same format as the `blackbox replay` transcript —
  `--from-start` replays the existing steps first, the default
  starts at the end and prints only new steps — so a running
  agent's flight recorder can be followed in real time. It works on
  `.jsonl` logs (byte-offset tail) and `.db` stores (polling for
  rows past the last printed seq), waits for a log that does not
  exist yet, and stops cleanly on Ctrl-C (exit 0). A log that
  shrinks while watched — a Recorder resuming drops the trailing
  summary, a rotation replaces the file — is re-read from the start
  with already-printed steps skipped by record hash (a resumed step
  reuses the dropped summary's seq, so the seq alone cannot tell a
  new step from an old one); a line that fails to parse is treated
  as a possible desync first and re-read, so a rewrite between two
  polls still lands the missed steps, and a genuinely malformed
  appended line is reported on stderr and skipped, never a crash,
  done (v0.40.0).
- Watch filter flags: `blackbox watch --type tool_call`
  (repeatable) keeps only steps of that type, and `--errors-only`
  only steps that look like errors — the same error rule as
  `blackbox query`, so the two commands always agree. The summary
  record is kept only when `--type summary` is given explicitly,
  and never under `--errors-only`; filters combine with AND, a
  filtered step is still marked seen so a re-read after a shrink
  does not re-check it, and `max_records` counts printed steps,
  not skipped ones. Works on `.jsonl` logs and `.db` stores, done
  (v0.41.0).
- Watch model/tool filters: `blackbox watch --model gpt-5` keeps
  only model_call steps for that model, and `blackbox watch
  --tool search` keeps only tool_call / tool_result steps for
  that tool — both matched case-insensitively on the payload, the
  same rules as `blackbox query`, so the two commands always
  agree. The summary is kept only when `--type summary` is given,
  and never under `--model` or `--tool`; filters combine with AND,
  a filtered step is still marked seen, and `max_records` counts
  printed steps, not skipped ones. Works on `.jsonl` logs and
  `.db` stores, done (v0.42.0).
  Next: `--min-tokens` / `--min-cost` filters for watch, so a live
  tail can be narrowed to heavy or expensive steps like
  `blackbox query` can.
- Watch token/cost filters: `blackbox watch --min-tokens 1000`
  keeps only steps with at least that many tokens, and
  `blackbox watch --min-cost 0.01` only model_call steps costing
  at least that many USD — by the query's cost rule, so a call
  with a plain int token count or an unknown model has no cost and
  never matches. The summary is kept only when `--type summary` is
  given, and never under `--min-tokens` or `--min-cost`, the same
  rule as `blackbox query`; filters combine with AND, a filtered
  step is still marked seen, and `max_records` counts printed
  steps, not skipped ones. Works on `.jsonl` logs and `.db` stores,
  done (v0.43.0).
  Next: `--since` / `--until` time-range filters for watch, so a
  live tail can be narrowed to a time window like `blackbox query`
  can.
- Watch time-range filters: `blackbox watch --since
  2026-11-24T01:00:00Z --until 2026-11-24T02:00:00Z` keeps only
  steps whose timestamp falls in the closed window [since, until]
  — the same window as `blackbox query`, so the two commands always
  agree — parsed the way `blackbox record --ts` parses a timestamp:
  ISO 8601 with a timezone, normalised to UTC, and a value that
  does not parse or carries no timezone is an error, exit code 2,
  as is --since after --until. Bounds compare as datetimes, so a
  step stamped with fractional seconds compares correctly against
  a whole-second bound. The summary is kept only when `--type
  summary` is given, and never under `--since` or `--until`, the
  same rule as `blackbox query`; filters combine with AND, a
  filtered step is still marked seen, and `max_records` counts
  printed steps, not skipped ones. Works on `.jsonl` logs and
  `.db` stores, done (v0.44.0).
- Watch relative window: `blackbox watch --last 10m` keeps only
  steps from the last 10 minutes — a duration (30s, 2h, 1d,
  1h30m), not a timestamp — as a lower bound of now minus that
  duration, fixed when watching starts, so a live tail can be
  narrowed to the recent past without computing an absolute
  timestamp; a step that lands later is stamped later than the
  bound and always passes, so --last only narrows the --from-start
  replay of what is already in the log. --last cannot be combined
  with --since or --until, because it sets the lower bound itself,
  and a value that is not a duration is an error, exit code 2. The
  summary is kept only when `--type summary` is given, and never
  under --last, the same rule as `blackbox query`; filters combine
  with AND, a filtered step is still marked seen, and
  `max_records` counts printed steps, not skipped ones. Works on
  `.jsonl` logs and `.db` stores, done (v0.45.0).
- Query relative window: `blackbox query --last 10m` keeps only
  steps from the last 10 minutes — a duration (30s, 2h, 1d,
  1h30m), not a timestamp — as a lower bound of now minus that
  duration, so a finished session can be narrowed to the recent
  past the same way a live tail can. --last cannot be combined
  with --since or --until, because it sets the lower bound itself,
  and a value that is not a duration is an error, exit code 2. The
  lower bound compares as datetimes, so a record stamped with
  fractional seconds compares correctly against a whole-second
  bound; a record whose timestamp does not parse, or carries no
  timezone, never matches --last. The summary is kept only when
  `--type summary` is given, the same rule as the other query
  filters; filters combine with AND, and `query_records` /
  `query_log` in `query.py` take the same filter as a Python API
  (a duration string or a timedelta, with `now` fixable for
  tests). `_parse_duration` / `_parse_record_ts` moved from
  `watch.py` into `query.py` — the filter helpers live with the
  filter — and `watch.py` imports them, so `blackbox watch
  --last` is unchanged. Works on `.jsonl` logs and `.db` stores,
  done (v0.46.0).
  Next: a `--last` relative window for `blackbox aggregates` /
  `blackbox costs`, so a finished session's totals can be narrowed
  to the recent past the same way its steps can.
- Aggregates/costs relative window: `blackbox aggregates --last
  10m` and `blackbox costs --last 10m` narrow a finished session's
  totals to the last 10 minutes — a duration (30s, 2h, 1d, 1h30m),
  not a timestamp — as a lower bound of now minus that duration,
  the same relative window as `blackbox query --last`, so a
  session's totals can be narrowed to the recent past the same way
  its steps can. The window reuses the shared duration parser and
  filter in `query.py`, so a value that is not a duration is an
  error, exit code 2, and a step whose timestamp does not parse, or
  carries no timezone, never matches. The summary and checkpoint
  records are kept untouched, so `sampled_out` and
  `compacted_count` still describe the whole log, not just the
  window. `aggregates_log` / `cost_totals_log` in `aggregates.py`
  take the same filter as a Python API (a duration string or a
  timedelta, with `now` fixable for tests). Works on `.jsonl` logs
  and `.db` stores, done (v0.47.0).
- Aggregates/costs time-range filters: `blackbox aggregates
  --since 2026-11-22T10:01:00Z --until 2026-11-22T10:04:30Z` and
  the same flags on `blackbox costs` narrow a finished session's
  totals to an absolute window — ISO 8601 timestamps with a
  timezone, the same closed window as `blackbox query --since` /
  `--until`, compared as datetimes so a record stamped with
  fractional seconds compares correctly against a whole-second
  bound. The window reuses the shared bound parser (`_parse_bound`
  moved from `watch.py` into `query.py`, where the other filter
  helpers live) and `_parse_record_ts`, so a value that does not
  parse or carries no timezone is an error, exit code 2, --since
  after --until is an error, exit code 2, --last cannot be combined
  with --since or --until, exit code 2, and a step whose timestamp
  does not parse, or carries no timezone, never matches. The
  summary and checkpoint records are kept untouched, so
  `sampled_out` and `compacted_count` still describe the whole log,
  not just the window. `aggregates_log` / `cost_totals_log` in
  `aggregates.py` take the same filters as a Python API. Works on
  `.jsonl` logs and `.db` stores, done (v0.48.0).
- Metrics time-range filters: `blackbox metrics --since
  2026-11-22T10:01:00Z --until 2026-11-22T10:04:30Z` (and
  `--last 10m`) narrow the OTLP metrics export to an absolute or
  relative window — the same closed window as `blackbox query
  --since` / `--until`, through the shared `_window_records` from
  `aggregates.py`, so a value that does not parse or carries no
  timezone is an error, exit code 2, --since after --until is an
  error, exit code 2, --last cannot be combined with --since or
  --until, exit code 2, and a step whose timestamp does not parse,
  or carries no timezone, never matches. The summary and
  checkpoint records are kept untouched, and latency is measured
  between kept steps, with the last kept step running to the
  summary timestamp, as in the unwindowed export.
  `export_otlp_metrics` / `export_otlp_metrics_file` in `otel.py`
  take the same filters as a Python API (a duration string or a
  timedelta for --last, with `now` fixable for tests). Works on
  `.jsonl` logs and `.db` stores, done (v0.49.0). Along the way,
  `records_to_metrics` stopped treating a checkpoint as a step —
  on a compacted log its 09:00 timestamp used to end the last
  model call's latency with a negative gap — and a step whose
  timestamp does not parse, or carries no timezone, now
  contributes no latency instead of crashing the export.
- OTel span time-range filters: `blackbox otel --since
  2026-11-22T10:01:00Z --until 2026-11-22T10:04:30Z` (and
  `--last 10m`, and the same flags on `blackbox export`, file
  export and `--live`) narrow the OTLP span export to an absolute
  or relative window — the same closed window as `blackbox query
  --since` / `--until`, through the shared `_window_records` from
  `aggregates.py`, so a value that does not parse or carries no
  timezone is an error, exit code 2, --since after --until is an
  error, exit code 2, --last cannot be combined with --since or
  --until, exit code 2, and a step whose timestamp does not parse,
  or carries no timezone, never matches. The summary and
  checkpoint records are kept untouched, and the last kept step
  runs to the summary timestamp, as in the unwindowed export.
  `export_otlp` / `export_otlp_file` in `otel.py` and
  `export_log` in `live_export.py` take the same filters as a
  Python API (a duration string or a timedelta for --last, with
  `now` fixable for tests). Works on `.jsonl` logs and `.db`
  stores, done (v0.50.0). Along the way, `records_to_spans`
  stopped treating a checkpoint as a step — on a compacted log
  its 09:00 timestamp used to end the last step's span with a
  negative gap — takes the last step's end time from the last
  summary record instead of assuming it is the last record, and
  a step whose timestamp does not parse, or carries no timezone,
  gets no span and contributes no latency instead of crashing
  the export.
  Next: `--since` / `--until` time-range filters for `blackbox
  tail-sample`, so a sampled span export can be narrowed to a
  window the same way the full export can.
- Tail-sample time-range filters: `blackbox tail-sample --since
  2026-11-22T10:01:00Z --until 2026-11-22T10:01:03Z` (and
  `--last 10m`) narrow the tail-sampled OTLP export to an absolute
  or relative window — the same closed window as `blackbox query
  --since` / `--until`, through the shared `_window_records` from
  `aggregates.py`, so a value that does not parse or carries no
  timezone is an error, exit code 2, --since after --until is an
  error, exit code 2, --last cannot be combined with --since or
  --until, exit code 2, and a step whose timestamp does not parse,
  or carries no timezone, never matches. The window applies
  before the tail decision, so the error / slow-span / high-cost
  triggers are judged on the windowed steps only — an error
  outside the window does not keep the trace whole — and the
  last kept step runs to the summary timestamp, as in the
  unwindowed export. `export_tail_sampled_otlp` /
  `export_tail_sampled_otlp_file` in `tail_sampling.py` take the
  same filters as a Python API (a duration string or a timedelta
  for --last, with `now` fixable for tests). Works on `.jsonl`
  logs and `.db` stores, done (v0.51.0). Along the way,
  `tail_sample_records` stopped treating a checkpoint as a step
  — it was counted in `total_spans` and its 09:00 timestamp could
  end a step's span with a negative gap — takes the last step's
  end time from the last summary record instead of assuming it
  is the last record, and a step whose timestamp does not parse,
  or carries no timezone, contributes no duration instead of
  crashing the export.
  Next: `--since` / `--until` time-range filters for `blackbox
  trace`, so a causal trace can be narrowed to a window the same
  way the exports can.
- Trace time-range filters: `blackbox trace --since
  2026-11-22T10:01:00Z --until 2026-11-22T10:01:03Z` (and
  `--last 10m`) narrow the causal trace to an absolute or
  relative window — the same closed window as `blackbox query
  --since` / `--until`, through the shared `_window_records` from
  `aggregates.py`, so a value that does not parse or carries no
  timezone is an error, exit code 2, --since after --until is an
  error, exit code 2, --last cannot be combined with --since or
  --until, exit code 2, and a step whose timestamp does not parse,
  or carries no timezone, never matches. The window applies
  before the links are rebuilt, so a kept step whose parent fell
  outside the window becomes a root instead of pointing at a
  step that is not in the tree. `trace_log` in `trace.py` takes
  the same filters as a Python API (a duration string or a
  timedelta for --last, with `now` fixable for tests). Works on
  `.jsonl` logs and `.db` stores, done (v0.52.0).
- Replay time-range filters: `blackbox replay --since
  2026-11-22T10:02:00Z --until 2026-11-22T10:04:00Z` (and
  `--last 10m`) narrow the transcript to an absolute or relative
  window — the same closed window as `blackbox query --since` /
  `--until`, through the shared `_window_records` from
  `aggregates.py` (deferred import in `replay.py`, which
  `aggregates.py` already imports), so a value that does not parse
  or carries no timezone is an error, exit code 2, --since after
  --until is an error, exit code 2, --last cannot be combined with
  --since or --until, exit code 2, and a step whose timestamp does
  not parse, or carries no timezone, never matches. The summary
  and checkpoint records are kept untouched, so the transcript
  still ends with the whole log's totals, not just the window's.
  `replay` in `replay.py` takes the same filters as a Python API
  (a duration string or a timedelta for --last, with `now` fixable
  for tests). Works on `.jsonl` logs and `.db` stores, done
  (v0.53.0).
- Diff time-range filters: `blackbox diff --since
  2026-11-22T10:02:00Z --until 2026-11-22T10:04:00Z` (and
  `--last 10m`) narrow the comparison to an absolute or relative
  window — the same closed window as `blackbox query --since` /
  `--until`, through the shared `_window_records` from
  `aggregates.py`, so a value that does not parse or carries no
  timezone is an error, exit code 2, --since after --until is an
  error, exit code 2, --last cannot be combined with --since or
  --until, exit code 2, and a step whose timestamp does not parse,
  or carries no timezone, never matches. The window is applied to
  both runs before they are compared position by position, so a
  step outside the window cannot make the runs look different.
  The summary and checkpoint records are kept untouched, so the
  comparison still runs over the whole log's bookkeeping, not
  just the window's. `diff` in `replay.py` takes the same filters
  as a Python API (a duration string or a timedelta for --last,
  with `now` fixable for tests). Works on `.jsonl` logs and `.db`
  stores, done (v0.54.0).
- Diff resource time-range filters: `blackbox://session/diff`
  takes the same `--since` / `--until` / `--last` window as
  `blackbox diff`, as query parameters — e.g.
  `blackbox://session/diff?other_path=<path>&since=
  2026-11-24T01:00:00Z&until=2026-11-24T02:00:00Z`, and the
  `blackbox://session/diff/{other_path}` template takes it the
  same way, after the path — through the shared `_window_records`
  from `aggregates.py`, so a value that does not parse or carries
  no timezone is an error, --since after --until is an error, and
  --last cannot be combined with --since or --until is an error
  (an INVALID_PARAMS error on a resource read, exit code 2 on the
  CLI), and a step whose timestamp does not parse, or carries no
  timezone, never matches. The window is applied to both runs before they
  are compared position by position, so a step outside the window
  cannot make the runs look different. The summary and checkpoint
  records are kept untouched, so the comparison still runs over
  the whole log's bookkeeping, not just the window's. Works on
  `.jsonl` logs and `.db` stores, done (v0.55.0).
- Trace resource time-range filters: `blackbox://session/trace`
  takes the same `--since` / `--until` / `--last` window as
  `blackbox trace`, as query parameters — e.g.
  `blackbox://session/trace?since=2026-11-24T01:00:00Z&until=
  2026-11-24T02:00:00Z` — through the shared `_window_records`
  from `aggregates.py`, so a value that does not parse or carries
  no timezone is an error, --since after --until is an error, and
  --last cannot be combined with --since or --until is an error
  (an INVALID_PARAMS error on a resource read, exit code 2 on the
  CLI), and a step whose timestamp does not parse, or carries no
  timezone, never matches. The window is applied to the session
  before the trace is built, so a step outside the window cannot
  change the tree. The summary and checkpoint records are kept
  untouched, so the trace still runs over the whole log's
  bookkeeping, not just the window's. Works on `.jsonl` logs and
  `.db` stores, done (v0.56.0).
- Trace template time-range filters:
  `blackbox://session/trace/{seq}` takes the same `--since` /
  `--until` / `--last` window as `blackbox trace`, as query
  parameters after the step number — e.g.
  `blackbox://session/trace/2?since=2026-11-24T01:00:00Z&until=
  2026-11-24T02:00:00Z` — through the shared `_window_records`
  from `aggregates.py`, so a value that does not parse or carries
  no timezone is an error, --since after --until is an error, and
  --last cannot be combined with --since or --until is an error
  (an INVALID_PARAMS error on a resource read, exit code 2 on the
  CLI), and a step whose timestamp does not parse, or carries no
  timezone, never matches. The window is applied to the session
  before the subtree is built, so a step outside the window
  cannot change the branch, and a step the window dropped is not
  in the session. The summary and checkpoint records are kept
  untouched, so the trace still runs over the whole log's
  bookkeeping, not just the window's. Works on `.jsonl` logs and
  `.db` stores, done (v0.57.0).
- Aggregates resource time-range filters:
  `blackbox://session/aggregates` takes the same `--since` /
  `--until` / `--last` window as `blackbox aggregates`, as query
  parameters — e.g.
  `blackbox://session/aggregates?since=2026-11-24T01:00:00Z&until=
  2026-11-24T02:00:00Z` — through the shared `_window_records`
  from `aggregates.py`, so a value that does not parse or carries
  no timezone is an error, --since after --until is an error, and
  --last cannot be combined with --since or --until is an error
  (an INVALID_PARAMS error on a resource read, exit code 2 on the
  CLI), and a step whose timestamp does not parse, or carries no
  timezone, never matches. The window is applied to the session
  before the totals are computed, so a step outside the window
  cannot change them. The summary and checkpoint records are kept
  untouched, so `sampled_out` and `compacted_count` still
  describe the whole log, not just the window. Works on `.jsonl`
  logs and `.db` stores, done (v0.58.0).
- Transcript resource time-range filters:
  `blackbox://session` takes the same `--since` / `--until` /
  `--last` window as `blackbox replay`, as query parameters —
  e.g. `blackbox://session?since=2026-11-24T01:00:00Z&until=
  2026-11-24T02:00:00Z` — through the shared `_window_records`
  from `aggregates.py`, so a value that does not parse or carries
  no timezone is an error, --since after --until is an error, and
  --last cannot be combined with --since or --until is an error
  (an INVALID_PARAMS error on a resource read, exit code 2 on the
  CLI), and a step whose timestamp does not parse, or carries no
  timezone, never matches. The window is applied to the session
  before the transcript is built, so a step outside the window
  cannot change it. The summary and checkpoint records are kept
  untouched, so the transcript still ends with the whole log's
  totals, not just the window's. Works on `.jsonl` logs and `.db`
  stores, done (v0.59.0).
- Raw records resource time-range filters:
  `blackbox://session.json` takes the same `--since` / `--until`
  / `--last` window as `blackbox replay`, as query parameters —
  e.g. `blackbox://session.json?since=2026-11-24T01:00:00Z&until=
  2026-11-24T02:00:00Z` — through the shared `_window_records`
  from `aggregates.py`, so a value that does not parse or carries
  no timezone is an error, --since after --until is an error, and
  --last cannot be combined with --since or --until is an error
  (an INVALID_PARAMS error on a resource read, exit code 2 on the
  CLI), and a step whose timestamp does not parse, or carries no
  timezone, never matches. The window is applied to the records
  before they are returned, so a step outside the window cannot
  change them. The summary and checkpoint records are kept
  untouched, so the bookkeeping still describes the whole log,
  not just the window. Works on `.jsonl` logs and `.db` stores,
  done (v0.60.0).
  With this, every session resource that returns a set of steps
  takes the window — `blackbox://session`, `blackbox://
  session.json`, `blackbox://session/aggregates`, `blackbox://
  session/trace`, `blackbox://session/diff` and the diff and
  trace templates. The single-slice templates (`record/{seq}`,
  `transcript/{seq}`, `span/{seq}`, `aggregates/model/{model}`,
  `aggregates/tool/{tool}`) return one step or one slice, so
  there is no window to apply there.
- MCP query tool: `blackbox_query` filters the session's steps
  from an MCP client — by type, model, tool, minimum tokens,
  minimum USD cost, errors only, and `--since` / `--until` /
  `--last` — the same filter as `blackbox query`, through the
  shared `query_records` from `query.py`, so the tool and the
  command always agree: filters combine with AND, the summary is
  excluded unless "summary" is in the type list, a model_call
  with a plain int token count or an unknown model has no cost
  and never matches `minCost`. It returns the matching raw
  records as JSON with the match count, token total, priced cost
  total and how many matched model calls were unpriced — the same
  footer the CLI prints. A bad bound, a reversed window,
  `--last` combined with `--since` / `--until`, or a wrongly
  typed argument is an INVALID_PARAMS error, the tool-call
  analogue of the CLI's exit code 2, done (v0.61.0).
- Ninth MCP prompt: `summarize_errors` hands the client a prompt
  for the session's recent error steps — the error steps from
  `blackbox query --errors-only`, through the shared
  `query_records` from `query.py`, so the prompt and the command
  always agree (an explicit error field, a status of "error", or
  a tool result mentioning an error) — grouped by type, tool and
  model with counts, groups newest first, step numbers inside a
  group newest first too, and bounded to a `limit` argument
  (default 10 groups, a positive integer, anything else an
  INVALID_PARAMS error), with the groups beyond the bound
  reported as "N more error steps in M more groups" so a bounded
  summary never claims a session was clean when older failures
  were left out; the prompt says the groups are leads, not
  verdicts, and includes the transcript so the client can see
  the failures in context, done (v0.62.0).
- MCP cost tool: `blackbox_cost` returns the session's cost
  totals as JSON — the whole per-model / per-tool breakdown
  `blackbox costs` prints, or just one model's or one tool's
  slice with a `model` / `tool` argument, the same entry the
  aggregates/model and aggregates/tool templates serve —
  through the shared `cost_totals` from `aggregates.py`, so
  the tool, the command and the templates always agree (an
  unpriced call costs None, never a guessed number); a model
  or tool the session does not have, an empty name, or a
  wrongly typed argument is an INVALID_PARAMS error, done
  (v0.63.0).
- MCP aggregates tool: `blackbox_aggregates` returns the session
  totals as JSON — the same dict `blackbox aggregates --json`
  prints, through the shared `session_aggregates` over
  `_window_records` from `aggregates.py`, so the tool, the
  command and the `blackbox://session/aggregates` resource always
  agree (step count and duration, per-type and per-tool counts,
  per-model tokens and cost, error steps, the slowest step, and
  how many records an earlier compaction removed or sampling
  dropped; an unpriced call costs None, never a guessed number);
  with no arguments the whole session, with `since` / `until` /
  `last` only the steps in that window, the same window as
  `blackbox aggregates` and the resource. A bad bound, a reversed
  window, `--last` combined with `--since` / `--until`, an empty
  bound, or a wrongly typed argument is an INVALID_PARAMS error.
  Read-only: it removes or changes nothing, done (v0.64.0).
- MCP trace tool: `blackbox_trace` returns one step's full
  record as JSON — the record for step `seq`, the same record
  the `blackbox://session/record/{seq}` template serves, read
  from the same `load_records`, so the tool and the template
  always agree — or with `before` / `after` a bounded window
  of consecutive steps around it, in log order, clamped at the
  session's ends and at most 100 steps; with `since` / `until`
  / `last` only the steps in that window, through the shared
  `_window_records` from `aggregates.py`, the same window as
  `blackbox trace` and the trace resource, so a step the window
  dropped is not in the session. A missing `seq`, a `seq` that
  is not an integer, a step the session does not have
  (including the summary record, which is bookkeeping, not a
  step), a negative `before` / `after`, a window over 100
  steps, a bad bound, a reversed window, `--last` combined
  with `--since` / `--until`, or a wrongly typed argument is
  an INVALID_PARAMS error. Read-only: it removes or changes
  nothing, done (v0.65.0).
- MCP diff tool: `blackbox_diff` returns what changed between
  this session and another run as JSON — the same dict
  `session_diff` from `replay.py` computes for `blackbox diff`,
  the `blackbox://session/diff` resource and the
  `blackbox://session/diff/{other_path}` template, through a
  shared `_diff_data` helper, so the tool, the command, the
  resource and the template always agree (changed, added and
  removed steps position by position, the token totals of both
  runs, per-model token and cost deltas, and new vs fixed
  errors; an unpriced call costs None, never a guessed number);
  with `since` / `until` / `last` only the steps in that window
  are compared, the same window as `blackbox diff`, applied to
  both runs, so two windows of one session can be compared by
  naming the same log as the other run. A missing or empty
  `otherPath`, a run that cannot be read, a bad bound, a
  reversed window, `--last` combined with `--since` / `--until`,
  or a wrongly typed argument is an INVALID_PARAMS error.
  Read-only: it removes or changes nothing, done (v0.66.0).
  Next: an MCP span tool, so a client can read one step as a
  single OTLP span as a tool call the same way the
  `blackbox://session/span/{seq}` template serves it.
- MCP span tool: `blackbox_span` returns one step as a single
  OTLP span as JSON — the same span `session_span` from `otel.py`
  builds for the `blackbox://session/span/{seq}` template, so the
  tool and the template always agree (the step kind as the span
  name, the step number as the span id, start/end times from the
  record's timestamps, and a USD cost attribute on a priced
  model_call, never a guessed number) — or with `before` /
  `after` a bounded window of consecutive spans around it, in log
  order, clamped at the session's ends and at most 100 spans;
  with `since` / `until` / `last` only the steps in that window,
  through the shared `_window_records` from `aggregates.py`, the
  same window as `blackbox trace` and the trace resource, so a
  step the window dropped is not in the session. A missing `seq`,
  a `seq` that is not an integer, a step the session does not
  have — including the summary record, which is bookkeeping, not
  a step — a negative `before` / `after`, a window over 100
  spans, a bad bound, a reversed window, `--last` combined with
  `--since` / `--until`, a wrongly typed argument, or a step with
  no usable timestamp is an INVALID_PARAMS error. Read-only: it
  removes or changes nothing, done (v0.67.0).
- MCP transcript tool: `blackbox_transcript` returns one step's
  formatted transcript line as JSON — the same line
  `session_transcript_step` from `replay.py` builds for the
  `blackbox://session/transcript/{seq}` template, so the tool
  and the template always agree (the line `blackbox replay`
  prints for that step, including the prompt line of a
  model_call) — or with `before` / `after` a bounded window of
  consecutive lines around it, in log order, clamped at the
  session's ends and at most 100 lines; with `since` / `until` /
  `last` only the steps in that window, through the shared
  `_window_records` from `aggregates.py`, the same window as
  `blackbox replay` and the transcript resource, so a step the
  window dropped is not in the session. A missing `seq`, a `seq`
  that is not an integer, a step the session does not have —
  including the summary record, which is bookkeeping, not a
  step — a negative `before` / `after`, a window over 100
  steps, a bad bound, a reversed window, `--last` combined with
  `--since` / `--until`, or a wrongly typed argument is an
  INVALID_PARAMS error. Read-only: it removes or changes
  nothing, done (v0.68.0).
- `blackbox transcript` CLI command: prints one step's
  transcript line — or with `--before` / `--after` a bounded
  window of consecutive lines around it, in log order, clamped
  at the session's ends and at most 100 lines; with `--since` /
  `--until` / `--last` only the steps in that window — as
  transcript lines, or as JSON with `--json`, reusing the shared
  `transcript_window` from `replay.py` (the same `_window_records`
  and `session_transcript_step` the `blackbox_transcript` MCP
  tool now calls too), so the command, the tool and the
  `blackbox://session/transcript/{seq}` template always agree;
  an unknown step, the summary record, a negative `--before` /
  `--after`, a window over 100 lines, a bad bound, a reversed
  window, or `--last` combined with `--since` / `--until` is an
  error, exit code 2, done (v0.69.0).
- `blackbox show` CLI command: prints one step's raw record —
  the same record the `blackbox://session/record/{seq}` template
  serves, through the shared `session_record` from `replay.py`
  (the template now calls it too), so the command and the
  template always agree, byte for byte with `--json` — as a
  readable report (the transcript line plus the hash chain) or
  as JSON with `--json`, so the record is readable without an
  MCP client; the summary record can be shown too, since it is
  a record in the log even though it is bookkeeping, not a step;
  an unknown step is an error, exit code 2. Works on `.jsonl`
  logs and `.db` stores, done (v0.70.0).
- Window flags for `blackbox show`: prints a bounded window of
  raw records around a step — `--before` / `--after` consecutive
  records around it, in log order, clamped at the session's ends
  and at most 100 records; `--since` / `--until` / `--last` narrows
  the session first, so a step the window dropped is not in the
  session — as readable reports (the transcript line plus the hash
  chain, one block per record) or as JSON with `--json` (the window
  as a dict; with no window flags, the single raw record, byte for
  byte the record the `blackbox://session/record/{seq}` template
  serves), reusing the shared `show_window` from `replay.py`
  (the same `_window_records` the `blackbox_transcript` MCP tool
  and `blackbox transcript` use), so the command and the template
  always agree; the summary record can be shown in a window too,
  since it is a record in the log even though it is bookkeeping,
  not a step; an unknown step, a negative `--before` / `--after`,
  a window over 100 records, a bad bound, a reversed window, or
  `--last` combined with `--since` / `--until` is an error, exit
  code 2, done (v0.71.0).
- Window flags for `blackbox span`: prints a bounded window of
  OTLP spans around a step — `--before` / `--after` consecutive
  spans around it, in log order, clamped at the session's ends
  and at most 100 spans; `--since` / `--until` / `--last` narrows
  the session first, so a step the window dropped is not in the
  session — as readable reports (one `format_span` report per
  span) or as JSON with `--json` (the window as a dict; with no
  window flags, the single span, byte for byte the span the
  `blackbox://session/span/{seq}` template serves), reusing the
  shared `span_window` from `otel.py` (the `blackbox_span` MCP
  tool now calls it too), so the command, the tool and the
  template always agree; the summary record has no span, so it
  cannot be spanned, even in a window; an unknown step, a
  negative `--before` / `--after`, a window over 100 spans, a
  bad bound, a reversed window, `--last` combined with `--since`
  / `--until`, or a step with no usable timestamp is an error,
  exit code 2, done (v0.72.0).
  Next: a `--causal` flag for `blackbox span`, so a window of
  spans takes its parents from the causal trace reconstruction
  instead of the hash chain, the same tree `blackbox trace`
  prints.
- `--causal` flag for `blackbox span`: prints a bounded window of
  OTLP spans around a step — or a single span — with each span's
  parent from the causal trace reconstruction (`link_parents`,
  computed on the windowed session) instead of the hash chain,
  so the window is the same parent-child tree `blackbox trace`
  prints for it: a tool_result hangs off the tool_call it
  answers (FIFO per tool), a tool_call off the model_call that
  decided it. Each causal span carries a
  `blackbox.causal_parent` attribute and its parent as a
  seq-based span id; a causal parent outside the windowed
  session yields a root span marked
  `blackbox.parent_sampled_out`, the same gap rule as the causal
  full export. The window dict carries `"causal": true`, and
  `--json` with `--causal` prints the window dict even for a
  single span, so the bare span JSON stays the span the
  `blackbox://session/span/{seq}` template serves. The
  `blackbox_span` MCP tool takes the same `causal` argument
  (a boolean, anything else an INVALID_PARAMS error), reusing
  the shared `span_window` from `otel.py`, so the command and
  the tool always agree; the default export is unchanged, done
  (v0.73.0).
  Next: a `--causal` flag for the
  `blackbox://session/span/{seq}` template, so a client can
  read one step's span with its causal parent the same way
  the CLI can.
- `--causal` flag for the `blackbox://session/span/{seq}`
  template: reading `blackbox://session/span/2?causal=true`
  returns the same span the `blackbox span 2 --causal` CLI
  command and the `blackbox_span` tool with `causal` true
  return for that step — the span's parent from the causal
  trace reconstruction (`link_parents`) instead of the hash
  chain, so a tool_result hangs off the tool_call it answers
  and a tool_call off the model_call that decided it, with a
  `blackbox.causal_parent` attribute marking the parent as
  reconstructed — reusing the shared `session_span` from
  `otel.py`, so the template, the tool and the command always
  agree; `?causal=false` (or no flag) is the default chain
  parent, unchanged, and a value that is not true/false is an
  INVALID_PARAMS error. Works on `.jsonl` logs and `.db`
  stores, done (v0.74.0).
- Window flags for the `blackbox://session/span/{seq}`
  template: reading `blackbox://session/span/2?before=1&after=1`
  returns a bounded window of consecutive spans around the step —
  the same window dict `span_window` from `otel.py` builds for the
  `blackbox span` CLI command and the `blackbox_span` MCP tool, so
  the template, the tool and the command always agree — in log
  order, clamped at the session's ends and at most 100 spans,
  combining with `?causal=true` the same way the tool does; with
  no window flags the template still returns the single span,
  byte for byte as before. A `before` / `after` value that is not
  a non-negative integer, a window over 100 spans, or a step the
  session does not have is an INVALID_PARAMS error. Works on
  `.jsonl` logs and `.db` stores, done (v0.75.0).
  Next: window flags for the `blackbox://session/record/{seq}`
  template, so a client can read a window of raw records around
  a step the same way the template serves one record.
- Window flags for the `blackbox://session/record/{seq}`
  template: reading `blackbox://session/record/2?before=1&after=1`
  returns a bounded window of consecutive records around the step —
  the same window dict `show_window` from `replay.py` builds for the
  `blackbox show` CLI command, so the template and the command always
  agree — in log order, clamped at the session's ends and at most 100
  records, the summary record included when it falls in the window,
  since it is a record in the log even though it is bookkeeping, not
  a step; with `?since=` / `?until=` / `?last=` the session is
  narrowed first through the shared `_window_records`, so a step the
  window dropped is not in the session, the same window as
  `blackbox show`; with no window flags the template still returns
  the single record, byte for byte as before. A `before` / `after`
  value that is not a non-negative integer, a window over 100
  records, a step the session does not have, a bad bound, a reversed
  window, or `--last` combined with `--since` / `--until` is an
  INVALID_PARAMS error. Works on `.jsonl` logs and `.db` stores,
  done (v0.76.0).
- Window flags for the `blackbox://session/transcript/{seq}`
  template: reading `blackbox://session/transcript/2?before=1&after=1`
  returns a bounded window of consecutive lines around the step —
  the same window dict `transcript_window` from `replay.py` builds
  for the `blackbox transcript` CLI command and the
  `blackbox_transcript` MCP tool, so the template, the tool and the
  command always agree — in log order, clamped at the session's ends
  and at most 100 lines, the summary record excluded since it is
  bookkeeping, not a step; with `?since=` / `?until=` / `?last=` the
  session is narrowed first through the shared `_window_records`, so
  a step the window dropped is not in the session, the same window as
  `blackbox transcript`; with no window flags the template still
  returns the single line, byte for byte as before. A `before` /
  `after` value that is not a non-negative integer, a window over 100
  lines, a step the session does not have, a bad bound, a reversed
  window, or `--last` combined with `--since` / `--until` is an
  INVALID_PARAMS error. Works on `.jsonl` logs and `.db` stores,
  done (v0.77.0).
  Next: `--since` / `--until` / `--last` time-range filters for the
  `blackbox://session/aggregates/model/{model}` and
  `blackbox://session/aggregates/tool/{tool}` templates, so one
  model's or one tool's totals can be narrowed to a window the
  same way `blackbox costs` can.
- Time-range filters for the aggregates templates:
  `blackbox://session/aggregates/model/{model}` and
  `blackbox://session/aggregates/tool/{tool}` take the same
  `--since` / `--until` / `--last` window as `blackbox costs`,
  as query parameters after the model or tool name — e.g.
  `blackbox://session/aggregates/model/gpt-5?since=
  2026-11-24T01:00:00Z&until=2026-11-24T02:00:00Z` — through
  the shared `_window_records` from `aggregates.py`, so a value
  that does not parse or carries no timezone is an error,
  --since after --until is an error, and --last cannot be
  combined with --since or --until is an error (an
  INVALID_PARAMS error on a resource read, exit code 2 on the
  CLI), and a step whose timestamp does not parse, or carries no
  timezone, never matches. The window is applied to the session
  before the totals are computed, so a model or tool with no
  steps in the window is not in the session, and a tool whose
  invoking model call fell outside the window is still counted,
  with no cost — the windowed totals never charge spend from
  outside the window. Works on `.jsonl` logs and `.db` stores,
  done (v0.78.0).
- A `--since` / `--until` / `--last` window for the
  `blackbox_cost` MCP tool, so a client can read one model's or
  one tool's windowed totals as a tool call the same way the
  aggregates templates serve them: the tool takes the same
  `since` / `until` / `last` arguments, narrows the session
  first through the shared `_window_records` from
  `aggregates.py`, then computes the same `cost_totals`, so the
  tool, the `blackbox costs` CLI report and the aggregates
  templates always agree — a model or tool with no steps in the
  window is not in the session, and a tool whose invoking model
  call fell outside the window is still counted, with no cost.
  A bad bound, a reversed window, `--last` combined with
  `--since` / `--until`, or a wrongly typed argument is an
  INVALID_PARAMS error, the tool-call analogue of the CLI's exit
  code 2. Works on `.jsonl` logs and `.db` stores,
  done (v0.79.0).
- A `--since` / `--until` / `--last` window for the
  `summarize_costs` prompt, so a client can summarise one
  window's spend the same way the cost tool totals it: the
  prompt takes the same `since` / `until` / `last` arguments,
  narrows the session first through the shared `_window_records`
  from `aggregates.py`, then computes the same cost lines, so
  the prompt, the `blackbox_cost` tool and the `blackbox costs`
  CLI report always agree — a model with no steps in the window
  is not in the session — and the transcript in the prompt is
  the window's steps too, so the client sees the spend in
  context; the prompt says it covers only the window, and the
  summary line at the transcript's end still totals the whole
  log. A bad bound, a reversed window, `--last` combined with
  `--since` / `--until`, or a wrongly typed argument is an
  INVALID_PARAMS error, the prompt analogue of the CLI's exit
  code 2. Works on `.jsonl` logs and `.db` stores,
  done (v0.80.0).
- A `--since` / `--until` / `--last` window for the
  `summarize_aggregates` prompt, so a client can summarise one
  window's totals at a glance the same way the cost prompt
  summarises one window's spend: the prompt takes the same
  `since` / `until` / `last` arguments, narrows the session
  first through the shared `_window_records` from
  `aggregates.py`, then computes the same aggregates lines, so
  the prompt, the aggregates resource and the `blackbox
  aggregates` CLI report always agree — a model with no steps
  in the window is not in the session — and the transcript in
  the prompt is the window's steps too, so the client sees the
  totals in context; the prompt says it covers only the window,
  the summary line at the transcript's end still totals the
  whole log, and the compacted-away and sampled-out counts
  still describe the whole log. A bad bound, a reversed window,
  `--last` combined with `--since` / `--until`, or a wrongly
  typed argument is an INVALID_PARAMS error, the prompt
  analogue of the CLI's exit code 2. Works on `.jsonl` logs
  and `.db` stores, done (v0.81.0).
- A `--since` / `--until` / `--last` window for the
  `summarize_errors` prompt, so a client can summarise one
  window's recent errors the same way the aggregates prompt
  summarises one window's totals: the prompt takes the same
  `since` / `until` / `last` arguments, narrows the session
  first through the shared `_window_records` from
  `aggregates.py`, then groups the window's error steps the
  same way `blackbox query --errors-only` groups them, so
  the prompt and the command always agree — a failure
  outside the window is not in these groups — and the
  transcript in the prompt is the window's steps too, so the
  client sees the failures in context; the prompt says it
  covers only the window, and the summary line at the
  transcript's end still totals the whole log. A bad bound,
  a reversed window, `--last` combined with `--since` /
  `--until`, or a wrongly typed argument is an
  INVALID_PARAMS error, the prompt analogue of the CLI's
  exit code 2. Works on `.jsonl` logs and `.db` stores,
  done (v0.82.0).
- A `--since` / `--until` / `--last` window for the
  `summarize_anomalies` prompt, so a client can summarise one
  window's suspicious steps the same way the errors prompt
  summarises one window's failures: the prompt takes the same
  `since` / `until` / `last` arguments, narrows the session
  first through the shared `_window_records` from
  `aggregates.py`, then runs the same four anomaly heuristics
  on the window's steps — error results, repeated identical
  tool calls, tool calls with no result, and redacted secrets —
  so the prompt and the query command always agree, and the
  transcript in the prompt is the window's steps too, so the
  client sees the suspicious steps in context; the prompt says
  it covers only the window, and the summary line at the
  transcript's end still totals the whole log. A bad bound,
  a reversed window, `--last` combined with `--since` /
  `--until`, or a wrongly typed argument is an
  INVALID_PARAMS error, the prompt analogue of the CLI's
  exit code 2. Works on `.jsonl` logs and `.db` stores,
  done (v0.83.0).
  Next: a `--since` / `--until` / `--last` window for the
  `summarize_sampling` prompt, so a client can summarise one
  window's tail-sampling decisions the same way the anomalies
  prompt summarises one window's suspicious steps.
- A `--since` / `--until` / `--last` window for the
  `summarize_sampling` prompt, so a client can summarise one
  window's tail-sampling decisions the same way the anomalies
  prompt summarises one window's suspicious steps: the prompt
  takes the same `since` / `until` / `last` arguments, narrows
  the session first through the shared `_window_records` from
  `aggregates.py`, then runs the same tail-sample decision on
  the window's steps — the triggers judged on the windowed
  steps only, so an error outside the window does not keep the
  trace whole — so the prompt and `blackbox tail-sample` always
  agree, and the transcript in the prompt is the window's steps
  too, so the client sees the decisions in context; the prompt
  says it covers only the window, and the summary line at the
  transcript's end still totals the whole log. A bad bound,
  a reversed window, `--last` combined with `--since` /
  `--until`, or a wrongly typed argument is an
  INVALID_PARAMS error, the prompt analogue of the CLI's
  exit code 2. Works on `.jsonl` logs and `.db` stores,
  done (v0.84.0).
- A `--since` / `--until` / `--last` window for the
  `summarize_trace` prompt, so a client can summarise one
  window's causal trace the same way the sampling prompt
  summarises one window's tail-sampling decisions: the prompt
  takes the same `since` / `until` / `last` arguments, narrows
  the session first through the shared `_window_records` from
  `aggregates.py`, then rebuilds the causal links on the
  window's steps — a kept step whose parent fell outside the
  window becomes a root, and the tail-sample triggers are
  judged on the windowed steps only — so the prompt and
  `blackbox trace` always agree, and the transcript in the
  prompt is the window's steps too, so the client sees the
  trace in context; the prompt says it covers only the
  window, and the summary line at the transcript's end still
  totals the whole log. A bad bound, a reversed window,
  `--last` combined with `--since` / `--until`, or a wrongly
  typed argument is an INVALID_PARAMS error, the prompt
  analogue of the CLI's exit code 2. Works on `.jsonl` logs
  and `.db` stores, done (v0.85.0).
- A `--since` / `--until` / `--last` window for the
  `summarize_diff` prompt, so a client can summarise one
  window's diff the same way the trace prompt summarises one
  window's causal trace: the prompt takes the same `since` /
  `until` / `last` arguments, narrows both runs first through
  the shared `_window_records` from `aggregates.py`, then
  compares the window's steps position by position with the
  same `diff_records` from `replay.py` — a step outside the
  window cannot make the runs look different — so the prompt
  and `blackbox diff` always agree, and both transcripts in
  the prompt are the window's steps too, so the client sees
  the change in context; the prompt says it covers only the
  window, and the summary line at each transcript's end still
  totals the whole log. A bad bound, a reversed window,
  `--last` combined with `--since` / `--until`, or a wrongly
  typed argument is an INVALID_PARAMS error, the prompt
  analogue of the CLI's exit code 2. Works on `.jsonl` logs
  and `.db` stores, done (v0.86.0).
- A `--since` / `--until` / `--last` window for the
  `summarize_retention` prompt, so a client can summarise one
  window's retention state the same way the diff prompt
  summarises one window's diff: the prompt takes the same
  `since` / `until` / `last` arguments, narrows the session
  first through the shared `_window_records` from
  `aggregates.py`, then counts only the window's steps in the
  "Log in window" line and prints only the window's steps in
  the transcript — a step outside the window does not change
  either — while the checkpoint line and the retention
  projections still describe the whole log, because the
  projections are dry runs of `compact_log` on the log
  itself, the same dry runs `blackbox compact --dry-run`
  prints, so the prompt and `blackbox compact` always agree;
  the prompt says it covers only the window, and the summary
  line at the transcript's end still totals the whole log. A
  bad bound, a reversed window, `--last` combined with
  `--since` / `--until`, or a wrongly typed argument is an
  INVALID_PARAMS error, the prompt analogue of the CLI's
  exit code 2. Works on `.jsonl` logs and `.db` stores,
  done (v0.87.0).
- A `blackbox_retention` MCP tool mirroring the
  `summarize_retention` prompt — the same retention state
  over the same `_window_records` window, as JSON — so a
  client can read the retention state without asking for a
  prompt, the way `blackbox_diff` mirrors
  `summarize_diff`: the shared `session_retention` from
  `compact.py` returns whether an earlier compaction
  removed records (the removed count and the head hash
  from the checkpoint, never the removed records), how
  many steps are in the log (or the window) and how old
  they are, and what `blackbox compact --keep-days` and
  `--keep-n` would remove next, as dry runs — the prompt
  now formats the same dict, so the tool and the prompt
  always agree. It takes optional `keepDays` (default 30)
  and `keepN` (default 1000) arguments for the
  projections, and optional `since` / `until` / `last`
  arguments that narrow the step count to one window —
  the same window as `blackbox replay` — while the
  checkpoint line and the projections still describe the
  whole log. A bad bound, a reversed window, `--last`
  combined with `--since` / `--until`, or a wrongly
  typed argument is an INVALID_PARAMS error, the
  tool-call analogue of the CLI's exit code 2. Works on
  `.jsonl` logs and `.db` stores, done (v0.88.0).
  Next: a `blackbox retention` CLI command mirroring the
  tool — the same retention lines (or `--json`, the same
  dict the tool returns) — so the retention state is
  readable without an MCP client, the way `blackbox
  aggregates` mirrors the `blackbox_aggregates` tool,
  done (v0.89.0).
- Retention resource: `blackbox://session/retention` exposes
  the session's retention state as JSON — what earlier
  compactions removed (the removed count and the head hash
  from the checkpoint, never the removed records), how many
  steps are in the log and how old they are, and what
  `blackbox compact --keep-days` / `--keep-n` would remove
  next, as dry runs — so a client can read the retention
  state as a resource, without a tool call or a prompt,
  reusing the shared `session_retention` from `compact.py`,
  so the resource, the `blackbox_retention` tool, the
  `summarize_retention` prompt and `blackbox retention`
  always agree. It takes the same `--since` / `--until` /
  `--last` window as `blackbox replay`, as query parameters,
  which narrows only the step count — the checkpoint line
  and the projections still describe the whole log — and
  `?keep_days=` / `?keep_n=` set the limits the projections
  dry-run against (defaults 30 / 1000). A bad bound, a
  reversed window, `--last` combined with `--since` /
  `--until`, or a limit that is not a non-negative integer
  is an INVALID_PARAMS error, the resource-read analogue of
  the CLI's exit code 2. Works on `.jsonl` logs and `.db`
  stores, done (v0.90.0).
  Next: a `blackbox://session/costs` resource serving the
  cost totals as JSON, the way `blackbox://session/retention`
  serves the retention state — so a client can read the
  per-model / per-tool cost breakdown as a resource, without
  a tool call or a prompt, done (v0.91.0).
- Costs resource: `blackbox://session/costs` exposes the
  session's cost totals as JSON — per-model and per-tool
  calls, input / output tokens and USD cost — so a client can
  read the cost breakdown as a resource, without a tool call
  or a prompt, reusing the shared `cost_totals` from
  `aggregates.py`, so the resource, the `blackbox_cost` tool,
  the `summarize_costs` prompt and `blackbox costs` always
  agree. It takes the same `--since` / `--until` / `--last`
  window as `blackbox costs`, as query parameters, which
  narrows the session before the totals are computed. A bad
  bound, a reversed window, or `--last` combined with
  `--since` / `--until` is an INVALID_PARAMS error, the
  resource-read analogue of the CLI's exit code 2. Works on
  `.jsonl` logs and `.db` stores, done (v0.91.0).
  Next: a `blackbox://session/errors` resource serving the
  session's error steps as JSON, the way
  `blackbox://session/costs` serves the cost totals — so a
  client can read the failing steps as a resource, without a
  tool call or a prompt, done (v0.92.0).
- Errors resource: `blackbox://session/errors` exposes the
  session's error steps as JSON — the error count, the error
  steps grouped by type, tool and model with counts and step
  numbers (groups newest first, step numbers newest first),
  and the error step numbers in log order — so a client can
  read the failing steps as a resource, without a tool call
  or a prompt, reusing the shared `session_errors` from
  `aggregates.py`, so the resource, the `summarize_errors`
  prompt (which now formats the same `session_errors` instead
  of grouping the errors itself) and `blackbox query
  --errors-only` always agree. It takes the same `--since` /
  `--until` / `--last` window as `blackbox query`, as query
  parameters, which narrows the session before the errors are
  grouped. A bad bound, a reversed window, or `--last`
  combined with `--since` / `--until` is an INVALID_PARAMS
  error, the resource-read analogue of the CLI's exit code 2.
  Works on `.jsonl` logs and `.db` stores, done (v0.92.0).
- Errors CLI: a `blackbox errors` command printing the same
  grouped errors as a report or `--json`, mirroring `blackbox
  costs` / `blackbox aggregates`, so the grouped errors are
  readable without an MCP client — reusing the shared
  `session_errors` from `aggregates.py`, so the command, the
  resource and the `summarize_errors` prompt always agree, with
  the same `--since` / `--until` / `--last` window as `blackbox
  query` and a bad bound, a reversed window, or `--last` combined
  with `--since` / `--until` as a usage error, exit code 2. Works
  on `.jsonl` logs and `.db` stores, done (v0.93.0).
  Next: a `blackbox_errors` MCP tool returning the same grouped
  errors as JSON, the way `blackbox_cost` returns the cost totals
  — so a client can ask for the failing steps as a tool call,
  without a resource read or a prompt, done (v0.94.0).
- Errors tool: a `blackbox_errors` MCP tool returning the same
  grouped errors as JSON — the error count, the error steps
  grouped by type, tool and model with counts and step numbers
  (groups newest first, step numbers newest first), and the error
  step numbers in log order — so a client can ask for the failing
  steps as a tool call, without a resource read or a prompt,
  reusing the shared `session_errors` from `aggregates.py`, so
  the tool, the resource, the `summarize_errors` prompt and
  `blackbox errors` always agree. It takes the same `--since` /
  `--until` / `--last` window as `blackbox errors`, as tool
  arguments, which narrows the session before the errors are
  grouped. A bad bound, a reversed window, or `--last` combined
  with `--since` / `--until` is an INVALID_PARAMS error, the
  tool-call analogue of the CLI's exit code 2. Works on `.jsonl`
  logs and `.db` stores, done (v0.94.0).
- Errors template: a `blackbox://session/errors/tool/{tool}`
  resource template serving one tool's error steps as JSON — the
  error count, the error steps grouped by type, tool and model
  with counts and step numbers (groups newest first, step
  numbers newest first), and the error step numbers in log
  order, for that tool only — the way
  `blackbox://session/aggregates/tool/{tool}` serves one tool's
  cost totals, so a client can read one tool's failures without
  the whole error report. It reuses the shared `session_errors`
  from `aggregates.py`, so the template, the
  `blackbox://session/errors` resource, the `blackbox_errors`
  tool and `blackbox errors` always agree; a tool the session
  does not have, or an empty name, is an INVALID_PARAMS error,
  and a tool with no errors returns the empty groups. It takes
  the same `--since` / `--until` / `--last` window as `blackbox
  query`, as query parameters, which narrows the session before
  the errors are grouped. Works on `.jsonl` logs and `.db`
  stores, done (v0.95.0).
- Errors template: a `blackbox://session/errors/model/{model}`
  resource template serving one model's error steps as JSON — the
  error count, the error steps grouped by type, tool and model
  with counts and step numbers (groups newest first, step
  numbers newest first), and the error step numbers in log
  order, for that model only — the way
  `blackbox://session/errors/tool/{tool}` serves one tool's
  error steps, so a client can read one model's failures without
  the whole error report. It reuses the shared `session_errors`
  from `aggregates.py`, so the template, the
  `blackbox://session/errors` resource, the `blackbox_errors`
  tool and `blackbox errors` always agree; a model the session
  does not have, or an empty name, is an INVALID_PARAMS error,
  and a model with no errors returns the empty groups. It takes
  the same `--since` / `--until` / `--last` window as `blackbox
  query`, as query parameters, which narrows the session before
  the errors are grouped. Works on `.jsonl` logs and `.db`
  stores, done (v0.96.0).
- Costs template: a `blackbox://session/costs/model/{model}`
  resource template serving one model's cost totals as JSON —
  calls, input/output tokens and USD cost, for that model only —
  the way `blackbox://session/aggregates/model/{model}` serves
  one model's totals, so a client can read one model's spend
  without the whole breakdown. It reuses the shared `cost_totals`
  from `aggregates.py` — the same entry the
  `blackbox://session/costs` resource carries for that model and
  the `blackbox_cost` tool returns for it — through the shared
  `_read_cost_slice`, so the template, the resource, the tool
  and `blackbox costs` always agree; a model the session does
  not have, or an empty name, is an INVALID_PARAMS error, and
  an unpriced call costs `None`, never a guessed number. It
  takes the same `--since` / `--until` / `--last` window as
  `blackbox costs`, as query parameters, which narrows the
  session before the totals are computed, so a model with no
  steps in the window is not in the session. Works on `.jsonl`
  logs and `.db` stores, done (v0.97.0).
- Costs template: a `blackbox://session/costs/tool/{tool}`
  resource template serving one tool's cost totals as JSON —
  calls, the input/output tokens of the model calls that invoked
  it, and their USD cost, for that tool only — the way
  `blackbox://session/aggregates/tool/{tool}` serves one tool's
  totals, so a client can read one tool's spend without the whole
  breakdown. It reuses the shared `cost_totals` from
  `aggregates.py` — the same entry the
  `blackbox://session/costs` resource carries for that tool and
  the `blackbox_cost` tool returns for it — through the shared
  `_read_cost_slice`, so the template, the resource, the tool
  and `blackbox costs` always agree; a tool the session does
  not have, or an empty name, is an INVALID_PARAMS error, and
  an unpriced call costs `None`, never a guessed number. It
  takes the same `--since` / `--until` / `--last` window as
  `blackbox costs`, as query parameters, which narrows the
  session before the totals are computed, so a tool with no
  steps in the window is not in the session. Works on `.jsonl`
  logs and `.db` stores, done (v0.98.0).
- Costs CLI filter: `blackbox costs --tool NAME` prints one
  tool's cost totals — calls, the input/output tokens of the
  model calls that invoked it, and their USD cost, for that
  tool only — the way
  `blackbox://session/costs/tool/{tool}` serves one tool's
  totals, so a client can read one tool's spend from the shell
  without the whole breakdown. It reuses the shared
  `cost_slice` over `cost_totals` from `aggregates.py` — the
  same entry the template serves, through the same
  `format_cost_slice` line the full report prints for that
  tool — so the command, the template, the resource and the
  `blackbox_cost` tool always agree; a tool the session does
  not have, or an empty name, is a usage error, exit code 2,
  and a tool with no steps in the window is not in the
  session. `--json` prints the same slice dict the template
  serves, and a tool whose invoking calls are all unpriced
  prints `unpriced`, never a guessed number. Works on `.jsonl`
  logs and `.db` stores, done (v0.99.0).
- Costs CLI filter: `blackbox costs --model NAME` prints one
  model's cost totals — calls, input/output tokens, and USD
  cost, for that model only — the way
  `blackbox://session/costs/model/{model}` serves one model's
  totals, so a client can read one model's spend from the shell
  without the whole breakdown. It reuses the shared
  `cost_slice` over `cost_totals` from `aggregates.py` — the
  same entry the template serves, through the same
  `format_cost_slice` line the full report prints for that
  model — so the command, the template, the resource and the
  `blackbox_cost` tool always agree; a model the session does
  not have, or an empty name, is a usage error, exit code 2,
  and a model with no steps in the window is not in the
  session. `--json` prints the same slice dict the template
  serves, an unpriced model prints `unpriced`, never a guessed
  number, and `--model` cannot be combined with `--tool`.
  Works on `.jsonl` logs and `.db` stores, done (v0.100.0).
- Per-model summarize prompt: `summarize_costs` takes an
  optional `model` argument that narrows the summary to one
  model's calls — the same slice `blackbox costs --model`
  prints, through the shared `cost_slice` over `cost_totals`
  from `aggregates.py` and the same `format_cost_slice` line
  the full report prints for that model — so the prompt, the
  `blackbox://session/costs/model/{model}` template, the
  `blackbox_cost` tool and `blackbox costs --model` always
  agree; the transcript in the prompt is that model's steps
  too, through the shared `query_records` model filter, so
  the client sees the model's spend in context, while the
  summary line at the transcript's end still totals the whole
  log. The prompt says it covers only that model, and it
  combines with the `since` / `until` / `last` window, so a
  model with no steps in the window is not in the session. A
  model the session does not have, an empty name, or a
  wrongly typed argument is an INVALID_PARAMS error, the
  prompt analogue of the CLI's exit code 2, and an unpriced
  model prints `unpriced`, never a guessed number. Works on
  `.jsonl` logs and `.db` stores, done (v0.101.0).
- Errors template: a `blackbox://session/errors/type/{type}`
  resource template serving one step type's error steps as
  JSON — the error count, the error steps grouped by type,
  tool and model with counts and step numbers (groups newest
  first, step numbers newest first), and the error step
  numbers in log order, for that type only — the way
  `blackbox://session/errors/tool/{tool}` and
  `blackbox://session/errors/model/{model}` serve one tool's
  or one model's error steps, so a client can read one type's
  failures without the whole error report. It reuses the
  shared `session_errors` from `aggregates.py`, so the
  template, the `blackbox://session/errors` resource, the
  `blackbox_errors` tool and `blackbox errors` always agree;
  a type the session does not have, or an empty name, is an
  INVALID_PARAMS error, and a type with no errors returns the
  empty groups. It takes the same `--since` / `--until` /
  `--last` window as `blackbox query`, as query parameters,
  which narrows the session before the errors are grouped.
  Works on `.jsonl` logs and `.db` stores, done (v0.102.0).
- Errors CLI filter: `blackbox errors --type TYPE` prints one step
  type's error steps — the error count, the error steps grouped by
  type, tool and model with counts and step numbers (groups newest
  first, step numbers newest first), and the error step numbers in
  log order, for that type only — the way
  `blackbox://session/errors/type/{type}` serves one type's error
  steps, so a client can read one type's failures from the shell
  without the whole error report. It reuses the shared
  `errors_slice` over `session_errors` from `aggregates.py` — the
  same slice the template serves, through the same `format_errors`
  report the full command prints — so the command, the template,
  the resource and the `blackbox_errors` tool always agree; a type
  the session does not have, or an empty name, is a usage error,
  exit code 2, and a type with no errors prints the empty groups.
  It takes the same `--since` / `--until` / `--last` window as
  `blackbox errors`, which narrows the session before the errors
  are grouped. Works on `.jsonl` logs and `.db` stores, done
  (v0.103.0).
- Retention template: a
  `blackbox://session/retention/keep-days/{days}` resource
  template serving one retention projection as JSON — the dry-run
  result of `blackbox compact --keep-days {days}` (the rule, how
  many records it would remove, how many it would keep, and the
  head hash the new checkpoint would certify), for that limit only
  — the way `blackbox://session/costs/model/{model}` serves one
  model's cost totals, so a client can read one rule's projection
  without the whole retention state. It reuses the shared
  `retention_slice` over `session_retention` from `compact.py` —
  the same projection the `blackbox://session/retention` resource
  carries for that limit — so the template and the resource always
  agree; a number of days that is not a non-negative integer is an
  INVALID_PARAMS error. It takes the same `--since` / `--until` /
  `--last` window as `blackbox replay`, as query parameters, which
  is validated the same way, while the projection still describes
  the whole log, like the resource. Works on `.jsonl` logs and
  `.db` stores, done (v0.104.0).
- Retention template: a
  `blackbox://session/retention/keep-n/{n}` resource
  template serving one retention projection as JSON — the dry-run
  result of `blackbox compact --keep-n {n}` (the rule, how
  many records it would remove, how many it would keep, and the
  head hash the new checkpoint would certify), for that limit only
  — the way `blackbox://session/retention/keep-days/{days}`
  serves one keep-days projection, so a client can read either
  rule's projection without the whole retention state. It reuses
  the shared `retention_slice` over `session_retention` from
  `compact.py` — the same projection the
  `blackbox://session/retention` resource carries for that limit
  — so the template and the resource always agree; a number of
  records that is not a non-negative integer is an
  INVALID_PARAMS error. It takes the same `--since` / `--until` /
  `--last` window as `blackbox replay`, as query parameters, which
  is validated the same way, while the projection still describes
  the whole log, like the resource. Works on `.jsonl` logs and
  `.db` stores, done (v0.105.0).
- Retention CLI filter: `blackbox retention --projection
  keep-days` / `--projection keep-n` prints one rule's dry-run
  projection — the rule, how many records it would remove, how
  many it would keep, and the head hash the new checkpoint
  would certify, for that limit only — the way
  `blackbox://session/retention/keep-days/{days}` and
  `.../keep-n/{n}` serve one projection, so a client can read
  one rule's projection from the shell without the whole
  retention state. It reuses the shared `retention_slice` over
  `session_retention` from `compact.py` — the same projection
  the templates serve, through the same
  `format_retention_projection` line the full report prints for
  that rule — so the command, the templates and the resource
  always agree; `--keep-days` / `--keep-n` still set the limit
  it dry-runs against (defaults 30 / 1000), `--json` prints the
  same slice dict the template serves, and any other
  `--projection` value is a usage error, exit code 2. It takes
  the same `--since` / `--until` / `--last` window as
  `blackbox retention`, which is validated the same way, while
  the projection still describes the whole log, like the
  templates. Works on `.jsonl` logs and `.db` stores, done
  (v0.106.0).

- Retention tool filter: the `blackbox_retention` MCP tool
  takes an optional `projection` argument (`keep-days` or
  `keep-n`) returning only that rule's dry-run projection —
  the rule, how many records it would remove, how many it
  would keep, and the head hash the new checkpoint would
  certify, for that limit only — the way `blackbox retention
  --projection` prints one projection and
  `blackbox://session/retention/keep-days/{days}` /
  `.../keep-n/{n}` serve one, so a client can read one rule's
  projection without the whole retention state. It reuses the
  shared `retention_slice` over `session_retention` from
  `compact.py` — the same slice dict the templates serve and
  `--projection --json` prints — so the tool, the templates,
  the resource and the command always agree; `keepDays` /
  `keepN` still set the limit it dry-runs against (defaults
  30 / 1000), and any other `projection` value is an
  INVALID_PARAMS error. It takes the same `since` / `until` /
  `last` window as the full tool, which is validated the same
  way, while the projection still describes the whole log,
  like the templates. Works on `.jsonl` logs and `.db`
  stores, done (v0.107.0).

- Retention prompt filter: the `summarize_retention` MCP
  prompt takes an optional `projection` argument (`keep-days`
  or `keep-n`) summarising only that rule's dry-run
  projection — the rule, how many records it would remove,
  how many it would keep, and the head hash the new
  checkpoint would certify, for that limit only — the way
  the `blackbox_retention` tool's `projection` argument
  returns one projection, `blackbox retention --projection`
  prints one and
  `blackbox://session/retention/keep-days/{days}` /
  `.../keep-n/{n}` serve one, so a client can summarise one
  rule's projection without the whole retention state. It
  reuses the shared `retention_slice` over
  `session_retention` from `compact.py` and the same
  `format_retention_projection` line the full report prints
  for that rule — the same slice the tool, the templates,
  the resource and the command serve — so the prompt and
  the rest always agree; `keep_days` / `keep_n` still set
  the limit it dry-runs against (defaults 30 / 1000), the
  prompt says only that rule is covered, and any other
  `projection` value is an INVALID_PARAMS error. It takes
  the same `since` / `until` / `last` window as the full
  prompt, which is validated the same way and narrows the
  transcript, while the projection still describes the
  whole log, like the templates. Works on `.jsonl` logs and
  `.db` stores, done (v0.108.0).

- Retention resource filter: the
  `blackbox://session/retention` MCP resource takes an
  optional `?projection=keep-days` / `?projection=keep-n`
  query returning only that rule's dry-run projection — the
  rule, how many records it would remove, how many it would
  keep, and the head hash the new checkpoint would certify,
  for that limit only — the way `blackbox retention
  --projection` prints one projection, the
  `blackbox_retention` tool's `projection` argument returns
  one, the `summarize_retention` prompt's `projection`
  argument summarises one and
  `blackbox://session/retention/keep-days/{days}` /
  `.../keep-n/{n}` serve one, so a client can read one
  rule's projection from the resource without the whole
  retention state. It reuses the shared `retention_slice`
  over `session_retention` from `compact.py` — the same
  slice dict the templates serve and `--projection --json`
  prints — so the resource, the templates, the tool, the
  prompt and the command always agree; `?keep_days=` /
  `?keep_n=` still set the limit it dry-runs against
  (defaults 30 / 1000), and any other `?projection=` value
  (including an empty one) is an INVALID_PARAMS error. It
  takes the same `?since=` / `?until=` / `?last=` window as
  the full resource, which is validated the same way, while
  the projection still describes the whole log, like the
  templates. Works on `.jsonl` logs and `.db` stores, done
  (v0.109.0).

- Per-tool summarize prompt: `summarize_costs` takes an
  optional `tool` argument summarising only that tool's
  attributed cost — the model call that invoked it charged
  in full — the way its `model` argument summarises one
  model's spend, so a client can summarise one tool's spend
  without the whole breakdown. It reuses the shared
  `cost_slice` over `cost_totals` from `aggregates.py` and
  the same `format_cost_slice` line the full report prints
  for that tool — the same slice `blackbox costs --tool`
  prints, the `blackbox_cost` tool's `tool` argument returns
  and the `blackbox://session/costs/tool/{tool}` template
  serves — so the prompt, the command, the tool and the
  template always agree; the transcript is that tool's
  steps (the `blackbox query --tool` match), a tool whose
  attributed calls are all unpriced prints `unpriced`, and
  a tool the session does not have, an empty name, a
  wrongly typed argument, or `model` and `tool` combined
  (like the CLI) is an INVALID_PARAMS error. It takes the
  same `since` / `until` / `last` window as the full prompt,
  which narrows the session first, so a tool with no steps
  in the window is not in the session. Works on `.jsonl`
  logs and `.db` stores, done (v0.110.0).

- Errors tool type filter: `blackbox_errors` takes an optional
  `type` argument returning only that step type's grouped error
  steps — the same slice `blackbox errors --type --json` prints
  and the `blackbox://session/errors/type/{type}` template
  serves, through the shared `errors_slice` over
  `session_errors` from `aggregates.py`, so the tool, the
  command and the template always agree; a type the session
  does not have (the summary record is not a step type), an
  empty name, or a wrongly typed argument is an INVALID_PARAMS
  error, and a type with no error steps returns the empty
  groups. It takes the same `since` / `until` / `last` window
  as the full tool, checked after the type is validated against
  the whole session, so a window that drops every error still
  leaves the type with the empty groups, like the CLI and the
  template. Works on `.jsonl` logs and `.db` stores, done
  (v0.111.0).

- Errors prompt type filter: `summarize_errors` takes an
  optional `type` argument summarising only that step type's
  grouped error steps — the same slice `blackbox errors
  --type` prints, the `blackbox_errors` tool's `type` argument
  returns and the `blackbox://session/errors/type/{type}`
  template serves, through the shared `errors_slice` over
  `session_errors` from `aggregates.py`, so the prompt, the
  command, the tool and the template always agree; the
  transcript is that type's steps (the `blackbox query --type`
  match), a type the session does not have (the summary record
  is not a step type), an empty name, or a wrongly typed
  argument is an INVALID_PARAMS error, and a type with no
  error steps returns the empty groups. It takes the same
  `since` / `until` / `last` window as the full prompt, checked
  after the type is validated against the whole session, so a
  window that drops every error still leaves the type with the
  empty groups, like the CLI, the template and the tool.
  Works on `.jsonl` logs and `.db` stores, done (v0.112.0).

- Errors resource type filter: `?type=` on the
  `blackbox://session/errors` resource returns only that step
  type's grouped error steps — the same slice `blackbox errors
  --type --json` prints, the `blackbox_errors` tool's `type`
  argument returns, the `summarize_errors` prompt's `type`
  argument summarises and the
  `blackbox://session/errors/type/{type}` template serves,
  through the shared `errors_slice` over `session_errors` from
  `aggregates.py`, so the resource, the command, the tool, the
  prompt and the template always agree; a type the session does
  not have (the summary record is not a step type) or an empty
  `?type=` is an INVALID_PARAMS error, and a type with no error
  steps returns the empty groups. It takes the same
  `?since=` / `?until=` / `?last=` window as the full resource,
  checked after the type is validated against the whole
  session, so a window that drops every error still leaves the
  type with the empty groups, like the CLI, the template, the
  tool and the prompt. Works on `.jsonl` logs and `.db` stores,
  done (v0.113.0).

- Errors resource tool/model filters: `?tool=` / `?model=` on
  the `blackbox://session/errors` resource return only that
  tool's or model's grouped error steps — the same slice the
  `blackbox://session/errors/tool/{tool}` /
  `.../model/{model}` template serves, through the shared
  `errors_slice` over `session_errors` from `aggregates.py`,
  so the resource and the templates always agree; a tool or
  model the session does not have (the summary record is not a
  step, so its session model does not count), an empty
  `?tool=` / `?model=`, or more than one of `?type=` /
  `?tool=` / `?model=` is an INVALID_PARAMS error, and a known
  tool or model with no error steps returns the empty groups.
  It takes the same `?since=` / `?until=` / `?last=` window as
  the full resource, checked after the name is validated
  against the whole session, so a window that drops every
  error still leaves the tool or model with the empty groups,
  like the templates. Works on `.jsonl` logs and `.db` stores,
  done (v0.114.0).

- Errors CLI tool/model filters: `--tool` / `--model` on
  `blackbox errors` print only that tool's or model's grouped
  error steps — the same slice the
  `blackbox://session/errors/tool/{tool}` /
  `.../model/{model}` template serves and
  `blackbox://session/errors?tool=` / `?model=` returns,
  through the shared `errors_slice` over `session_errors`
  from `aggregates.py`, so the command, the templates and the
  resource always agree; at most one of `--type` / `--tool` /
  `--model` may be given, since each names one slice. A tool
  or model the session does not have (the summary record is
  not a step, so its session model does not count), an empty
  name, or more than one filter is an error, exit code 2, and
  a known tool or model with no error steps prints the empty
  groups. It takes the same `--since` / `--until` / `--last`
  window as the full command, checked after the name is
  validated against the whole session, so a window that drops
  every error still leaves the tool or model with the empty
  groups, like the templates and the resource. Works on
  `.jsonl` logs and `.db` stores, done (v0.115.0).

- Errors MCP tool tool/model arguments: `tool` / `model` on
  the `blackbox_errors` tool return only that tool's or
  model's grouped error steps — the same slice
  `blackbox errors --tool` / `--model --json` prints, the
  `blackbox://session/errors/tool/{tool}` /
  `.../model/{model}` template serves and
  `blackbox://session/errors?tool=` / `?model=` returns,
  through the shared `errors_slice` over `session_errors`
  from `aggregates.py`, so the tool, the command, the
  templates and the resource always agree; at most one of
  `type` / `tool` / `model` may be given, since each names
  one slice. A tool or model the session does not have (the
  summary record is not a step, so its session model does
  not count), an empty name, more than one filter, or a
  wrongly typed argument is an INVALID_PARAMS error, and a
  known tool or model with no error steps returns the empty
  groups. It takes the same `since` / `until` / `last`
  window as the full tool, checked after the name is
  validated against the whole session, so a window that
  drops every error still leaves the tool or model with the
  empty groups, like the CLI, the templates and the
  resource. Works on `.jsonl` logs and `.db` stores, done
  (v0.116.0).

- Errors prompt tool/model arguments: `tool` / `model` on the
  `summarize_errors` prompt summarise only that tool's or
  model's grouped error steps — the same slice
  `blackbox errors --tool` / `--model` prints, the
  `blackbox_errors` tool's `tool` / `model` argument returns,
  the `blackbox://session/errors/tool/{tool}` /
  `.../model/{model}` template serves and
  `blackbox://session/errors?tool=` / `?model=` returns,
  through the shared `errors_slice` over `session_errors`
  from `aggregates.py`, so the prompt, the command, the tool,
  the templates and the resource always agree; the transcript
  is that tool's or model's steps, and at most one of
  `type` / `tool` / `model` may be given, since each names
  one slice. A tool or model the session does not have (the
  summary record is not a step, so its session model does
  not count), an empty name, more than one filter, or a
  wrongly typed argument is an INVALID_PARAMS error, and a
  known tool or model with no error steps returns the empty
  groups. It takes the same `since` / `until` / `last`
  window as the full prompt, checked after the name is
  validated against the whole session, so a window that
  drops every error still leaves the tool or model with the
  empty groups, like the CLI, the templates, the resource
  and the tool. Works on `.jsonl` logs and `.db` stores,
  done (v0.117.0).

- Aggregates tool model/tool slices: `model` / `tool` on the
  `blackbox_aggregates` tool return just that model's or
  tool's totals — the same entry the
  `blackbox://session/aggregates/model/{model}` /
  `.../tool/{tool}` template serves and `blackbox costs
  --model` / `--tool --json` prints, through the shared
  `cost_slice` over `cost_totals` from `aggregates.py`, so
  the tool, the templates and the command always agree and
  an unpriced call costs `None`, never a guessed number; at
  most one of `model` / `tool` may be given, since each
  names one slice, the same rule as `blackbox costs --model`
  / `--tool` and the `summarize_costs` prompt. It takes the
  same `since` / `until` / `last` window as the full tool,
  applied before the slice is read like the aggregates
  templates, so a model or tool with no steps in the window
  is not in the session. A model or tool the session does
  not have, an empty name, both `model` and `tool`, or a
  wrongly typed argument is an INVALID_PARAMS error. Works
  on `.jsonl` logs and `.db` stores, done (v0.118.0).

- Aggregates prompt model/tool arguments: `model` / `tool` on
  the `summarize_aggregates` prompt summarise only that
  model's or tool's totals — the same slice the
  `blackbox_aggregates` tool's `model` / `tool` argument
  returns, the `blackbox://session/aggregates/model/{model}`
  / `.../tool/{tool}` template serves and `blackbox costs
  --model` / `--tool` prints, through the shared `cost_slice`
  over `cost_totals` from `aggregates.py`, so the prompt, the
  tool, the templates and the command always agree and an
  unpriced call prints `unpriced`, never a guessed number;
  the transcript is that model's or tool's steps, and at most
  one of `model` / `tool` may be given, since each names one
  slice, the same rule as the tool and the `summarize_costs`
  prompt. It takes the same `since` / `until` / `last` window
  as the full prompt, applied before the slice is read like
  the aggregates templates, so a model or tool with no steps
  in the window is not in the session. A model or tool the
  session does not have, an empty name, both `model` and
  `tool`, or a wrongly typed argument is an INVALID_PARAMS
  error. Works on `.jsonl` logs and `.db` stores, done
  (v0.119.0).
- Aggregates resource model/tool query filters: `?model=` /
  `?tool=` on the `blackbox://session/aggregates` resource
  return only that model's or tool's totals — the same slice
  the `blackbox://session/aggregates/model/{model}` /
  `.../tool/{tool}` template serves, the
  `blackbox_aggregates` tool's `model` / `tool` argument
  returns, the `summarize_aggregates` prompt's `model` /
  `tool` argument summarises and `blackbox costs --model` /
  `--tool --json` prints, through the shared `cost_slice`
  over `cost_totals` from `aggregates.py`, so the resource,
  the templates, the tool, the prompt and the command always
  agree and an unpriced call costs `None`, never a guessed
  number; at most one of the two filters may be given, since
  each names one slice, the same rule as the tool and the
  prompt. It takes the same `since` / `until` / `last`
  window as the full resource, applied before the slice is
  read like the aggregates templates, so a model or tool
  with no steps in the window is not in the session. A model
  or tool the session does not have, an empty `?model=` /
  `?tool=`, or both filters is an INVALID_PARAMS error.
  Works on `.jsonl` logs and `.db` stores, done (v0.120.0).
- Costs resource model/tool query filters: `?model=` /
  `?tool=` on the `blackbox://session/costs` resource return
  only that model's or tool's totals — the same slice the
  `blackbox://session/costs/model/{model}` /
  `.../tool/{tool}` template serves, the `blackbox_cost`
  tool's `model` / `tool` argument returns, the
  `summarize_costs` prompt's `model` / `tool` argument
  summarises and `blackbox costs --model` / `--tool --json`
  prints, through the shared `cost_slice` over `cost_totals`
  from `aggregates.py`, so the resource, the templates, the
  tool, the prompt and the command always agree and an
  unpriced call costs `None`, never a guessed number; at
  most one of the two filters may be given, since each names
  one slice, the same rule as the aggregates resource and
  the prompt. It takes the same `since` / `until` /
  `last` window as the full resource, applied before the
  slice is read like the costs templates, so a model or tool
  with no steps in the window is not in the session. A model
  or tool the session does not have, an empty `?model=` /
  `?tool=`, or both filters is an INVALID_PARAMS error.
  Works on `.jsonl` logs and `.db` stores, done (v0.121.0).
- Trace resource type/model/tool query filters: `?type=` /
  `?model=` / `?tool=` on the `blackbox://session/trace`
  resource trace only that step type's, model's or tool's
  steps — the same exact name match the errors resource's
  filters use, through the shared `filter_trace_records` over
  `session_trace` from `trace.py`, so the filtered trace is
  the same computation over fewer steps, with the links
  rebuilt among the kept steps: a kept step whose parent was
  filtered out falls back to the previous kept step or
  becomes a root, exactly as a windowed trace behaves. At most
  one of the three filters may be given, since each names one
  slice, the same rule as the errors resource. The name is
  checked against the whole session before the
  `since` / `until` / `last` window, like the errors
  resource, so a window that drops every matching step still
  leaves a known name with the empty trace. A type, model or
  tool the session does not have (the summary record is not a
  step, so its type and its session model do not count), an
  empty `?type=` / `?model=` / `?tool=`, or more than one
  filter is an INVALID_PARAMS error. Works on `.jsonl` logs
  and `.db` stores, done (v0.122.0).
- `summarize_trace` prompt type/model/tool arguments: `type` /
  `model` / `tool` on the `summarize_trace` prompt summarise
  only that step type's, model's or tool's trace — the same
  exact name match and rebuilt links as the trace resource's
  `?type=` / `?model=` / `?tool=` filters, through the shared
  `filter_trace_records`, so the prompt and the resource
  always agree; the cost lines price only the kept steps and
  the transcript is that slice's steps. At most one of the
  three arguments may be given, since each names one slice,
  the same rule as the trace resource. The name is checked
  against the whole session before the
  `since` / `until` / `last` window, like the trace resource,
  so a window that drops every matching step still leaves a
  known name with the empty trace. A type, model or tool the
  session does not have (the summary record is not a step, so
  its type and its session model do not count), an empty
  name, more than one filter, or a wrongly typed argument is
  an INVALID_PARAMS error. Works on `.jsonl` logs and `.db`
  stores, done (v0.123.0).
- Trace CLI type/model/tool filters: `--type` / `--model` /
  `--tool` on the `blackbox trace` CLI trace only that step
  type's, model's or tool's steps — the same exact name match
  and rebuilt links as the trace resource's `?type=` /
  `?model=` / `?tool=` filters and the `summarize_trace`
  prompt's `type` / `model` / `tool` arguments, through the
  shared `filter_trace_records` in `trace_log`, so the
  command, the resource and the prompt always agree. At most
  one of the three filters may be given, since each names one
  slice, the same rule as the resource and the prompt. The
  name is checked against the whole session before the
  `--since` / `--until` / `--last` window, like the resource
  and the prompt, so a window that drops every matching step
  still leaves a known name with the empty trace. A type,
  model or tool the session does not have (the summary record
  is not a step, so its type and its session model do not
  count), an empty name, or more than one filter exits with
  code 2. Works on `.jsonl` logs and `.db` stores, done
  (v0.124.0).
- Trace template type/model/tool query filters: `?type=` /
  `?model=` / `?tool=` on the
  `blackbox://session/trace/{seq}` template serve that step's
  subtree within only that step type's, model's or tool's
  trace — the same exact name match and rebuilt links as the
  trace resource's `?type=` / `?model=` / `?tool=` filters,
  through the shared `filter_trace_records` after the window,
  so the node is the one the filtered
  `blackbox://session/trace` resource carries for the step and
  the template and the resource always agree. At most one of
  the three filters may be given, since each names one slice,
  the same rule as the trace resource. The name is checked
  against the whole session before the
  `since` / `until` / `last` window, like the trace resource,
  so a window that drops every matching step still leaves a
  known name; a step the window or the filter drops is not in
  the session. A type, model or tool the session does not
  have (the summary record is not a step, so its type and its
  session model do not count), an empty `?type=` / `?model=`
  / `?tool=`, or more than one filter is an INVALID_PARAMS
  error. Works on `.jsonl` logs and `.db` stores, done
  (v0.125.0).
- MCP trace tool type/model/tool arguments: `type` / `model`
  / `tool` on the `blackbox_trace` tool serve one step's
  record and its `before` / `after` window within only that
  step type's, model's or tool's steps — the same exact name
  match as the `blackbox://session/trace/{seq}` template's
  `?type=` / `?model=` / `?tool=` filters, through the
  shared `filter_trace_records` after the window, so
  `before` / `after` count consecutive steps within that
  slice, `total` is the slice's step count, and the result
  names the slice under its filter kind. At most one of the
  three arguments may be given, since each names one slice,
  the same rule as the template. The name is checked against
  the whole session before the `since` / `until` / `last`
  window, like the template, so a window that drops every
  matching step still leaves a known name; a step the window
  or the filter drops is not in the session. A type, model
  or tool the session does not have (the summary record is
  not a step, so its type and its session model do not
  count), an empty name, more than one filter, or a wrongly
  typed argument is an INVALID_PARAMS error. Works on
  `.jsonl` logs and `.db` stores, done (v0.126.0).
- Record template type/model/tool query filters: `?type=` /
  `?model=` / `?tool=` on the
  `blackbox://session/record/{seq}` template serve one step's
  record and its `before` / `after` window within only that
  step type's, model's or tool's steps — the same exact name
  match as the `blackbox_trace` tool's `type` / `model` /
  `tool` arguments, through the shared
  `filter_trace_records` after the window, so a filtered read
  returns the same window dict the tool returns (even with no
  `?before=` / `?after=`), `before` / `after` count
  consecutive steps within that slice, `total` is the
  slice's step count, and the result names the slice under
  its filter kind. At most one of the three filters may be
  given, since each names one slice, the same rule as the
  tool. The name is checked against the whole session before
  the `since` / `until` / `last` window, like the tool, so a
  window that drops every matching step still leaves a known
  name; a step the window or the filter drops — including
  the summary and checkpoint records, which a filtered read
  never serves — is not in the session. A type, model or
  tool the session does not have (the summary record is not
  a step, so its type and its session model do not count),
  an empty `?type=` / `?model=` / `?tool=`, or more than one
  filter is an INVALID_PARAMS error. Works on `.jsonl` logs
  and `.db` stores, done (v0.127.0).
- Transcript template type/model/tool query filters: `?type=` /
  `?model=` / `?tool=` on the
  `blackbox://session/transcript/{seq}` template serve one
  step's line and its `before` / `after` window within only
  that step type's, model's or tool's steps — the same exact
  name match as the record/{seq} template's filters, through
  the shared `filter_trace_records` after the window, so a
  filtered read returns the window dict (even with no
  `?before=` / `?after=`), `before` / `after` count
  consecutive steps within that slice, `total` is the
  slice's step count, and the result names the slice under
  its filter kind. At most one of the three filters may be
  given, since each names one slice, the same rule as the
  record template. The name is checked against the whole
  session before the `since` / `until` / `last` window, like
  the record template, so a window that drops every matching
  step still leaves a known name; a step the window or the
  filter drops — including the summary and checkpoint
  records, which a filtered read never serves — is not in
  the session. A type, model or tool the session does not
  have (the summary record is not a step, so its type and
  its session model do not count), an empty `?type=` /
  `?model=` / `?tool=`, or more than one filter is an
  INVALID_PARAMS error. Works on `.jsonl` logs and `.db`
  stores, done (v0.128.0).
- MCP transcript tool type/model/tool arguments: `type` /
  `model` / `tool` on the `blackbox_transcript` tool serve
  one step's line and its `before` / `after` window within
  only that step type's, model's or tool's steps — the same
  exact name match as the
  `blackbox://session/transcript/{seq}` template's
  `?type=` / `?model=` / `?tool=` filters, through the
  shared `filter_trace_records` after the window, so
  `before` / `after` count consecutive steps within that
  slice, `total` is the slice's step count, and the result
  names the slice under its filter kind. At most one of the
  three arguments may be given, since each names one slice,
  the same rule as the template. The name is checked against
  the whole session before the `since` / `until` / `last`
  window, like the template, so a window that drops every
  matching step still leaves a known name; a step the window
  or the filter drops — including the summary and checkpoint
  records, which a filtered read never serves — is not in
  the session. A type, model or tool the session does not
  have (the summary record is not a step, so its type and
  its session model do not count), an empty name, more than
  one filter, or a wrongly typed argument is an
  INVALID_PARAMS error. Works on `.jsonl` logs and `.db`
  stores, done (v0.129.0).
- Span template type/model/tool query filters: `?type=` /
  `?model=` / `?tool=` on the
  `blackbox://session/span/{seq}` template serve one step's
  span and its `before` / `after` window within only that
  step type's, model's or tool's steps — the same exact name
  match as the record/{seq} and transcript/{seq} templates'
  filters, through the shared `filter_trace_records`, so a
  filtered read returns the window dict (even with no
  `?before=` / `?after=`), `before` / `after` count
  consecutive steps within that slice, `total` is the
  slice's step count, and the result names the slice under
  its filter kind; `?causal=true` combines the same way.
  The filter only selects steps: each span is still built
  by `session_span` from the whole session, so its trace
  id, end time (the next step in the log, not the next
  step in the slice) and causal parent are the unfiltered
  span's, byte for byte. At most one of the three filters
  may be given, since each names one slice; a step the
  filter drops — including the summary and checkpoint
  records, which a filtered read never serves — is not in
  the session. A type, model or tool the session does not
  have (the summary record is not a step, so its type and
  its session model do not count), an empty `?type=` /
  `?model=` / `?tool=`, or more than one filter is an
  INVALID_PARAMS error. Works on `.jsonl` logs and `.db`
  stores, done (v0.130.0).
  Next: `type` / `model` / `tool` arguments on the
  `blackbox_span` tool, so the tool serves the same slice
  the span/{seq} template now does — or the next parity
  gap the code shows.
- MCP span tool type/model/tool arguments: `type` /
  `model` / `tool` on the `blackbox_span` tool serve one
  step's span and its `before` / `after` window within
  only that step type's, model's or tool's steps — the
  same exact name match as the
  `blackbox://session/span/{seq}` template's `?type=` /
  `?model=` / `?tool=` filters, through the shared
  `filter_trace_records` after the `since` / `until` /
  `last` window, so `before` / `after` count consecutive
  steps within that slice, `total` is the slice's step
  count, and the result names the slice under its filter
  kind; `causal` combines the same way. The filter only
  selects steps: each span is still built by
  `session_span` from the windowed session, so its trace
  id, end time (the next step in the log, not the next
  step in the slice) and causal parent are the unfiltered
  span's, byte for byte, and the tool agrees with the
  template. At most one of the three arguments may be
  given, since each names one slice. The name is checked
  against the whole session before the `since` / `until` /
  `last` window, like the template, so a window that drops
  every matching step still leaves a known name; a step
  the window or the filter drops — including the summary
  and checkpoint records, which a filtered read never
  serves — is not in the session. A type, model or tool
  the session does not have (the summary record is not a
  step, so its type and its session model do not count),
  an empty name, more than one filter, or a wrongly typed
  argument is an INVALID_PARAMS error. Works on `.jsonl`
  logs and `.db` stores, done (v0.131.0).
  Next: `--type` / `--model` / `--tool` flags on the
  `blackbox span` CLI command, so the command serves the
  same slice the span tool and template now do — or the
  next parity gap the code shows.
- Span CLI type/model/tool filters: `--type` / `--model` /
  `--tool` on the `blackbox span` CLI command serve one
  step's span and its `--before` / `--after` window within
  only that step type's, model's or tool's steps — the
  same exact name match as the `blackbox_span` tool's
  `type` / `model` / `tool` arguments and the
  `blackbox://session/span/{seq}` template's `?type=` /
  `?model=` / `?tool=` filters, through the shared
  `span_window` (now taking the three filters) and
  `filter_trace_records` after the `--since` / `--until` /
  `--last` window, so `--before` / `--after` count
  consecutive steps within that slice, `total` is the
  slice's step count, and the `--json` window names the
  slice under its filter kind (a filtered read prints the
  window dict even with no `--before` / `--after`, like
  the tool and the template); `--causal` combines the
  same way. The filter only selects steps: each span is
  still built by `session_span` from the windowed
  session, so its trace id, end time (the next step in
  the log, not the next step in the slice) and causal
  parent are the unfiltered span's, byte for byte, and
  the command agrees with the tool and the template. At
  most one of the three flags may be given, since each
  names one slice. The name is checked against the whole
  session before the `--since` / `--until` / `--last`
  window, like the tool and the template, so a window
  that drops every matching step still leaves a known
  name; a step the window or the filter drops —
  including the summary and checkpoint records, which a
  filtered read never serves — is not in the session. A
  type, model or tool the session does not have (the
  summary record is not a step, so its type and its
  session model do not count), an empty name, or more
  than one filter is an error, exit code 2. Works on
  `.jsonl` logs and `.db` stores, done (v0.132.0).
  Next: `--type` / `--model` / `--tool` flags on the
  `blackbox transcript` CLI command, so the command
  serves the same slice the transcript tool and template
  now do — or the next parity gap the code shows.
- Transcript CLI type/model/tool filters: `--type` /
  `--model` / `--tool` on the `blackbox transcript` CLI
  command serve one step's transcript line and its
  `--before` / `--after` window within only that step
  type's, model's or tool's steps — the same exact name
  match as the `blackbox_transcript` tool's `type` /
  `model` / `tool` arguments and the
  `blackbox://session/transcript/{seq}` template's
  `?type=` / `?model=` / `?tool=` filters, through the
  shared `transcript_window` (now taking the three
  filters) and `filter_trace_records` after the
  `--since` / `--until` / `--last` window, so
  `--before` / `--after` count consecutive steps within
  that slice, `total` is the slice's step count, and
  the `--json` window names the slice under its filter
  kind (a filtered read prints the window dict even
  with no `--before` / `--after`, like the tool and
  the template). The filter only selects steps: each
  line is still built by `session_transcript_step`
  from the windowed session, so it is the unfiltered
  line, byte for byte, and the command agrees with
  the tool and the template. At most one of the three
  flags may be given, since each names one slice. The
  name is checked against the whole session before
  the `--since` / `--until` / `--last` window, like
  the tool and the template, so a window that drops
  every matching step still leaves a known name; a
  step the window or the filter drops — including
  the summary and checkpoint records, which a
  filtered read never serves — is not in the
  session. A type, model or tool the session does
  not have (the summary record is not a step, so
  its type and its session model do not count), an
  empty name, or more than one filter is an error,
  exit code 2. Works on `.jsonl` logs and `.db`
  stores, done (v0.133.0).
  Next: `--type` / `--model` / `--tool` flags on the
  `blackbox show` CLI command, so the command serves
  the same slice the record template and the
  `blackbox_trace` tool now do — or the next parity
  gap the code shows.
- Show CLI type/model/tool filters: `--type` / `--model` /
  `--tool` on the `blackbox show` CLI command serve one
  step's raw record and its `--before` / `--after` window
  within only that step type's, model's or tool's steps —
  the same exact name match as the
  `blackbox://session/record/{seq}` template's `?type=` /
  `?model=` / `?tool=` filters, through the shared
  `show_window` (now taking the three filters) and
  `filter_trace_records` after the `--since` / `--until` /
  `--last` window, so `--before` / `--after` count
  consecutive steps within that slice, `total` is the
  slice's step count, and the `--json` window names the
  slice under its filter kind (a filtered read prints the
  window dict even with no `--before` / `--after`, like
  the template). The filter only selects steps: each
  record is still the unfiltered raw record, hash chain
  included, byte for byte, and the command agrees with
  the template. At most one of the three flags may be
  given, since each names one slice. The name is checked
  against the whole session before the `--since` /
  `--until` / `--last` window, like the template, so a
  window that drops every matching step still leaves a
  known name; a step the window or the filter drops —
  including the summary and checkpoint records, which a
  filtered read never serves (the unfiltered command
  still shows them) — is not in the session. A type,
  model or tool the session does not have (the summary
  record is not a step, so its type and its session
  model do not count), an empty name, or more than one
  filter is an error, exit code 2. Works on `.jsonl`
  logs and `.db` stores, done (v0.134.0).
- MCP show tool: `blackbox_show` returns one step's raw
  record and its `before` / `after` window as JSON — the
  same window dict `blackbox show --json` prints and the
  `blackbox://session/record/{seq}` template serves,
  through the shared `show_window`, so the tool, the
  command and the template always agree, field for field,
  and a client no longer has to read the record template
  to see one step. It takes the same `since` / `until` /
  `last` window and `type` / `model` / `tool` slice
  arguments the span and transcript tools take, with the
  same exact name match, the name checked against the
  whole session before the window, `total` the slice's
  step count and the result naming the slice; at most one
  filter, and a type, model or tool the session does not
  have (the summary record is not a step, so its type and
  its session model do not count), an empty name, or more
  than one filter is an INVALID_PARAMS error. Unfiltered,
  the window is over all records, so the summary and
  checkpoint records can be shown too, like the command;
  a filtered read never serves them. A missing or
  non-integer `seq`, a step the session does not have, a
  negative `before` / `after`, a window over 100 records,
  a bad bound, a reversed window, `last` combined with
  `since` / `until`, or a wrongly typed argument is an
  INVALID_PARAMS error, the tool-call analogue of the
  CLI's exit code 2. Works on `.jsonl` logs and `.db`
  stores, done (v0.135.0).
- MCP watch tool: `blackbox_watch` returns the records
  recorded after a given `afterSeq` as JSON — one poll of
  `blackbox watch`, through the shared `watch_since` in
  `watch.py` and the same `_matches_filter` the tail prints
  by, so a poll and the command always agree on which steps
  pass, and a client can follow a live session without
  holding a tail open. With no `afterSeq` the whole log is
  polled from the start; at most `limit` records come back
  (default and maximum 100) in log order, with the match
  count, whether more were left over, the log's latest seq
  and `next_after_seq`, the cursor to poll from next — the
  last returned record's seq when matched records were left
  over, otherwise past every non-summary record scanned,
  filtered out or not, but never past the summary record,
  whose seq a resumed log reuses for its next step, so
  polling again returns the summary until the log resumes
  and then the step that took its place; a cursor past the
  end returns nothing and is handed back unchanged. The
  same `type` (a list, like the repeatable `--type`) /
  `model` / `tool` / `errorsOnly` / `minTokens` / `minCost`
  filters as the tail, combining with AND, model and tool
  matched case-insensitively and a plain int token count or
  an unknown model never matching `minCost`; the summary is
  returned only when `type` lists `summary`, or with no
  filter at all, like the tail. A type, model or tool the
  session does not have yet is an empty poll, not an error
  — it may be recorded later, which is the point of polling
  — unlike the slice tools. An `afterSeq` that is not an
  integer of -1 or more, a `limit` outside 1 to 100, an
  empty or wrongly typed `type` list, or a wrongly typed
  argument is an INVALID_PARAMS error, the tool-call
  analogue of the CLI's exit code 2. Works on `.jsonl` logs
  and `.db` stores, done (v0.136.0).
- MCP watch time window: `since` / `until` / `last` on the
  `blackbox_watch` tool, the time-window filters `blackbox
  watch` already takes, through the shared `watch_since` —
  `since` / `until` ISO 8601 timestamps with a timezone
  keeping the closed window [since, until], parsed the way
  `blackbox record --ts` parses one and normalised to UTC,
  `last` a duration like `10m` keeping the steps from the
  last that long, a lower bound fixed when the poll runs —
  so a poll can be narrowed to a window as well as a cursor,
  combining with `afterSeq`, `limit` and the other filters
  with AND, the cursor still advancing past the filtered-out
  tail and never past the summary, which under a window is
  kept only when `type` lists `summary` and its timestamp
  falls in the window, like the tail. A bad bound, a reversed
  window, `last` combined with `since` / `until`, a `last`
  that is not a duration, or a wrongly typed argument is an
  INVALID_PARAMS error, the tool-call analogue of the CLI's
  exit code 2. Works on `.jsonl` logs and `.db` stores, done
  (v0.137.0).
- MCP watch resource: `blackbox://session/watch` serves one
  poll as JSON — the same dict the `blackbox_watch` tool
  returns, through the shared `watch_since`, so the resource,
  the tool and the `blackbox watch` tail always agree. The
  cursor and filters ride in the query string with snake_case
  names, like `?keep_days=` on the retention resource:
  `?after_seq=` (default -1, the whole log), `?limit=` (1 to
  100), repeatable `?type=`, `?model=`, `?tool=`,
  `?errors_only=true/false`, `?min_tokens=`, `?min_cost=` and
  the `?since=` / `?until=` / `?last=` window, combining with
  AND; `next_after_seq` never advances past the summary, the
  summary is kept only when `?type=` lists it or with no filter
  at all, and a type, model or tool not recorded yet is an
  empty poll, not an error. A bad cursor, limit or filter
  value, an empty `?type=` / `?model=` / `?tool=`, a
  non-finite `?min_cost=`, a bad bound, a reversed window, or
  `?last=` combined with `?since=` / `?until=` is an
  INVALID_PARAMS error, the resource-read analogue of the
  CLI's exit code 2. Works on `.jsonl` logs and `.db` stores,
  done (v0.138.0).
- MCP summarize_watch prompt: a tenth prompt template over
  one poll of the session — the records after an `after_seq`
  cursor (default -1), at most `limit` (1 to 100) of them,
  with the match count, `has_more`, the latest seq and
  `next_after_seq`, through the shared `watch_since`, so the
  prompt, the `blackbox_watch` tool, the
  `blackbox://session/watch` resource and the `blackbox
  watch` tail always agree. The same filters as the tool
  ride as prompt arguments, combining with AND: `type` (one
  name or a list), `model`, `tool`, `errors_only`,
  `min_tokens`, `min_cost`, and the `since` / `until` /
  `last` window. The prompt says it covers only one bounded
  poll, an empty poll is not an error, and the cursor never
  advances past the summary. A bad cursor or limit, an empty
  or wrongly typed filter, a non-finite `min_cost`, a bad
  bound, a reversed window, or `last` combined with `since`
  / `until` is an INVALID_PARAMS error. Done (v0.139.0).
- MCP summarize_query prompt: an eleventh prompt template over
  the steps matching a query — the same filter the
  `blackbox_query` tool returns and `blackbox query` prints,
  through the shared `query_records`, so the prompt, the tool
  and the command always agree on the matches and on the
  footer (match count, token total, priced cost total,
  unpriced count). The same filters as the tool ride as prompt
  arguments, combining with AND: `type` (one name or a list;
  the summary is included only when `summary` is listed),
  `model`, `tool`, `errors_only`, `min_tokens`, `min_cost`
  (an unpriced call never matches), and the `since` / `until`
  / `last` window. The prompt says it covers only the matching
  steps, and an empty match — including a type, model or tool
  the session does not have — is not an error. An empty or
  wrongly typed filter, a non-finite `min_cost`, a bad bound,
  a reversed window, or `last` combined with `since` /
  `until` is an INVALID_PARAMS error. Done (v0.140.0).
- MCP summarize_verify prompt: a twelfth prompt template over
  the session's hash-chain verification — intact, or the first
  broken record and why — through the shared `verify`, so the
  prompt, the `blackbox_verify` tool and `blackbox verify`
  always agree, headline (including the compacted-log suffix)
  and full result (`ok`, `records`, `first_bad_seq`, `error`,
  `compacted`, `checkpoint_hash`). No arguments: the whole log
  is verified, and any argument is an INVALID_PARAMS error.
  The prompt says what verification replays (seq as position,
  `prev_hash` linkage, the recomputed hash, the summary's
  event count, torn lines), that records after
  `first_bad_seq` were not cleared, that no summary still
  verifies (never closed cleanly is not tampering), that an
  empty log verifies with zero records, and that a
  checkpoint's removed records cannot be re-verified. It
  carries the result only, no transcript, so it works on a
  log too broken to replay; a tampered or torn log is a FAIL
  in the prompt, not a prompt error. Works on `.jsonl` logs
  and `.db` stores, done (v0.141.0).
- MCP summarize_replay prompt: a thirteenth prompt template
  over the session transcript — what the agent did, in order
  — through the shared `format_record` transcript, so the
  prompt, the `blackbox_replay` tool and `blackbox replay`
  always agree. Optional `since` / `until` / `last` narrow
  the transcript to one window, the same window as
  `blackbox replay`, with the summary line still totalling
  the whole log. The prompt says to read the transcript as
  the record (no invented steps or outcome), that long
  lines are truncated and secrets redacted, that no summary
  line means the run never closed cleanly, that a checkpoint
  line means earlier records were compacted away, and that
  an empty transcript means no steps yet, not an error. It
  carries the transcript only, no verification result. A bad
  bound, a reversed window, `last` combined with `since` /
  `until`, or a wrongly typed argument is an INVALID_PARAMS
  error. Works on `.jsonl` logs and `.db` stores, done
  (v0.142.0).
- MCP summarize_span prompt: a fourteenth prompt template
  over one step as an OTLP span, or a bounded window of
  consecutive spans around it — the same window dict the
  `blackbox_span` tool returns and `blackbox span` prints,
  through the shared `span_window`, so the prompt, the tool,
  the command and the `blackbox://session/span/{seq}`
  template always agree. Required `seq`, optional `before` /
  `after` (window at most 100), at most one of `type` /
  `model` / `tool` reading the window within only that
  slice's steps (exact match, name checked against the whole
  session before the time window, `total` the slice's step
  count), optional `since` / `until` / `last`, and `causal`
  for parents from the causal trace reconstruction instead
  of the hash chain. The prompt says the span name is the
  step kind alone, the spanId is the step number, an
  unpriced call carries no cost, the duration is the gap to
  the next recorded step (not measured execution time), a
  chain parent is not causation, summary/checkpoint records
  have no span, and it covers only the bounded window. A
  missing or non-integer `seq`, a step the session does not
  have, a negative `before` / `after`, a window over 100, a
  type, model or tool the session does not have, more than
  one slice filter, a bad bound, a reversed window, `last`
  combined with `since` / `until`, or a wrongly typed
  argument is an INVALID_PARAMS error. Works on `.jsonl`
  logs and `.db` stores, done (v0.143.0).
- MCP summarize_show prompt: a fifteenth prompt template
  over one step's raw record, or a bounded window of
  consecutive records around it — the same window dict the
  `blackbox_show` tool returns and `blackbox show` prints,
  through the shared `show_window`, so the prompt, the tool,
  the command and the `blackbox://session/record/{seq}`
  template always agree. Required `seq`, optional `before` /
  `after` (window at most 100), at most one of `type` /
  `model` / `tool` reading the window within only that
  slice's steps (exact match, name checked against the whole
  session before the time window, `total` the slice's step
  count), and optional `since` / `until` / `last`. The
  prompt says each record is the raw record as written, so
  long payloads are not truncated but secrets were redacted
  before writing (a redacted value is gone, not hidden),
  tokens carry no cost in a raw record (never a guessed
  number), `prev_hash` is the chain, not a causal parent,
  and seeing a hash does not prove the chain is intact — it
  carries the window only, no verification result.
  Unfiltered, the summary and checkpoint records can be
  shown too; a slice never serves them, and it covers only
  the bounded window. A missing or non-integer `seq`, a
  record the session does not have, a negative `before` /
  `after`, a window over 100, a type, model or tool the
  session does not have, more than one slice filter, a bad
  bound, a reversed window, `last` combined with `since` /
  `until`, or a wrongly typed argument is an INVALID_PARAMS
  error. Works on `.jsonl` logs and `.db` stores, done
  (v0.144.0).
- MCP summarize_transcript prompt: a sixteenth prompt
  template over one step's formatted transcript line, or a
  bounded window of consecutive lines around it — the same
  window dict the `blackbox_transcript` tool returns and
  `blackbox transcript` prints, through the shared
  `transcript_window`, so the prompt, the tool, the command
  and the `blackbox://session/transcript/{seq}` template
  always agree. Required `seq`, optional `before` / `after`
  (window at most 100), at most one of `type` / `model` /
  `tool` reading the window within only that slice's steps
  (exact match, name checked against the whole session
  before the time window, `total` the slice's step count),
  and optional `since` / `until` / `last`. The prompt says
  each line is the formatted transcript line, not the raw
  record, so long payloads are truncated and secrets were
  redacted before writing (never guess what was cut or
  redacted; `summarize_show` has the raw record), a line
  carries no hash and no cost (never a guessed number), and
  seeing a line does not prove the chain is intact — it
  carries the window only, no verification result. The
  summary and checkpoint records have no transcript line,
  and it covers only the bounded window. A missing or
  non-integer `seq`, a step the session does not have, a
  negative `before` / `after`, a window over 100, a type,
  model or tool the session does not have, more than one
  slice filter, a bad bound, a reversed window, `last`
  combined with `since` / `until`, or a wrongly typed
  argument is an INVALID_PARAMS error. Works on `.jsonl`
  logs and `.db` stores, done (v0.145.0).
- MCP replay time window: `since` / `until` / `last` on the
  `blackbox_replay` tool, the time-window filters `blackbox
  replay` already takes and the last report tool still
  lacking them — through the shared `_transcript` over
  `_window_records`, so the tool, the command, the
  `blackbox://session` resource and the `summarize_replay`
  prompt always agree: `since` / `until` ISO 8601 timestamps
  with a timezone keeping the closed window [since, until],
  `last` a duration like `10m` keeping the steps from the
  last that long; the summary and checkpoint records are kept
  untouched, so the transcript still ends with the whole
  log's totals, and an empty window is an empty transcript,
  not an error. A bad bound, a reversed window, `last`
  combined with `since` / `until`, or a wrongly typed
  argument is an INVALID_PARAMS error, the tool-call analogue
  of the CLI's exit code 2. Works on `.jsonl` logs and `.db`
  stores, done (v0.146.0).
- MCP span template time window: `?since=` / `?until=` /
  `?last=` on the `blackbox://session/span/{seq}` resource
  template, the time-window filters `blackbox span`, the
  `blackbox_span` tool, the `summarize_span` prompt and the
  record/transcript templates already take and the last
  step template still lacking them — through the shared
  `span_window` over `_window_records`, so the template, the
  tool, the command and the prompt always agree: `since` /
  `until` ISO 8601 timestamps with a timezone keeping the
  closed window [since, until], `last` a duration like `10m`
  keeping the steps from the last that long; a step the
  window dropped is not in the session, a time window with
  no `?before=` / `?after=` returns the window dict like the
  record template, and with `?type=` / `?model=` / `?tool=`
  the slice is read after the window with the name checked
  against the whole session first, so a window that drops
  every matching step still leaves a known name. A bad
  bound, a reversed window, or `?last=` combined with
  `?since=` / `?until=` is an INVALID_PARAMS error, the
  resource-read analogue of the CLI's exit code 2. Works on
  `.jsonl` logs and `.db` stores, done (v0.147.0).
- MCP analyze_session prompt time window: `since` / `until` /
  `last` on the `analyze_session` prompt, the time-window
  filters every other transcript-carrying prompt already takes
  and the first prompt still lacking them — through the shared
  `_transcript` over `_window_records`, so the prompt, the
  `blackbox_replay` tool, `blackbox replay` and the
  `summarize_replay` prompt always agree: `since` / `until`
  ISO 8601 timestamps with a timezone keeping the closed
  window [since, until], `last` a duration like `10m` keeping
  the steps from the last that long, combining with the
  optional `focus` argument; the summary and checkpoint
  records are kept untouched, so the transcript still ends
  with the whole log's totals, the chain-verification result
  still covers the whole log (narrowing the analysis never
  narrows the chain check), and an empty window is an empty
  analysis, not an error. A bad bound, a reversed window,
  `last` combined with `since` / `until`, or a wrongly typed
  argument is an INVALID_PARAMS error, the prompt-call
  analogue of the CLI's exit code 2. Works on `.jsonl` logs
  and `.db` stores, done (v0.148.0).
- MCP summarize_metrics prompt: a seventeenth prompt
  template over the session's OTLP metrics — per-model
  calls, input/output tokens, latency and cost where
  priced, and per-tool calls — the same dict `blackbox
  metrics` exports and the first report with no prompt yet,
  through the shared `export_otlp_metrics`, so the prompt
  and the command always agree. Optional `since` / `until`
  / `last`, the same window as `blackbox metrics`: closed
  [since, until] bounds or a duration like `10m`, latency
  measured between the kept steps, and an empty window is
  an empty metrics list, not an error. The prompt says a
  signal with no data points is absent, not zero, a plain
  int token count or an unknown model is never priced
  (never a guessed number), latency is the gap to the next
  recorded step, not a measured execution time, and the
  summary and checkpoint records contribute no counts; it
  carries the metrics only, no transcript and no
  verification result. A bad bound, a reversed window,
  `last` combined with `since` / `until`, or a wrongly
  typed argument is an INVALID_PARAMS error, the
  prompt-call analogue of the CLI's exit code 2. Works on
  `.jsonl` logs and `.db` stores, done (v0.149.0).
- MCP summarize_otel prompt: an eighteenth prompt
  template over the session's OTLP span export — one span
  per step in a single trace, with model/tool/token
  attributes — the same dict `blackbox otel` exports,
  through the shared `export_otlp`, so the prompt and the
  command always agree. Optional `since` / `until` /
  `last`, the same window as `blackbox otel`: closed
  [since, until] bounds or a duration like `10m`, the last
  kept step still running to the summary timestamp, and an
  empty window is an empty spans list, not an error;
  optional `causal` takes span parents from the causal
  trace reconstruction instead of the hash chain. The
  prompt says a span id is its record's hash prefix
  (blackbox.seq is the step number), a chain parent is not
  causation, causal links are inferred from step order, a
  span's duration is the gap to the next recorded step,
  not a measured execution time, each span carries its
  step's full payload redacted before recording, and the
  summary and checkpoint records are not spans; it carries
  the span export only, no transcript and no verification
  result. A bad bound, a reversed window, `last` combined
  with `since` / `until`, or a wrongly typed argument
  (including a non-boolean `causal`) is an INVALID_PARAMS
  error, the prompt-call analogue of the CLI's exit code
  2. Works on `.jsonl` logs and `.db` stores, done
  (v0.150.0).
- MCP summarize_tail_sample prompt: a nineteenth prompt
  template over the session's tail-sampled OTLP export —
  only the spans the tail decision keeps, with the
  decision recorded alongside — the same dict `blackbox
  tail-sample` exports, through the shared
  `export_tail_sampled_otlp`, so the prompt and the
  command always agree, at keep rate 0.5 with seed 0
  (like `summarize_sampling`) so the choice is
  reproducible rather than the CLI's random default seed.
  Optional `since` / `until` / `last`, the same window as
  `blackbox tail-sample`: closed [since, until] bounds or
  a duration like `10m`, triggers judged on the windowed
  steps only, the last kept step still running to the
  summary timestamp, and an empty window is an empty
  spans list, not an error; optional `causal` pulls in a
  kept span's causal ancestors (counted as
  `causal_ancestors_kept`) and takes span parents from
  the causal trace reconstruction instead of the hash
  chain. The prompt says sampled-out spans are absent
  from the export but still in the log (never judge the
  whole run from the kept spans alone when sampled),
  kept spans keep their original ids (blackbox.seq is the
  step number), a chain parent is not causation and a
  kept span whose parent was sampled out is marked
  `blackbox.parent_sampled_out` and counted in
  `parent_gaps`, causal links are inferred from step
  order, a span's duration is the gap to the next kept
  step (which may span sampled-out steps), each span
  carries its step's full payload redacted before
  recording, and the summary and checkpoint records are
  not spans; it carries the tail-sampled export only, no
  transcript and no verification result. A bad bound, a
  reversed window, `last` combined with `since` /
  `until`, or a wrongly typed argument (including a
  non-boolean `causal`) is an INVALID_PARAMS error, the
  prompt-call analogue of the CLI's exit code 2. Works on
  `.jsonl` logs and `.db` stores, done (v0.151.0).
- MCP summarize_tail_sample decision parameters: the
  prompt takes optional `keep_rate` / `seed` /
  `slow_ms` / `max_cost_usd` arguments — the same
  decision parameters as `blackbox tail-sample
  --keep-rate / --seed / --slow-ms / --max-cost-usd`,
  through the shared `export_tail_sampled_otlp` —
  instead of hardcoding keep rate 0.5 / seed 0 and the
  default thresholds. Defaults are unchanged (keep
  rate 0.5, seed 0 so the choice is reproducible
  rather than the CLI's random default, slow_ms 5000,
  max_cost_usd 1.0), and the prompt names the
  effective parameters, since the decision dict
  records the keep rate but not the seed or
  thresholds. A `keep_rate` outside (0, 1], a
  non-integer `seed`, or a wrongly typed or
  non-finite parameter is an INVALID_PARAMS error,
  the prompt-call analogue of the CLI's exit code 2.
  Works on `.jsonl` logs and `.db` stores, done
  (v0.152.0).
- MCP summarize_sampling decision parameters: the
  prompt takes optional `keep_rate` / `seed` /
  `slow_ms` / `max_cost_usd` arguments — the same
  decision parameters as `blackbox tail-sample
  --keep-rate / --seed / --slow-ms / --max-cost-usd`
  and the `summarize_tail_sample` prompt, through the
  shared `tail_sample_records` in `_sampling_lines` —
  instead of hardcoding keep rate 0.5 / seed 0 and the
  default thresholds. Defaults are unchanged (keep
  rate 0.5, seed 0 so the choice is reproducible
  rather than the CLI's random default, slow_ms 5000,
  max_cost_usd 1.0), the prompt names the effective
  parameters, and the decision lines name the
  effective keep rate, seed and thresholds. A
  `keep_rate` outside (0, 1] (rejected even on an
  empty session, which never reaches the decision), a
  non-integer `seed`, or a wrongly typed or
  non-finite parameter is an INVALID_PARAMS error,
  the prompt-call analogue of the CLI's exit code 2.
  Works on `.jsonl` logs and `.db` stores, done
  (v0.153.0).
- MCP OTLP prompt `service_name` parity: the
  `summarize_metrics`, `summarize_otel` and
  `summarize_tail_sample` prompts take an optional
  `service_name` argument — the same resource
  `service.name` as `blackbox metrics / otel /
  tail-sample --service-name`, through the shared
  `export_otlp_metrics` / `export_otlp` /
  `export_tail_sampled_otlp` — instead of always
  exporting under the default name. The default is
  unchanged (`blackbox`), so an unparameterised
  prompt agrees with the command byte for byte, and
  a named one lands in the export's resource
  attributes, where a quoted summary can see it. An
  empty or wrongly typed `service_name` is an
  INVALID_PARAMS error, the prompt-call analogue of
  the CLI's exit code 2. Works on `.jsonl` logs and
  `.db` stores, done (v0.154.0).
- MCP OTLP metrics resource: a tenth resource,
  `blackbox://session/metrics`, serves the session's
  OTLP metrics export as JSON — per-model calls,
  input/output tokens, latency and USD cost where
  priced, and per-tool calls — the same dict
  `blackbox metrics` exports and the
  `summarize_metrics` prompt summarises, through the
  shared `export_otlp_metrics`, so the resource, the
  prompt and the CLI always agree; the first OTLP
  export with no resource yet. `?service_name=`
  names the resource `service.name` (default
  `blackbox`, like `--service-name` and the
  prompt's `service_name` argument), and the same
  `--since` / `--until` / `--last` window as
  `blackbox metrics` rides in the query string,
  latency measured between the kept steps; an empty
  window is an empty metrics list, not an error,
  and a signal with no data points is absent, not
  zero. An empty `?service_name=`, a bad bound, a
  reversed window, or `?last=` combined with
  `?since=` / `?until=` is an error. Works on
  `.jsonl` logs and `.db` stores, done (v0.155.0).
- MCP OTLP span resource: an eleventh resource,
  `blackbox://session/otel`, serves the session's
  OTLP span export as JSON — one span per step,
  trace/span ids from the hash chain, a USD cost
  attribute on a priced model_call, never a guessed
  number — the same dict `blackbox otel` exports and
  the `summarize_otel` prompt summarises, through
  the shared `export_otlp`, so the resource, the
  prompt and the CLI always agree; the span export
  joins the metrics export (v0.155.0) as a resource.
  `?service_name=` names the resource `service.name`
  (default `blackbox`, like `--service-name` and the
  prompt's `service_name` argument), `?causal=true`
  takes span parents from the causal trace
  reconstruction instead of the hash chain, like
  `--causal` and the prompt's `causal` argument, and
  the same `--since` / `--until` / `--last` window
  as `blackbox otel` rides in the query string; an
  empty window is an empty span list, not an error.
  An empty `?service_name=`, a `?causal=` that is
  not true/false, a bad bound, a reversed window,
  or `?last=` combined with `?since=` / `?until=`
  is an error. Works on `.jsonl` logs and `.db`
  stores, done (v0.156.0).
- MCP tail-sample resource: a twelfth resource,
  `blackbox://session/tail-sample`, serves the
  session's tail-sampled OTLP span export as JSON
  — only the spans the tail decision keeps, with
  the `tail_sampling` decision recorded alongside
  — the same dict `blackbox tail-sample` exports
  and the `summarize_tail_sample` prompt
  summarises, through the shared
  `export_tail_sampled_otlp`, so the resource, the
  prompt and the CLI always agree; the last OTLP
  export joins the metrics (v0.155.0) and span
  (v0.156.0) resources. `?service_name=` names the
  resource `service.name` (default `blackbox`,
  like `--service-name`), `?keep_rate=` (default
  0.5), `?seed=` (default 0, reproducible like the
  prompt rather than the CLI's random default),
  `?slow_ms=` (default 5000) and
  `?max_cost_usd=` (default 1.0) are the decision
  parameters, `?causal=true` pulls in causal
  ancestors and takes parents from the causal
  trace reconstruction, and the same `--since` /
  `--until` / `--last` window as
  `blackbox tail-sample` rides in the query
  string, judged before the tail decision; an
  empty window is an empty span list with a
  zeroed decision, not an error. An empty
  `?service_name=`, a `?causal=` that is not
  true/false, a `?keep_rate=` outside (0, 1], a
  `?seed=` that is not an integer, a decision
  parameter that is not a finite number, a bad
  bound, a reversed window, or `?last=` combined
  with `?since=` / `?until=` is an error. Works on
  `.jsonl` logs and `.db` stores, done (v0.157.0).
- MCP tail-sample tool: `blackbox_tail_sample`
  returns the session's tail-sampled OTLP span
  export as JSON — only the spans the tail
  decision keeps, with the `tail_sampling`
  decision recorded alongside — the same dict
  `blackbox tail-sample` exports, the
  `blackbox://session/tail-sample` resource
  (v0.157.0) serves and the
  `summarize_tail_sample` prompt summarises,
  through the shared `export_tail_sampled_otlp`,
  so the tool, the resource, the prompt and the
  CLI always agree. `serviceName` (default
  `blackbox`), `keepRate` (default 0.5), `seed`
  (default 0, reproducible like the prompt and
  the resource rather than the CLI's random
  default), `slowMs` (default 5000) and
  `maxCostUsd` (default 1.0) are the decision
  parameters under the tool wire names,
  `causal` pulls in causal ancestors and takes
  parents from the causal trace reconstruction,
  and the same `--since` / `--until` / `--last`
  window as `blackbox tail-sample` narrows the
  session before the tail decision; an empty
  window is an empty span list with a zeroed
  decision, not an error. An empty
  `serviceName`, a `keepRate` outside (0, 1], a
  non-integer `seed`, a decision parameter that
  is not a finite number, a bad bound, a
  reversed window, or `last` combined with
  `since` / `until` is an error. Works on
  `.jsonl` logs and `.db` stores, done
  (v0.158.0).
- MCP metrics tool: `blackbox_metrics` returns
  the session's OTLP metrics export as JSON —
  per-model calls, input/output tokens, latency
  and USD cost where priced, and per-tool calls
  — the same dict `blackbox metrics` exports,
  the `blackbox://session/metrics` resource
  (v0.155.0) serves and the `summarize_metrics`
  prompt summarises, through the shared
  `export_otlp_metrics`, so the tool, the
  resource, the prompt and the CLI always agree;
  the seventeenth tool, joining
  `blackbox_tail_sample` (v0.158.0) over the
  OTLP exports. `serviceName` (default
  `blackbox`) names the resource `service.name`
  under the tool wire name, and the same
  `--since` / `--until` / `--last` window as
  `blackbox metrics` narrows the session before
  the metrics are computed, latency measured
  between the kept steps; an empty window is an
  empty metrics list, not an error, and a signal
  with no data points is absent, not zero. An
  empty `serviceName`, a bad bound, a reversed
  window, `last` combined with `since` /
  `until`, or a wrongly typed argument is an
  error. Works on `.jsonl` logs and `.db`
  stores, done (v0.159.0).
- MCP otel tool: `blackbox_otel` returns the
  session's OTLP span export as JSON — one span
  per step in a single trace — the same dict
  `blackbox otel` exports, the
  `blackbox://session/otel` resource serves and
  the `summarize_otel` prompt summarises,
  through the shared `export_otlp`, so the tool,
  the resource, the prompt and the CLI always
  agree; the eighteenth tool, joining
  `blackbox_tail_sample` (v0.158.0) and
  `blackbox_metrics` (v0.159.0) over the OTLP
  exports, so every OTLP export now has a tool,
  a resource and a prompt. `serviceName`
  (default `blackbox`) names the resource
  `service.name` under the tool wire name,
  `causal` true takes span parents from the
  causal trace reconstruction instead of the
  hash chain, and the same `--since` / `--until`
  / `--last` window as `blackbox otel` narrows
  the session before spans are built, the last
  kept step still running to the summary
  timestamp; an empty window is an empty span
  list, not an error. An empty `serviceName`, a
  non-boolean `causal`, a bad bound, a reversed
  window, `last` combined with `since` /
  `until`, or a wrongly typed argument is an
  error. Works on `.jsonl` logs and `.db`
  stores, done (v0.160.0).
- MCP anomalies tool: `blackbox_anomalies` returns
  the session's suspicious steps as JSON — error
  results, the same tool called with identical
  arguments more than once, tool calls with no
  matching result, and steps that had a secret
  redacted before writing — the same findings the
  `summarize_anomalies` prompt (v0.7.0) lists,
  through the shared `_anomaly_findings` the
  prompt's `_anomaly_lines` now formats, so the
  tool and the prompt always agree; the nineteenth
  tool, and the first tool over a report that only
  had a prompt. Each finding carries its `kind`
  (`error_result`, `repeated_tool_call`,
  `unanswered_tool_call` or `redacted_secret`), the
  step number(s) (`seq`, or `seqs` with `count`
  and `args` for a repeated call), the tool or
  step type where the heuristic names one, and the
  prompt's readable `message`; a repeated call may
  be a legitimate retry, so these are leads, not
  verdicts. The same `--since` / `--until` /
  `--last` window as `blackbox query` and the
  prompt narrows the session before the heuristics
  run; a clean session or an empty window is an
  empty findings list, not an error. A bad bound,
  a reversed window, `last` combined with `since`
  / `until`, or a wrongly typed argument is an
  error. Works on `.jsonl` logs and `.db` stores,
  done (v0.161.0).
- MCP anomalies resource: a thirteenth resource,
  `blackbox://session/anomalies`, serves the
  session's suspicious steps as JSON — error
  results, the same tool called with identical
  arguments more than once, tool calls with no
  matching result, and steps that had a secret
  redacted before writing — the same findings the
  `blackbox_anomalies` tool (v0.161.0) returns and
  the `summarize_anomalies` prompt (v0.7.0) lists,
  through the shared `_anomaly_findings`, so the
  resource, the tool and the prompt always agree;
  the last report that had a tool and a prompt but
  no resource. Each finding carries its `kind`,
  the step number(s) and the prompt's readable
  `message`; a repeated call may be a legitimate
  retry, so these are leads, not verdicts. The
  same `--since` / `--until` / `--last` window as
  `blackbox query` rides in the query string and
  narrows the session before the heuristics run; a
  clean session or an empty window is an empty
  findings list, not an error. A bad bound, a
  reversed window, or `?last=` combined with
  `?since=` / `?until=` is an error. Works on
  `.jsonl` logs and `.db` stores, done (v0.162.0).
- MCP sampling tool: `blackbox_sampling` returns
  the session's tail-sampling decision as JSON —
  kept vs sampled-out spans, which triggers fired,
  parent gaps, the kept and sampled-out step
  numbers, and a per-model / per-type breakdown of
  the sampled-out spans — the same decision the
  `summarize_sampling` prompt lists, through the
  shared `_sampling_summary` over
  `tail_sample_records` the prompt's
  `_sampling_lines` now formats, so the tool and
  the prompt always agree; the twentieth tool, and
  the next report that only had a prompt after
  `blackbox_anomalies` (v0.161.0). `keepRate`
  (default 0.5), `seed` (default 0, so the choice
  is reproducible rather than the CLI's random
  default, like the prompt), `slowMs` (default
  5000) and `maxCostUsd` (default 1.0) are the
  decision parameters under the tool wire names,
  and the same `--since` / `--until` / `--last`
  window as `blackbox tail-sample` narrows the
  session before the decision, so the triggers are
  judged on the windowed steps only; an empty
  session or window is a zeroed decision, not an
  error, and an unpriced session costs `None`,
  never a guessed number. The decision describes
  an export only: sampled-out spans are still in
  the log. A `keepRate` outside (0, 1], a
  non-integer `seed`, a decision parameter that is
  not a finite number, a bad bound, a reversed
  window, `last` combined with `since` / `until`,
  or a wrongly typed argument is an error. Works
  on `.jsonl` logs and `.db` stores, done
  (v0.163.0).
- MCP sampling resource: a fourteenth resource,
  `blackbox://session/sampling`, serves the
  session's tail-sampling decision as JSON — kept
  vs sampled-out spans, which triggers fired,
  parent gaps, the kept and sampled-out step
  numbers, and a per-model / per-type breakdown of
  the sampled-out spans — the same decision the
  `blackbox_sampling` tool (v0.163.0) returns and
  the `summarize_sampling` prompt lists, through
  the shared `_sampling_summary`, so the resource,
  the tool and the prompt always agree; the last
  report that had a tool and a prompt but no
  resource. `?keep_rate=` (default 0.5), `?seed=`
  (default 0, so the choice is reproducible rather
  than the CLI's random default, like the prompt),
  `?slow_ms=` (default 5000) and `?max_cost_usd=`
  (default 1.0) are the decision parameters in the
  query string, and the same `--since` / `--until`
  / `--last` window as `blackbox tail-sample`
  rides there too, narrowing the session before
  the decision so the triggers are judged on the
  windowed steps only; an empty session or window
  is a zeroed decision, not an error, and an
  unpriced session costs `None`, never a guessed
  number. The decision describes an export only:
  sampled-out spans are still in the log. A
  `?keep_rate=` outside (0, 1], a `?seed=` that is
  not an integer, a decision parameter that is not
  a finite number, a bad bound, a reversed window,
  or `?last=` combined with `?since=` / `?until=`
  is an error. Works on `.jsonl` logs and `.db`
  stores, done (v0.164.0).
- MCP query resource: a fifteenth resource,
  `blackbox://session/query`, serves the steps matching a
  query as JSON — the matching raw records with the match
  count, token total, priced cost total and unpriced count
  — the same dict the `blackbox_query` tool returns and the
  `summarize_query` prompt lists, through the shared
  `_query_summary` over `query_records` the tool and the
  prompt's `_query_lines` now format, so the resource, the
  tool and the prompt always agree; the next report that
  had a tool and a prompt but no resource after sampling
  (v0.164.0). Repeatable `?type=`, `?model=`, `?tool=`,
  `?errors_only=true`, `?min_tokens=`, `?min_cost=` and the
  `?since=` / `?until=` / `?last=` window ride in the query
  string, combining with AND; the summary is excluded
  unless `?type=` lists summary, an unpriced call never
  matches `?min_cost=` and costs `None`, never a guessed
  number, and an unknown type, model or tool is an empty
  match, not an error. An empty filter, an
  `?errors_only=` that is not true/false, a
  `?min_tokens=` that is not an integer, a `?min_cost=`
  that is not a finite number, a bad bound, a reversed
  window, or `?last=` combined with `?since=` / `?until=`
  is an error. Works on `.jsonl` logs and `.db` stores,
  done (v0.165.0).
- MCP verify resource: a sixteenth resource,
  `blackbox://session/verify`, serves the session's
  hash-chain verification as JSON — `ok`, the record
  count, `first_bad_seq` and `error`, and for a
  compacted log `compacted` and `checkpoint_hash` —
  the same shared `verify` result the
  `blackbox_verify` tool reports and the
  `summarize_verify` prompt lists, so the resource,
  the tool and the prompt always agree; the next
  report that had a tool and a prompt but no
  resource after query (v0.165.0). It takes no query
  parameters: the whole log is verified, like the
  tool and the prompt, so a `?since=` / `?until=` /
  `?last=` window, or any other parameter, is an
  error, not a narrowed check. A tampered or torn
  log is a FAIL result, not a resource error, and
  an empty log verifies with zero records. Works
  on `.jsonl` logs and `.db` stores, done
  (v0.166.0).
- MCP analyze tool: a twenty-first tool, `blackbox_analyze`,
  returns the session's analysis bundle as JSON — the focus
  and its readable focus line, the windowed transcript, and
  the whole log's hash-chain verification — the same bundle
  the `analyze_session` prompt formats, through the shared
  `_analyze_summary` the prompt now formats, so the tool
  and the prompt always agree; the last report that had a
  prompt but no tool, after every `summarize_*` prompt got
  its tool and then its resource. Optional `focus`
  (`errors`, `cost`, `tool usage`, or anything else; a
  known focus gets its canned line, anything else a plain
  "Focus on: ..." line, and no focus or an empty focus no
  line, like the prompt) and the same `since` / `until` /
  `last` window as `blackbox replay` narrow the transcript
  only — the verification still covers the whole log, so
  narrowing the analysis never narrows the chain check.
  It calls no model: the client analyses the bundle
  (`blackbox_sample` asks the client for a completion).
  An empty window is an empty transcript, not an error; a
  bad bound, a reversed window, `last` combined with
  `since` / `until`, or a wrongly typed argument is an
  INVALID_PARAMS error. Works on `.jsonl` logs and `.db`
  stores, read-only, done (v0.167.0).
- MCP analyze resource: a seventeenth resource,
  `blackbox://session/analyze`, serves the session's
  analysis bundle as JSON — the focus and its readable
  focus line, the windowed transcript, and the whole
  log's hash-chain verification — the same bundle the
  `blackbox_analyze` tool returns and the
  `analyze_session` prompt formats, through the shared
  `_analyze_summary`, so the resource, the tool and the
  prompt always agree; the next parity gap after the
  analyze tool (v0.167.0). `?focus=` (`errors`, `cost`,
  `tool usage`, or anything else; a known focus gets its
  canned line, anything else a plain "Focus on: ..."
  line, and no `?focus=` or an empty `?focus=` no line,
  like the tool) and the same `?since=` / `?until=` /
  `?last=` window as `blackbox replay` ride in the query
  string and narrow the transcript only — the
  verification still covers the whole log, so narrowing
  the analysis never narrows the chain check. It calls
  no model: the client analyses the bundle. An empty
  window is an empty transcript, not an error; a bad
  bound, a reversed window, or `?last=` combined with
  `?since=` / `?until=` is an error. Works on `.jsonl`
  logs and `.db` stores, read-only, done (v0.168.0).
- MCP record ts argument: `blackbox_record` takes an optional `ts`
  — the step carries that timestamp instead of now, the same `--ts`
  `blackbox record` takes (and each bulk `--stdin` / `--file` step
  carries), through the shared `Recorder.record`, so the tool and
  the command always write the same record; the re-scan after the
  analyze resource (v0.168.0) found every report now has its tool,
  resource and prompt, and this was the next argument gap — the one
  write tool could not stamp a step at a chosen time. The timestamp
  is normalised to UTC `Z` form; one that does not parse, carries
  no timezone, or is wrongly typed is an INVALID_PARAMS error and
  nothing is recorded, the tool-call analogue of the CLI exiting
  non-zero on a bad `--ts`; no `ts` (or `null`) still stamps now.
  Works on `.jsonl` logs and `.db` stores, done (v0.169.0).
- MCP compact tool: `blackbox_compact`, the twenty-second tool —
  compact the log itself, like `blackbox compact`, the write side
  of the retention trio's dry-run projections (the re-scan after
  the record ts argument, v0.169.0, found `blackbox compact` was
  still CLI-only). `keepDays` / `keepN` are the CLI's
  `--keep-days` / `--keep-n` (at least one required, both means a
  record must satisfy both) and `dryRun` is `--dry-run`, through
  the shared `compact_log`, so the tool and the command always
  agree, returning the compaction result as JSON; nothing to
  remove leaves the log byte-identical. The server holds a
  Recorder open on the log compaction rewrites, so after a real
  compaction it reopens on the compacted log — new
  `Recorder.reopen()`, resuming exactly as a fresh Recorder would
  — and recording continues on the checkpoint chain instead of
  appending to the replaced file on the old one. No limit, a
  negative, non-finite or wrongly typed limit, or a non-boolean
  `dryRun` is an INVALID_PARAMS error and nothing is removed.
  Works on `.jsonl` logs and `.db` stores, done (v0.170.0).
- MCP export tool: `blackbox_export`, the twenty-third
  tool — POST the session's OTLP spans to a collector,
  like `blackbox export --live` (the re-scan after the
  compact tool, v0.170.0, found `--live` was the last
  CLI capability with no tool: `blackbox export`'s
  file/stdout half was already `blackbox_otel`).
  `endpoint` / `serviceName` / `causal` / `maxRetries` /
  `timeout` are the CLI's `--otlp-endpoint` /
  `--service-name` / `--causal` / `--max-retries` /
  `--timeout`, with the same `since` / `until` / `last`
  window, through the shared
  `OtlpHttpExporter.export_log`, so the tool and the
  command post the same spans and retry the same way
  (connection errors and 429 / 5xx with backoff, other
  4xx not retried), returning the result as JSON (`ok`,
  `endpoint`, `exported_spans`, `dropped_spans`,
  `posts`, `failed_posts`, `error`); a collector that
  rejects or never answers is an `ok`-false result with
  `isError` set, not a protocol error, like the CLI's
  "export failed" line. A non-http(s) or hostless
  `endpoint`, an empty `serviceName`, a non-boolean
  `causal`, a negative or non-integer `maxRetries`, a
  non-positive or non-finite `timeout`, a bad bound, a
  reversed window, `last` combined with `since` /
  `until`, or a wrongly typed argument is an
  INVALID_PARAMS error and nothing is posted. Works on
  `.jsonl` logs and `.db` stores, done (v0.171.0).
- MCP record task/model arguments: `blackbox_record` takes
  optional `task` / `model` — the session is named for this
  and later steps, the same `--task` / `--model` `blackbox
  record` takes (the re-scan after the export tool, v0.171.0,
  found the one write tool could not name the session per
  call: the names could only be set when the server started,
  `blackbox mcp --task` / `--model`). The names are set on
  the Recorder before the step is recorded, so the summary
  carries them and a `model_call` with no model of its own
  is priced against `model`, exactly as a CLI record with
  the flags writes it; without them the session keeps its
  current names, like the CLI defaulting to the log's
  existing values. An empty or wrongly typed name is an
  INVALID_PARAMS error with nothing recorded, and a call
  rejected for a bad `ts` renames nothing either — the
  previous names are restored. Works on `.jsonl` logs and
  `.db` stores, done (v0.172.0).
- MCP record bulk steps argument: `blackbox_record` takes an
  optional `steps` array — a whole run in one call, each step
  carrying its own type, payload, tokens and ts, the same
  bulk steps `blackbox record --stdin` / `--file` reads as a
  JSON array (the re-scan after the task/model arguments,
  v0.172.0, found bulk recording was the remaining
  record-side gap: an MCP client logging a finished run
  needed one call per step). Every step is validated before
  any is recorded, so an empty or wrongly typed array, a
  non-object step, a reserved type (`summary` /
  `checkpoint`), a non-object payload, bad tokens (negative,
  boolean, or a split with non-integer values) or a bad
  timestamp is an INVALID_PARAMS error with nothing recorded
  and nothing renamed — the CLI's all-or-nothing rule;
  `steps` cannot be combined with the single-step `type` /
  `payload` / `tokens` / `ts`, while `task` / `model` still
  name the session for the batch, like the CLI bulk flags.
  The result line is the CLI's (`recorded N steps (seqs
  A-B)`). Works on `.jsonl` logs and `.db` stores, done
  (v0.173.0).
- MCP trace-tree tool: `blackbox_trace_tree`, the
  twenty-fourth tool — the session's reconstructed
  causal trace as JSON, like `blackbox trace --json`
  (the re-scan after the bulk steps argument, v0.173.0,
  found the whole trace was the report with a CLI
  command, the `blackbox://session/trace` resource and
  the `summarize_trace` prompt but no tool:
  `blackbox_trace` is one step's record window, not the
  tree, and the `trace/{seq}` subtree template had no
  tool either). No `seq` returns the whole trace through
  the shared `session_trace`; `seq` returns just that
  step's subtree through the shared `trace_subtree`, the
  same node the template serves. `type` / `model` /
  `tool` trace only that slice (at most one, the name
  checked against the whole session before the window,
  like the trace resource) and `since` / `until` /
  `last` narrow the session first, the same filters and
  window as `blackbox trace`, through the shared
  `filter_trace_records` and `_window_records`. An
  empty window is an empty trace, not an error; a bad
  `seq`, an unknown step, filter or bound is an
  INVALID_PARAMS error. Works on `.jsonl` logs and
  `.db` stores, done (v0.174.0).
- MCP session-json tool: `blackbox_session_json`, the
  twenty-fifth tool — the session's raw records as a JSON
  array, hash chain included, like the
  `blackbox://session.json` resource (the re-scan after
  the trace-tree tool, v0.174.0, found it was the one
  resource with no tool: every other resource had one,
  and a tools-only client could read the transcript
  (`blackbox_replay`), one step's record or a bounded
  window around it (`blackbox_show`), and one bounded
  poll after a cursor (`blackbox_watch`), but not the
  whole raw session). The same records in log order
  through the shared `load_records` and
  `_window_records`, dumped the same way, so the tool
  and the resource agree byte for byte; `since` /
  `until` / `last` narrow the steps first, the same
  window as `blackbox replay`, with the summary and
  checkpoint records kept untouched so the bookkeeping
  still describes the whole log, and an empty window
  leaves just those records, not an error. A bad bound,
  a reversed window, `last` combined with `since` /
  `until`, or a wrongly typed argument is an
  INVALID_PARAMS error. Works on `.jsonl` logs and
  `.db` stores, done (v0.175.0).
- Errors limit parity: the `summarize_errors` prompt's
  `limit` bound (default 10 groups) now has its counterpart
  on every other errors surface — `blackbox errors
  --limit N`, the `blackbox_errors` tool's `limit`
  argument, the `blackbox://session/errors` resource's
  `?limit=` and the errors templates' `?limit=` — through
  the shared `limit_errors` in aggregates.py, so all of
  them keep the newest N groups, keep the total error
  count, and report `groups_total` / `groups_omitted` /
  `errors_omitted` instead of claiming the session was
  cleaner than it is; the prompt's lines now come from
  the same `format_errors(limit_errors(...))` report the
  CLI prints. Unbounded by default everywhere except the
  prompt, as before; a limit that is not a positive
  integer is an error (CLI exit 2, INVALID_PARAMS on the
  tool and resource). Works on `.jsonl` logs and `.db`
  stores, done (v0.176.0).
- Aggregates slice CLI parity: `blackbox aggregates
  --model NAME` / `--tool NAME` print only that model's
  or tool's totals (the re-scan after the errors limit
  parity, v0.176.0, found the aggregates slice on every
  MCP surface — the `blackbox_aggregates` tool's
  `model` / `tool` argument, the `summarize_aggregates`
  prompt, the aggregates/model and aggregates/tool
  templates and the resource's `?model=` / `?tool=` —
  but not on the aggregates command itself, which could
  only print the whole session; the slice was reachable
  from the shell only as `blackbox costs --model` /
  `--tool`). The same entry every other surface serves,
  through the shared `cost_slice` over `cost_totals` in
  `aggregates_log`, so `--json` is byte-identical to the
  costs slice and the report line is the shared
  `format_cost_slice` line; the window is applied before
  the slice is read, like the templates, so a model or
  tool with no steps in the window is not in the
  session, and an unknown or empty name or `--model`
  combined with `--tool` is an error, exit code 2, the
  CLI analogue of the tool's INVALID_PARAMS. Works on
  `.jsonl` logs and `.db` stores, done (v0.177.0).
- Anomalies CLI parity: `blackbox anomalies` prints the
  session's suspicious steps (the re-scan after the aggregates
  slice CLI parity, v0.177.0, found anomalies, sampling and
  analyze on every MCP surface — tool, resource and prompt —
  but with no CLI command at all, while aggregates / costs /
  errors each had one; anomalies was the smallest gap, needing
  only the window flags). The four heuristics moved out of the
  MCP server into the shared `session_anomalies` /
  `format_anomalies` / `anomalies_log` in `anomalies.py`, and
  `_anomaly_findings` / `_anomaly_lines` now delegate to them,
  so the command prints the same lines the
  `summarize_anomalies` prompt lists and `--json` prints the
  same count/findings dict the `blackbox_anomalies` tool
  returns and the `blackbox://session/anomalies` resource
  serves; `--since` / `--until` / `--last` narrow the checked
  steps through the shared `_window_records`, a clean session
  or empty window says no anomalies were found, and a bad
  bound, a reversed window or `--last` combined with
  `--since` / `--until` is an error, exit code 2. Works on
  `.jsonl` logs and `.db` stores, done (v0.178.0).
  Next: re-scan the parity table — sampling and analyze still
  have no CLI command, and `query --count` is still CLI-only.
- Sampling CLI parity: `blackbox sampling` prints the session's
  tail-sampling decision (the next gap from the anomalies
  re-scan, v0.178.0: sampling had the `blackbox_sampling` tool,
  the `blackbox://session/sampling` resource and the
  `summarize_sampling` prompt, but the only CLI surface was
  `blackbox tail-sample`, the span export itself — the decision
  alone was not readable from the shell). The decision moved
  out of the MCP server into the shared `session_sampling` /
  `format_sampling` / `sampling_log` in `tail_sampling.py`,
  and `_sampling_summary` / `_sampling_lines` now delegate to
  them, so the command prints the same lines the
  `summarize_sampling` prompt lists and `--json` prints the
  same decision dict the `blackbox_sampling` tool returns and
  the `blackbox://session/sampling` resource serves;
  `--keep-rate` / `--seed` (default 0, reproducible like the
  tool, unlike tail-sample's random default) / `--slow-ms` /
  `--max-cost-usd` are the decision parameters, `--since` /
  `--until` / `--last` narrow the session before the decision
  through the shared `_window_records`, an empty session or
  window says no steps were recorded yet, and a keep rate
  outside (0, 1], a non-finite decision parameter, a bad bound,
  a reversed window or `--last` combined with `--since` /
  `--until` is an error, exit code 2. Read-only — sampled-out
  spans stay in the log. Works on `.jsonl` logs and `.db`
  stores, done (v0.179.0).
  Next: re-scan the parity table — analyze still has no CLI
  command, and `query --count` is still CLI-only.

- Analyze CLI parity: `blackbox analyze` prints the session's
  analysis bundle (the next gap from the sampling re-scan,
  v0.179.0: analyze had the `blackbox_analyze` tool, the
  `blackbox://session/analyze` resource and the
  `analyze_session` prompt, but no CLI command — the bundle was
  not readable from the shell). The bundle moved out of the MCP
  server into the shared `session_analyze` / `format_analyze` /
  `analyze_log` in `analyze.py`, and `_analyze_summary` now
  delegates to it, so the command prints the same focus line,
  transcript and verification the prompt formats and `--json`
  prints the same bundle dict the `blackbox_analyze` tool
  returns and the `blackbox://session/analyze` resource serves;
  `--focus` takes errors / cost / tool usage or anything else,
  `--since` / `--until` / `--last` narrow the transcript through
  the shared `_window_records` while verification still covers
  the whole log, an empty window says so, and a bad bound, a
  reversed window or `--last` combined with `--since` /
  `--until` is an error, exit code 2. Read-only, calls no model.
  Works on `.jsonl` logs and `.db` stores, done (v0.180.0).
  Next: re-scan the parity table — `query --count` is still
  CLI-only.

- Query count parity: `blackbox query --count` printed only
  the number of matches, but every MCP surface returned the
  full records (the gap left by the analyze re-scan,
  v0.180.0). The shared `_query_summary` now takes
  `count_only` and returns only `{"matched": N}` — no
  records, totals or cost — exposed as the `blackbox_query`
  tool's `countOnly`, the `blackbox://session/query`
  resource's `?count_only=true/false`, and the
  `summarize_query` prompt's `count_only` (which lists only
  the `matched: N` line and says so in its scope), so the
  command, the tool, the resource and the prompt always
  agree on the count and a caller that only needs how many
  steps match does not pay for the records. A non-boolean
  `countOnly` / `count_only`, or a `?count_only=` that is
  not true/false, is an INVALID_PARAMS error; false is the
  full summary, unchanged. Read-only. Works on `.jsonl`
  logs and `.db` stores, done (v0.181.0). Next: re-scan the
  parity table for any remaining CLI-only or MCP-only flag.

- Trace subtree CLI parity: the `blackbox_trace_tree` tool's
  `seq` argument and the `blackbox://session/trace/{seq}`
  template returned just the subtree rooted at one step, but
  `blackbox trace` could only print the whole (windowed,
  sliced) tree — the gap the v0.181.0 re-scan found.
  `blackbox trace --seq N` now prints that subtree, indented,
  or as the one JSON node with `--json`, through the shared
  `trace_subtree` in `trace.py` (`trace_log(seq=...)` is the
  same read as a Python API), read after the `--since` /
  `--until` / `--last` window and any `--type` / `--model` /
  `--tool` slice like the tool, so a step either dropped, a
  step the session does not have, or the summary record exits
  with code 2. Read-only. Works on `.jsonl` logs and `.db`
  stores, done (v0.182.0).

- `summarize_trace` prompt `seq` argument: `blackbox trace
  --seq`, the `blackbox_trace_tree` tool's `seq` and the
  `blackbox://session/trace/{seq}` template all read just
  the subtree rooted at one step, but the `summarize_trace`
  prompt could only summarise the whole (windowed, sliced)
  trace — the gap the v0.182.0 re-scan found. `seq` on the
  prompt now summarises only that subtree, through the
  shared `trace_subtree`, read after any `type` / `model` /
  `tool` slice and the `since` / `until` / `last` window
  like the command, so the counts, slowest and error steps,
  parent gaps, cost lines, tree and transcript cover only
  the subtree's steps (the root's parent outside it is not
  a gap), and the prompt says so in its scope. A
  non-integer `seq`, a step either the slice or the window
  dropped, a step the session does not have, or the summary
  record is an INVALID_PARAMS error. Read-only. Works on
  `.jsonl` logs and `.db` stores, done (v0.183.0).

- Session-json CLI parity: `blackbox session-json` prints
  the session's raw records as a JSON array (the next gap
  from the v0.183.0 re-scan: `blackbox_session_json` /
  `session.json` had the tool and the resource, but no CLI
  command or prompt — the raw session was not readable from
  the shell). The read moved into the shared
  `session_records` / `session_json_log` in
  `session_json.py`, and the tool and the resource now
  delegate to it, so the command prints the same records,
  dumped the same way, byte for byte; `--since` / `--until`
  / `--last` narrow the steps through the shared
  `_window_records`, the summary and checkpoint records are
  kept untouched, an empty window leaves just those records,
  and a bad bound, a reversed window or `--last` combined
  with `--since` / `--until` is an error, exit code 2.
  Read-only. Works on `.jsonl` logs and `.db` stores, done
  (v0.184.0).

- Session-json prompt parity: a twentieth prompt,
  `summarize_session_json`, hands the client the session's
  raw records to summarise (the gap the v0.184.0 re-scan
  left: `blackbox_session_json` / `session.json` /
  `blackbox session-json` had the tool, the resource and
  the command, but no prompt — the raw session was the one
  read a prompt-only client could not ask for). The
  prompt lists the same records, dumped the same way,
  through the shared `session_records`, so the prompt,
  the tool, the command and the resource always agree
  byte for byte; optional `since` / `until` / `last`
  narrow the steps to the same window as `blackbox
  session-json`, the summary and checkpoint records are
  kept untouched, an empty window leaves just those
  records, and a bad bound, a reversed window, `last`
  combined with `since` / `until`, or a wrongly typed
  argument is an INVALID_PARAMS error. The prompt says
  the records are raw and untruncated (secrets redacted
  before writing), carry no cost (never a guessed
  number), `prev_hash` is the chain, not causation, and
  seeing a hash does not prove the chain intact — no
  verification result, `summarize_verify` checks it.
  Read-only. Works on `.jsonl` logs and `.db` stores,
  done (v0.185.0).

- Export prompt parity: a twenty-first prompt,
  `summarize_export`, previews what a live export would
  POST (the next gap from the v0.185.0 re-scan:
  `blackbox_export` / `blackbox export --live` had the
  tool and the command, but no prompt — and `compact`
  already has `summarize_retention` for its dry runs, so
  export was the one surface a prompt-only client could
  not ask about). The prompt lists the same spans,
  dumped the same way, through the shared `export_otlp`
  the exporter posts, so the prompt, the tool and the
  command always agree byte for byte; `endpoint` /
  `service_name` / `causal` / `max_retries` / `timeout`
  and the `since` / `until` / `last` window are validated
  exactly as `blackbox_export` validates them and named
  in the prompt, but nothing is posted — there is no
  exporter in the prompt path at all — and the prompt
  says delivery must not be reported as having happened.
  Read-only. Works on `.jsonl` logs and `.db` stores,
  done (v0.186.0). Next: re-scan the parity table for any
  remaining CLI-only or MCP-only surface (compact /
  record prompts?).

- Compact prompt parity: a twenty-second prompt,
  `summarize_compact`, previews what a compaction would
  remove (the next gap from the v0.186.0 re-scan:
  `blackbox_compact` / `blackbox compact` had the tool
  and the command, but no prompt of their own —
  `summarize_retention` projects each retention rule
  separately with its own defaults, so a prompt-only
  client could not ask for the one combined result a
  real run would act on). The prompt lists the same
  dry-run result, dumped the same way, through the
  shared `compact_log` with `dry_run=True`, so the
  prompt, the tool and the command always agree byte
  for byte; `keep_days` / `keep_n` are validated
  exactly as `blackbox_compact` validates them (at
  least one required, both combined so a record must
  satisfy both to be kept) and named in the prompt,
  but nothing is removed — the only compaction in the
  prompt path is the dry run — and the prompt says a
  compaction must not be reported as having happened
  and `checkpoint_hash` is null because no checkpoint
  has been written. Read-only. Works on `.jsonl` logs
  and `.db` stores, done (v0.187.0).

- Record prompt parity: a twenty-third prompt,
  `summarize_record`, previews what recording a step
  would append (the next gap from the v0.187.0 re-scan:
  `blackbox_record` / `blackbox record` had the tool and
  the command, but no prompt — the one write a
  prompt-only client could not ask about before making
  it). The prompt lists the same records, dumped the
  same way, through the shared
  `Recorder.preview_records` over the one record
  construction `record` writes with, so the prompt, the
  tool and the command always agree byte for byte; the
  single-step and bulk `steps` arguments and the
  `task` / `model` names are validated exactly as
  `blackbox_record` validates them through the shared
  `_validate_record_arguments` (which also tightens the
  tool's single-step form to the bulk rule: a reserved
  type or negative/boolean tokens are now rejected
  there too, like the CLI), the effective names are
  named in the prompt, but nothing is appended and
  nothing is renamed — there is no record call in the
  prompt path at all — and the prompt says a step must
  not be reported as recorded. A step with no `ts` is
  stamped at preview time and the prompt says a later
  recording would hash differently. Read-only. Works on
  `.jsonl` logs and `.db` stores, done (v0.188.0).

- Sample prompt parity: a twenty-fourth prompt,
  `summarize_sample`, previews what asking the client
  for a completion would send (the next gap from the
  v0.188.0 re-scan: `blackbox_sample` had the tool but
  no prompt — the one request a prompt-only client
  could not ask about before making it, and the last
  tool with no prompt). The prompt lists the same
  `sampling/createMessage` params, dumped the same
  way, through the shared `sampling_params` extracted
  from `Sampler.sample`, so the prompt and the request
  always agree byte for byte; the `messages` and
  sampling settings are validated exactly as
  `blackbox_sample` validates them through the shared
  `_validate_sample_arguments` (snake_case prompt
  names for the tool's camelCase, which also tightens
  the tool: a boolean or non-finite `temperature` or
  model-preference priority is now rejected there too,
  before anything is sampled, whether or not a
  sampling client is attached), the effective settings
  are named in the prompt, but nothing is sampled and
  nothing is recorded — there is no sample call in the
  prompt path at all, so the preview works with no
  sampler attached — and the prompt says a completion
  must not be reported as having happened, model
  preferences are not a model choice, and
  `include_context` may add context beyond the
  preview. Read-only. Works on `.jsonl` logs and
  `.db` stores, done (v0.189.0). Next: re-scan the
  parity table for any remaining CLI-only or MCP-only
  surface.

- Diff JSON CLI parity: `blackbox diff --json` prints
  the diff as JSON (the next gap from the v0.189.0
  re-scan: every tool now has a prompt, but the diff
  command was the one surface that could not emit the
  `session_diff` JSON the `blackbox_diff` tool, the
  `blackbox://session/diff` resource and template and
  the `summarize_diff` prompt all serve — a shell
  pipeline had to scrape the text report). The flag
  prints the same dict, dumped the same way, through
  the shared `session_diff` over the same
  `--since` / `--until` / `--last` window applied to
  both runs, so the command, the tool, the resource
  and the prompt always agree; a bad window is still
  exit code 2 with no JSON printed. Read-only. Works
  on `.jsonl` logs and `.db` stores, done (v0.190.0).
  Next: re-scan the parity table — `verify` and
  `replay` are the remaining commands without a
  `--json` form.

- Verify JSON CLI parity: `blackbox verify --json`
  prints the verification result as JSON (the next
  gap from the v0.190.0 re-scan: the verify command
  could not emit the shared `verify` JSON the
  `blackbox://session/verify` resource serves and
  the `summarize_verify` prompt lists, while the
  `blackbox_verify` tool reports the same result —
  a shell pipeline had to scrape the OK/FAIL text).
  The flag prints the same dict, dumped the same
  way, through the shared `verify`, so the command,
  the tool, the resource and the prompt always
  agree; a broken or missing log is still exit
  code 1, with the FAIL result (`ok` false,
  `first_bad_seq` set) as JSON on stdout, not a
  usage error, and a compacted log still reports
  `compacted` and `checkpoint_hash`. Read-only.
  Works on `.jsonl` logs and `.db` stores, done
  (v0.191.0). Next: re-scan the parity table —
  `replay` is the remaining command without a
  `--json` form.

- Replay JSON CLI parity: `blackbox replay --json`
  prints the transcript as JSON (the last gap from
  the v0.191.0 re-scan: the replay command could
  not emit the transcript the `blackbox_replay`
  tool returns, the `blackbox://session` resource
  serves and the `summarize_replay` prompt lists
  as structured data — a shell pipeline had to
  scrape the text transcript). The flag prints the
  shared `session_replay` dict — `count`, `lines`
  (each record's `seq` and formatted `line`) and
  `transcript` (the lines joined, byte for byte
  the text transcript) — dumped the same way,
  through the shared `format_record` over the same
  `--since` / `--until` / `--last` window, with
  the summary and checkpoint records kept
  untouched, so the command, the tool, the
  resource and the prompt always agree; a bad
  window is still exit code 2 with no JSON
  printed, and an empty window is an empty
  transcript, not an error. Read-only. Works on
  `.jsonl` logs and `.db` stores, done (v0.192.0).
  Next: re-scan the parity table for the next gap.

- Compact JSON CLI parity: `blackbox compact --json`
  prints the compaction result as JSON (the next gap
  from the v0.192.0 re-scan: every read command now
  has a `--json` form, but the compact command could
  not emit the `compact_log` result the
  `blackbox_compact` tool returns — a shell pipeline
  had to scrape the text report, whose head and
  checkpoint hashes are truncated to 12 characters).
  The flag prints the same dict, dumped the same
  way, through the shared `compact_log`, so the
  command and the tool always agree; `--dry-run
  --json` reports what would be removed and writes
  nothing (checkpoint hash null), nothing to remove
  is `changed` false, and no limit is still exit
  code 2 with no JSON printed. Works on `.jsonl`
  logs and `.db` stores, done (v0.193.0). Next:
  re-scan the parity table — `record` and `watch`
  are the remaining commands whose MCP tool returns
  JSON the CLI cannot emit.

- Record JSON CLI parity: `blackbox record --json`
  prints the recording result as JSON (the next gap
  from the v0.193.0 re-scan: `record` and `watch`
  remained, and a shell pipeline recording a step
  had to scrape the text line for the seq it was
  assigned). The flag prints the shared
  `record_result` dict — `recorded`, `sampled_out`,
  `seqs`, `types`, `steps` — dumped the same way,
  and the text line both the CLI and the
  `blackbox_record` tool return is now formatted
  from that same dict (`format_record_result`), so
  they always agree, sampled-out steps included.
  Works for a single step and `--stdin` / `--file`
  bulk steps; bad input is still exit code 2 with
  no JSON printed. Works on `.jsonl` logs and
  `.db` stores, done (v0.194.0). (Also fixed six
  tests whose hardcoded 2027-01-01 "future" window
  bounds expired today.) Next: `watch --json`, the
  last command in the parity table.

- Watch JSON CLI parity: `blackbox watch --json`
  prints each step as one JSON object per line (the
  last gap from the v0.193.0 re-scan: a pipeline
  following a live run had to scrape the transcript
  lines, while the `blackbox_watch` MCP tool already
  returns the raw records). The flag prints the raw
  record, hash chain included — the same record
  dicts a `watch_since` poll returns and the same
  one-object-per-line form as `blackbox query
  --json` — flushed as it lands through the shared
  tail, so the command and the tool always agree.
  Filters, de-duplication and the shrink/re-read
  recovery are unchanged; diagnostics stay on
  stderr, so stdout is pure JSON lines, and bad
  filter values are still exit code 2 with no JSON
  printed. Works on `.jsonl` logs and `.db` stores,
  done (v0.195.0). Next: re-scan the parity table
  for the next gap — every command now has a
  `--json` form.

## Layout

```
blackbox/
  recorder.py     append-only hash-chained log, fsync per record,
                  head-based span sampling (sample_rate, seeded RNG);
                  `preview_records` builds the records an append
                  would write without writing them, for the
                  summarize_record prompt
  sqlite_store.py SQLite store: same records, same chain, WAL + synchronous=FULL
  costs.py        per-model cost tracking: list prices, cost math
  mcp_server.py   MCP server on stdio: record / verify / replay /
                  query / cost / aggregates / trace / diff / span /
                  transcript / show / watch / retention /
                  compact / tail-sample / metrics / otel / export /
                  anomalies /
                  sampling / query / analyze / trace-tree /
                  session-json tools, session
                  resources, resource
                  templates for the
                  diff, a trace subtree, aggregates slices, one
                  type's, one tool's or one model's error steps, one model's
                  or one tool's cost totals, one keep-days and one
                  keep-n retention projection, one step's raw record,
                  one step's transcript line and one step's OTLP
                  span,
                  analyze_session,
                  summarize_costs, summarize_anomalies,
                  summarize_sampling, summarize_trace,
                  summarize_diff, summarize_retention,
                  summarize_aggregates, summarize_errors,
                  summarize_watch, summarize_query,
                  summarize_verify, summarize_replay,
                  summarize_span, summarize_show,
                  summarize_transcript, summarize_metrics,
                  summarize_otel, summarize_tail_sample,
                  summarize_session_json,
                  summarize_export, summarize_compact,
                  summarize_record and summarize_sample
                  prompts,
                  blackbox_sample tool (MCP sampling)
  sampling.py     MCP sampling client: Sampler, StdioTransport,
                  SamplingError / NotSupported / Declined;
                  `sampling_params` builds the validated,
                  redacted request params shared by
                  `Sampler.sample`, the blackbox_sample
                  tool and the summarize_sample prompt
  tail_sampling.py  tail-based sampling: keep whole error/slow/
                  expensive traces, sample the rest, decision in
                  the export summary, `blackbox tail-sample` CLI;
                  --causal closes a sampled trace under its causal
                  ancestors and takes span parents from the causal
                  tree of the full log; plain sampling marks kept
                  spans whose parent was dropped with
                  blackbox.parent_sampled_out and counts them as
                  parent_gaps in the decision; --since / --until /
                  --last narrow the sampled export to a window
                  before the tail decision; `session_sampling`
                  shared by the `blackbox sampling` command, the
                  blackbox_sampling tool, the sampling resource
                  and the summarize_sampling prompt
  query.py        query CLI: filter a session's steps by type,
                  model, tool, min tokens, min cost, errors only,
                  time range; --json and --count output modes
  trace.py        causal trace reconstruction: parent-child tree
                  (tool_result -> tool_call, tool_call -> model_call),
                  indented tree or nested JSON; `blackbox trace` CLI;
                  `session_trace` for the blackbox://session/trace
                  MCP resource, `trace_subtree` for the
                  blackbox://session/trace/{seq} template
  anomalies.py    suspicious steps: error results, repeated /
                  unanswered tool calls, redacted secrets —
                  `session_anomalies` shared by the
                  `blackbox anomalies` command, the
                  blackbox_anomalies tool, the anomalies
                  resource and the summarize_anomalies prompt
  analyze.py      analysis bundle: focus line, windowed
                  transcript, whole-log verification —
                  `session_analyze` shared by the
                  `blackbox analyze` command, the
                  blackbox_analyze tool, the analyze resource
                  and the analyze_session prompt
  compact.py      retention / compaction: drop old records, anchor
                  them with a hash-chain checkpoint record (head
                  hash, removed count, cutoff); `blackbox compact` CLI
                  and the blackbox_compact tool;
                  `session_retention` returns the retention state as
                  JSON-able data for the summarize_retention prompt
                  and the blackbox_retention tool, and
                  `retention_slice` picks one dry-run projection
                  from it for the retention resource templates,
                  `blackbox retention --projection`, the
                  blackbox_retention tool, the
                  summarize_retention prompt and the retention
                  resource's `?projection=` query, printed through
                  the shared `format_retention_projection` line
  aggregates.py   session aggregates: per-session totals (steps,
                  duration, per-model tokens/cost, per-tool calls,
                  errors, slowest step) and cost totals (per-model
                  and per-tool cost/token breakdowns) as pure
                  functions, with `blackbox aggregates` and
                  `blackbox costs` CLI commands
  otel.py         OpenTelemetry export: records to OTLP/JSON spans,
                  trace/span ids from the hash chain, round-trip, and
                  OTLP Sum metrics (per-model calls, tokens, latency,
                  cost; per-tool calls); --causal parents from the
                  causal trace reconstruction; `session_span` renders
                  one step as a single span for the
                  blackbox://session/span/{seq} template and the
                  `blackbox span` CLI command (`format_span` prints
                  it as a readable report); `span_window` builds a
                  bounded window of spans around one step, shared by
                  the CLI, the blackbox_span MCP tool and the
                  blackbox://session/span/{seq} template, with
                  --causal parents from the causal trace
                  reconstruction and --type / --model / --tool
                  slice filters
  live_export.py  live OTLP export: POST spans to a collector over
                  HTTP with retry/backoff, background batching
                  thread, Recorder integration, `export --live` CLI
                  and the blackbox_export MCP tool
  redact.py       redaction before write
  verify.py       replay the chain, find the first broken record
  replay.py       transcript printer + run diff (`diff_records`,
                  `session_diff` as JSON, per-model token usage;
                  `session_transcript_step` renders one step's line
                  for the transcript template and tool, and
                  `transcript_window` builds a bounded window of
                  lines around one step, shared by the
                  `blackbox transcript` command, the
                  blackbox_transcript MCP tool and the
                  blackbox://session/transcript/{seq} template,
                  with --type / --model / --tool slice filters;
                  `session_record` finds one step's raw record for
                  the record template and the `blackbox show`
                  command; `show_window` builds a bounded window
                  of records around one step, shared by the
                  `blackbox show` command, the blackbox_show MCP
                  tool and the
                  blackbox://session/record/{seq} template,
                  with --type / --model / --tool slice filters)
  session_json.py raw session records as JSON: `session_records`
                  shared by the `blackbox session-json` command,
                  the blackbox_session_json tool, the
                  blackbox://session.json resource and the
                  summarize_session_json prompt
  __main__.py     CLI: verify | replay | diff | mcp | record | otel
                  | export | metrics | tail-sample | query | trace
                  | compact | aggregates | costs | span | watch | show
                  | anomalies | sampling | analyze | session-json
  watch.py        live tail: follow a log and print new steps as
                  they land, in the replay transcript format —
                  .jsonl by byte offset, .db by polling past the
                  last printed seq; a shrunk or replaced log is
                  re-read from the start with already-printed steps
                  skipped by record hash, a line that fails to
                  parse is treated as a possible desync and
                  re-read, and a genuinely malformed line is
                  reported and skipped; --type / --errors-only /
                  --model / --tool / --min-tokens / --min-cost
                  filters (the query's match and cost rules) narrow
                  the tail, and Ctrl-C stops cleanly;
                  `watch_since` is one request/response poll of
                  the same tail — the records after a given seq
                  passing the same filters, bounded, with the
                  cursor for the next poll — for the
                  blackbox_watch MCP tool, with the same
                  --since / --until / --last window
scripts/
  demo.py         scripted fake agent run, 8 steps, no real model calls
  demo_sampling.py  MCP sampling against a fake client, no real model
tests/            1208 tests, all passing
```
