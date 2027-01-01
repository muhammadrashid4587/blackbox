"""MCP server wrapper: expose blackbox to any MCP client.

A minimal MCP server over stdio, speaking newline-delimited JSON-RPC
2.0 (the MCP stdio transport). No dependencies beyond the standard
library, like the rest of blackbox.

The server holds one Recorder open on the configured log and exposes
twenty-five tools:

    blackbox_record   append one step to the log, or a bulk
                      'steps' array like `blackbox record --stdin`
                      / `--file`, with an optional 'ts' timestamp
                      like `blackbox record --ts` and optional
                      'task' / 'model' session names like
                      `blackbox record --task` / `--model`
    blackbox_verify   check the log's hash chain
    blackbox_replay   read the log back as a transcript, like
                      `blackbox replay`, with the same since /
                      until / last time window
    blackbox_query    filter the log's steps, like `blackbox query`,
                      the same matches the
                      blackbox://session/query resource serves
                      and the summarize_query prompt lists;
                      countOnly returns only the match count,
                      like `blackbox query --count`
    blackbox_cost     cost totals per model and per tool, like
                      `blackbox costs`
    blackbox_aggregates
                      session totals, like `blackbox aggregates`,
                      or one model's / one tool's slice, like the
                      aggregates/model and aggregates/tool
                      templates
    blackbox_errors   the session's error steps as JSON, grouped by
                      type, tool and model with counts and step
                      numbers, like the blackbox://session/errors
                      resource
    blackbox_trace    one step's full record, or a bounded window of
                      consecutive steps around it, like the
                      blackbox://session/record/{seq} template;
                      with 'type' / 'model' / 'tool' the window is
                      read within only that slice's steps, the same
                      filters as the record/{seq} and trace/{seq}
                      templates
    blackbox_diff     what changed between this session and another
                      run, like `blackbox diff --json`
    blackbox_span     one step as a single OTLP span, or a bounded
                      window of consecutive spans around it, like
                      the blackbox://session/span/{seq} template;
                      with 'type' / 'model' / 'tool' the window is
                      read within only that slice's steps, the same
                      filters as the span/{seq} template
    blackbox_transcript
                      one step's formatted transcript line, or a
                      bounded window of consecutive lines around
                      it, like the
                      blackbox://session/transcript/{seq} template;
                      with 'type' / 'model' / 'tool' the window is
                      read within only that slice's steps, the same
                      filters as the transcript/{seq} template
    blackbox_show     one step's raw record, or a bounded window of
                      consecutive records around it, like
                      `blackbox show` and the
                      blackbox://session/record/{seq} template;
                      with 'type' / 'model' / 'tool' the record
                      and its window are read within only that
                      slice's steps, the same filters as the
                      record/{seq} template (unfiltered, the
                      summary and checkpoint records can be
                      shown too, since they are records in the
                      log)
    blackbox_watch    the records recorded after a given seq, as
                      JSON — one poll of `blackbox watch`, with
                      the same type / model / tool / errors-only /
                      min-tokens / min-cost filters, the same
                      since / until / last time window, and the
                      cursor for the next poll, so a client can
                      follow a live session without holding a
                      tail open
    blackbox_retention
                      the session's retention state as JSON — what
                      earlier compactions removed, how much history
                      is still in the log, and what `blackbox
                      compact` would remove next, like the
                      summarize_retention prompt
    blackbox_compact  compact the log itself, like `blackbox
                      compact`: drop the records outside the
                      keepDays / keepN limits and anchor them with
                      a hash-chain checkpoint (dryRun reports what
                      would go without writing); the Recorder
                      reopens on the compacted log, so recording
                      continues on the new chain
    blackbox_tail_sample
                      the session's tail-sampled OTLP span export
                      as JSON — only the spans the tail decision
                      keeps, with the decision recorded alongside,
                      like `blackbox tail-sample`, the
                      blackbox://session/tail-sample resource and
                      the summarize_tail_sample prompt, with the
                      same serviceName, keepRate / seed / slowMs /
                      maxCostUsd decision parameters, causal
                      option and since / until / last window
    blackbox_metrics  the session's OTLP metrics export as JSON
                      — per-model calls, input/output tokens,
                      latency and USD cost where priced, and
                      per-tool calls, like `blackbox metrics`,
                      the blackbox://session/metrics resource
                      and the summarize_metrics prompt, with
                      the same serviceName and since / until /
                      last window
    blackbox_otel     the session's OTLP span export as JSON
                      — one span per step in a single trace,
                      like `blackbox otel`, the
                      blackbox://session/otel resource and
                      the summarize_otel prompt, with the
                      same serviceName, causal-parent option
                      and since / until / last window
    blackbox_export   POST the session's OTLP spans to a
                      collector, like `blackbox export --live`,
                      with the same endpoint, serviceName,
                      causal-parent option, retry / timeout
                      limits and since / until / last window;
                      the file/stdout half of `blackbox
                      export` is blackbox_otel
    blackbox_anomalies
                      the session's suspicious steps as JSON
                      — error results, repeated identical
                      tool calls, unanswered tool calls and
                      redacted secrets, the same findings
                      the summarize_anomalies prompt lists,
                      with the same since / until / last
                      window
    blackbox_sampling
                      the session's tail-sampling decision
                      as JSON — kept vs sampled-out spans,
                      which triggers fired, parent gaps, and
                      a per-model / per-type breakdown of
                      the sampled-out spans, the same
                      decision the summarize_sampling
                      prompt lists and the
                      blackbox://session/sampling resource
                      serves, with the same keepRate /
                      seed / slowMs / maxCostUsd decision
                      parameters and since / until / last
                      window (not blackbox_sample, which
                      asks the client for a completion)
    blackbox_analyze  the session's analysis bundle as JSON,
                      like `blackbox analyze --json` — the focus
                      line, the windowed transcript and the
                      whole log's verification, the same bundle
                      the analyze_session prompt
                      formats and the
                      blackbox://session/analyze resource
                      serves, with the same focus and
                      since / until / last window (it calls
                      no model; the client analyses it)
    blackbox_trace_tree
                      the session's reconstructed causal trace
                      as JSON, like `blackbox trace --json`,
                      the blackbox://session/trace resource
                      and the summarize_trace prompt — or,
                      with 'seq', just the subtree rooted at
                      that step, like `blackbox trace --seq`
                      and the blackbox://session/trace/{seq}
                      template; with 'type' / 'model' /
                      'tool' only that slice's steps are
                      traced, and since / until / last narrow
                      the session first, the same filters
                      and window as `blackbox trace`
                      (blackbox_trace is one step's record,
                      not the tree)
    blackbox_session_json
                      the session's raw records as JSON,
                      hash chain included, like the
                      blackbox://session.json resource and
                      the summarize_session_json prompt —
                      the same records, in log order, with
                      the same since / until / last window
                      as `blackbox replay`; the summary and
                      checkpoint records are kept untouched,
                      so the bookkeeping still describes
                      the whole log (blackbox_replay is the
                      readable transcript, blackbox_show
                      one step's record or a bounded window
                      around it, and blackbox_watch one
                      bounded poll after a cursor)

It also exposes the session as seventeen resources, fourteen
resource templates, and twenty-four prompts:

    blackbox://session        the session as a readable transcript,
                              the same transcript `blackbox replay`
                              prints — the same --since / --until /
                              --last window as `blackbox replay`
                              rides in the query string too, and
                              narrows the session before the
                              transcript is built
    blackbox://session.json   the session's raw records as JSON,
                              hash chain included, the same
                              records the blackbox_session_json
                              tool returns — the same
                              --since / --until / --last window as
                              `blackbox replay` rides in the query
                              string too, and narrows the records
                              before they are returned
    blackbox://session/aggregates
                              the session's totals as JSON, the same
                              totals `blackbox aggregates` prints —
                              the same --since / --until / --last
                              window as `blackbox aggregates` rides
                              in the query string too, and narrows
                              the session before the totals are
                              computed; `?model=` / `?tool=`
                              returns only that model's or tool's
                              totals, the same slice the matching
                              aggregates template serves
    blackbox://session/retention
                              the session's retention state as JSON,
                              the same state `blackbox retention`
                              prints — what earlier compactions
                              removed, how much history is still in
                              the log, and what `blackbox compact`
                              would remove next, as dry runs — the
                              same --since / --until / --last window
                              as `blackbox replay` rides in the query
                              string too, and narrows only the step
                              count, while the checkpoint line and
                              the projections still describe the
                              whole log; `?keep_days=` / `?keep_n=`
                              set the limits the projections dry-run
                              against, and `?projection=keep-days`
                              / `?projection=keep-n` returns only
                              that rule's dry-run projection, the
                              same slice the retention templates
                              serve
    blackbox://session/retention/keep-days/{days}
                              one retention projection as a resource
                              template: what `blackbox compact
                              --keep-days {days}` would remove next
                              as a dry run — the same projection the
                              blackbox://session/retention resource
                              carries for that limit, so a client
                              can read one rule's projection without
                              the whole retention state; the same
                              --since / --until / --last window as
                              `blackbox replay` rides in the query
                              string too, and is validated the same
                              way, while the projection still
                              describes the whole log
    blackbox://session/retention/keep-n/{n}
                              one retention projection as a resource
                              template: what `blackbox compact
                              --keep-n {n}` would remove next
                              as a dry run — the same projection the
                              blackbox://session/retention resource
                              carries for that limit, so a client
                              can read one rule's projection without
                              the whole retention state; the same
                              --since / --until / --last window as
                              `blackbox replay` rides in the query
                              string too, and is validated the same
                              way, while the projection still
                              describes the whole log
    blackbox://session/costs  the session's cost totals as JSON, the
                              same totals `blackbox costs` prints —
                              per-model and per-tool calls, input /
                              output tokens and USD cost — the same
                              --since / --until / --last window as
                              `blackbox costs` rides in the query
                              string too, and narrows the session
                              before the totals are computed;
                              `?model=` / `?tool=` returns only
                              that model's or tool's totals, the
                              same slice the matching costs
                              template serves
    blackbox://session/costs/model/{model}
                              one model's cost totals as a resource
                              template: calls, input/output tokens
                              and USD cost for that model — the
                              same entry the blackbox costs report
                              carries for that model, so a client
                              can read one model's spend without
                              the whole breakdown
    blackbox://session/costs/tool/{tool}
                              one tool's cost totals as a resource
                              template: calls, the input/output
                              tokens of the model calls that
                              invoked it, and their USD cost — the
                              same entry the blackbox costs report
                              carries for that tool, so a client
                              can read one tool's spend without
                              the whole breakdown
    blackbox://session/errors the session's error steps as JSON,
                              grouped by type, tool and model with
                              counts and step numbers — the same
                              errors `blackbox query --errors-only`
                              finds and the summarize_errors prompt
                              groups — the same --since / --until /
                              --last window as `blackbox query`
                              rides in the query string too, and
                              narrows the session before the errors
                              are grouped; `?type=` / `?tool=` /
                              `?model=` returns only that step
                              type's, tool's or model's grouped
                              errors, the same slice the matching
                              errors template serves
    blackbox://session/trace  the session's reconstructed causal
                              trace as JSON, the same trace
                              `blackbox trace` prints;
                              `?type=` / `?model=` / `?tool=`
                              narrows it to that step type's,
                              model's or tool's steps before the
                              trace is built
    blackbox://session/diff?other_path=<path>
                              what changed between this session and
                              another run as JSON, the same diff
                              `blackbox diff --json` prints
    blackbox://session/watch  one poll of the session as JSON: the
                              records recorded after a cursor, the
                              same poll the blackbox_watch tool
                              returns and `blackbox watch` tails,
                              through the shared `watch_since`.
                              The cursor and filters ride in the
                              query string: `?after_seq=` (default
                              -1, the whole log), `?limit=` (1 to
                              100), repeatable `?type=`, `?model=`,
                              `?tool=`, `?errors_only=true`,
                              `?min_tokens=`, `?min_cost=` and the
                              `?since=` / `?until=` / `?last=`
                              time window, combining with AND;
                              the result carries `next_after_seq`,
                              the cursor to read from next, which
                              never advances past the summary. A
                              type, model or tool the session does
                              not have yet is an empty poll, not an
                              error. A bad cursor, limit or filter
                              value, a bad bound, a reversed
                              window, or `last` combined with
                              `since` / `until` is an error
    blackbox://session/metrics
                              the session's OTLP metrics export as
                              JSON, the same dict `blackbox metrics`
                              exports and the summarize_metrics
                              prompt summarises, through the shared
                              `export_otlp_metrics`; `?service_name=`
                              names the resource `service.name`
                              (default blackbox, like
                              `--service-name`), and the same
                              --since / --until / --last window as
                              `blackbox metrics` rides in the query
                              string too. An empty
                              `?service_name=`, a bad bound, a
                              reversed window, or `last` combined
                              with `since` / `until` is an error
    blackbox://session/otel   the session's OTLP span export as
                              JSON, the same dict `blackbox otel`
                              exports and the summarize_otel
                              prompt summarises, through the
                              shared `export_otlp`; `?service_name=`
                              names the resource `service.name`
                              (default blackbox, like
                              `--service-name`), `?causal=true`
                              takes span parents from the causal
                              trace reconstruction instead of the
                              hash chain (like `--causal`), and
                              the same --since / --until / --last
                              window as `blackbox otel` rides in
                              the query string too. An empty
                              `?service_name=`, a `?causal=` that
                              is not true/false, a bad bound, a
                              reversed window, or `last` combined
                              with `since` / `until` is an error
    blackbox://session/tail-sample
                              the session's tail-sampled OTLP span
                              export as JSON, the same dict
                              `blackbox tail-sample` exports and
                              the summarize_tail_sample prompt
                              summarises, through the shared
                              `export_tail_sampled_otlp`, with the
                              `tail_sampling` decision recorded
                              alongside; `?service_name=` names
                              the resource `service.name`
                              (default blackbox), `?keep_rate=`
                              (default 0.5), `?seed=` (default
                              0, so the choice is reproducible
                              rather than the CLI's random
                              default), `?slow_ms=` (default
                              5000) and `?max_cost_usd=`
                              (default 1.0) are the decision
                              parameters, `?causal=true` pulls
                              in causal ancestors and takes
                              parents from the causal trace
                              reconstruction, and the same
                              --since / --until / --last window
                              as `blackbox tail-sample` rides in
                              the query string too, judged
                              before the tail decision. An
                              empty `?service_name=`, a
                              `?causal=` that is not true/false,
                              a `?keep_rate=` outside (0, 1], a
                              `?seed=` that is not an integer, a
                              decision parameter that is not a
                              finite number, a bad bound, a
                              reversed window, or `last`
                              combined with `since` / `until`
                              is an error
    blackbox://session/anomalies
                              the session's suspicious steps as
                              JSON — error results, repeated
                              identical tool calls, unanswered
                              tool calls and redacted secrets,
                              the same findings the
                              blackbox_anomalies tool returns
                              and the summarize_anomalies prompt
                              lists, through the shared
                              `_anomaly_findings`, so the
                              resource, the tool and the prompt
                              always agree; the same --since /
                              --until / --last window as
                              `blackbox query` rides in the
                              query string too, and narrows the
                              session before the heuristics
                              run; a clean session or an empty
                              window is an empty findings list,
                              not an error. A bad bound, a
                              reversed window, or `last`
                              combined with `since` / `until`
                              is an error
    blackbox://session/sampling
                              the session's tail-sampling
                              decision as JSON — kept vs
                              sampled-out spans, which triggers
                              fired, parent gaps, the kept and
                              sampled-out step numbers, and a
                              per-model / per-type breakdown of
                              the sampled-out spans, the same
                              decision the blackbox_sampling
                              tool returns and the
                              summarize_sampling prompt lists,
                              through the shared
                              `session_sampling`, so the
                              resource, the tool, the prompt and
                              `blackbox sampling` always agree; `?keep_rate=`
                              (default 0.5), `?seed=` (default
                              0, so the choice is reproducible
                              rather than the CLI's random
                              default), `?slow_ms=` (default
                              5000) and `?max_cost_usd=`
                              (default 1.0) are the decision
                              parameters, and the same
                              --since / --until / --last window
                              as `blackbox tail-sample` rides
                              in the query string too, judged
                              before the decision; an empty
                              session or window is a zeroed
                              decision, not an error, and an
                              unpriced session costs None,
                              never a guessed number. The
                              decision describes an export
                              only: sampled-out spans are
                              still in the log. A
                              `?keep_rate=` outside (0, 1], a
                              `?seed=` that is not an integer,
                              a decision parameter that is not
                              a finite number, a bad bound, a
                              reversed window, or `last`
                              combined with `since` / `until`
                              is an error
    blackbox://session/query  the steps matching a query as JSON —
                              repeatable `?type=`, `?model=`,
                              `?tool=`, `?errors_only=true`,
                              `?count_only=true` (only the match
                              count, like `blackbox query
                              --count`), `?min_tokens=`,
                              `?min_cost=` and the
                              `?since=` / `?until=` / `?last=`
                              window, combining with AND — the
                              same matches, count, token total,
                              priced cost total and unpriced
                              count the blackbox_query tool
                              returns and the summarize_query
                              prompt lists, through the shared
                              `_query_summary`, so the resource,
                              the tool and the prompt always
                              agree; the summary is excluded
                              unless `?type=` lists summary, an
                              unpriced call never matches
                              `?min_cost=` and costs None, never
                              a guessed number, and a type,
                              model or tool the session does
                              not have is an empty match, not an
                              error. An empty `?type=` /
                              `?model=` / `?tool=`, an
                              `?errors_only=` / `?count_only=`
                              that is not true/false, a
                              `?min_tokens=` that
                              is not an integer, a `?min_cost=`
                              that is not a finite number, a bad
                              bound, a reversed window, or
                              `last` combined with `since` /
                              `until` is an error
    blackbox://session/verify
                              the session's hash-chain
                              verification as JSON — ok, the
                              record count, the first broken
                              seq and why, and for a compacted
                              log how many records the
                              checkpoint removed and its head
                              hash — the same shared `verify`
                              result the blackbox_verify tool
                              reports and the summarize_verify
                              prompt lists, so the resource,
                              the tool and the prompt always
                              agree. It takes no query
                              parameters: the whole log is
                              verified, like the tool and the
                              prompt, so any `?since=` /
                              `?until=` / `?last=` window (or
                              any other parameter) is an error,
                              not a narrowed check. A tampered
                              or torn log is a FAIL result
                              (ok false, first_bad_seq set),
                              not a resource error, and an
                              empty log verifies with zero
                              records
    blackbox://session/analyze
                              the session's analysis bundle as
                              JSON — the focus and its readable
                              focus line, the windowed
                              transcript and the whole log's
                              verification — the same bundle
                              the blackbox_analyze tool returns
                              and the analyze_session prompt
                              formats, through the shared
                              `_analyze_summary`, so the
                              resource, the tool and the prompt
                              always agree; `?focus=` (`errors`,
                              `cost`, `tool usage`, or anything
                              else; an empty `?focus=` is no
                              focus, like the tool) and the
                              same --since / --until / --last
                              window as `blackbox replay` ride
                              in the query string too, and
                              narrow the transcript only, while
                              the verification still covers the
                              whole log; an empty window is an
                              empty transcript, not an error,
                              and it calls no model — the
                              client analyses the bundle. A bad
                              bound, a reversed window, or
                              `last` combined with `since` /
                              `until` is an error
    blackbox://session/diff/{other_path}
                              the same diff as a resource template:
                              a client lists it with
                              resources/templates/list and reads it
                              by expanding the template with the
                              other run's log path, so the other
                              run is named in the URI itself instead
                              of a query parameter
    blackbox://session/trace/{seq}
                              one branch of the session's causal
                              trace as a resource template: the
                              subtree rooted at step seq, the same
                              node the blackbox://session/trace
                              resource carries for that step, so a
                              client can read one branch without
                              the whole tree — the same --since /
                              --until / --last window as
                              `blackbox trace` rides in the query
                              string after the step number too, and
                              narrows the session before the
                              subtree is built; `?type=` / `?model=`
                              / `?tool=` serves that step's subtree
                              within only that slice's trace, the
                              same filters as the trace resource
    blackbox://session/aggregates/model/{model}
                              one model's totals as a resource
                              template: calls, input/output tokens
                              and USD cost for that model — the
                              same entry the blackbox costs report
                              carries for that model, so a client
                              can read one model's spend without
                              the whole breakdown
    blackbox://session/aggregates/tool/{tool}
                              one tool's totals as a resource
                              template: calls, the input/output
                              tokens of the model calls that
                              invoked it, and their USD cost — the
                              same entry the blackbox costs report
                              carries for that tool, so a client
                              can read one tool's cost without the
                              whole breakdown
    blackbox://session/errors/tool/{tool}
                              one tool's error steps as a resource
                              template: the grouped errors for that
                              tool — the same groups the
                              blackbox://session/errors resource
                              carries for that tool, so a client
                              can read one tool's failures without
                              the whole error report
    blackbox://session/errors/model/{model}
                              one model's error steps as a resource
                              template: the grouped errors for that
                              model — the same groups the
                              blackbox://session/errors resource
                              carries for that model, so a client
                              can read one model's failures without
                              the whole error report
    blackbox://session/errors/type/{type}
                              one step type's error steps as a resource
                              template: the grouped errors for that
                              type — the same groups the
                              blackbox://session/errors resource
                              carries for that type, so a client
                              can read one type's failures without
                              the whole error report
    blackbox://session/record/{seq}
                              one step's raw record as a resource
                              template: the record for step seq as
                              JSON — the same record the
                              blackbox://session.json resource
                              carries for that step, so a client can
                              read one step without the whole log;
                              with `?before=` / `?after=` it returns
                              a bounded window of consecutive records
                              around the step instead — the same
                              window dict `blackbox show` and the
                              blackbox_show tool return — and with
                              `?since=` / `?until=` / `?last=`
                              the session is narrowed first, so a step
                              the window dropped is not in the session;
                              with `?type=` / `?model=` / `?tool=` the
                              record and its window are read within
                              only that slice's steps — the same
                              filters as the blackbox_show tool, so
                              `?before=` / `?after=` count neighbours
                              in that slice, `total` is the slice's
                              step count, the result names the slice,
                              and a step the filter drops is not in
                              the session (at most one filter)
    blackbox://session/transcript/{seq}
                              one step's formatted transcript line
                              as a resource template: the line the
                              blackbox://session resource carries
                              for step seq — the same line
                              `blackbox replay` prints for that
                              step — so a client can read one step
                              without the whole transcript; with
                              `?before=` / `?after=` it returns
                              a bounded window of consecutive lines
                              around the step instead — the same
                              window dict `blackbox transcript`
                              returns — and with `?since=` /
                              `?until=` / `?last=` the session is
                              narrowed first, so a step the window
                              dropped is not in the session; with
                              `?type=` / `?model=` / `?tool=` the
                              line and its window are read within
                              only that slice's steps — the same
                              filters as the record/{seq} template,
                              so `?before=` / `?after=` count
                              neighbours in that slice, `total` is
                              the slice's step count, the result
                              names the slice, and a step the
                              filter drops is not in the session
                              (at most one filter)
    blackbox://session/span/{seq}
                              one step as a single OTLP span as a
                              resource template: the span for step
                              seq — the step kind as the span name,
                              the step number as the span id,
                              start/end times from the record's
                              timestamps, and model/tool/token/cost
                              attributes where the record has them
                              (an unpriced call carries no cost,
                              never a guessed number) — so a client
                              can read one step as a span without
                              exporting the whole trace; with
                              `?causal=true` the span's parent comes
                              from the causal trace reconstruction
                              instead of the hash chain, and with
                              `?before=` / `?after=` it returns a
                              bounded window of consecutive spans
                              around the step instead — the same
                              window dict the blackbox_span tool
                              returns — and with `?since=` /
                              `?until=` / `?last=` the session is
                              narrowed first, so a step the window
                              dropped is not in the session; with
                              `?type=` / `?model=` /
                              `?tool=` the span and its window are
                              read within only that slice's steps
                              — the same filters as the record/{seq}
                              template, so `?before=` / `?after=`
                              count neighbours in that slice,
                              `total` is the slice's step count,
                              the result names the slice, and a
                              step the filter drops is not in the
                              session (at most one filter); the
                              filter only selects steps, so each
                              span is built from the windowed
                              session, like the blackbox_span tool
    analyze_session           a prompt template for analysing the
                              session (optional focus argument, and
                              optional since / until / last window
                              over the transcript, like
                              summarize_replay; the verification
                              still covers the whole log; the
                              same bundle the blackbox_analyze
                              tool returns as JSON and the
                              blackbox://session/analyze
                              resource serves)
    summarize_costs           a prompt template for summarising the
                              session's cost per model
    summarize_anomalies       a prompt template for summarising the
                              session's suspicious steps: error
                              results, repeated tool calls, unanswered
                              calls, redacted secrets
    summarize_sampling        a prompt template for summarising the
                              session's tail-sampling decisions: kept
                              vs sampled-out spans, which triggers
                              fired, parent gaps, and a per-model /
                              per-type breakdown of the sampled-out
                              spans, with the same keep_rate / seed /
                              slow_ms / max_cost_usd decision
                              parameters as summarize_tail_sample
    summarize_trace           a prompt template for summarising the
                              session's reconstructed causal trace:
                              step count, span-type breakdown, the
                              slowest steps, error steps, parent gaps,
                              and per-tool / per-model cost and token
                              totals — or, with 'type', 'model' or
                              'tool', only that slice's trace, the
                              same slice the trace resource's
                              ?type= / ?model= / ?tool= filter
                              returns, or, with 'seq', only the
                              subtree rooted at that step, like
                              `blackbox trace --seq`
    summarize_diff            a prompt template for summarising what
                              changed between this session and another
                              run: changed, added and removed steps,
                              per-model token and cost deltas, and
                              new vs fixed errors
    summarize_retention       a prompt template for summarising the
                              session's retention state: what earlier
                              compactions removed, how much history
                              is still in the log, and what the
                              default retention rules would remove
                              next — or, with 'projection'
                              ('keep-days' or 'keep-n'), only that
                              rule's dry-run projection, the same
                              slice the blackbox_retention tool's
                              'projection' argument returns
    summarize_aggregates      a prompt template for summarising the
                              session at a glance: step count and
                              duration, per-type and per-tool counts,
                              per-model tokens and cost, error
                              steps, the slowest step, and how many
                              records an earlier compaction removed
                              or sampling dropped — or, with
                              'model' or 'tool', only that model's
                              or tool's totals, the same slice the
                              blackbox_aggregates tool's 'model' /
                              'tool' argument returns
    summarize_errors          a prompt template for summarising the
                              session's recent error steps: grouped
                              by type, tool and model, with counts,
                              newest first, bounded
    summarize_watch           a prompt template for summarising one
                              poll of the session: the records after
                              a cursor, with the same filters and
                              time window as the blackbox_watch
                              tool, and the cursor to poll from
                              next
    summarize_query           a prompt template for summarising the
                              steps matching a query: the same
                              filter as the blackbox_query tool
                              and the blackbox://session/query
                              resource; count_only lists only the
                              match count, like `blackbox query
                              --count`
    summarize_verify          a prompt template for summarising the
                              session's hash-chain verification:
                              intact, or the first broken record
    summarize_replay          a prompt template for summarising the
                              session transcript, like
                              `blackbox replay`, with the same
                              since / until / last window
    summarize_span            a prompt template for summarising one
                              step as an OTLP span, or a bounded
                              window of spans around it, like the
                              blackbox_span tool
    summarize_show            a prompt template for summarising one
                              step's raw record, or a bounded
                              window of records around it, like
                              the blackbox_show tool
    summarize_transcript      a prompt template for summarising one
                              step's formatted transcript line, or
                              a bounded window of lines around it,
                              like the blackbox_transcript tool
    summarize_metrics         a prompt template for summarising the
                              session's OTLP metrics: per-model
                              calls, tokens, latency and cost, and
                              per-tool calls, like
                              `blackbox metrics`, with the same
                              service_name and since / until / last
                              window
    summarize_otel            a prompt template for summarising the
                              session as OTLP spans: one span per
                              step in a single trace, like
                              `blackbox otel`, with the same
                              service_name, since / until / last
                              window and causal-parent option
    summarize_tail_sample     a prompt template for summarising the
                              session's tail-sampled OTLP export:
                              only the spans the tail decision
                              keeps, like `blackbox tail-sample`,
                              with the same service_name,
                              keep_rate / seed / slow_ms /
                              max_cost_usd decision parameters,
                              since / until / last window and
                              causal option
    summarize_session_json    a prompt template for summarising the
                              session's raw records as JSON, hash
                              chain included, like the
                              blackbox_session_json tool,
                              `blackbox session-json` and the
                              blackbox://session.json resource,
                              with the same since / until / last
                              window
    summarize_export          a prompt template for summarising
                              what a live export would POST: the
                              same spans blackbox_export /
                              `blackbox export --live` would send
                              to the named endpoint, with the
                              same service_name, causal option,
                              max_retries / timeout limits and
                              since / until / last window — a
                              preview only, asking for it posts
                              nothing
    summarize_compact         a prompt template for summarising
                              what a compaction would remove:
                              the same dry-run result
                              blackbox_compact / `blackbox
                              compact --dry-run` would report
                              for the named keep_days / keep_n
                              limits (at least one, both
                              combined like the tool) — a
                              preview only, asking for it
                              removes nothing
    summarize_record          a prompt template for summarising
                              what recording a step (or a bulk
                              'steps' array) would append: the
                              same records blackbox_record /
                              `blackbox record` would write,
                              redacted and hash-chained from
                              the current head, with the same
                              type / payload / tokens / ts /
                              task / model arguments — a
                              preview only, asking for it
                              records nothing and renames
                              nothing
    summarize_sample          a prompt template for summarising
                              what asking the client for a
                              completion would send: the same
                              sampling/createMessage params
                              blackbox_sample would send,
                              redacted, with the same messages /
                              system_prompt / model_preferences /
                              max_tokens / include_context /
                              temperature / stop_sequences
                              arguments — a preview only,
                              asking for it samples nothing
                              and records nothing

Start it from the CLI:

    python -m blackbox mcp data/run.jsonl

and point any MCP client at that command as a stdio server. The
client handshake is the standard one: `initialize`, then
`notifications/initialized`, then `tools/list` / `tools/call`.

Sampling is a client capability, so the server asks the client for
completions instead of calling a model itself: the `blackbox_sample`
tool sends a `sampling/createMessage` request to the connected
client and returns the sampled text. The prompt is redacted before
it is sent, and the sampled completion is recorded in the log as a
`model_call` step, like any other model call. If the client
declines or does not support sampling, the tool reports an error
instead of failing the server. The `summarize_sample` prompt
previews the same request — the same params, through the shared
`sampling_params` — without sampling or recording anything. The
Sampler in `sampling.py` is the same request over stdio, usable
without the tool.
"""

import json
import re
import sys
from datetime import datetime, timezone
from urllib.parse import parse_qs, unquote, urlparse

from . import __version__
from .aggregates import (_window_records, cost_slice, cost_totals,
                        errors_slice, format_aggregates,
                        format_cost_slice, format_errors,
                        limit_errors, session_aggregates,
                        session_errors)
from .analyze import FOCUS_LINES as PROMPT_FOCUS_LINES
from .analyze import session_analyze
from .anomalies import format_anomalies, session_anomalies
from .compact import (compact_log, format_retention,
                      format_retention_projection, retention_slice,
                      session_retention)
from .costs import cost_for
from .live_export import (DEFAULT_MAX_RETRIES, DEFAULT_OTLP_ENDPOINT,
                          DEFAULT_TIMEOUT, OtlpHttpExporter)
from .otel import (MAX_SPAN_WINDOW, SERVICE_NAME, export_otlp,
                   export_otlp_metrics, session_span, span_window)
from .query import _parse_bound, _record_cost, query_records
from .session_json import session_records
from .recorder import (Recorder, _normalize_ts, _tokens_total,
                       format_record_result, record_result)
from .replay import (MAX_SHOW_WINDOW, MAX_TRANSCRIPT_WINDOW, _short,
                    diff_records, format_record, load_records,
                    model_usage,
                    session_diff, session_record,
                    session_transcript_step, show_window,
                    transcript_window)
from .sampling import (SAMPLING_METHOD, Sampler, SamplingDeclinedError,
                       SamplingError, SamplingNotSupportedError,
                       StdioTransport, sampling_params)
from .tail_sampling import (DEFAULT_MAX_COST_USD, DEFAULT_SLOW_MS,
                            _is_error, _span_durations_ms,
                            export_tail_sampled_otlp,
                            format_sampling, session_sampling,
                            tail_sample_records)
from .trace import (_label, _tree_depth, build_trace,
                    filter_trace_records, link_parents,
                    session_trace, trace_subtree)
from .verify import verify
from .watch import MAX_WATCH_RECORDS, watch_since

PROTOCOL_VERSION = "2024-11-05"
SERVER_NAME = "blackbox"
SERVER_VERSION = __version__

# JSON-RPC error codes.
PARSE_ERROR = -32700
INVALID_REQUEST = -32600
METHOD_NOT_FOUND = -32601
INVALID_PARAMS = -32602
INTERNAL_ERROR = -32603

# The largest window blackbox_trace returns: before + after + 1.
MAX_TRACE_WINDOW = 100


def _result(msg_id, result):
    return {"jsonrpc": "2.0", "id": msg_id, "result": result}


def _error(msg_id, code, message):
    return {"jsonrpc": "2.0", "id": msg_id,
            "error": {"code": code, "message": message}}


def _validate_bulk_steps(steps, owner="blackbox_record"):
    """Validate a record bulk `steps` array.

    The MCP analogue of the JSON array `blackbox record --stdin` /
    `--file` reads: each step is {"type": ..., "payload": {...},
    "tokens": ..., "ts": ...} with payload, tokens and ts optional.
    Every step is validated before any is recorded, so a bad batch
    records nothing — the same all-or-nothing rule as the CLI bulk
    path. Returns the normalised step dicts; raises ValueError with
    a plain message naming the offending step.
    """
    if not isinstance(steps, list) or not steps:
        raise ValueError("%s 'steps' must be a non-empty "
                         "array of step objects" % owner)
    validated = []
    for index, step in enumerate(steps):
        where = "steps step %d" % (index + 1)
        if not isinstance(step, dict):
            raise ValueError("%s: must be a JSON object" % where)
        event_type = step.get("type")
        if (not event_type or not isinstance(event_type, str)
                or event_type in ("summary", "checkpoint")):
            raise ValueError("%s: type must name a step type, not "
                             "'summary' or 'checkpoint'" % where)
        payload = step.get("payload", {})
        if not isinstance(payload, dict):
            raise ValueError("%s: payload must be a JSON object"
                             % where)
        tokens = step.get("tokens")
        if tokens is not None:
            if isinstance(tokens, bool):
                raise ValueError("%s: tokens must be an int or an "
                                 "input/output object" % where)
            if isinstance(tokens, int):
                if tokens < 0:
                    raise ValueError("%s: tokens must not be "
                                     "negative" % where)
            elif isinstance(tokens, dict):
                for key, value in tokens.items():
                    if (not isinstance(key, str)
                            or isinstance(value, bool)
                            or not isinstance(value, int)
                            or value < 0):
                        raise ValueError(
                            "%s: tokens object values must be "
                            "non-negative ints" % where)
            else:
                raise ValueError("%s: tokens must be an int or an "
                                 "input/output object" % where)
        ts = step.get("ts")
        if ts is not None:
            try:
                _normalize_ts(ts)
            except ValueError as exc:
                raise ValueError("%s: %s" % (where, exc)) from None
        validated.append({"type": event_type, "payload": payload,
                          "tokens": tokens, "ts": ts})
    return validated


def _validate_record_arguments(arguments, owner):
    """Validate record arguments for the tool or its prompt.

    `owner` is "blackbox_record" or "summarize_record" and
    names the caller in error messages. One validation for
    both, so the prompt previews exactly the append the tool
    would accept — and rejects exactly what it would reject:
    a bulk `steps` array (never combined with the single-step
    type / payload / tokens / ts) or one step's type /
    payload / tokens / ts, plus optional task / model session
    names. A reserved type ('summary' / 'checkpoint'), a
    non-object payload, negative, boolean or wrongly typed
    tokens, a bad or timezone-less ts, or an empty or wrongly
    typed name raises ValueError; nothing is recorded or
    renamed for any of them. Returns (steps, task, model)
    with steps the normalised step dicts — one dict for the
    single-step form.
    """
    task = arguments.get("task")
    model = arguments.get("model")
    for name, value in (("task", task), ("model", model)):
        if value is not None and (not isinstance(value, str)
                                  or not value):
            raise ValueError("%s %r must be a non-empty string"
                             % (owner, name))
    steps = arguments.get("steps")
    if steps is not None:
        if any(arguments.get(key) is not None
               for key in ("type", "payload", "tokens", "ts")):
            raise ValueError(
                "%s 'steps' cannot be combined with 'type', "
                "'payload', 'tokens' or 'ts' — each step "
                "carries its own" % owner)
        return _validate_bulk_steps(steps, owner), task, model
    event_type = arguments.get("type")
    if not isinstance(event_type, str) or not event_type:
        raise ValueError("%s needs a string 'type'" % owner)
    if event_type in ("summary", "checkpoint"):
        raise ValueError("%s 'type' must name a step type, "
                         "not 'summary' or 'checkpoint'" % owner)
    payload = arguments.get("payload")
    if payload is None:
        payload = {}
    if not isinstance(payload, dict):
        raise ValueError("%s 'payload' must be an object" % owner)
    # The single step, validated by the bulk rule so the two
    # forms can never drift (tokens, ts); only its messages
    # are reworded from "steps step 1" to the owner.
    try:
        steps = _validate_bulk_steps(
            [{"type": event_type, "payload": payload,
              "tokens": arguments.get("tokens"),
              "ts": arguments.get("ts")}], owner)
    except ValueError as exc:
        raise ValueError(str(exc).replace(
            "steps step 1: ", "%s " % owner, 1)) from None
    return steps, task, model



def _validate_sample_arguments(arguments, owner):
    """Validate sample arguments for the tool or its prompt.

    `owner` is "blackbox_sample" or "summarize_sample" and
    names the caller in the missing-messages error. The tool
    takes the MCP wire names (camelCase: systemPrompt,
    maxTokens, ...); the prompt takes the snake_case names
    every other prompt argument uses (system_prompt,
    max_tokens, ...). One validation for both, through the
    shared `sampling_params`, so the prompt previews exactly
    the request the tool would send — and rejects exactly
    what it would reject. Returns (messages, kwargs, params):
    the kwargs `Sampler.sample()` takes, and the redacted
    params it would send. Raises ValueError.
    """
    if arguments.get("messages") is None:
        raise ValueError("%s needs 'messages'" % owner)
    messages = arguments["messages"]
    wire = owner == "blackbox_sample"
    names = {"model_preferences": "modelPreferences" if wire
             else "model_preferences",
             "system_prompt": "systemPrompt" if wire
             else "system_prompt",
             "include_context": "includeContext" if wire
             else "include_context",
             "temperature": "temperature",
             "max_tokens": "maxTokens" if wire else "max_tokens",
             "stop_sequences": "stopSequences" if wire
             else "stop_sequences"}
    kwargs = {}
    for key, name in names.items():
        if name in arguments:
            kwargs[key] = arguments[name]
    params = sampling_params(messages, **kwargs)
    return messages, kwargs, params


TOOLS = [
    {
        "name": "blackbox_record",
        "description": ("Append one agent step to the blackbox log, "
                        "or a whole run at once with 'steps': an "
                        "array of step objects, each carrying its "
                        "own type, payload, tokens and ts — the "
                        "same bulk steps `blackbox record --stdin` "
                        "/ `--file` reads as a JSON array. Every "
                        "step is validated before any is recorded, "
                        "so a bad step, a reserved type, bad tokens "
                        "or a bad timestamp is an INVALID_PARAMS "
                        "error and nothing is recorded; 'steps' "
                        "cannot be combined with the single-step "
                        "'type' / 'payload' / 'tokens' / 'ts'. "
                        "The payload is redacted before it is hashed or "
                        "written, like every record. With 'ts' the step "
                        "carries that timestamp instead of now — the "
                        "same --ts `blackbox record` takes, normalised "
                        "to UTC; a timestamp that does not parse, or "
                        "carries no timezone, is an INVALID_PARAMS "
                        "error and nothing is recorded. With 'task' / "
                        "'model' the session is named for this and "
                        "later steps, like `blackbox record --task` / "
                        "`--model` (the summary carries them, and a "
                        "model_call with no model of its own is priced "
                        "against 'model'); without them the session "
                        "keeps its current names, and an empty or "
                        "wrongly typed name is an INVALID_PARAMS "
                        "error and nothing is recorded; the "
                        "summarize_record prompt previews the "
                        "same append without recording "
                        "anything. Returns the recorded-step "
                        "line formatted from the shared "
                        "record_result dict `blackbox record "
                        "--json` prints."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "type": {"type": "string",
                         "description": "Step type, e.g. model_call, "
                                        "tool_call, tool_result"},
                "payload": {"type": "object",
                            "description": "Step data"},
                "tokens": {"description": "Token count (int) or "
                                          "input/output split "
                                          "({\"input\": n, \"output\": n})"},
                "ts": {"type": "string",
                       "description": "ISO 8601 timestamp for the "
                                      "step, with a timezone, e.g. "
                                      "2026-11-24T01:00:00Z (default: "
                                      "now) — the same --ts "
                                      "`blackbox record` takes"},
                "task": {"type": "string",
                         "description": "Name the session's task, "
                                        "like `blackbox record "
                                        "--task` (default: keep the "
                                        "session's current task)"},
                "model": {"type": "string",
                          "description": "Name the session's model, "
                                         "like `blackbox record "
                                         "--model` (default: keep "
                                         "the session's current "
                                         "model)"},
                "steps": {"type": "array",
                          "description": "Bulk steps, like the "
                                         "JSON array `blackbox "
                                         "record --stdin` / "
                                         "`--file` reads: each "
                                         "step carries its own "
                                         "type and optionally "
                                         "payload, tokens and ts; "
                                         "cannot be combined with "
                                         "the single-step type / "
                                         "payload / tokens / ts",
                          "items": {
                              "type": "object",
                              "properties": {
                                  "type": {"type": "string"},
                                  "payload": {"type": "object"},
                                  "tokens": {"description":
                                             "Token count (int) "
                                             "or input/output "
                                             "split"},
                                  "ts": {"type": "string"},
                              },
                              "required": ["type"],
                          }},
            },
            "anyOf": [{"required": ["type"]},
                      {"required": ["steps"]}],
        },
    },
    {
        "name": "blackbox_verify",
        "description": ("Check the log's hash chain and report whether "
                        "it is intact, or the first broken record — "
                        "the same shared `verify` result the "
                        "blackbox://session/verify resource serves "
                        "as JSON and the summarize_verify prompt "
                        "lists. Takes no arguments; the whole log "
                        "is verified."),
        "inputSchema": {"type": "object", "properties": {}},
    },
    {
        "name": "blackbox_replay",
        "description": ("Read the log back as a readable transcript, "
                        "like `blackbox replay`. With 'since' / "
                        "'until' / 'last' only the steps in that "
                        "time window, the same window as "
                        "`blackbox replay`; the summary and "
                        "checkpoint records are kept untouched, so "
                        "the transcript still ends with the whole "
                        "log's totals. A bad bound, a reversed "
                        "window, 'last' combined with 'since' / "
                        "'until', or a wrongly typed argument is "
                        "an INVALID_PARAMS error."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
        },
    },
    {
        "name": "blackbox_query",
        "description": ("Filter the log's steps, like `blackbox query`: "
                        "by type, model, tool, minimum tokens, minimum "
                        "USD cost, errors only, and time range. Returns "
                        "the matching steps as JSON, with the match "
                        "count, token total and priced cost total — "
                        "the same dict the blackbox://session/query "
                        "resource serves and the summarize_query "
                        "prompt lists, through the shared "
                        "`_query_summary`. With 'countOnly' only "
                        "the match count is returned, like "
                        "`blackbox query --count`."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "type": {"type": "array",
                         "items": {"type": "string"},
                         "description": "Step types to keep, e.g. "
                                        "[\"model_call\", \"tool_call\"]"},
                "model": {"type": "string",
                          "description": "model_call steps for this "
                                         "model (case-insensitive)"},
                "tool": {"type": "string",
                         "description": "tool_call / tool_result steps "
                                        "for this tool (case-insensitive)"},
                "minTokens": {"type": "integer",
                              "description": "Keep steps with at least "
                                             "this many tokens"},
                "minCost": {"type": "number",
                            "description": "Keep model_call steps costing "
                                           "at least this many USD"},
                "errorsOnly": {"type": "boolean",
                               "description": "Keep only steps that look "
                                              "like errors"},
                "countOnly": {"type": "boolean",
                              "description": "Return only the match "
                                             "count, like `blackbox "
                                             "query --count`"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
        },
    },
    {
        "name": "blackbox_cost",
        "description": ("Cost totals for the session, like `blackbox "
                        "costs`: per-model and per-tool calls, tokens "
                        "and USD cost. With no arguments returns the "
                        "whole breakdown; with 'model' or 'tool' "
                        "returns just that model's or tool's slice. "
                        "With 'since' / 'until' / 'last' only the "
                        "steps in that window."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "model": {"type": "string",
                          "description": "One model's totals only, "
                                         "e.g. \"gpt-5\""},
                "tool": {"type": "string",
                         "description": "One tool's totals only, "
                                        "e.g. \"search\""},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
        },
    },
    {
        "name": "blackbox_aggregates",
        "description": ("Session totals for the session, like `blackbox "
                        "aggregates`: step count and duration, "
                        "per-type and per-tool counts, per-model "
                        "tokens and USD cost, error steps, the "
                        "slowest step, and how many records an "
                        "earlier compaction removed or sampling "
                        "dropped. With no arguments the whole "
                        "session; with 'model' or 'tool' just that "
                        "model's or tool's slice, the same entry "
                        "the aggregates/model and aggregates/tool "
                        "templates serve; with 'since' / 'until' / "
                        "'last' only the steps in that window."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "model": {"type": "string",
                          "description": "One model's totals only, "
                                         "e.g. \"gpt-5\" — cannot "
                                         "be combined with tool"},
                "tool": {"type": "string",
                         "description": "One tool's totals only, "
                                        "e.g. \"search\" — cannot "
                                        "be combined with model"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
        },
    },
    {
        "name": "blackbox_errors",
        "description": ("The session's error steps as JSON, like the "
                        "blackbox://session/errors resource: the "
                        "error count, the error steps grouped by "
                        "type, tool and model with counts and step "
                        "numbers (groups newest first, step numbers "
                        "newest first), and the error step numbers "
                        "in log order. With no arguments the whole "
                        "session; with 'type' only that step type's "
                        "error steps, the same slice `blackbox "
                        "errors --type` prints; with 'tool' or "
                        "'model' only that tool's or model's error "
                        "steps, the same slice `blackbox errors "
                        "--tool` / `--model` prints (at most one of "
                        "'type' / 'tool' / 'model'); with 'since' / "
                        "'until' / 'last' only the steps in that "
                        "window; with 'limit' only the newest that "
                        "many groups, the same bound the "
                        "summarize_errors prompt's limit argument "
                        "applies, keeping the total error count and "
                        "reporting how many groups were omitted."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "type": {"type": "string",
                         "description": "Only this step type's error "
                                        "steps, e.g. tool_result — "
                                        "cannot be combined with "
                                        "tool or model"},
                "tool": {"type": "string",
                         "description": "Only this tool's error "
                                        "steps, e.g. fetch — cannot "
                                        "be combined with type or "
                                        "model"},
                "model": {"type": "string",
                          "description": "Only this model's error "
                                         "steps, e.g. gpt-5 — cannot "
                                         "be combined with type or "
                                         "tool"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
                "limit": {"type": "integer",
                          "description": "Only the newest this many "
                                         "error groups, a positive "
                                         "integer — the same bound "
                                         "the summarize_errors "
                                         "prompt's limit argument "
                                         "applies (default 10 there; "
                                         "unbounded here)"},
            },
        },
    },
    {
        "name": "blackbox_trace",
        "description": ("One step's full record as JSON, like the "
                        "blackbox://session/record/{seq} template: "
                        "the record for step 'seq', or with 'before' "
                        "/ 'after' a bounded window of consecutive "
                        "steps around it, in log order. With 'since' "
                        "/ 'until' / 'last' only the steps in that "
                        "window. With 'type', 'model' or 'tool' the "
                        "record and its window are read within only "
                        "that step type's, model's or tool's steps "
                        "— the same exact name match as the "
                        "blackbox://session/record/{seq} and "
                        "trace/{seq} templates' "
                        "?type= / ?model= / ?tool= filters, so "
                        "'before' / 'after' count neighbours in "
                        "that slice and a step the filter drops is "
                        "not in the session (at most one of 'type' "
                        "/ 'model' / 'tool')."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "seq": {"type": "integer",
                        "description": "Step number to trace"},
                "before": {"type": "integer",
                           "description": "Consecutive steps before "
                                          "seq to include (default 0)"},
                "after": {"type": "integer",
                          "description": "Consecutive steps after "
                                         "seq to include (default 0)"},
                "type": {"type": "string",
                         "description": "Only this step type's "
                                        "steps, e.g. model_call — "
                                        "cannot be combined with "
                                        "model or tool"},
                "model": {"type": "string",
                          "description": "Only this model's steps, "
                                         "e.g. gpt-5 — cannot be "
                                         "combined with type or "
                                         "tool"},
                "tool": {"type": "string",
                         "description": "Only this tool's steps, "
                                        "e.g. search — cannot be "
                                        "combined with type or "
                                        "model"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
            "required": ["seq"],
        },
    },
    {
        "name": "blackbox_diff",
        "description": ("What changed between this session and another "
                        "run, like `blackbox diff --json`: changed, added and "
                        "removed steps (position by position), per-model "
                        "token and cost deltas, and new vs fixed errors. "
                        "With 'since' / 'until' / 'last' only the steps "
                        "in that window are compared."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "otherPath": {"type": "string",
                              "description": "Path to the other run's "
                                             "log (.jsonl or .db)"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
            "required": ["otherPath"],
        },
    },
    {
        "name": "blackbox_span",
        "description": ("One step as a single OTLP span, like the "
                        "blackbox://session/span/{seq} template: "
                        "the span for step 'seq', or with 'before' "
                        "/ 'after' a bounded window of consecutive "
                        "spans around it, in log order. With 'since' "
                        "/ 'until' / 'last' only the steps in that "
                        "window. With 'type', 'model' or 'tool' the "
                        "span and its window are read within only "
                        "that step type's, model's or tool's steps "
                        "— the same exact name match as the "
                        "blackbox://session/span/{seq} template's "
                        "?type= / ?model= / ?tool= filters, so "
                        "'before' / 'after' count neighbours in "
                        "that slice and a step the filter drops is "
                        "not in the session (at most one of 'type' "
                        "/ 'model' / 'tool'). With 'causal' true "
                        "each span's parent comes from the causal "
                        "trace reconstruction instead of the hash "
                        "chain, the same tree blackbox trace "
                        "prints."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "seq": {"type": "integer",
                        "description": "Step number to span"},
                "before": {"type": "integer",
                           "description": "Consecutive steps before "
                                          "seq to include (default 0)"},
                "after": {"type": "integer",
                          "description": "Consecutive steps after "
                                         "seq to include (default 0)"},
                "type": {"type": "string",
                         "description": "Only this step type's "
                                        "steps, e.g. model_call — "
                                        "cannot be combined with "
                                        "model or tool"},
                "model": {"type": "string",
                          "description": "Only this model's steps, "
                                         "e.g. gpt-5 — cannot be "
                                         "combined with type or "
                                         "tool"},
                "tool": {"type": "string",
                         "description": "Only this tool's steps, "
                                        "e.g. search — cannot be "
                                        "combined with type or "
                                        "model"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
                "causal": {"type": "boolean",
                           "description": "Take each span's parent "
                                          "from the causal trace "
                                          "reconstruction instead of "
                                          "the hash chain (default "
                                          "false)"},
            },
            "required": ["seq"],
        },
    },
    {
        "name": "blackbox_transcript",
        "description": ("One step's formatted transcript line, like "
                        "the blackbox://session/transcript/{seq} "
                        "template: the line for step 'seq' — the same "
                        "line `blackbox replay` prints for that step, "
                        "including the prompt line of a model_call — "
                        "or with 'before' / 'after' a bounded window "
                        "of consecutive lines around it, in log order. "
                        "With 'since' / 'until' / 'last' only the "
                        "steps in that window. With 'type', 'model' "
                        "or 'tool' the line and its window are read "
                        "within only that step type's, model's or "
                        "tool's steps — the same exact name match as "
                        "the blackbox://session/transcript/{seq} "
                        "template's ?type= / ?model= / ?tool= "
                        "filters, so 'before' / 'after' count "
                        "neighbours in that slice and a step the "
                        "filter drops is not in the session (at most "
                        "one of 'type' / 'model' / 'tool')."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "seq": {"type": "integer",
                        "description": "Step number to transcribe"},
                "before": {"type": "integer",
                           "description": "Consecutive steps before "
                                          "seq to include (default 0)"},
                "after": {"type": "integer",
                          "description": "Consecutive steps after "
                                         "seq to include (default 0)"},
                "type": {"type": "string",
                         "description": "Only this step type's "
                                        "steps, e.g. model_call — "
                                        "cannot be combined with "
                                        "model or tool"},
                "model": {"type": "string",
                          "description": "Only this model's steps, "
                                         "e.g. gpt-5 — cannot be "
                                         "combined with type or "
                                         "tool"},
                "tool": {"type": "string",
                         "description": "Only this tool's steps, "
                                        "e.g. search — cannot be "
                                        "combined with type or "
                                        "model"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
            "required": ["seq"],
        },
    },
    {
        "name": "blackbox_show",
        "description": ("One step's raw record as JSON, like "
                        "`blackbox show` and the "
                        "blackbox://session/record/{seq} template: "
                        "the record for step 'seq' — hash chain "
                        "included, byte for byte — or with 'before' "
                        "/ 'after' a bounded window of consecutive "
                        "records around it, in log order. With "
                        "'since' / 'until' / 'last' only the steps "
                        "in that window. With 'type', 'model' or "
                        "'tool' the record and its window are read "
                        "within only that step type's, model's or "
                        "tool's steps — the same exact name match "
                        "as the blackbox://session/record/{seq} "
                        "template's ?type= / ?model= / ?tool= "
                        "filters, so 'before' / 'after' count "
                        "neighbours in that slice and a step the "
                        "filter drops is not in the session (at "
                        "most one of 'type' / 'model' / 'tool'). "
                        "Unfiltered, the summary and checkpoint "
                        "records can be shown too, since they are "
                        "records in the log; a filtered read never "
                        "serves them."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "seq": {"type": "integer",
                        "description": "Step number to show"},
                "before": {"type": "integer",
                           "description": "Consecutive records "
                                          "before seq to include "
                                          "(default 0)"},
                "after": {"type": "integer",
                          "description": "Consecutive records "
                                         "after seq to include "
                                         "(default 0)"},
                "type": {"type": "string",
                         "description": "Only this step type's "
                                        "steps, e.g. model_call — "
                                        "cannot be combined with "
                                        "model or tool"},
                "model": {"type": "string",
                          "description": "Only this model's steps, "
                                         "e.g. gpt-5 — cannot be "
                                         "combined with type or "
                                         "tool"},
                "tool": {"type": "string",
                         "description": "Only this tool's steps, "
                                        "e.g. search — cannot be "
                                        "combined with type or "
                                        "model"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
            "required": ["seq"],
        },
    },
    {
        "name": "blackbox_watch",
        "description": ("The records recorded after a given seq, "
                        "as JSON — one poll of `blackbox watch`, "
                        "so a client can follow a live session "
                        "without holding a tail open: the raw "
                        "records with a seq greater than "
                        "'afterSeq' (default -1, the whole log), "
                        "in log order, at most 'limit' of them "
                        "(default and maximum 100), with the "
                        "match count, whether more were left "
                        "over, the log's latest seq and "
                        "'next_after_seq', the cursor to poll "
                        "from next. The cursor advances past "
                        "filtered-out steps too, but never past "
                        "the summary record, whose seq a resumed "
                        "log reuses for its next step. With "
                        "'type' (a list of step types, like "
                        "`blackbox watch --type` repeated), "
                        "'model', 'tool', 'errorsOnly', "
                        "'minTokens' or 'minCost' only the steps "
                        "passing those filters are returned — "
                        "the same match and cost rules as "
                        "`blackbox watch`, filters combining "
                        "with AND; with 'since' / 'until' / "
                        "'last' only the steps in that time "
                        "window, the same window as `blackbox "
                        "watch`. The summary is returned only "
                        "when 'type' lists \"summary\", or with "
                        "no filter at all. A type, model or tool "
                        "the session does not have yet is not an "
                        "error — it may be recorded later, which "
                        "is the point of polling. A bad bound, a "
                        "reversed window, 'last' combined with "
                        "'since' / 'until', or a wrongly typed "
                        "argument is an INVALID_PARAMS error."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "afterSeq": {"type": "integer",
                             "description": "Return records with a "
                                            "seq greater than this "
                                            "(default -1, the "
                                            "whole log)"},
                "limit": {"type": "integer",
                          "description": "Most records to return, "
                                         "1 to 100 (default 100)"},
                "type": {"type": "array",
                         "items": {"type": "string"},
                         "description": "Step types to keep, e.g. "
                                        "[\"tool_call\", "
                                        "\"tool_result\"]"},
                "model": {"type": "string",
                          "description": "model_call steps for this "
                                         "model (case-insensitive)"},
                "tool": {"type": "string",
                         "description": "tool_call / tool_result "
                                        "steps for this tool "
                                        "(case-insensitive)"},
                "errorsOnly": {"type": "boolean",
                               "description": "Keep only steps that "
                                              "look like errors"},
                "minTokens": {"type": "integer",
                              "description": "Keep steps with at "
                                             "least this many "
                                             "tokens"},
                "minCost": {"type": "number",
                            "description": "Keep model_call steps "
                                           "costing at least this "
                                           "many USD"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
        },
    },
    {
        "name": "blackbox_retention",
        "description": ("The session's retention state as JSON, like "
                        "the summarize_retention prompt: what earlier "
                        "compactions removed (certified by the "
                        "checkpoint — the removed count and the head "
                        "hash, never the removed records), how much "
                        "history is still in the log and how old it "
                        "is, and what `blackbox compact --keep-days` "
                        "and `--keep-n` would remove next, as dry "
                        "runs. With 'keepDays' / 'keepN' the "
                        "projections use those limits; with 'since' / "
                        "'until' / 'last' only the steps in that "
                        "window are counted, while the checkpoint "
                        "line and the projections still describe the "
                        "whole log. With 'projection' "
                        "('keep-days' or 'keep-n') only that rule's "
                        "dry-run projection is returned — the same "
                        "slice `blackbox retention --projection` "
                        "prints and the retention templates serve."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "keepDays": {"type": "integer",
                             "description": "Project --keep-days with "
                                            "this many days (default "
                                            "30)"},
                "keepN": {"type": "integer",
                          "description": "Project --keep-n with this "
                                         "many records (default 1000)"},
                "projection": {"type": "string",
                               "enum": ["keep-days", "keep-n"],
                               "description": "Return only this "
                                              "rule's dry-run "
                                              "projection, like "
                                              "`blackbox retention "
                                              "--projection`"},
                "since": {"type": "string",
                          "description": "Keep steps at or after this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or before this "
                                         "ISO 8601 timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the last this "
                                        "long, a duration like 10m — "
                                        "cannot be combined with since "
                                        "or until"},
            },
        },
    },
    {
        "name": "blackbox_compact",
        "description": ("Compact the log itself, like `blackbox "
                        "compact`: drop the records outside the "
                        "limits and anchor them with a hash-chain "
                        "checkpoint record (the removed count and "
                        "the head hash — the removed records "
                        "themselves are gone), so verify still "
                        "passes on the compacted log — the write "
                        "side of blackbox_retention's dry-run "
                        "projections, through the shared "
                        "`compact_log`, so the tool and the "
                        "command always agree. 'keepDays' keeps "
                        "records from the last that many days "
                        "(like --keep-days), 'keepN' keeps the "
                        "newest that many records (like "
                        "--keep-n); at least one is required, and "
                        "with both a record must satisfy both to "
                        "be kept. 'dryRun' true reports what "
                        "would be removed without writing "
                        "anything, like --dry-run. Returns the "
                        "compaction result as JSON (changed, "
                        "compacted, kept, head_hash, "
                        "checkpoint_hash, cutoff_ts, path — "
                        "the same result `blackbox compact "
                        "--json` prints); nothing to "
                        "remove means changed is false and the log "
                        "is left byte-identical. After a real "
                        "compaction the Recorder reopens on the "
                        "compacted log, so recording continues on "
                        "the new chain. No limit, a negative or "
                        "wrongly typed limit, or a non-boolean "
                        "'dryRun' is an INVALID_PARAMS error and "
                        "nothing is removed; the "
                        "summarize_compact prompt previews the "
                        "same dry run without removing "
                        "anything."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "keepDays": {"type": "number",
                             "description": "Keep records from the "
                                            "last this many days, "
                                            "like --keep-days"},
                "keepN": {"type": "integer",
                          "description": "Keep the newest this "
                                         "many records, like "
                                         "--keep-n"},
                "dryRun": {"type": "boolean",
                           "description": "Report what would be "
                                          "removed without "
                                          "writing anything, like "
                                          "--dry-run (default "
                                          "false)"},
            },
        },
    },
    {
        "name": "blackbox_tail_sample",
        "description": ("The session's tail-sampled OTLP span "
                        "export as JSON — only the spans the "
                        "tail decision keeps (a trace with an "
                        "error, a slow span or a high cost kept "
                        "whole, a boring trace sampled down), "
                        "with the 'tail_sampling' decision "
                        "recorded alongside so the export is "
                        "honest about what it kept and why — "
                        "the same dict `blackbox tail-sample` "
                        "exports, the "
                        "blackbox://session/tail-sample "
                        "resource serves and the "
                        "summarize_tail_sample prompt "
                        "summarises, through the shared "
                        "`export_tail_sampled_otlp`, so the "
                        "tool, the resource, the prompt and "
                        "the CLI always agree. 'serviceName' "
                        "names the resource `service.name` "
                        "(default 'blackbox', like "
                        "`--service-name`), 'keepRate' "
                        "(default 0.5), 'seed' (default 0, so "
                        "the choice is reproducible rather "
                        "than the CLI's random default, like "
                        "the prompt and the resource), "
                        "'slowMs' (default 5000) and "
                        "'maxCostUsd' (default 1.0) are the "
                        "decision parameters, 'causal' true "
                        "pulls in a kept span's causal "
                        "ancestors and takes parents from the "
                        "causal trace reconstruction, and "
                        "with 'since' / 'until' / 'last' only "
                        "the steps in that window, the same "
                        "window as `blackbox tail-sample`, "
                        "judged before the tail decision; an "
                        "empty window is an empty span list "
                        "with a zeroed decision, not an "
                        "error. An empty 'serviceName', a "
                        "'keepRate' outside (0, 1], a "
                        "non-integer 'seed', a decision "
                        "parameter that is not a finite "
                        "number, a bad bound, a reversed "
                        "window, 'last' combined with "
                        "'since' / 'until', or a wrongly "
                        "typed argument is an INVALID_PARAMS "
                        "error."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "serviceName": {"type": "string",
                                "description": "The resource's "
                                               "service.name "
                                               "attribute "
                                               "(default "
                                               "'blackbox'), like "
                                               "`blackbox "
                                               "tail-sample "
                                               "--service-name`"},
                "keepRate": {"type": "number",
                             "description": "Probability of "
                                            "keeping a span of "
                                            "a boring trace, "
                                            "in (0, 1] (default "
                                            "0.5), like "
                                            "`--keep-rate`"},
                "seed": {"type": "integer",
                         "description": "Seed the keep/drop "
                                        "choice (default 0, "
                                        "so the decision is "
                                        "reproducible), like "
                                        "`--seed`"},
                "slowMs": {"type": "number",
                           "description": "A span slower than "
                                          "this many "
                                          "milliseconds keeps "
                                          "the whole trace "
                                          "(default 5000), "
                                          "like `--slow-ms`"},
                "maxCostUsd": {"type": "number",
                               "description": "A trace costing "
                                              "more than this "
                                              "many USD keeps "
                                              "the whole trace "
                                              "(default 1.0), "
                                              "like "
                                              "`--max-cost-usd`"},
                "causal": {"type": "boolean",
                           "description": "Keep a sampled "
                                          "span's causal "
                                          "ancestors too and "
                                          "take parents from "
                                          "the causal trace "
                                          "reconstruction, "
                                          "like `--causal`"},
                "since": {"type": "string",
                          "description": "Keep steps at or "
                                         "after this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or "
                                         "before this ISO "
                                         "8601 timestamp with "
                                         "a timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the "
                                        "last this long, a "
                                        "duration like 10m — "
                                        "cannot be combined "
                                        "with since or until"},
            },
        },
    },
    {
        "name": "blackbox_metrics",
        "description": ("The session's OTLP metrics export as "
                        "JSON: per-model calls, input / output "
                        "tokens, latency and USD cost where "
                        "priced, and per-tool calls — the "
                        "same dict `blackbox metrics` exports, "
                        "the blackbox://session/metrics "
                        "resource serves and the "
                        "summarize_metrics prompt summarises, "
                        "through the shared "
                        "`export_otlp_metrics`, so the tool, "
                        "the resource, the prompt and the CLI "
                        "always agree. 'serviceName' names the "
                        "resource `service.name` (default "
                        "'blackbox', like `--service-name`), "
                        "and with 'since' / 'until' / 'last' "
                        "only the steps in that window, the "
                        "same window as `blackbox metrics`, "
                        "narrowing the session before the "
                        "metrics are computed, latency "
                        "measured between the kept steps; an "
                        "empty window is an empty metrics "
                        "list, not an error, and a signal with "
                        "no data points is absent, not zero. "
                        "An empty 'serviceName', a bad bound, "
                        "a reversed window, 'last' combined "
                        "with 'since' / 'until', or a wrongly "
                        "typed argument is an INVALID_PARAMS "
                        "error."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "serviceName": {"type": "string",
                                "description": "The resource's "
                                               "service.name "
                                               "attribute "
                                               "(default "
                                               "'blackbox'), like "
                                               "`blackbox "
                                               "metrics "
                                               "--service-name`"},
                "since": {"type": "string",
                          "description": "Keep steps at or "
                                         "after this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or "
                                         "before this ISO "
                                         "8601 timestamp with "
                                         "a timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the "
                                        "last this long, a "
                                        "duration like 10m — "
                                        "cannot be combined "
                                        "with since or until"},
            },
        },
    },
    {
        "name": "blackbox_otel",
        "description": ("The session's OTLP span export as JSON: "
                        "one span per step in a single trace — "
                        "the same dict `blackbox otel` exports, "
                        "the blackbox://session/otel resource "
                        "serves and the summarize_otel prompt "
                        "summarises, through the shared "
                        "`export_otlp`, so the tool, the "
                        "resource, the prompt and the CLI "
                        "always agree. 'serviceName' names the "
                        "resource `service.name` (default "
                        "'blackbox', like `--service-name`), "
                        "'causal' true takes span parents from "
                        "the causal trace reconstruction "
                        "instead of the hash chain (like "
                        "`--causal`), and with 'since' / "
                        "'until' / 'last' only the steps in "
                        "that window, the same window as "
                        "`blackbox otel`, narrowing the "
                        "session before spans are built, the "
                        "last kept step still running to the "
                        "summary timestamp; an empty window "
                        "is an empty span list, not an error. "
                        "An empty 'serviceName', a non-boolean "
                        "'causal', a bad bound, a reversed "
                        "window, 'last' combined with 'since' "
                        "/ 'until', or a wrongly typed "
                        "argument is an INVALID_PARAMS "
                        "error."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "serviceName": {"type": "string",
                                "description": "The resource's "
                                               "service.name "
                                               "attribute "
                                               "(default "
                                               "'blackbox'), like "
                                               "`blackbox otel "
                                               "--service-name`"},
                "causal": {"type": "boolean",
                           "description": "Take span parents "
                                          "from the causal "
                                          "trace "
                                          "reconstruction "
                                          "instead of the "
                                          "hash chain, like "
                                          "`--causal`"},
                "since": {"type": "string",
                          "description": "Keep steps at or "
                                         "after this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or "
                                         "before this ISO "
                                         "8601 timestamp with "
                                         "a timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the "
                                        "last this long, a "
                                        "duration like 10m — "
                                        "cannot be combined "
                                        "with since or until"},
            },
        },
    },
    {
        "name": "blackbox_export",
        "description": ("POST the session's OTLP spans to a "
                        "collector, like `blackbox export "
                        "--live`: the same spans "
                        "`blackbox_otel` returns (the "
                        "file/stdout half of `blackbox "
                        "export`), sent through the shared "
                        "`OtlpHttpExporter.export_log`, so "
                        "the tool and the command always "
                        "agree. 'endpoint' is the collector "
                        "URL (default "
                        "http://localhost:4318/v1/traces, "
                        "like --otlp-endpoint; http or "
                        "https only), 'serviceName' names "
                        "the resource `service.name` "
                        "(default 'blackbox', like "
                        "--service-name), 'causal' true "
                        "takes span parents from the causal "
                        "trace reconstruction instead of "
                        "the hash chain (like --causal), "
                        "'maxRetries' (default 3, like "
                        "--max-retries) retries connection "
                        "errors and 429 / 5xx responses "
                        "with backoff, 'timeout' (default "
                        "10 seconds, like --timeout) bounds "
                        "each POST, and with 'since' / "
                        "'until' / 'last' only the steps in "
                        "that window are exported, the same "
                        "window as `blackbox export`. "
                        "Returns the export result as JSON "
                        "(ok, endpoint, exported_spans, "
                        "dropped_spans, posts, "
                        "failed_posts, error); a collector "
                        "that rejects or never answers is "
                        "an ok-false result with isError "
                        "set, not a protocol error, like "
                        "the CLI's 'export failed' line. A "
                        "non-http(s) or hostless 'endpoint', "
                        "an empty 'serviceName', a "
                        "non-boolean 'causal', a negative "
                        "or non-integer 'maxRetries', a "
                        "non-positive or non-finite "
                        "'timeout', a bad bound, a "
                        "reversed window, 'last' combined "
                        "with 'since' / 'until', or a "
                        "wrongly typed argument is an "
                        "INVALID_PARAMS error and nothing "
                        "is posted."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "endpoint": {"type": "string",
                             "description": "Collector URL "
                                            "to POST spans "
                                            "to (default "
                                            "http://localhost:4318/v1/traces), "
                                            "like "
                                            "--otlp-endpoint"},
                "serviceName": {"type": "string",
                                "description": "The resource's "
                                               "service.name "
                                               "attribute "
                                               "(default "
                                               "'blackbox'), like "
                                               "`blackbox export "
                                               "--service-name`"},
                "causal": {"type": "boolean",
                           "description": "Take span parents "
                                          "from the causal "
                                          "trace "
                                          "reconstruction "
                                          "instead of the "
                                          "hash chain, like "
                                          "`--causal`"},
                "maxRetries": {"type": "integer",
                               "description": "Retries after "
                                              "the first "
                                              "attempt on "
                                              "connection "
                                              "errors and "
                                              "429 / 5xx "
                                              "(default 3), "
                                              "like "
                                              "--max-retries"},
                "timeout": {"type": "number",
                            "description": "Seconds to wait "
                                           "for each POST "
                                           "(default 10), "
                                           "like --timeout"},
                "since": {"type": "string",
                          "description": "Keep steps at or "
                                         "after this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or "
                                         "before this ISO "
                                         "8601 timestamp with "
                                         "a timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the "
                                        "last this long, a "
                                        "duration like 10m — "
                                        "cannot be combined "
                                        "with since or until"},
            },
        },
    },
    {
        "name": "blackbox_anomalies",
        "description": ("The session's suspicious steps as JSON: "
                        "error results, the same tool called "
                        "with identical arguments more than "
                        "once, tool calls with no matching "
                        "result, and steps that had a secret "
                        "redacted before writing — the same "
                        "findings the summarize_anomalies "
                        "prompt lists and the "
                        "blackbox://session/anomalies "
                        "resource serves, through the shared "
                        "`_anomaly_findings`, so the tool, "
                        "the resource and the prompt always "
                        "agree. Each finding "
                        "carries its 'kind' (error_result, "
                        "repeated_tool_call, "
                        "unanswered_tool_call or "
                        "redacted_secret), the step number(s) "
                        "and the prompt's readable 'message'; "
                        "a repeated call may be a legitimate "
                        "retry, so these are leads, not "
                        "verdicts. With 'since' / 'until' / "
                        "'last' only the steps in that window "
                        "are checked, the same window as "
                        "`blackbox query` and the "
                        "summarize_anomalies prompt; a clean "
                        "session or an empty window is an "
                        "empty findings list, not an error. "
                        "A bad bound, a reversed window, "
                        "'last' combined with 'since' / "
                        "'until', or a wrongly typed argument "
                        "is an INVALID_PARAMS error."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "since": {"type": "string",
                          "description": "Keep steps at or "
                                         "after this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or "
                                         "before this ISO "
                                         "8601 timestamp with "
                                         "a timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the "
                                        "last this long, a "
                                        "duration like 10m — "
                                        "cannot be combined "
                                        "with since or until"},
            },
        },
    },
    {
        "name": "blackbox_sampling",
        "description": ("The session's tail-sampling decision as "
                        "JSON: kept vs sampled-out spans, which "
                        "triggers fired, parent gaps, the kept "
                        "and sampled-out step numbers, and a "
                        "per-model / per-type breakdown of the "
                        "sampled-out spans — the same decision "
                        "the summarize_sampling prompt lists "
                        "and the blackbox://session/sampling "
                        "resource serves and `blackbox "
                        "sampling` prints, through the shared "
                        "`session_sampling` over "
                        "`tail_sample_records`, so the tool, "
                        "the resource, the prompt and the "
                        "command always agree. "
                        "'keepRate' (default 0.5), 'seed' "
                        "(default 0, so the choice is "
                        "reproducible rather than the CLI's "
                        "random default, like the prompt), "
                        "'slowMs' (default 5000) and "
                        "'maxCostUsd' (default 1.0) are the "
                        "decision parameters, and with "
                        "'since' / 'until' / 'last' only the "
                        "steps in that window are decided on, "
                        "the same window as `blackbox "
                        "tail-sample`, so the triggers are "
                        "judged on the windowed steps only; "
                        "an empty session or window is a "
                        "zeroed decision, not an error, and "
                        "an unpriced session costs None, "
                        "never a guessed number. The decision "
                        "describes an export only: sampled-out "
                        "spans are still in the log. A "
                        "'keepRate' outside (0, 1], a "
                        "non-integer 'seed', a decision "
                        "parameter that is not a finite "
                        "number, a bad bound, a reversed "
                        "window, 'last' combined with "
                        "'since' / 'until', or a wrongly "
                        "typed argument is an INVALID_PARAMS "
                        "error."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "keepRate": {"type": "number",
                             "description": "Probability of "
                                            "keeping a span of "
                                            "a boring trace, "
                                            "in (0, 1] (default "
                                            "0.5), like "
                                            "`--keep-rate`"},
                "seed": {"type": "integer",
                         "description": "Seed the keep/drop "
                                        "choice (default 0, "
                                        "so the decision is "
                                        "reproducible), like "
                                        "`--seed`"},
                "slowMs": {"type": "number",
                           "description": "A span slower than "
                                          "this many "
                                          "milliseconds keeps "
                                          "the whole trace "
                                          "(default 5000), "
                                          "like `--slow-ms`"},
                "maxCostUsd": {"type": "number",
                               "description": "A trace costing "
                                              "more than this "
                                              "many USD keeps "
                                              "the whole trace "
                                              "(default 1.0), "
                                              "like "
                                              "`--max-cost-usd`"},
                "since": {"type": "string",
                          "description": "Keep steps at or "
                                         "after this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or "
                                         "before this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the "
                                        "last this long, a "
                                        "duration like 10m — "
                                        "cannot be combined "
                                        "with since or until"},
            },
        },
    },
    {
        "name": "blackbox_analyze",
        "description": ("The session's analysis bundle as JSON: "
                        "the focus line, the transcript and "
                        "the whole log's hash-chain "
                        "verification — the same bundle the "
                        "analyze_session prompt formats and "
                        "the blackbox://session/analyze "
                        "resource serves, through the shared "
                        "`_analyze_summary`, so the tool, "
                        "the resource and the prompt always "
                        "agree. With "
                        "'focus' ('errors', 'cost', "
                        "'tool usage', or anything else) "
                        "the bundle carries that focus "
                        "line; with 'since' / 'until' / "
                        "'last' only the steps in that "
                        "window are in the transcript, the "
                        "same window as `blackbox replay`, "
                        "while the verification still "
                        "covers the whole log, so "
                        "narrowing the analysis never "
                        "narrows the chain check. It calls "
                        "no model — the client analyses "
                        "the bundle (blackbox_sample asks "
                        "the client for a completion). An "
                        "empty window is an empty "
                        "transcript, not an error; a bad "
                        "bound, a reversed window, 'last' "
                        "combined with 'since' / 'until', "
                        "or a wrongly typed argument is "
                        "an INVALID_PARAMS error."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "focus": {"type": "string",
                          "description": "What to focus on, "
                                         "e.g. errors, cost, "
                                         "tool usage, or a "
                                         "step type like "
                                         "model_call; "
                                         "optional, defaults "
                                         "to the whole "
                                         "session"},
                "since": {"type": "string",
                          "description": "Keep steps at or "
                                         "after this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or "
                                         "before this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the "
                                        "last this long, a "
                                        "duration like 10m — "
                                        "cannot be combined "
                                        "with since or until"},
            },
        },
    },
    {
        "name": "blackbox_trace_tree",
        "description": ("The session's reconstructed causal "
                        "trace as JSON — step count, root "
                        "count and max depth, per-type "
                        "counts, the slowest steps, error "
                        "steps, parent gaps and the nested "
                        "parent-child tree — the same trace "
                        "`blackbox trace --json` prints, the "
                        "blackbox://session/trace resource "
                        "serves and the summarize_trace "
                        "prompt summarises, through the "
                        "shared `session_trace`, so the "
                        "tool, the command, the resource "
                        "and the prompt always agree. With "
                        "'seq' just the subtree rooted at "
                        "that step, the same node "
                        "`blackbox trace --seq` prints and "
                        "the blackbox://session/trace/{seq} "
                        "template serves, through the "
                        "shared `trace_subtree`. With "
                        "'type', 'model' or 'tool' only "
                        "that step type's, model's or "
                        "tool's steps are traced — the same "
                        "exact name match as `blackbox "
                        "trace --type` / `--model` / "
                        "`--tool`, through the shared "
                        "`filter_trace_records`, with the "
                        "links rebuilt among the kept "
                        "steps; at most one of the three "
                        "filters may be given, and the name "
                        "is checked against the whole "
                        "session before the window, like "
                        "the trace resource, so a window "
                        "that drops every matching step "
                        "still leaves a known name with "
                        "the empty trace. With 'since' / "
                        "'until' / 'last' only the steps "
                        "in that window are traced, the "
                        "same window as `blackbox trace`. "
                        "An empty window is an empty "
                        "trace, not an error; a 'seq' that "
                        "is not an integer, a step the "
                        "session does not have — including "
                        "the summary record, which is "
                        "bookkeeping, not a step — a type, "
                        "model or tool the session does "
                        "not have, an empty filter, more "
                        "than one filter, a bad bound, a "
                        "reversed window, 'last' combined "
                        "with 'since' / 'until', or a "
                        "wrongly typed argument is an "
                        "INVALID_PARAMS error, the "
                        "tool-call analogue of the CLI's "
                        "exit code 2. Read-only: it "
                        "removes or changes nothing "
                        "(blackbox_trace is one step's "
                        "record, not the tree)."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "seq": {"type": "integer",
                        "description": "Step number to root "
                                       "the subtree at; "
                                       "optional, without "
                                       "it the whole "
                                       "session's trace"},
                "type": {"type": "string",
                         "description": "Trace only this "
                                        "step type's steps, "
                                        "e.g. tool_call"},
                "model": {"type": "string",
                          "description": "Trace only this "
                                         "model's steps"},
                "tool": {"type": "string",
                         "description": "Trace only this "
                                        "tool's steps"},
                "since": {"type": "string",
                          "description": "Keep steps at or "
                                         "after this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or "
                                         "before this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the "
                                        "last this long, a "
                                        "duration like 10m — "
                                        "cannot be combined "
                                        "with since or until"},
            },
        },
    },
    {
        "name": "blackbox_session_json",
        "description": ("The session's raw records as a JSON "
                        "array, hash chain included, in log "
                        "order — the same records the "
                        "blackbox://session.json resource "
                        "serves, `blackbox session-json` "
                        "prints and the "
                        "summarize_session_json prompt lists, "
                        "through the shared "
                        "`session_records`, so the tool, the "
                        "resource, the command and the prompt "
                        "always agree (blackbox_replay is the readable "
                        "transcript, blackbox_show is one "
                        "step's record or a bounded window "
                        "around it, and blackbox_watch is one "
                        "bounded poll after a cursor; a client "
                        "that only speaks tools could not read "
                        "the whole raw session before). With "
                        "'since' / 'until' / 'last' only the "
                        "steps in that window, the same window "
                        "as `blackbox replay`; the summary and "
                        "checkpoint records are kept untouched, "
                        "so the bookkeeping still describes "
                        "the whole log, and an empty window "
                        "leaves just those records, not an "
                        "error. A bad bound, a reversed "
                        "window, 'last' combined with 'since' "
                        "/ 'until', or a wrongly typed "
                        "argument is an INVALID_PARAMS error, "
                        "the tool-call analogue of the CLI's "
                        "exit code 2. Read-only: it removes or "
                        "changes nothing."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "since": {"type": "string",
                          "description": "Keep steps at or "
                                         "after this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "until": {"type": "string",
                          "description": "Keep steps at or "
                                         "before this ISO 8601 "
                                         "timestamp with a "
                                         "timezone"},
                "last": {"type": "string",
                         "description": "Keep steps from the "
                                        "last this long, a "
                                        "duration like 10m — "
                                        "cannot be combined "
                                        "with since or until"},
            },
        },
    },
    {
        "name": "blackbox_sample",
        "description": ("Ask the connected client for an LLM completion "
                        "(MCP sampling). The prompt is redacted before "
                        "it is sent, and the sampled text is recorded in "
                        "the log as a model_call step. Returns an error "
                        "if the client declines or does not support "
                        "sampling. The summarize_sample prompt previews "
                        "the same request without sampling anything."),
        "inputSchema": {
            "type": "object",
            "properties": {
                "messages": {"type": "array",
                             "description": "Messages to sample from: "
                                            "each {\"role\": \"user\" | "
                                            "\"assistant\", \"content\": "
                                            "text or a text block}"},
                "systemPrompt": {"type": "string",
                                 "description": "Optional system prompt"},
                "modelPreferences": {"type": "object",
                                     "description": "Optional model "
                                                    "preferences: hints, "
                                                    "costPriority, "
                                                    "speedPriority, "
                                                    "intelligencePriority"},
                "maxTokens": {"type": "integer",
                              "description": "Maximum tokens to sample "
                                             "(default 1024)"},
                "includeContext": {"type": "string",
                                   "description": "Optional: none, "
                                                  "thisServer or "
                                                  "allServers"},
                "temperature": {"type": "number",
                                "description": "Optional sampling "
                                               "temperature"},
                "stopSequences": {"type": "array",
                                  "description": "Optional stop "
                                                 "sequences"},
            },
            "required": ["messages"],
        },
    },
]

# The session as readable resources. Both read from the same log the
# tools write to, so a client always sees the current session; the
# records are already redacted at write time, so nothing secret
# leaks through a resource read.
RESOURCES = [
    {
        "uri": "blackbox://session",
        "name": "session",
        "description": ("The recorded session as a readable transcript, "
                        "one step per line, like `blackbox replay`. The "
                        "same --since / --until / --last window as "
                        "`blackbox replay` rides in the query string too, "
                        "e.g. blackbox://session"
                        "?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and narrows the "
                        "session before the transcript is built; a bad "
                        "bound, a reversed window, or --last combined "
                        "with --since / --until is an error."),
        "mimeType": "text/plain",
    },
    {
        "uri": "blackbox://session.json",
        "name": "session.json",
        "description": ("The recorded session's raw records as a JSON "
                        "array, hash chain included — the same "
                        "records the blackbox_session_json tool "
                        "returns, `blackbox session-json` prints "
                        "and the summarize_session_json prompt "
                        "lists. The same --since / "
                        "--until / --last window as `blackbox replay` "
                        "rides in the query string too, e.g. "
                        "blackbox://session.json"
                        "?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and narrows the "
                        "records before they are returned; the summary "
                        "and checkpoint records are kept untouched, so "
                        "the bookkeeping still describes the whole "
                        "log. A bad bound, a reversed window, or "
                        "--last combined with --since / --until is an "
                        "error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/aggregates",
        "name": "session/aggregates",
        "description": ("The recorded session's totals as JSON: step "
                        "count and duration, per-type and per-tool "
                        "counts, per-model tokens and cost, error "
                        "steps, the slowest step, and how many "
                        "records an earlier compaction removed or "
                        "sampling dropped — the same totals "
                        "`blackbox aggregates` prints. The same "
                        "--since / --until / --last window as "
                        "`blackbox aggregates` rides in the query "
                        "string too, e.g. blackbox://session"
                        "/aggregates?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and narrows "
                        "the session before the totals are computed. "
                        "With `?model=` or `?tool=` only that "
                        "model's or tool's totals are returned — "
                        "the same slice the matching "
                        "`blackbox://session/aggregates/model/"
                        "{model}` or `.../tool/{tool}` template "
                        "serves, the blackbox_aggregates tool's "
                        "`model` / `tool` argument returns, the "
                        "summarize_aggregates prompt's `model` / "
                        "`tool` argument summarises and `blackbox "
                        "aggregates --model` / `--tool --json` "
                        "prints, "
                        "through the shared `cost_slice` over "
                        "`cost_totals`; at most one of the two "
                        "filters may be given, and the window is "
                        "applied before the slice is read, like "
                        "the templates, so a model or tool with "
                        "no steps in the window is not in the "
                        "session. A model or tool the session "
                        "does not have, an empty `?model=` / "
                        "`?tool=`, both filters, a bad bound, a "
                        "reversed window, or --last combined "
                        "with --since / --until is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/retention",
        "name": "session/retention",
        "description": ("The recorded session's retention state as "
                        "JSON: what earlier compactions removed "
                        "(the removed count and the head hash from "
                        "the checkpoint, never the removed records), "
                        "how many steps are in the log and how old "
                        "they are, and what `blackbox compact "
                        "--keep-days` / `--keep-n` would remove "
                        "next, as dry runs — the same state "
                        "`blackbox retention` prints and the "
                        "blackbox_retention tool returns. The same "
                        "--since / --until / --last window as "
                        "`blackbox replay` rides in the query "
                        "string too, e.g. blackbox://session"
                        "/retention?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and narrows "
                        "only the step count to that window, while "
                        "the checkpoint line and the projections "
                        "still describe the whole log. "
                        "`?keep_days=` / `?keep_n=` set the limits "
                        "the projections dry-run against (defaults "
                        "30 / 1000), and `?projection=keep-days` / "
                        "`?projection=keep-n` returns only that "
                        "rule's dry-run projection — the same "
                        "slice dict `blackbox retention "
                        "--projection --json` prints, the "
                        "`blackbox_retention` tool's `projection` "
                        "argument returns and the retention "
                        "templates serve, through the shared "
                        "`retention_slice`, with `?keep_days=` / "
                        "`?keep_n=` still setting the limit it "
                        "dry-runs against; a bad bound, a reversed "
                        "window, --last combined with --since / "
                        "--until, an unknown `?projection=`, or a "
                        "limit that is not a non-negative integer "
                        "is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/costs",
        "name": "session/costs",
        "description": ("The recorded session's cost totals as "
                        "JSON: per-model and per-tool calls, input "
                        "/ output tokens and USD cost — the same "
                        "totals `blackbox costs` prints and the "
                        "blackbox_cost tool returns, through the "
                        "shared `cost_totals` from aggregates.py, "
                        "so the resource, the tool, the prompt and "
                        "the CLI always agree. The same --since / "
                        "--until / --last window as `blackbox "
                        "costs` rides in the query string too, "
                        "e.g. blackbox://session/costs"
                        "?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and narrows "
                        "the session before the totals are "
                        "computed. With `?model=` or `?tool=` only "
                        "that model's or tool's totals are "
                        "returned — the same slice the matching "
                        "`blackbox://session/costs/model/{model}` "
                        "or `.../tool/{tool}` template serves, the "
                        "blackbox_cost tool's `model` / `tool` "
                        "argument returns, the summarize_costs "
                        "prompt's `model` / `tool` argument "
                        "summarises and `blackbox costs --model` / "
                        "`--tool --json` prints, through the shared "
                        "`cost_slice` over `cost_totals`; at most "
                        "one of the two filters may be given, and "
                        "the window is applied before the slice is "
                        "read, like the templates, so a model or "
                        "tool with no steps in the window is not in "
                        "the session. A model or tool the session "
                        "does not have, an empty `?model=` / "
                        "`?tool=`, both filters, a bad bound, a "
                        "reversed window, or --last combined with "
                        "--since / --until is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/errors",
        "name": "session/errors",
        "description": ("The recorded session's error steps as "
                        "JSON: the error count, the error steps "
                        "grouped by type, tool and model with "
                        "counts and step numbers (groups newest "
                        "first, step numbers newest first), and "
                        "the error step numbers in log order — the "
                        "same errors `blackbox query --errors-only` "
                        "finds and the summarize_errors prompt "
                        "groups, through the shared "
                        "`session_errors` from aggregates.py, so "
                        "the resource, the tool, the prompt and the "
                        "CLI always agree. The same --since / --until "
                        "/ --last window as `blackbox query` rides "
                        "in the query string too, e.g. "
                        "blackbox://session/errors"
                        "?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and narrows "
                        "the session before the errors are grouped. "
                        "With `?type=`, `?tool=` or `?model=` "
                        "only that step type's, tool's or "
                        "model's error steps are returned — the "
                        "same slice the matching "
                        "`blackbox://session/errors/type/{type}`, "
                        "`.../tool/{tool}` or `.../model/{model}` "
                        "template serves, `blackbox errors "
                        "--type` / `--tool` / `--model --json` "
                        "prints, the blackbox_errors tool's "
                        "`type` / `tool` / `model` argument "
                        "returns and the summarize_errors "
                        "prompt's `type` / `tool` / `model` "
                        "argument summarises, through the "
                        "shared `errors_slice`; the name is "
                        "checked against the whole session "
                        "before the window, so a window that "
                        "drops every error still leaves a known "
                        "type, tool or model with the empty "
                        "groups. A type, tool or model the "
                        "session does not have (the summary "
                        "record is not a step, so its type and "
                        "its session model do not count), an "
                        "empty `?type=` / `?tool=` / `?model=`, "
                        "more than one of the three filters, a "
                        "bad bound, a reversed window, or --last "
                        "combined with --since / --until is an "
                        "error. With `?limit=` only the newest "
                        "that many groups are returned — the same "
                        "bound the summarize_errors prompt's "
                        "limit argument applies, through the "
                        "shared `limit_errors` — keeping the "
                        "total error count and reporting how "
                        "many groups were omitted; a limit that "
                        "is not a positive integer is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/trace",
        "name": "session/trace",
        "description": ("The recorded session's reconstructed causal "
                        "trace as JSON: step count, span-type "
                        "breakdown, the slowest steps, error steps, "
                        "parent gaps, and the parent-child tree — "
                        "the same trace `blackbox trace` prints. "
                        "The same --since / --until / --last window "
                        "as `blackbox trace` rides in the query "
                        "string too, e.g. blackbox://session/trace"
                        "?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and narrows "
                        "the session before the trace is built. "
                        "With `?type=`, `?model=` or `?tool=` only "
                        "that step type's, model's or tool's steps "
                        "are traced — the same exact name match "
                        "the errors resource's filters use, "
                        "through the shared `filter_trace_records` "
                        "over `session_trace`, with the links "
                        "rebuilt among the kept steps; at most one "
                        "of the three filters may be given, and "
                        "the name is checked against the whole "
                        "session before the window, like the "
                        "errors resource, so a window that drops "
                        "every matching step still leaves a known "
                        "name with the empty trace. A type, model "
                        "or tool the session does not have (the "
                        "summary record is not a step, so its type "
                        "and its session model do not count), an "
                        "empty `?type=` / `?model=` / `?tool=`, "
                        "more than one filter, a bad bound, a "
                        "reversed window, or --last combined with "
                        "--since / --until is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/diff",
        "name": "session/diff",
        "description": ("What changed between the recorded session "
                        "and another run as JSON: changed, added and "
                        "removed steps (position by position, like "
                        "`blackbox diff`), per-model token and cost "
                        "deltas, and new vs fixed errors — the same "
                        "diff the summarize_diff prompt summarises. "
                        "Read it as blackbox://session/diff"
                        "?other_path=<path to the other run's log "
                        "(.jsonl or .db)>; without other_path the "
                        "read is an error. The same --since / --until "
                        "/ --last window as `blackbox diff` rides in "
                        "the query string too, e.g. "
                        "?other_path=<path>&since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and narrows "
                        "both runs before they are compared; a bad "
                        "bound, a reversed window, or --last combined "
                        "with --since / --until is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/watch",
        "name": "session/watch",
        "description": ("One poll of the recorded session as JSON: "
                        "the records recorded after a cursor, in "
                        "log order — the same poll the "
                        "blackbox_watch tool returns and "
                        "`blackbox watch` tails, through the "
                        "shared `watch_since`, so the resource, "
                        "the tool and the tail always agree. The "
                        "cursor and filters ride in the query "
                        "string, e.g. blackbox://session/watch"
                        "?after_seq=2&limit=10: `?after_seq=` "
                        "returns only records with a greater seq "
                        "(default -1, the whole log), `?limit=` "
                        "bounds one poll (1 to 100, default 100), "
                        "repeatable `?type=` (like the repeatable "
                        "--type), `?model=`, `?tool=`, "
                        "`?errors_only=true`, `?min_tokens=` and "
                        "`?min_cost=` keep only the steps passing "
                        "those filters, and `?since=` / `?until=` "
                        "/ `?last=` keep only the steps in that "
                        "time window — all combining with AND, "
                        "model and tool matched "
                        "case-insensitively, a plain int token "
                        "count or an unknown model never matching "
                        "`?min_cost=`. The result carries the "
                        "match count, whether more were left "
                        "over, the log's latest seq and "
                        "`next_after_seq`, the cursor to read "
                        "from next: it advances past filtered-out "
                        "steps too, but never past the summary "
                        "record, whose seq a resumed log reuses. "
                        "The summary is returned only when "
                        "`?type=` lists summary, or with no "
                        "filter at all. A type, model or tool the "
                        "session does not have yet is an empty "
                        "poll, not an error — it may be recorded "
                        "later, which is the point of polling. An "
                        "`?after_seq=` that is not an integer of "
                        "-1 or more, a `?limit=` outside 1 to "
                        "100, an empty `?type=` / `?model=` / "
                        "`?tool=`, an `?errors_only=` that is not "
                        "true/false, a `?min_tokens=` that is not "
                        "an integer, a `?min_cost=` that is not a "
                        "finite number, a bad bound, a reversed "
                        "window, or `?last=` combined with "
                        "`?since=` / `?until=` is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/metrics",
        "name": "session/metrics",
        "description": ("The recorded session's OTLP metrics "
                        "export as JSON: per-model calls, input "
                        "/ output tokens, latency and USD cost "
                        "where priced, and per-tool calls — "
                        "the same dict `blackbox metrics` "
                        "exports and the summarize_metrics "
                        "prompt summarises, through the shared "
                        "`export_otlp_metrics`, so the "
                        "resource, the prompt and the CLI "
                        "always agree. `?service_name=` names "
                        "the resource `service.name` (default "
                        "blackbox, the same name as "
                        "`blackbox metrics --service-name` "
                        "and the prompt's `service_name` "
                        "argument). The same --since / "
                        "--until / --last window as `blackbox "
                        "metrics` rides in the query string "
                        "too, e.g. blackbox://session/metrics"
                        "?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and "
                        "narrows the session before the "
                        "metrics are computed, latency "
                        "measured between the kept steps; an "
                        "empty window is an empty metrics "
                        "list, not an error, and a signal with "
                        "no data points is absent, not zero. "
                        "An empty `?service_name=`, a bad "
                        "bound, a reversed window, or --last "
                        "combined with --since / --until is "
                        "an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/otel",
        "name": "session/otel",
        "description": ("The recorded session's OTLP span export "
                        "as JSON: one span per step, trace and "
                        "span ids from the hash chain, span "
                        "attributes for model and tool calls "
                        "and a USD cost attribute on a priced "
                        "model_call, never a guessed number — "
                        "the same dict `blackbox otel` "
                        "exports and the summarize_otel "
                        "prompt summarises, through the shared "
                        "`export_otlp`, so the resource, the "
                        "prompt and the CLI always agree. "
                        "`?service_name=` names the resource "
                        "`service.name` (default blackbox, "
                        "the same name as `blackbox otel "
                        "--service-name` and the prompt's "
                        "`service_name` argument), and "
                        "`?causal=true` takes each span's "
                        "parentSpanId from the causal trace "
                        "reconstruction instead of the hash "
                        "chain, the same tree `blackbox trace` "
                        "prints, like `blackbox otel "
                        "--causal` and the prompt's `causal` "
                        "argument. The same --since / "
                        "--until / --last window as `blackbox "
                        "otel` rides in the query string "
                        "too, e.g. blackbox://session/otel"
                        "?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and "
                        "narrows the session before the spans "
                        "are built; an empty window is an "
                        "empty span list, not an error. An "
                        "empty `?service_name=`, a "
                        "`?causal=` that is not true/false, a "
                        "bad bound, a reversed window, or "
                        "--last combined with --since / "
                        "--until is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/tail-sample",
        "name": "session/tail-sample",
        "description": ("The recorded session's tail-sampled OTLP "
                        "span export as JSON: only the spans the "
                        "tail decision keeps — a trace with an "
                        "error, a slow span or a high cost kept "
                        "whole, a boring trace sampled down — "
                        "with the `tail_sampling` decision "
                        "recorded alongside, so the export is "
                        "honest about what it kept and why — "
                        "the same dict `blackbox tail-sample` "
                        "exports and the summarize_tail_sample "
                        "prompt summarises, through the shared "
                        "`export_tail_sampled_otlp`, so the "
                        "resource, the prompt and the CLI "
                        "always agree. `?service_name=` names "
                        "the resource `service.name` (default "
                        "blackbox, the same name as `blackbox "
                        "tail-sample --service-name` and the "
                        "prompt's `service_name` argument), "
                        "`?keep_rate=` (default 0.5), "
                        "`?seed=` (default 0, so the choice "
                        "is reproducible rather than the "
                        "CLI's random default, like the "
                        "prompt's `seed` argument), "
                        "`?slow_ms=` (default 5000) and "
                        "`?max_cost_usd=` (default 1.0) are "
                        "the same decision parameters as "
                        "`--keep-rate` / `--seed` / "
                        "`--slow-ms` / `--max-cost-usd`, and "
                        "`?causal=true` pulls in a kept "
                        "span's causal ancestors and takes "
                        "each span's parentSpanId from the "
                        "causal trace reconstruction instead "
                        "of the hash chain, like `--causal` "
                        "and the prompt's `causal` argument. "
                        "The same --since / --until / "
                        "--last window as `blackbox "
                        "tail-sample` rides in the query "
                        "string too, e.g. blackbox://session"
                        "/tail-sample?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and "
                        "narrows the session before the tail "
                        "decision, so the triggers are "
                        "judged on the windowed steps only; "
                        "an empty window is an empty span "
                        "list with a zeroed decision, not "
                        "an error. An empty "
                        "`?service_name=`, a `?causal=` that "
                        "is not true/false, a `?keep_rate=` "
                        "outside (0, 1], a `?seed=` that is "
                        "not an integer, a decision "
                        "parameter that is not a finite "
                        "number, a bad bound, a reversed "
                        "window, or --last combined with "
                        "--since / --until is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/anomalies",
        "name": "session/anomalies",
        "description": ("The recorded session's suspicious steps "
                        "as JSON: error results, the same tool "
                        "called with identical arguments more "
                        "than once, tool calls with no matching "
                        "result, and steps that had a secret "
                        "redacted before writing — the same "
                        "findings the blackbox_anomalies tool "
                        "returns and the summarize_anomalies "
                        "prompt lists, through the shared "
                        "`_anomaly_findings`, so the resource, "
                        "the tool and the prompt always agree. "
                        "Each finding carries its 'kind' "
                        "(error_result, repeated_tool_call, "
                        "unanswered_tool_call or "
                        "redacted_secret), the step number(s) "
                        "and the prompt's readable 'message'; "
                        "a repeated call may be a legitimate "
                        "retry, so these are leads, not "
                        "verdicts. The same --since / --until / "
                        "--last window as `blackbox query` "
                        "rides in the query string too, e.g. "
                        "blackbox://session/anomalies"
                        "?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and "
                        "narrows the session before the "
                        "heuristics run; a clean session or an "
                        "empty window is an empty findings "
                        "list, not an error. A bad bound, a "
                        "reversed window, or --last combined "
                        "with --since / --until is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/sampling",
        "name": "session/sampling",
        "description": ("The recorded session's tail-sampling "
                        "decision as JSON: kept vs "
                        "sampled-out spans, which triggers "
                        "fired, parent gaps, the kept and "
                        "sampled-out step numbers, and a "
                        "per-model / per-type breakdown of "
                        "the sampled-out spans \u2014 the same "
                        "decision the blackbox_sampling tool "
                        "returns and the summarize_sampling "
                        "prompt lists and `blackbox sampling` "
                        "prints, through the shared "
                        "`session_sampling`, so the resource, "
                        "the tool, the prompt and the command "
                        "always agree. "
                        "`?keep_rate=` (default 0.5), "
                        "`?seed=` (default 0, so the choice "
                        "is reproducible rather than the "
                        "CLI's random default, like the "
                        "prompt), `?slow_ms=` (default 5000) "
                        "and `?max_cost_usd=` (default 1.0) "
                        "are the decision parameters. The "
                        "same --since / --until / --last "
                        "window as `blackbox tail-sample` "
                        "rides in the query string too, e.g. "
                        "blackbox://session/sampling"
                        "?since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and "
                        "narrows the session before the "
                        "decision, so the triggers are "
                        "judged on the windowed steps only; "
                        "an empty session or window is a "
                        "zeroed decision, not an error, and "
                        "an unpriced session costs None, "
                        "never a guessed number. The "
                        "decision describes an export only: "
                        "sampled-out spans are still in the "
                        "log. A `?keep_rate=` outside "
                        "(0, 1], a `?seed=` that is not an "
                        "integer, a decision parameter that "
                        "is not a finite number, a bad "
                        "bound, a reversed window, or "
                        "--last combined with --since / "
                        "--until is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/query",
        "name": "session/query",
        "description": ("The recorded session's steps matching a "
                        "query as JSON: the matching raw "
                        "records with the match count, token "
                        "total, priced cost total and how "
                        "many matched model calls were "
                        "unpriced \u2014 the same dict the "
                        "blackbox_query tool returns and the "
                        "summarize_query prompt lists, "
                        "through the shared `_query_summary` "
                        "over `query_records`, so the "
                        "resource, the tool, the prompt and "
                        "`blackbox query` always agree. The "
                        "filters ride in the query string, "
                        "e.g. blackbox://session/query"
                        "?type=model_call&type=tool_call"
                        "&model=gpt-5: repeatable `?type=` "
                        "(like the repeatable --type), "
                        "`?model=`, `?tool=`, "
                        "`?errors_only=true`, "
                        "`?count_only=true` (only the match "
                        "count, like `blackbox query "
                        "--count`), `?min_tokens=`, "
                        "`?min_cost=` and the `?since=` / "
                        "`?until=` / `?last=` time window, all "
                        "combining with AND, model and tool "
                        "matched case-insensitively. The "
                        "summary record is excluded unless "
                        "`?type=` lists summary; a plain int "
                        "token count or an unknown model "
                        "has no cost, never matches "
                        "`?min_cost=`, and costs None, "
                        "never a guessed number. A type, "
                        "model or tool the session does not "
                        "have is an empty match, not an "
                        "error, like the tool and the "
                        "prompt. An empty `?type=` / "
                        "`?model=` / `?tool=`, an "
                        "`?errors_only=` / `?count_only=` "
                        "that is not true/false, a "
                        "`?min_tokens=` that "
                        "is not an integer, a `?min_cost=` "
                        "that is not a finite number, a bad "
                        "bound, a reversed window, or "
                        "`?last=` combined with `?since=` / "
                        "`?until=` is an error."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/verify",
        "name": "session/verify",
        "description": ("The recorded session's hash-chain "
                        "verification as JSON: whether the "
                        "chain is intact (ok), the record "
                        "count, the first broken seq and "
                        "why, and for a compacted log how "
                        "many records the checkpoint "
                        "removed and its head hash — the "
                        "same shared `verify` result the "
                        "blackbox_verify tool reports and "
                        "the summarize_verify prompt lists, "
                        "so the resource, the tool and the "
                        "prompt always agree. It takes no "
                        "query parameters: the whole log "
                        "is verified, like the tool and "
                        "the prompt, so a `?since=` / "
                        "`?until=` / `?last=` window, or "
                        "any other parameter, is an "
                        "error, not a narrowed check. A "
                        "tampered or torn log is a FAIL "
                        "result (ok false, first_bad_seq "
                        "set), not a resource error, and "
                        "an empty log verifies with zero "
                        "records."),
        "mimeType": "application/json",
    },
    {
        "uri": "blackbox://session/analyze",
        "name": "session/analyze",
        "description": ("The recorded session's analysis bundle "
                        "as JSON: the focus and its readable "
                        "focus line, the windowed transcript, "
                        "and the whole log's hash-chain "
                        "verification \u2014 the same bundle "
                        "the blackbox_analyze tool returns "
                        "and the analyze_session prompt "
                        "formats, through the shared "
                        "`_analyze_summary`, so the resource, "
                        "the tool and the prompt always "
                        "agree. `?focus=` (`errors`, `cost`, "
                        "`tool usage`, or anything else; a "
                        "known focus gets its canned line, "
                        "anything else a plain 'Focus on: "
                        "...' line, and no `?focus=` or an "
                        "empty `?focus=` no line at all, "
                        "like the tool) and the same "
                        "--since / --until / --last window "
                        "as `blackbox replay` ride in the "
                        "query string too, e.g. "
                        "blackbox://session/analyze"
                        "?focus=errors"
                        "&since=2026-11-24T01:00:00Z"
                        "&until=2026-11-24T02:00:00Z, and "
                        "narrow the transcript only \u2014 "
                        "the summary and checkpoint records "
                        "are kept untouched, so the "
                        "transcript still ends with the "
                        "whole log's totals, while the "
                        "verification still covers the "
                        "whole log, so narrowing the "
                        "analysis never narrows the chain "
                        "check. It calls no model: the "
                        "client analyses the bundle "
                        "(blackbox_sample asks the client "
                        "for a completion). An empty "
                        "window is an empty transcript, "
                        "not an error. A bad bound, a "
                        "reversed window, or `?last=` "
                        "combined with `?since=` / "
                        "`?until=` is an error."),
        "mimeType": "application/json",
    },
]

# Resource templates: the diff against a named run, one branch of
# the causal trace, one model's or one tool's cost totals, one
# tool's or one model's error steps, one step's raw record, one
# step's transcript line, and one step as a single OTLP span, so a
# client can discover them from
# resources/templates/list and expand the template instead of
# building a URI by hand. The diff template
# parameter is the other run's log path, exactly the other_path the
# prompt takes and the query-parameter resource takes — the template,
# the prompt and the resource all read the same diff, so they always
# agree. The parameter is a path, so it may contain slashes:
# blackbox://session/diff/data/run-b.jsonl names the run
# data/run-b.jsonl, and an absolute path keeps its leading slash
# (blackbox://session/diff//tmp/run-b.jsonl). A client that needs
# to name a path with spaces or other special characters
# percent-encodes it, and the server decodes it on read. The trace
# template parameter is a step number: blackbox://session/trace/2
# is the subtree rooted at step 2, the same node
# blackbox://session/trace carries for that step — the template
# and the resource both read `trace_subtree` over `build_trace`,
# so they always agree. The aggregates templates name one model
# or one tool: blackbox://session/aggregates/model/gpt-5 is the
# per-model entry for gpt-5 and
# blackbox://session/aggregates/tool/search the per-tool entry
# for search — the same entries `cost_totals` computes for the
# `blackbox costs` report, so the template and the report always
# agree. The errors templates name one tool or one model too:
# blackbox://session/errors/tool/fetch is the grouped errors for
# fetch, and blackbox://session/errors/model/gpt-5 is the grouped
# errors for gpt-5 — the same groups `session_errors` computes for
# the blackbox://session/errors resource, so the template and the
# resource always agree. The costs templates name one model or one
# tool too: blackbox://session/costs/model/gpt-5 is the per-model
# entry for gpt-5 and blackbox://session/costs/tool/search is the
# per-tool entry for search — the same entries `cost_totals`
# computes for the `blackbox costs` report, so the template and
# the report always agree. A model or tool name may itself contain
# slashes, so the name is the whole remainder of the URI after the
# prefix, percent-decoded on read, like the diff template's path.
RESOURCE_TEMPLATES = [
    {
        "uriTemplate": "blackbox://session/diff/{other_path}",
        "name": "session/diff/{other_path}",
        "description": ("What changed between the recorded session "
                        "and another run as JSON: changed, added and "
                        "removed steps (position by position, like "
                        "`blackbox diff`), per-model token and cost "
                        "deltas, and new vs fixed errors — the same "
                        "diff the summarize_diff prompt summarises "
                        "and the blackbox://session/diff resource "
                        "exposes. Read it by expanding the template "
                        "with the other run's log path (.jsonl or "
                        ".db), e.g. blackbox://session/diff/"
                        "data/run-b.jsonl. The same --since / --until "
                        "/ --last window as `blackbox diff` rides in "
                        "the query string after the path, e.g. "
                        "blackbox://session/diff/data/run-b.jsonl"
                        "?since=2026-11-24T01:00:00Z, and narrows "
                        "both runs before they are compared; a bad "
                        "bound, a reversed window, or --last combined "
                        "with --since / --until is an error."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/trace/{seq}",
        "name": "session/trace/{seq}",
        "description": ("One branch of the recorded session's "
                        "reconstructed causal trace as JSON: the "
                        "subtree rooted at step seq — the same node "
                        "the blackbox://session/trace resource "
                        "carries for that step, with its children "
                        "in log order — so a client can read one "
                        "branch without the whole tree. The same "
                        "--since / --until / --last window as "
                        "`blackbox trace` rides in the query string "
                        "after the step number too, e.g. "
                        "blackbox://session/trace/2"
                        "?since=2026-11-24T01:00:00Z, and narrows "
                        "the session before the subtree is built; "
                        "a bad bound, a reversed window, or --last "
                        "combined with --since / --until is an "
                        "error. With ?type=model_call, "
                        "?model=gpt-5 or ?tool=search only that "
                        "step type's, model's or tool's steps are "
                        "traced before the subtree is read — the "
                        "same exact name match and rebuilt links "
                        "as the blackbox://session/trace "
                        "resource's filters, through the shared "
                        "`filter_trace_records`, so the node is "
                        "the one that filtered trace carries for "
                        "the step, and a step the filter drops is "
                        "not in the session. The name is checked "
                        "against the whole session before the "
                        "window, like the trace resource. A type, "
                        "model or tool the session does not have "
                        "(the summary record is not a step, so "
                        "its type and its session model do not "
                        "count), an empty ?type= / ?model= / "
                        "?tool=, or more than one of the three "
                        "filters is an error. Read it by expanding "
                        "the template "
                        "with a step number, "
                        "e.g. blackbox://session/trace/2."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/aggregates/model/{model}",
        "name": "session/aggregates/model/{model}",
        "description": ("One model's totals as JSON: calls, "
                        "input/output tokens and USD cost for that "
                        "model — the same per-model entry the "
                        "`blackbox costs` report carries, so a "
                        "client can read one model's spend without "
                        "the whole breakdown. The same --since / "
                        "--until / --last window as `blackbox "
                        "costs` rides in the query string after "
                        "the model name, e.g. blackbox://session/"
                        "aggregates/model/gpt-5"
                        "?since=2026-11-24T01:00:00Z, and narrows "
                        "the session before the totals are "
                        "computed, so a model with no steps in the "
                        "window is not in the session; a bad bound, "
                        "a reversed window, or --last combined "
                        "with --since / --until is an error. Read "
                        "it by expanding the template with a model "
                        "name, e.g. blackbox://session/aggregates/"
                        "model/gpt-5."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/aggregates/tool/{tool}",
        "name": "session/aggregates/tool/{tool}",
        "description": ("One tool's totals as JSON: calls, the "
                        "input/output tokens of the model calls "
                        "that invoked it, and their USD cost — the "
                        "same per-tool entry the `blackbox costs` "
                        "report carries, so a client can read one "
                        "tool's cost without the whole breakdown. "
                        "The same --since / --until / --last window "
                        "as `blackbox costs` rides in the query "
                        "string after the tool name, e.g. "
                        "blackbox://session/aggregates/tool/search"
                        "?since=2026-11-24T01:00:00Z, and narrows "
                        "the session before the totals are "
                        "computed, so a tool with no steps in the "
                        "window is not in the session; a bad bound, "
                        "a reversed window, or --last combined "
                        "with --since / --until is an error. Read "
                        "it by expanding the template with a tool "
                        "name, e.g. blackbox://session/"
                        "aggregates/tool/search."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/errors/tool/{tool}",
        "name": "session/errors/tool/{tool}",
        "description": ("One tool's error steps as JSON: the error "
                        "count, the error steps grouped by type, tool "
                        "and model with counts and step numbers "
                        "(groups newest first, step numbers newest "
                        "first), and the error step numbers in log "
                        "order — for that tool only, the same groups "
                        "the blackbox://session/errors resource "
                        "carries for that tool, through the shared "
                        "`session_errors` from aggregates.py, so the "
                        "template and the resource always agree. The "
                        "same --since / --until / --last window as "
                        "`blackbox query` rides in the query string "
                        "after the tool name, e.g. blackbox://session/"
                        "errors/tool/fetch"
                        "?since=2026-11-24T01:00:00Z, and narrows "
                        "the session before the errors are grouped; "
                        "a bad bound, a reversed window, or --last "
                        "combined with --since / --until is an error; "
                        "`?limit=` bounds the groups to the newest "
                        "that many, the summarize_errors prompt's "
                        "limit bound, and a limit that is not a "
                        "positive integer is an error. "
                        "A tool the session does not have, or an "
                        "empty name, is an error; a tool with no "
                        "errors returns the empty groups. Read it by "
                        "expanding the template with a tool name, "
                        "e.g. blackbox://session/errors/tool/fetch."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/errors/model/{model}",
        "name": "session/errors/model/{model}",
        "description": ("One model's error steps as JSON: the error "
                        "count, the error steps grouped by type, tool "
                        "and model with counts and step numbers "
                        "(groups newest first, step numbers newest "
                        "first), and the error step numbers in log "
                        "order — for that model only, the same groups "
                        "the blackbox://session/errors resource "
                        "carries for that model, through the shared "
                        "`session_errors` from aggregates.py, so the "
                        "template and the resource always agree. The "
                        "same --since / --until / --last window as "
                        "`blackbox query` rides in the query string "
                        "after the model name, e.g. blackbox://session/"
                        "errors/model/gpt-5"
                        "?since=2026-11-24T01:00:00Z, and narrows "
                        "the session before the errors are grouped; "
                        "a bad bound, a reversed window, or --last "
                        "combined with --since / --until is an error; "
                        "`?limit=` bounds the groups to the newest "
                        "that many, the summarize_errors prompt's "
                        "limit bound, and a limit that is not a "
                        "positive integer is an error. "
                        "A model the session does not have, or an "
                        "empty name, is an error; a model with no "
                        "errors returns the empty groups. Read it by "
                        "expanding the template with a model name, "
                        "e.g. blackbox://session/errors/model/gpt-5."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/errors/type/{type}",
        "name": "session/errors/type/{type}",
        "description": ("One step type's error steps as JSON: the "
                        "error count, the error steps grouped by "
                        "type, tool and model with counts and step "
                        "numbers (groups newest first, step numbers "
                        "newest first), and the error step numbers "
                        "in log order — for that type only, the same "
                        "groups the blackbox://session/errors "
                        "resource carries for that type, through the "
                        "shared `session_errors` from aggregates.py, "
                        "so the template and the resource always "
                        "agree. The same --since / --until / --last "
                        "window as `blackbox query` rides in the "
                        "query string after the type name, e.g. "
                        "blackbox://session/errors/type/tool_result"
                        "?since=2026-11-24T01:00:00Z, and narrows "
                        "the session before the errors are grouped; "
                        "a bad bound, a reversed window, or --last "
                        "combined with --since / --until is an error; "
                        "`?limit=` bounds the groups to the newest "
                        "that many, the summarize_errors prompt's "
                        "limit bound, and a limit that is not a "
                        "positive integer is an error. "
                        "A type the session does not have, or an "
                        "empty name, is an error; a type with no "
                        "errors returns the empty groups. Read it by "
                        "expanding the template with a type name, "
                        "e.g. blackbox://session/errors/type/"
                        "tool_result."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/costs/model/{model}",
        "name": "session/costs/model/{model}",
        "description": ("One model's cost totals as JSON: calls, "
                        "input/output tokens and USD cost — for that "
                        "model only, the same entry the "
                        "blackbox://session/costs resource carries "
                        "for that model, through the shared "
                        "`cost_totals` from aggregates.py, so the "
                        "template and the resource always agree. The "
                        "same --since / --until / --last window as "
                        "`blackbox costs` rides in the query string "
                        "after the model name, e.g. blackbox://session/"
                        "costs/model/gpt-5"
                        "?since=2026-11-24T01:00:00Z, and narrows "
                        "the session before the totals are computed; "
                        "a bad bound, a reversed window, or --last "
                        "combined with --since / --until is an error. "
                        "A model the session does not have, or an "
                        "empty name, is an error; an unpriced call "
                        "costs None, never a guessed number. Read it "
                        "by expanding the template with a model "
                        "name, e.g. blackbox://session/costs/model/"
                        "gpt-5."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/costs/tool/{tool}",
        "name": "session/costs/tool/{tool}",
        "description": ("One tool's cost totals as JSON: calls, "
                        "the input/output tokens of the model "
                        "calls that invoked it, and their USD cost "
                        "— for that tool only, the same entry the "
                        "blackbox://session/costs resource carries "
                        "for that tool, through the shared "
                        "`cost_totals` from aggregates.py, so the "
                        "template and the resource always agree. "
                        "The same --since / --until / --last window "
                        "as `blackbox costs` rides in the query "
                        "string after the tool name, e.g. "
                        "blackbox://session/costs/tool/search"
                        "?since=2026-11-24T01:00:00Z, and narrows "
                        "the session before the totals are "
                        "computed; a bad bound, a reversed window, "
                        "or --last combined with --since / --until "
                        "is an error. A tool the session does not "
                        "have, or an empty name, is an error; an "
                        "unpriced call costs None, never a guessed "
                        "number. Read it by expanding the template "
                        "with a tool name, e.g. blackbox://session/"
                        "costs/tool/search."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/retention/keep-days/{days}",
        "name": "session/retention/keep-days/{days}",
        "description": ("One retention projection as JSON: what "
                        "`blackbox compact --keep-days {days}` "
                        "would remove next as a dry run — the "
                        "rule, how many records it would remove, "
                        "how many it would keep, and the head hash "
                        "the new checkpoint would certify — the "
                        "same projection the "
                        "blackbox://session/retention resource "
                        "carries for that limit, through the shared "
                        "`retention_slice` over `session_retention` "
                        "from compact.py, so the template and the "
                        "resource always agree. The same --since / "
                        "--until / --last window as `blackbox "
                        "replay` rides in the query string after "
                        "the number of days, e.g. blackbox://"
                        "session/retention/keep-days/30"
                        "?since=2026-11-24T01:00:00Z, and is "
                        "validated the same way — a bad bound, a "
                        "reversed window, or --last combined with "
                        "--since / --until is an error — while the "
                        "projection still describes the whole log, "
                        "like the resource. A number of days that "
                        "is not a non-negative integer is an error. "
                        "Read it by expanding the template with a "
                        "number of days, e.g. blackbox://session/"
                        "retention/keep-days/30."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/retention/keep-n/{n}",
        "name": "session/retention/keep-n/{n}",
        "description": ("One retention projection as JSON: what "
                        "`blackbox compact --keep-n {n}` "
                        "would remove next as a dry run — the "
                        "rule, how many records it would remove, "
                        "how many it would keep, and the head hash "
                        "the new checkpoint would certify — the "
                        "same projection the "
                        "blackbox://session/retention resource "
                        "carries for that limit, through the shared "
                        "`retention_slice` over `session_retention` "
                        "from compact.py, so the template and the "
                        "resource always agree. The same --since / "
                        "--until / --last window as `blackbox "
                        "replay` rides in the query string after "
                        "the number of records, e.g. blackbox://"
                        "session/retention/keep-n/2"
                        "?since=2026-11-24T01:00:00Z, and is "
                        "validated the same way — a bad bound, a "
                        "reversed window, or --last combined with "
                        "--since / --until is an error — while the "
                        "projection still describes the whole log, "
                        "like the resource. A number of records that "
                        "is not a non-negative integer is an error. "
                        "Read it by expanding the template with a "
                        "number of records, e.g. blackbox://session/"
                        "retention/keep-n/2."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/record/{seq}",
        "name": "session/record/{seq}",
        "description": ("One step's raw record as JSON: the record "
                        "for step seq — seq, timestamp, type, "
                        "payload, tokens and the hash chain — the "
                        "same record the blackbox://session.json "
                        "resource carries for that step, so a "
                        "client can read one step without the whole "
                        "log. With `?before=` / `?after=` in the "
                        "query string it returns a bounded window "
                        "of consecutive records around the step "
                        "instead — the same window dict the "
                        "`blackbox show` command and the "
                        "blackbox_show tool return — clamped "
                        "at the session's ends and at most 100 "
                        "records, and with `?since=` / `?until=` / "
                        "`?last=` the session is narrowed first, so "
                        "a step the window dropped is not in the "
                        "session. With `?type=model_call`, "
                        "`?model=gpt-5` or `?tool=search` the "
                        "record and its window are read within "
                        "only that step type's, model's or tool's "
                        "steps — the same exact name match as the "
                        "`blackbox_show` tool's `type` / `model` "
                        "/ `tool` arguments, through the shared "
                        "`filter_trace_records` after the window, "
                        "so the filtered read returns the same "
                        "window dict the tool returns: "
                        "`?before=` / `?after=` count neighbours "
                        "in that slice, `total` is the slice's "
                        "step count, the result names the slice "
                        "under its filter kind, and a step the "
                        "filter drops is not in the session. The "
                        "name is checked against the whole "
                        "session before the window, like the "
                        "tool. A type, model or tool the session "
                        "does not have (the summary record is not "
                        "a step, so its type and its session "
                        "model do not count), an empty `?type=` / "
                        "`?model=` / `?tool=`, or more than one "
                        "of the three filters is an error. Read "
                        "it by expanding the template "
                        "with a step number, e.g. "
                        "blackbox://session/record/2."),
        "mimeType": "application/json",
    },
    {
        "uriTemplate": "blackbox://session/transcript/{seq}",
        "name": "session/transcript/{seq}",
        "description": ("One step's formatted transcript line as "
                        "text: the line the blackbox://session "
                        "resource carries for step seq — the same "
                        "line `blackbox replay` prints for that "
                        "step — so a client can read one step "
                        "without the whole transcript. With "
                        "`?before=` / `?after=` in the query "
                        "string it returns a bounded window of "
                        "consecutive lines around the step instead "
                        "— the same window dict the `blackbox "
                        "transcript` command returns — clamped at "
                        "the session's ends and at most 100 lines, "
                        "and with `?since=` / `?until=` / `?last=` "
                        "the session is narrowed first, so a step "
                        "the window dropped is not in the session. "
                        "With `?type=model_call`, `?model=gpt-5` "
                        "or `?tool=search` the line and its window "
                        "are read within only that step type's, "
                        "model's or tool's steps — the same exact "
                        "name match as the record/{seq} template's "
                        "filters, through the shared "
                        "`filter_trace_records` after the window, "
                        "so a filtered read returns the window "
                        "dict (even with no `?before=` / "
                        "`?after=`): `?before=` / `?after=` count "
                        "neighbours in that slice, `total` is the "
                        "slice's step count, the result names the "
                        "slice under its filter kind, and a step "
                        "the filter drops is not in the session. "
                        "The name is checked against the whole "
                        "session before the window, like the "
                        "record/{seq} template. A type, model or "
                        "tool the session does not have (the "
                        "summary record is not a step, so its "
                        "type and its session model do not "
                        "count), an empty `?type=` / `?model=` / "
                        "`?tool=`, or more than one of the three "
                        "filters is an error. Read it by expanding "
                        "the template with a "
                        "step number, e.g. "
                        "blackbox://session/transcript/2."),
        "mimeType": "text/plain",
    },
    {
        "uriTemplate": "blackbox://session/span/{seq}",
        "name": "session/span/{seq}",
        "description": ("One step as a single OTLP span as JSON: "
                        "the span for step seq — the step kind as "
                        "the span name, the step number as the "
                        "span id, start/end times from the "
                        "record's timestamps, and model/tool/token/"
                        "cost attributes where the record has them "
                        "— the same span the `blackbox otel` "
                        "export carries for that step, so a client "
                        "can read one step as a span without "
                        "exporting the whole trace. A model_call "
                        "with an input/output token split and a "
                        "known price carries its USD cost; an "
                        "unpriced call carries none, never a "
                        "guessed number. With `?causal=true` the "
                        "span's parent comes from the causal trace "
                        "reconstruction instead of the hash chain "
                        "— the same parent `blackbox trace` prints "
                        "for the step — and the span carries a "
                        "`blackbox.causal_parent` attribute. With "
                        "`?before=` / `?after=` in the query string "
                        "it returns a bounded window of consecutive "
                        "spans around the step instead — the same "
                        "window dict the `blackbox_span` tool "
                        "returns — clamped at the session's ends "
                        "and at most 100 spans. With "
                        "`?type=model_call`, `?model=gpt-5` or "
                        "`?tool=search` the span and its window "
                        "are read within only that step type's, "
                        "model's or tool's steps — the same "
                        "exact name match as the record/{seq} "
                        "and transcript/{seq} templates' "
                        "filters, through the shared "
                        "`filter_trace_records`, so a filtered "
                        "read returns the window dict (even "
                        "with no `?before=` / `?after=`): "
                        "`?before=` / `?after=` count "
                        "neighbours in that slice, `total` is "
                        "the slice's step count, the result "
                        "names the slice under its filter "
                        "kind, and a step the filter drops is "
                        "not in the session. With `?since=` / "
                        "`?until=` / `?last=` in the query "
                        "string the session is narrowed first "
                        "— the same window as `blackbox span`, "
                        "the `blackbox_span` tool and the "
                        "record/{seq} and transcript/{seq} "
                        "templates — so a step the window "
                        "dropped is not in the session; the "
                        "name is checked against the whole "
                        "session before the window, like the "
                        "tool, so a window that drops every "
                        "matching step still leaves a known "
                        "name. The filter only "
                        "selects steps: each span is still "
                        "built from the windowed session, so "
                        "its trace id, end time and causal "
                        "parent are the unfiltered span's. A "
                        "type, model or tool the session does "
                        "not have (the summary record is not a "
                        "step, so its type and its session "
                        "model do not count), an empty "
                        "`?type=` / `?model=` / `?tool=`, more "
                        "than one of the three filters, a bad "
                        "bound, a reversed window, or `?last=` "
                        "combined with `?since=` / `?until=` "
                        "is an error. Read it by "
                        "expanding the template with a step number, "
                        "e.g. blackbox://session/span/2."),
        "mimeType": "application/json",
    },
]

PROMPTS = [
    {
        "name": "analyze_session",
        "description": ("Analyse the recorded session: what the agent "
                        "did, in what order, where it went wrong, and "
                        "what it cost. With 'since' / 'until' / 'last' "
                        "only the steps in that window are analysed, "
                        "the same window as `blackbox replay`; the "
                        "verification still covers the whole log. "
                        "The same bundle the blackbox_analyze "
                        "tool returns as JSON and the "
                        "blackbox://session/analyze resource "
                        "serves."),
        "arguments": [
            {
                "name": "focus",
                "description": ("What to focus on, e.g. errors, cost, "
                                "tool usage, or a step type like "
                                "model_call. Optional; defaults to the "
                                "whole session."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "analysed."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "analysed."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are analysed; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_costs",
        "description": ("Summarise the recorded session's cost: tokens "
                        "and USD per model, and which calls look "
                        "wasteful."),
        "arguments": [
            {
                "name": "model",
                "description": ("Only this model's calls are "
                                "summarised, e.g. gpt-5. Optional; "
                                "defaults to all models. Cannot be "
                                "combined with tool."),
                "required": False,
            },
            {
                "name": "tool",
                "description": ("Only this tool's attributed cost is "
                                "summarised, e.g. search. Optional; "
                                "defaults to all tools. Cannot be "
                                "combined with model."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_anomalies",
        "description": ("Summarise the recorded session's suspicious "
                        "steps: error results, repeated identical tool "
                        "calls, tool calls with no result, and steps "
                        "that had a secret redacted."),
        "arguments": [
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_sampling",
        "description": ("Summarise the recorded session's tail-sampling "
                        "decisions: kept vs sampled-out spans, which "
                        "triggers fired, parent gaps, and a per-model "
                        "and per-type breakdown of the sampled-out "
                        "spans. 'keep_rate' (default 0.5), 'seed' "
                        "(default 0, so the choice is reproducible "
                        "rather than the CLI's random default), "
                        "'slow_ms' (default 5000) and "
                        "'max_cost_usd' (default 1.0) are the same "
                        "decision parameters as `blackbox "
                        "tail-sample --keep-rate / --seed / "
                        "--slow-ms / --max-cost-usd` and the "
                        "summarize_tail_sample prompt."),
        "arguments": [
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
            {
                "name": "keep_rate",
                "description": ("Probability of keeping a span "
                                "of a boring trace, in (0, 1] "
                                "(default 0.5), like "
                                "`blackbox tail-sample "
                                "--keep-rate`."),
                "required": False,
            },
            {
                "name": "seed",
                "description": ("Seed the keep/drop choice "
                                "(integer, default 0 so the "
                                "decision is reproducible), "
                                "like `blackbox tail-sample "
                                "--seed`."),
                "required": False,
            },
            {
                "name": "slow_ms",
                "description": ("A span slower than this many "
                                "milliseconds keeps the whole "
                                "trace (default 5000), like "
                                "`blackbox tail-sample "
                                "--slow-ms`."),
                "required": False,
            },
            {
                "name": "max_cost_usd",
                "description": ("A trace costing more than this "
                                "many USD keeps the whole "
                                "trace (default 1.0), like "
                                "`blackbox tail-sample "
                                "--max-cost-usd`."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_trace",
        "description": ("Summarise the recorded session's reconstructed "
                        "causal trace: step count, span-type breakdown, "
                        "the slowest steps, error steps, parent gaps, "
                        "and per-tool and per-model cost and token "
                        "totals — or, with type, model or tool, only "
                        "that step type's, model's or tool's trace, "
                        "or, with seq, only the subtree rooted at "
                        "that step, like `blackbox trace --seq`."),
        "arguments": [
            {
                "name": "type",
                "description": ("Only this step type's steps are "
                                "traced, e.g. model_call. Optional; "
                                "defaults to all types; cannot be "
                                "combined with model or tool."),
                "required": False,
            },
            {
                "name": "model",
                "description": ("Only this model's steps are traced, "
                                "e.g. gpt-5. Optional; defaults to "
                                "all models; cannot be combined "
                                "with type or tool."),
                "required": False,
            },
            {
                "name": "tool",
                "description": ("Only this tool's steps are traced, "
                                "e.g. search. Optional; defaults to "
                                "all tools; cannot be combined with "
                                "type or model."),
                "required": False,
            },
            {
                "name": "seq",
                "description": ("Only the subtree rooted at this "
                                "step number is summarised, like "
                                "`blackbox trace --seq`, read after "
                                "any type/model/tool slice and "
                                "since/until/last window."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_diff",
        "description": ("Summarise what changed between the recorded "
                        "session and another run: changed, added and "
                        "removed steps, per-model token and cost "
                        "deltas, and new vs fixed errors."),
        "arguments": [
            {
                "name": "other_path",
                "description": ("Path to the second run's log "
                                "(.jsonl or .db) to compare this "
                                "session against."),
                "required": True,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_retention",
        "description": ("Summarise the recorded session's retention "
                        "state: what earlier compactions removed, "
                        "how much history is still in the log, and "
                        "what the default retention rules would "
                        "remove next — or, with projection "
                        "('keep-days' or 'keep-n'), only that "
                        "rule's dry-run projection."),
        "arguments": [
            {
                "name": "keep_days",
                "description": ("Days of history to keep in the "
                                "--keep-days projection (default 30)."),
                "required": False,
            },
            {
                "name": "keep_n",
                "description": ("Newest records to keep in the "
                                "--keep-n projection (default 1000)."),
                "required": False,
            },
            {
                "name": "projection",
                "description": ("Summarise only this rule's dry-run "
                                "projection: 'keep-days' or "
                                "'keep-n', like the "
                                "blackbox_retention tool's "
                                "projection argument."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_aggregates",
        "description": ("Summarise the recorded session at a glance: "
                        "step count and duration, per-type and "
                        "per-tool counts, per-model tokens and cost, "
                        "error steps, the slowest step, and how many "
                        "records an earlier compaction removed or "
                        "sampling dropped — or, with model or tool, "
                        "only that model's or tool's totals."),
        "arguments": [
            {
                "name": "model",
                "description": ("Only this model's totals are "
                                "summarised, e.g. gpt-5. Optional; "
                                "defaults to the whole session. "
                                "Cannot be combined with tool."),
                "required": False,
            },
            {
                "name": "tool",
                "description": ("Only this tool's totals are "
                                "summarised, e.g. search. Optional; "
                                "defaults to the whole session. "
                                "Cannot be combined with model."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_errors",
        "description": ("Summarise the recorded session's recent "
                        "error steps: grouped by type, tool and "
                        "model, with counts, newest first, bounded."),
        "arguments": [
            {
                "name": "limit",
                "description": ("How many error groups to include "
                                "(default 10)."),
                "required": False,
            },
            {
                "name": "type",
                "description": ("Only this step type's error steps "
                                "are summarised, e.g. tool_result. "
                                "Optional; defaults to all types; "
                                "cannot be combined with tool or "
                                "model."),
                "required": False,
            },
            {
                "name": "tool",
                "description": ("Only this tool's error steps are "
                                "summarised, e.g. fetch. Optional; "
                                "defaults to all tools; cannot be "
                                "combined with type or model."),
                "required": False,
            },
            {
                "name": "model",
                "description": ("Only this model's error steps are "
                                "summarised, e.g. gpt-5. Optional; "
                                "defaults to all models; cannot be "
                                "combined with type or tool."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_watch",
        "description": ("Summarise one poll of the recorded session: "
                        "the records after a cursor, what changed "
                        "since it, and the cursor to poll from "
                        "next."),
        "arguments": [
            {
                "name": "after_seq",
                "description": ("Only records with a seq greater "
                                "than this are summarised "
                                "(default -1, the whole log)."),
                "required": False,
            },
            {
                "name": "limit",
                "description": ("Most records to include, 1 to "
                                "100 (default 100)."),
                "required": False,
            },
            {
                "name": "type",
                "description": ("Only these step types are "
                                "summarised: one type name, or a "
                                "list of them, like the "
                                "blackbox_watch tool's type list. "
                                "Optional; defaults to all types."),
                "required": False,
            },
            {
                "name": "model",
                "description": ("Only this model's model_call steps "
                                "are summarised (case-insensitive). "
                                "Optional; defaults to all models."),
                "required": False,
            },
            {
                "name": "tool",
                "description": ("Only this tool's tool_call / "
                                "tool_result steps are summarised "
                                "(case-insensitive). Optional; "
                                "defaults to all tools."),
                "required": False,
            },
            {
                "name": "errors_only",
                "description": ("Only steps that look like errors "
                                "are summarised (true/false)."),
                "required": False,
            },
            {
                "name": "min_tokens",
                "description": ("Only steps with at least this many "
                                "tokens are summarised."),
                "required": False,
            },
            {
                "name": "min_cost",
                "description": ("Only model_call steps costing at "
                                "least this many USD are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_query",
        "description": ("Summarise the steps of the recorded "
                        "session matching a query: the same "
                        "filter blackbox_query, the "
                        "blackbox://session/query resource and "
                        "`blackbox query` apply."),
        "arguments": [
            {
                "name": "type",
                "description": ("Only these step types are "
                                "summarised: one type name, or a "
                                "list of them, like the "
                                "blackbox_query tool's type list. "
                                "Optional; defaults to all types; "
                                "the summary record is included "
                                "only when summary is listed."),
                "required": False,
            },
            {
                "name": "model",
                "description": ("Only this model's model_call steps "
                                "are summarised (case-insensitive). "
                                "Optional; defaults to all models."),
                "required": False,
            },
            {
                "name": "tool",
                "description": ("Only this tool's tool_call / "
                                "tool_result steps are summarised "
                                "(case-insensitive). Optional; "
                                "defaults to all tools."),
                "required": False,
            },
            {
                "name": "errors_only",
                "description": ("Only steps that look like errors "
                                "are summarised (true/false)."),
                "required": False,
            },
            {
                "name": "count_only",
                "description": ("Only the match count is listed, "
                                "like `blackbox query --count` "
                                "(true/false)."),
                "required": False,
            },
            {
                "name": "min_tokens",
                "description": ("Only steps with at least this many "
                                "tokens are summarised."),
                "required": False,
            },
            {
                "name": "min_cost",
                "description": ("Only model_call steps costing at "
                                "least this many USD are "
                                "summarised; an unpriced call "
                                "never matches."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_verify",
        "description": ("Summarise the recorded session's "
                        "hash-chain verification: whether the "
                        "chain is intact, or the first broken "
                        "record and why. Takes no arguments; "
                        "the whole log is verified, like "
                        "blackbox_verify, the "
                        "blackbox://session/verify resource "
                        "and `blackbox verify`."),
        "arguments": [],
    },
    {
        "name": "summarize_replay",
        "description": ("Summarise the recorded session from its "
                        "transcript: what the agent did, in order "
                        "— the same transcript the blackbox_replay "
                        "tool returns and `blackbox replay` "
                        "prints. With 'since' / 'until' / 'last' "
                        "only the steps in that window, the same "
                        "window as `blackbox replay`."),
        "arguments": [
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_span",
        "description": ("Summarise one recorded step as a single "
                        "OTLP span, or a bounded window of "
                        "consecutive spans around it — the same "
                        "window the blackbox_span tool returns, "
                        "`blackbox span` prints and the "
                        "blackbox://session/span/{seq} template "
                        "serves. With 'type', 'model' or 'tool' "
                        "the window is read within only that "
                        "slice's steps (at most one); with "
                        "'since' / 'until' / 'last' only the "
                        "steps in that time window; with "
                        "'causal' true each span's parent comes "
                        "from the causal trace reconstruction "
                        "instead of the hash chain."),
        "arguments": [
            {
                "name": "seq",
                "description": "Step number to summarise as a span.",
                "required": True,
            },
            {
                "name": "before",
                "description": ("Consecutive steps before seq to "
                                "include (default 0)."),
                "required": False,
            },
            {
                "name": "after",
                "description": ("Consecutive steps after seq to "
                                "include (default 0)."),
                "required": False,
            },
            {
                "name": "type",
                "description": ("Only this step type's steps are "
                                "summarised (exact match); cannot "
                                "be combined with model or tool."),
                "required": False,
            },
            {
                "name": "model",
                "description": ("Only this model's steps are "
                                "summarised (exact match); cannot "
                                "be combined with type or tool."),
                "required": False,
            },
            {
                "name": "tool",
                "description": ("Only this tool's steps are "
                                "summarised (exact match); cannot "
                                "be combined with type or model."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
            {
                "name": "causal",
                "description": ("Take each span's parent from the "
                                "causal trace reconstruction "
                                "instead of the hash chain "
                                "(true/false, default false)."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_show",
        "description": ("Summarise one recorded step's raw record, "
                        "or a bounded window of consecutive "
                        "records around it — the same window "
                        "the blackbox_show tool returns, "
                        "`blackbox show` prints and the "
                        "blackbox://session/record/{seq} "
                        "template serves. With 'type', 'model' "
                        "or 'tool' the window is read within "
                        "only that slice's steps (at most one); "
                        "with 'since' / 'until' / 'last' only "
                        "the steps in that time window. "
                        "Unfiltered, the summary and checkpoint "
                        "records can be summarised too."),
        "arguments": [
            {
                "name": "seq",
                "description": "Step number to summarise.",
                "required": True,
            },
            {
                "name": "before",
                "description": ("Consecutive records before seq to "
                                "include (default 0)."),
                "required": False,
            },
            {
                "name": "after",
                "description": ("Consecutive records after seq to "
                                "include (default 0)."),
                "required": False,
            },
            {
                "name": "type",
                "description": ("Only this step type's steps are "
                                "summarised (exact match); cannot "
                                "be combined with model or tool."),
                "required": False,
            },
            {
                "name": "model",
                "description": ("Only this model's steps are "
                                "summarised (exact match); cannot "
                                "be combined with type or tool."),
                "required": False,
            },
            {
                "name": "tool",
                "description": ("Only this tool's steps are "
                                "summarised (exact match); cannot "
                                "be combined with type or model."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_transcript",
        "description": ("Summarise one recorded step's formatted "
                        "transcript line, or a bounded window "
                        "of consecutive lines around it — the "
                        "same window the blackbox_transcript "
                        "tool returns, `blackbox transcript` "
                        "prints and the "
                        "blackbox://session/transcript/{seq} "
                        "template serves. With 'type', 'model' "
                        "or 'tool' the window is read within "
                        "only that slice's steps (at most one); "
                        "with 'since' / 'until' / 'last' only "
                        "the steps in that time window. The "
                        "summary and checkpoint records are "
                        "bookkeeping, not steps, so they have "
                        "no transcript line."),
        "arguments": [
            {
                "name": "seq",
                "description": "Step number to summarise.",
                "required": True,
            },
            {
                "name": "before",
                "description": ("Consecutive lines before seq to "
                                "include (default 0)."),
                "required": False,
            },
            {
                "name": "after",
                "description": ("Consecutive lines after seq to "
                                "include (default 0)."),
                "required": False,
            },
            {
                "name": "type",
                "description": ("Only this step type's steps are "
                                "summarised (exact match); cannot "
                                "be combined with model or tool."),
                "required": False,
            },
            {
                "name": "model",
                "description": ("Only this model's steps are "
                                "summarised (exact match); cannot "
                                "be combined with type or tool."),
                "required": False,
            },
            {
                "name": "tool",
                "description": ("Only this tool's steps are "
                                "summarised (exact match); cannot "
                                "be combined with type or model."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_metrics",
        "description": ("Summarise the recorded session's OTLP "
                        "metrics: per-model calls, input/output "
                        "tokens, latency and cost, and per-tool "
                        "calls — the same metrics `blackbox "
                        "metrics` exports. 'service_name' "
                        "(default 'blackbox') is the same "
                        "resource service.name as the "
                        "command's --service-name. With "
                        "'since' / 'until' / 'last' only the "
                        "steps in that window, the same "
                        "window as `blackbox metrics`."),
        "arguments": [
            {
                "name": "service_name",
                "description": ("The resource's service.name "
                                "attribute (default 'blackbox'), "
                                "like `blackbox metrics "
                                "--service-name`."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_otel",
        "description": ("Summarise the recorded session as OTLP "
                        "spans: one span per step in a single "
                        "trace, with model/tool/token attributes "
                        "— the same export `blackbox otel` "
                        "prints. 'service_name' (default "
                        "'blackbox') is the same resource "
                        "service.name as the command's "
                        "--service-name. With 'since' / "
                        "'until' / 'last' only the steps in "
                        "that window, the same window as "
                        "`blackbox otel`; with 'causal' true "
                        "each span's parent comes "
                        "from the causal trace reconstruction "
                        "instead of the hash chain."),
        "arguments": [
            {
                "name": "service_name",
                "description": ("The resource's service.name "
                                "attribute (default 'blackbox'), "
                                "like `blackbox otel "
                                "--service-name`."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
            {
                "name": "causal",
                "description": ("Take each span's parent from the "
                                "causal trace reconstruction "
                                "instead of the hash chain "
                                "(true/false, default false)."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_tail_sample",
        "description": ("Summarise the recorded session's "
                        "tail-sampled OTLP export: only the "
                        "spans the tail decision keeps, with "
                        "the decision recorded alongside "
                        "— the same export `blackbox "
                        "tail-sample` prints. "
                        "'service_name' (default 'blackbox') "
                        "is the same resource service.name "
                        "as the command's --service-name. "
                        "'keep_rate' "
                        "(default 0.5), 'seed' (default 0, "
                        "so the choice is reproducible "
                        "rather than the CLI's random "
                        "default), 'slow_ms' (default 5000) "
                        "and 'max_cost_usd' (default 1.0) "
                        "are the same decision parameters "
                        "as the command's --keep-rate / "
                        "--seed / --slow-ms / "
                        "--max-cost-usd. With 'since' / 'until' "
                        "/ 'last' only the steps in that "
                        "window, the same window as "
                        "`blackbox tail-sample`; with "
                        "'causal' true a kept span pulls in "
                        "its causal ancestors and parents "
                        "come from the causal trace "
                        "reconstruction instead of the hash "
                        "chain."),
        "arguments": [
            {
                "name": "service_name",
                "description": ("The resource's service.name "
                                "attribute (default 'blackbox'), "
                                "like `blackbox tail-sample "
                                "--service-name`."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
            {
                "name": "keep_rate",
                "description": ("Probability of keeping a span "
                                "of a boring trace, in (0, 1] "
                                "(default 0.5), like "
                                "`blackbox tail-sample "
                                "--keep-rate`."),
                "required": False,
            },
            {
                "name": "seed",
                "description": ("Seed the keep/drop choice "
                                "(integer, default 0 so the "
                                "decision is reproducible), "
                                "like `blackbox tail-sample "
                                "--seed`."),
                "required": False,
            },
            {
                "name": "slow_ms",
                "description": ("A span slower than this many "
                                "milliseconds keeps the whole "
                                "trace (default 5000), like "
                                "`blackbox tail-sample "
                                "--slow-ms`."),
                "required": False,
            },
            {
                "name": "max_cost_usd",
                "description": ("A trace costing more than this "
                                "many USD keeps the whole "
                                "trace (default 1.0), like "
                                "`blackbox tail-sample "
                                "--max-cost-usd`."),
                "required": False,
            },
            {
                "name": "causal",
                "description": ("Keep a sampled span's causal "
                                "ancestors too and take each "
                                "span's parent from the causal "
                                "trace reconstruction instead of "
                                "the hash chain (true/false, "
                                "default false)."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_session_json",
        "description": ("Summarise the recorded session from its "
                        "raw records: what the agent did, in "
                        "order, from the records as written — "
                        "the same records the "
                        "blackbox_session_json tool returns, "
                        "`blackbox session-json` prints and "
                        "the blackbox://session.json resource "
                        "serves. With 'since' / 'until' / "
                        "'last' only the steps in that "
                        "window, the same window as "
                        "`blackbox session-json`."),
        "arguments": [
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_export",
        "description": ("Summarise what a live export of the "
                        "recorded session would POST: the same "
                        "OTLP spans the blackbox_export tool / "
                        "`blackbox export --live` would send "
                        "to 'endpoint' (default "
                        "http://localhost:4318/v1/traces, like "
                        "--otlp-endpoint), through the shared "
                        "`export_otlp` the exporter posts, so "
                        "the prompt and the export always "
                        "agree. 'service_name' (default "
                        "'blackbox'), 'causal', 'max_retries' "
                        "(default 3) and 'timeout' seconds "
                        "(default 10) are the same delivery "
                        "settings as the tool's serviceName / "
                        "causal / maxRetries / timeout, and "
                        "with 'since' / 'until' / 'last' only "
                        "the steps in that window, the same "
                        "window as `blackbox export`. A "
                        "preview only: asking for this prompt "
                        "posts nothing and changes nothing."),
        "arguments": [
            {
                "name": "endpoint",
                "description": ("Collector URL the export would "
                                "POST to (default "
                                "http://localhost:4318/v1/traces), "
                                "like --otlp-endpoint; http or "
                                "https with a host. Named in the "
                                "prompt only — nothing is posted."),
                "required": False,
            },
            {
                "name": "service_name",
                "description": ("The resource's service.name "
                                "attribute (default 'blackbox'), "
                                "like `blackbox export "
                                "--service-name`."),
                "required": False,
            },
            {
                "name": "causal",
                "description": ("Take each span's parent from the "
                                "causal trace reconstruction "
                                "instead of the hash chain "
                                "(true/false, default false)."),
                "required": False,
            },
            {
                "name": "max_retries",
                "description": ("Retries after the first attempt "
                                "on connection errors and 429 / "
                                "5xx (default 3), like "
                                "--max-retries."),
                "required": False,
            },
            {
                "name": "timeout",
                "description": ("Seconds to wait for each POST "
                                "(default 10), like --timeout."),
                "required": False,
            },
            {
                "name": "since",
                "description": ("Only steps at or after this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "until",
                "description": ("Only steps at or before this ISO 8601 "
                                "timestamp (with a timezone) are "
                                "summarised."),
                "required": False,
            },
            {
                "name": "last",
                "description": ("Only steps from the last duration "
                                "(e.g. 10m, 2h, 1d) are summarised; "
                                "cannot be combined with since/until."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_compact",
        "description": ("Summarise what a compaction of the "
                        "recorded session would remove: the "
                        "same dry-run result the "
                        "blackbox_compact tool / `blackbox "
                        "compact --dry-run` would report, "
                        "through the shared `compact_log`, "
                        "so the prompt and the compaction "
                        "always agree. 'keep_days' keeps "
                        "records from the last that many "
                        "days (like --keep-days), 'keep_n' "
                        "keeps the newest that many records "
                        "(like --keep-n); at least one is "
                        "required, and with both a record "
                        "must satisfy both to be kept, the "
                        "same rule as the tool — unlike "
                        "summarize_retention, which projects "
                        "each rule separately. A preview "
                        "only: asking for this prompt "
                        "removes nothing and changes "
                        "nothing."),
        "arguments": [
            {
                "name": "keep_days",
                "description": ("Keep records from the last "
                                "this many days, like "
                                "`blackbox compact "
                                "--keep-days`. Named in the "
                                "prompt only — nothing is "
                                "removed."),
                "required": False,
            },
            {
                "name": "keep_n",
                "description": ("Keep the newest this many "
                                "records, like `blackbox "
                                "compact --keep-n`. Named in "
                                "the prompt only — nothing is "
                                "removed."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_record",
        "description": ("Summarise what recording a step in "
                        "this session would append: the same "
                        "records the blackbox_record tool / "
                        "`blackbox record` would write — "
                        "redacted, hash-chained from the "
                        "current head — through the shared "
                        "`Recorder.preview_records`, so the "
                        "prompt and the append always agree. "
                        "'type' / 'payload' / 'tokens' / "
                        "'ts' name one step, or 'steps' a "
                        "bulk array of step objects like "
                        "`blackbox record --stdin` / "
                        "`--file` (never combined with the "
                        "single-step arguments); 'task' / "
                        "'model' name the session like "
                        "--task / --model. A preview only: "
                        "asking for this prompt records "
                        "nothing and renames nothing."),
        "arguments": [
            {
                "name": "type",
                "description": ("Step type, e.g. model_call, "
                                "tool_call, tool_result — "
                                "required unless 'steps' is "
                                "given. Named in the prompt "
                                "only — nothing is recorded."),
                "required": False,
            },
            {
                "name": "payload",
                "description": ("Step data as a JSON object "
                                "(default {}); shown redacted, "
                                "as it would be written."),
                "required": False,
            },
            {
                "name": "tokens",
                "description": ("Token count (int) or "
                                "input/output split "
                                "({\"input\": n, "
                                "\"output\": n})."),
                "required": False,
            },
            {
                "name": "ts",
                "description": ("ISO 8601 timestamp for the "
                                "step, with a timezone, like "
                                "`blackbox record --ts` "
                                "(default: now, stamped at "
                                "preview time)."),
                "required": False,
            },
            {
                "name": "task",
                "description": ("Name the session's task, "
                                "like `blackbox record "
                                "--task` (default: keep the "
                                "session's current task). "
                                "Named in the prompt only — "
                                "nothing is renamed."),
                "required": False,
            },
            {
                "name": "model",
                "description": ("Name the session's model, "
                                "like `blackbox record "
                                "--model` (default: keep the "
                                "session's current model). "
                                "Named in the prompt only — "
                                "nothing is renamed."),
                "required": False,
            },
            {
                "name": "steps",
                "description": ("Bulk steps, like the JSON "
                                "array `blackbox record "
                                "--stdin` / `--file` reads: "
                                "each step carries its own "
                                "type and optionally payload, "
                                "tokens and ts; cannot be "
                                "combined with the "
                                "single-step type / payload / "
                                "tokens / ts."),
                "required": False,
            },
        ],
    },
    {
        "name": "summarize_sample",
        "description": ("Summarise what asking the connected "
                        "client for a completion would send: "
                        "the same sampling/createMessage "
                        "params the blackbox_sample tool "
                        "would send — messages normalised to "
                        "text blocks, secrets redacted — "
                        "through the shared "
                        "`sampling_params`, so the prompt "
                        "and the request always agree. "
                        "'messages' names the conversation, "
                        "'system_prompt' / "
                        "'model_preferences' / 'max_tokens' "
                        "/ 'include_context' / "
                        "'temperature' / 'stop_sequences' "
                        "the sampling settings, the "
                        "snake_case names for the tool's "
                        "camelCase arguments. A preview "
                        "only: asking for this prompt "
                        "samples nothing and records "
                        "nothing, and works whether or not "
                        "the client supports sampling."),
        "arguments": [
            {
                "name": "messages",
                "description": ("Messages to sample from: "
                                "each {\"role\": \"user\" | "
                                "\"assistant\", \"content\": "
                                "text or a text block}. Shown "
                                "redacted, as it would be "
                                "sent — nothing is sampled."),
                "required": True,
            },
            {
                "name": "system_prompt",
                "description": ("Optional system prompt, "
                                "like the tool's "
                                "'systemPrompt'. Shown "
                                "redacted."),
                "required": False,
            },
            {
                "name": "model_preferences",
                "description": ("Optional model "
                                "preferences: hints, "
                                "costPriority, "
                                "speedPriority, "
                                "intelligencePriority, like "
                                "the tool's "
                                "'modelPreferences'."),
                "required": False,
            },
            {
                "name": "max_tokens",
                "description": ("Maximum tokens to sample "
                                "(default 1024), like the "
                                "tool's 'maxTokens'."),
                "required": False,
            },
            {
                "name": "include_context",
                "description": ("Optional: none, thisServer "
                                "or allServers, like the "
                                "tool's 'includeContext'."),
                "required": False,
            },
            {
                "name": "temperature",
                "description": ("Optional sampling "
                                "temperature."),
                "required": False,
            },
            {
                "name": "stop_sequences",
                "description": ("Optional stop sequences, "
                                "like the tool's "
                                "'stopSequences'."),
                "required": False,
            },
        ],
    },
]

ANALYZE_PROMPT = (
    "Analyse this blackbox session: the recorded steps an AI agent "
    "took, in order, with timestamps, token counts and a hash-chained "
    "summary. Summarise what the agent was trying to do, list the "
    "steps it took in order, and call out anything that looks wrong, "
    "wasteful or surprising. {focus}{window}\n\n"
    "Session transcript:\n{transcript}\n\n"
    "The session verifies as: {verification}"
)

SUMMARIZE_COSTS_PROMPT = (
    "Summarise the cost of this blackbox session: which models were "
    "called, how many tokens each used, what it cost in USD, and "
    "whether any call looks wasteful. Prices are the providers' "
    "published list prices and are estimates, not a bill. Calls with "
    "no input/output token split, or a model with no published "
    "price, are listed as unpriced, never guessed.{window}\n\n"
    "Cost breakdown:\n{costs}\n\n"
    "Session transcript:\n{transcript}"
)

SUMMARIZE_ANOMALIES_PROMPT = (
    "Summarise the suspicious steps in this blackbox session: error "
    "results, repeated identical tool calls, tool calls with no "
    "result, and steps where a secret was redacted before writing. "
    "For each anomaly, say what happened, which step it was, and "
    "what the agent should have done differently. These findings "
    "are heuristics computed from the log, not a verdict — a "
    "repeated call may be a legitimate retry, and an error result "
    "may be expected. Say so where it matters.{window}\n\n"
    "Anomalies found:\n{anomalies}\n\n"
    "Session transcript:\n{transcript}"
)

SUMMARIZE_SAMPLING_PROMPT = (
    "Summarise the tail-sampling decisions for this blackbox "
    "session: which spans a tail-sampled export would keep and "
    "which it would sample out, which triggers fired, and what "
    "was sampled out by type and model. The decision below uses "
    "the parameters named below (keep_rate, seed, slow_ms and "
    "max_cost_usd, defaulting to keep rate 0.5, seed 0 so the "
    "decision is reproducible, slow_ms 5000 and max_cost_usd "
    "1.0): a trace with an error step, a span slower than "
    "slow_ms or a cost over max_cost_usd keeps every span, and "
    "a boring trace is sampled down at keep_rate with that "
    "seed. The sampled-out spans are "
    "still in the log — tail sampling only decides what an export "
    "keeps, it never deletes steps. A parent gap is a kept span "
    "whose chain parent was sampled out, so the export names a "
    "parent that is not in it.{window}\n\n"
    "Sampling decision:\n{sampling}\n\n"
    "Session transcript:\n{transcript}"
)

SUMMARIZE_TRACE_PROMPT = (
    "Summarise this blackbox session as one reconstructed causal "
    "trace: the parent-child tree rebuilt from the steps, not the "
    "flat log order. A tool_result hangs off the tool_call it "
    "answers, a tool_call off the model_call that decided it, and "
    "a model_call off the step before it — the links are a "
    "reconstruction from step order, not recorded parent pointers, "
    "so treat them as a best reading of the order, not a claim "
    "about intent. For each part of the summary below, say what "
    "it means for the run: which steps took the longest, which "
    "steps errored, and where the trace would break apart. A "
    "parent gap is a kept span whose causal parent — the step "
    "the trace links it to — would be sampled out by the "
    "tail-sample defaults (keep rate 0.5, seed 0, so the "
    "decision is reproducible): in a sampled export that span "
    "would dangle without its parent. The sampled-out spans are "
    "still in the log — tail sampling only decides what an "
    "export keeps, it never deletes steps.{window}\n\n"
    "Trace summary:\n{trace}\n\n"
    "Session transcript:\n{transcript}"
)

SUMMARIZE_DIFF_PROMPT = (
    "Summarise what changed between two blackbox runs of the same "
    "task: run A is this session, run B is the other run. The diff "
    "below is position-by-position, like `blackbox diff`: a step "
    "at the same position with a different payload is changed, "
    "extra steps in run B are added, steps missing from run B "
    "are removed. Say what the agent did differently in run B, "
    "whether the change looks like progress or a regression, and "
    "what drove the token and cost deltas. Prices are the "
    "providers' published list prices and are estimates, not a "
    "bill; calls with no input/output token split, or a model "
    "with no published price, are unpriced, never guessed. "
    "Error steps are compared by position: a new error is one "
    "run B has where run A had none, a fixed error the reverse."
    "{window}\n\n"
    "Diff:\n{diff}\n\n"
    "Run A transcript (this session):\n{transcript_a}\n\n"
    "Run B transcript (other run):\n{transcript_b}"
)

SUMMARIZE_RETENTION_PROMPT = (
    "Summarise the retention state of this blackbox session: "
    "{scope} {projection_note} A checkpoint certifies only how many "
    "records were removed and the head hash up to which they "
    "existed; the removed records themselves are gone and "
    "cannot be re-verified, so say what would be lost before "
    "recommending a compaction, and whether the log looks safe "
    "to compact or worth keeping whole.{window}\n\n"
    "Retention summary:\n{retention}\n\n"
    "Session transcript:\n{transcript}"
)

SUMMARIZE_AGGREGATES_PROMPT = (
    "Summarise this blackbox session at a glance: how many steps "
    "it took, how long it ran, which tools it used and how often, "
    "what each model cost in tokens and USD, which steps look "
    "like errors, and which step was the slowest. The totals "
    "below are the session aggregates from `blackbox aggregates` "
    "— read-only, computed from the log, so asking for this "
    "prompt changes nothing. The totals count steps only: the "
    "summary record is bookkeeping and the checkpoint certifies "
    "records an earlier compaction removed, so compacted-away "
    "records and sampled-out steps are reported separately — "
    "they are not in these totals, and the removed records are "
    "gone and cannot be re-counted. Prices are the providers' "
    "published list prices and are estimates, not a bill; calls "
    "with no input/output token split, or a model with no "
    "published price, are unpriced, never guessed. The slowest "
    "step is the step with the longest time until the next step, "
    "not necessarily the step that did the most work.{window}\n\n"
    "Session totals:\n{aggregates}\n\n"
    "Session transcript:\n{transcript}"
)

SUMMARIZE_ERRORS_PROMPT = (
    "Summarise the recent errors in this blackbox session: which "
    "steps errored, grouped by type, tool and model, how often "
    "each kind failed, and what the failures have in common. The "
    "groups below are the session's error steps from `blackbox "
    "query --errors-only` — the same error rule, so the prompt "
    "and the command always agree: an explicit error field, a "
    "status of \"error\", or a tool result mentioning an error. "
    "Groups are newest first and bounded to {limit} groups, so "
    "a long session's oldest failures are left out — say so "
    "where it matters, and do not claim the session was clean "
    "when the summary only covers the newest groups. A repeated "
    "failure may be a legitimate retry, and an error result may "
    "be expected, so treat the groups as leads, not verdicts. "
    "Asking for this prompt changes nothing.{window}\n\n"
    "Error summary:\n{errors}\n\n"
    "Session transcript:\n{transcript}"
)


SUMMARIZE_WATCH_PROMPT = (
    "Summarise what happened in this one poll of the blackbox "
    "session: the records recorded after the cursor below, in log "
    "order, like one `blackbox watch` poll through the shared "
    "`watch_since` — the same poll the blackbox_watch tool returns "
    "and the blackbox://session/watch resource serves, so the "
    "prompt, the tool, the resource and the tail always agree. "
    "Say what the agent did in these records, call out errors, "
    "retries and anything surprising, and state the cursor to "
    "poll from next. This is one bounded poll, not the whole "
    "session: records at or before the cursor are not in it, and "
    "when more matched records were left over the summary covers "
    "only the records shown, so do not claim the session is "
    "finished or clean from this poll alone. An empty poll means "
    "nothing new matched yet — a type, model or tool not recorded "
    "yet is an empty poll, not an error, and may be recorded "
    "later, which is the point of polling. The cursor never "
    "advances past the summary record, whose seq a resumed log "
    "reuses for its next step, so polling again may return the "
    "summary until the log resumes. Asking for this prompt "
    "changes nothing.{scope}\n\n"
    "Poll:\n{poll}"
)


SUMMARIZE_QUERY_PROMPT = (
    "Summarise the steps below from this blackbox session: the "
    "records matching the query, in log order, through the shared "
    "`query_records` — the same filter the blackbox_query tool "
    "returns and `blackbox query` prints, so the prompt, the tool "
    "and the command always agree on which steps pass, and on the "
    "match count, token total, priced cost total and unpriced "
    "count in the footer. Say what the agent did in these steps, "
    "call out errors, retries and anything surprising, and relate "
    "the totals to the whole session. This covers only the "
    "matching steps, not the whole session: steps the filter "
    "dropped are not in it, so do not claim the session was clean "
    "or cheap from the matches alone. An empty match means no "
    "step passed the filter — a type, model or tool the session "
    "does not have is an empty match, not an error. The summary "
    "record is excluded unless type lists summary, and a "
    "model_call with a plain int token count or an unknown model "
    "has no cost, never a guessed number, so it never matches "
    "min_cost. Asking for this prompt changes nothing.{scope}\n\n"
    "Query matches:\n{matches}"
)

SUMMARIZE_VERIFY_PROMPT = (
    "Summarise the verification of this blackbox session: whether "
    "its hash chain is intact, and if not, where it first breaks "
    "and what that means. The result below is the shared "
    "`verify` — the same check the blackbox_verify tool returns, "
    "the blackbox://session/verify resource serves and "
    "`blackbox verify` prints, so the prompt, the tool, the "
    "resource and the command always agree. Verification replays "
    "the chain from scratch: every record's seq is its position in the "
    "log, its prev_hash is the previous record's hash (64 zeros "
    "for the first), its stored hash equals the hash recomputed "
    "from its content, and a trailing summary's event count "
    "matches the records before it; an unparseable line is a "
    "torn write from a crashed recording. Say plainly whether "
    "the log can be trusted as recorded. On a failure, "
    "first_bad_seq is the first problem found and records after "
    "it were not cleared by this check, so do not vouch for "
    "them; a hash mismatch means that record was modified after "
    "writing, and a summary count mismatch means records are "
    "missing. A log with no summary still verifies — it only "
    "means the run never closed cleanly, which is not "
    "tampering — and an empty log verifies with zero records. "
    "A compacted log starts from a checkpoint: the records it "
    "removed are gone and cannot be re-verified, only the "
    "checkpoint's count and head hash certify them, so say so "
    "where it matters. This prompt carries the verification "
    "result only, no transcript, so it still works on a log "
    "too broken to replay. Asking for this prompt changes "
    "nothing.\n\n"
    "Verification:\n{verification}"
)

SUMMARIZE_REPLAY_PROMPT = (
    "Summarise this blackbox session from its transcript: what "
    "the agent was trying to do, the steps it took in order, "
    "and how it ended. The transcript below is the same one "
    "the blackbox_replay tool returns and `blackbox replay` "
    "prints — one line per record in log order, through the "
    "shared `format_record` — so the prompt, the tool and the "
    "command always agree. Read it as the record, not a "
    "summary of one: a step that is not in the transcript did "
    "not happen in this session, so do not invent steps, "
    "results or a final outcome the lines do not show. Long "
    "prompts, arguments and results are truncated in the "
    "transcript lines, and secrets were redacted before "
    "writing, so say where a judgement rests on a truncated "
    "or redacted line. A summary line at the end totals the "
    "whole log (events, tokens, cost where priced); no "
    "summary line means the run never closed cleanly, which "
    "is not by itself a failure. A checkpoint line means "
    "earlier records were compacted away and are not in the "
    "transcript. An empty transcript means no steps are "
    "recorded yet, not an error. This prompt carries the "
    "transcript only, no verification result — use "
    "summarize_verify to check the hash chain. Asking for "
    "this prompt changes nothing.{window}\n\n"
    "Session transcript:\n{transcript}"
)

SUMMARIZE_SPAN_PROMPT = (
    "Summarise this blackbox step as an OTLP span: what the step "
    "was, how long it ran, what it cost where priced, and where "
    "it sits in the trace. The window below is the same dict "
    "the blackbox_span tool returns and `blackbox span` prints "
    "— through the shared `span_window`, so the prompt, the "
    "tool, the command and the blackbox://session/span/{{seq}} "
    "template always agree. Each span's name is the step kind "
    "alone, its spanId is the step number itself (16 hex "
    "chars, zero-padded), and its attributes carry the model, "
    "tool, token counts and cost where the record has them; a "
    "model_call with a plain int token count or an unknown "
    "model carries no cost attribute, never a guessed number, "
    "so do not price it yourself. A span's start is the "
    "record's timestamp and its end is the next step's "
    "timestamp (the summary's for the last step), so the "
    "duration is the gap to the next recorded step, not a "
    "measured execution time — say so where it matters, and "
    "do not invent a finer timing. By default parentSpanId "
    "is the previous record in the hash chain; with causal "
    "true it is the reconstructed causal parent (the tree "
    "`blackbox trace` prints) and the span carries a "
    "blackbox.causal_parent attribute, so do not read a "
    "chain parent as causation or a causal parent as the "
    "chain. The summary and checkpoint records are "
    "bookkeeping, not steps, so they have no span. This "
    "covers only the bounded window below (count of total "
    "steps, clamped at the session's ends), not the whole "
    "session: steps outside it are not in it, so do not "
    "claim the session was fast, cheap or clean from this "
    "window alone. Asking for this prompt changes "
    "nothing.{scope}\n\n"
    "Span window:\n{spans}"
)


SUMMARIZE_SHOW_PROMPT = (
    "Summarise this blackbox record: what the step was, when it "
    "was recorded, what its payload and token counts say, and "
    "where it sits in the log. The window below is the same dict "
    "the blackbox_show tool returns and `blackbox show` prints "
    "— through the shared `show_window`, so the prompt, the "
    "tool, the command and the "
    "blackbox://session/record/{{seq}} template always agree. "
    "Each record is the raw record as written — seq, timestamp, "
    "type, payload, tokens and the hash chain (prev_hash and "
    "hash) — not a transcript line, so long prompts, arguments "
    "and results are not truncated here; secrets were still "
    "redacted before writing, so a redacted value is gone, not "
    "hidden, and must not be guessed. Tokens are a plain int "
    "count or an input/output split where the step recorded "
    "them, and a raw record carries no cost, so do not price "
    "it yourself. prev_hash names the previous record in the "
    "hash chain, not a causal parent, and seeing a hash here "
    "does not prove the chain is intact — this prompt carries "
    "the window only, no verification result; use "
    "summarize_verify to check the chain. Unfiltered, the "
    "summary and checkpoint records can be shown too, since "
    "they are records in the log even though they are "
    "bookkeeping, not steps — a summary totals the whole log, "
    "a checkpoint certifies records compaction removed — "
    "while a type, model or tool slice never serves them. "
    "This covers only the bounded window below (count of "
    "total records, clamped at the session's ends), not the "
    "whole session: records outside it are not in it, so do "
    "not claim the session was fast, cheap or clean from this "
    "window alone. Asking for this prompt changes "
    "nothing.{scope}\n\n"
    "Record window:\n{records}"
)

SUMMARIZE_TRANSCRIPT_PROMPT = (
    "Summarise this blackbox step from its transcript line: "
    "what the step was, when it was recorded, and what the "
    "line says it did. The window below is the same dict "
    "the blackbox_transcript tool returns and `blackbox "
    "transcript` prints — through the shared "
    "`transcript_window`, so the prompt, the tool, the "
    "command and the "
    "blackbox://session/transcript/{{seq}} template always "
    "agree. Each line is the formatted transcript line "
    "`blackbox replay` prints for that step — seq, "
    "timestamp and type, with a model_call's model, token "
    "counts and prompt, a tool_call's arguments or a "
    "tool_result's result — not the raw record, so long "
    "prompts, arguments and results are truncated in the "
    "line, and secrets were redacted before writing, so "
    "say where a judgement rests on a truncated or "
    "redacted line and never guess what was cut or "
    "redacted; use summarize_show for the untruncated raw "
    "record. A transcript line carries no hash and no "
    "cost, so do not price it yourself, and seeing a line "
    "here does not prove the chain is intact — this prompt "
    "carries the window only, no verification result; use "
    "summarize_verify to check the chain. The summary and "
    "checkpoint records are bookkeeping, not steps, so "
    "they have no transcript line. This covers only the "
    "bounded window below (count of total steps, clamped "
    "at the session's ends), not the whole session: steps "
    "outside it are not in it, so do not claim the session "
    "was fast, cheap or clean from this window alone. "
    "Asking for this prompt changes nothing.{scope}\n\n"
    "Transcript window:\n{lines}"
)

SUMMARIZE_METRICS_PROMPT = (
    "Summarise this blackbox session's metrics: which models "
    "were called and how often, their input and output token "
    "totals, latency and cost where priced, and which tools "
    "were called. The OTLP metrics below are the same dict "
    "`blackbox metrics` exports — through the shared "
    "`export_otlp_metrics`, so the prompt and the command "
    "always agree. One metric per signal, one data point per "
    "model or tool; a signal with no data points is absent, "
    "not zero. A model_call with a plain int token count "
    "contributes calls but no input/output split and no "
    "cost, and an unknown model is never priced — no "
    "blackbox.model_cost_usd point means unpriced, never a "
    "guessed number, so do not price it yourself. Latency "
    "is the gap to the next recorded step (the summary's "
    "timestamp for the last step), not a measured execution "
    "time, so say so where it matters. The summary and "
    "checkpoint records are bookkeeping, not steps, so they "
    "contribute no counts. An empty metrics list means no "
    "model or tool calls are in scope, not an error. This "
    "prompt carries the metrics only, no transcript and no "
    "verification result — use summarize_replay for the "
    "steps and summarize_verify to check the hash chain. "
    "Asking for this prompt changes nothing.{window}\n\n"
    "Session metrics:\n{metrics}"
)

SUMMARIZE_OTEL_PROMPT = (
    "Summarise this blackbox session as an OpenTelemetry "
    "trace: what the agent did step by step, which model and "
    "tool spans dominate, where the time went, and any span "
    "that looks like an error. The OTLP export below is the "
    "same dict `blackbox otel` prints — through the shared "
    "`export_otlp`, so the prompt and the command always "
    "agree. One span per step, all in a single trace whose "
    "id comes from the first record's hash; a span's id is "
    "its record's hash prefix, so do not read ids as "
    "sequence numbers — blackbox.seq is the step number. "
    "By default a span's parentSpanId is the hash chain, "
    "the previous record, so do not read a chain parent as "
    "causation; only spans carrying blackbox.causal_parent "
    "have reconstructed causal parents, and those links "
    "are inferred from step order, not recorded. A span's "
    "end is the next recorded step's timestamp (the "
    "summary's for the last step), so its duration is the "
    "gap to the next recorded step, not a measured "
    "execution time, so say so where it matters. Each "
    "span carries its step's full payload as the "
    "blackbox.payload attribute, redacted before it was "
    "recorded like every record; a redacted value is gone, "
    "so do not guess what was cut. The summary and "
    "checkpoint records are bookkeeping, not steps, so "
    "they are not spans. An empty spans list means no "
    "steps are in scope, not an error. This prompt "
    "carries the span export only, no transcript and no "
    "verification result — use summarize_replay for the "
    "steps and summarize_verify to check the hash chain. "
    "Asking for this prompt changes nothing.{scope}\n\n"
    "Session spans:\n{spans}"
)

SUMMARIZE_TAIL_SAMPLE_PROMPT = (
    "Summarise this blackbox session's tail-sampled export: "
    "whether the trace was kept whole or sampled down, which "
    "trigger fired if any, which spans survive, and what the "
    "surviving spans say the agent did. The OTLP export below "
    "is the same dict `blackbox tail-sample` prints — "
    "through the shared `export_tail_sampled_otlp`, so the "
    "prompt and the command always agree — at the decision "
    "parameters named below (keep_rate, seed, slow_ms and "
    "max_cost_usd, defaulting to keep rate 0.5, seed 0 so "
    "the choice is reproducible, a span slower than 5 s and "
    "a cost over $1; a trace with an error step, a span "
    "slower than slow_ms or a cost over max_cost_usd keeps "
    "every span). The tail_sampling key records the "
    "decision: kept_all or sampled, the reasons, and how "
    "many spans were kept, dropped and — with causal "
    "closure — pulled in as ancestors, plus any parent "
    "gaps. Sampled-out spans are absent from the export but "
    "still in the log — tail sampling only decides what "
    "an export keeps, it never deletes steps — so do "
    "not judge the whole run from the kept spans alone when "
    "the decision is sampled, and use summarize_sampling "
    "for the sampled-out breakdown or summarize_otel for "
    "every span. Kept spans keep their original ids: a span "
    "id is its record's hash prefix, so do not read ids as "
    "sequence numbers — blackbox.seq is the step "
    "number. By default a kept span's parentSpanId is the "
    "hash chain, the previous record, even when that record "
    "was sampled out — such a span is marked "
    "blackbox.parent_sampled_out and counted in parent_gaps, "
    "and a chain parent is not causation; only spans "
    "carrying blackbox.causal_parent have reconstructed "
    "causal parents, inferred from step order, not recorded. "
    "A span's end is the next kept step's timestamp (the "
    "summary's for the last kept step), so its duration is "
    "the gap to the next kept step — which may span "
    "sampled-out steps — not a measured "
    "execution time, so say so where it matters. Each span "
    "carries its step's full payload as the "
    "blackbox.payload attribute, redacted before it was "
    "recorded like every record; a redacted value is gone, "
    "so do not guess what was cut. The summary and "
    "checkpoint records are bookkeeping, not steps, so they "
    "are not spans. An empty spans list means no steps are "
    "in scope or every step was sampled out, not an error "
    "— the tail_sampling counts say which. This prompt "
    "carries the tail-sampled export only, no transcript "
    "and no verification result — use summarize_replay "
    "for the steps and summarize_verify to check the hash "
    "chain. Asking for this prompt changes nothing.{scope}"
    "\n\n"
    "Tail-sampled session spans:\n{spans}"
)

SUMMARIZE_SESSION_JSON_PROMPT = (
    "Summarise this blackbox session from its raw records: what "
    "the agent was trying to do, the steps it took in order, "
    "and how it ended. The records below are the same ones "
    "the blackbox_session_json tool returns, `blackbox "
    "session-json` prints and the blackbox://session.json "
    "resource serves — a JSON array in log order, through "
    "the shared `session_records` — so the prompt, the "
    "tool, the command and the resource always agree. Read "
    "them as the record, not a summary of one: a step that "
    "is not in the records did not happen in this session, "
    "so do not invent steps, results or a final outcome "
    "the records do not show. Each record is the raw record "
    "as written — seq, timestamp, type, payload, tokens "
    "and the hash chain — so long prompts, arguments and "
    "results are not truncated (secrets were still "
    "redacted before writing, and a redacted value is gone, "
    "not hidden), tokens are a plain int count or an "
    "input/output split and a raw record carries no cost "
    "(never a guessed number), and `prev_hash` is the "
    "previous record in the chain, not a causal parent. "
    "Seeing a hash does not prove the chain is intact — "
    "this prompt carries the records only, no verification "
    "result; use summarize_verify to check the hash chain. "
    "A summary record at the end totals the whole log "
    "(events, tokens, cost where priced); no summary "
    "record means the run never closed cleanly, which is "
    "not by itself a failure. A checkpoint record means "
    "earlier records were compacted away and are not in "
    "the list. An empty list means no records are "
    "recorded yet, not an error. Asking for this prompt "
    "changes nothing.{window}\n\n"
    "Session records:\n{records}"
)

SUMMARIZE_EXPORT_PROMPT = (
    "Summarise what a live export of this blackbox session "
    "would send: which spans would be POSTed, what the agent "
    "did step by step, which model and tool spans dominate, "
    "where the time went, and any span that looks like an "
    "error. This is a preview of the blackbox_export tool / "
    "`blackbox export --live`, not an export: nothing has "
    "been posted, and asking for this prompt posts nothing "
    "and changes nothing — the endpoint and delivery "
    "settings named below are where and how the export "
    "would go if it were run, so do not report delivery, "
    "retries or a collector response as having happened. "
    "The OTLP spans below are the same dict the exporter "
    "posts — through the shared `export_otlp`, the same "
    "spans blackbox_otel returns — so the prompt and the "
    "export always agree. One span per step, all in a "
    "single trace whose id comes from the first record's "
    "hash; a span's id is its record's hash prefix, so do "
    "not read ids as sequence numbers — blackbox.seq is "
    "the step number. By default a span's parentSpanId is "
    "the hash chain, the previous record, so do not read a "
    "chain parent as causation; only spans carrying "
    "blackbox.causal_parent have reconstructed causal "
    "parents, and those links are inferred from step "
    "order, not recorded. A span's end is the next "
    "recorded step's timestamp (the summary's for the "
    "last step), so its duration is the gap to the next "
    "recorded step, not a measured execution time, so say "
    "so where it matters. Each span carries its step's "
    "full payload as the blackbox.payload attribute, "
    "redacted before it was recorded like every record; a "
    "redacted value is gone, so do not guess what was cut "
    "— and it is that redacted payload, not the original, "
    "that an export would send. The summary and checkpoint "
    "records are bookkeeping, not steps, so they are not "
    "spans. An empty spans list means no steps are in "
    "scope, not an error, and an export of it would post "
    "no spans. This prompt carries the would-be export "
    "only, no transcript and no verification result — use "
    "summarize_replay for the steps and summarize_verify "
    "to check the hash chain.{scope}\n\n"
    "Spans that would be exported:\n{spans}"
)

SUMMARIZE_COMPACT_PROMPT = (
    "Summarise what a compaction of this blackbox session "
    "would remove: how many records would go, how many "
    "would be kept, and whether that loss looks safe or "
    "worth keeping whole. This is a preview of the "
    "blackbox_compact tool / `blackbox compact`, not a "
    "compaction: nothing has been removed, and asking "
    "for this prompt removes nothing and changes "
    "nothing — the limits named below are the ones the "
    "compaction would run with if it were run, so do "
    "not report a compaction, a checkpoint or a removal "
    "as having happened. The result below is the same "
    "dry-run dict the tool and the command report — "
    "through the shared `compact_log` with dry_run, so "
    "the prompt and the compaction always agree. "
    "'changed' false means nothing would be removed "
    "and a real run would leave the log byte-identical; "
    "'changed' true means 'compacted' records would be "
    "removed and 'kept' kept. 'checkpoint_hash' is null "
    "in this preview because no checkpoint has been "
    "written; a real run would write one certifying "
    "only how many records were removed and the head "
    "hash up to which they existed — the removed "
    "records themselves would be gone and could not be "
    "re-verified, so say what would be lost before "
    "recommending it. The kept records would be "
    "renumbered and re-chained from that checkpoint, "
    "and a trailing summary would be dropped with its "
    "totals carried into the checkpoint. An empty log "
    "is a no-change preview, not an error. This prompt "
    "carries the would-be compaction only, no "
    "transcript and no retention state — use "
    "summarize_retention for what earlier compactions "
    "removed and summarize_replay for the steps."
    "{scope}\n\n"
    "Compaction that would run:\n{result}"
)

SUMMARIZE_RECORD_PROMPT = (
    "Summarise what recording this step in the blackbox "
    "session would append: what the step is, what its "
    "payload says, what tokens it carries, and whether "
    "recording it looks right. This is a preview of the "
    "blackbox_record tool / `blackbox record`, not a "
    "recording: nothing has been recorded, and asking for "
    "this prompt records nothing and renames nothing — "
    "the task and model named below are the names the "
    "session would carry if it were run, so do not report "
    "a step as recorded, a seq as taken, or the session "
    "as renamed. The records below are the same records "
    "the append would write — through the shared "
    "`Recorder.preview_records` over the same record "
    "construction, redacted before hashing like every "
    "record — so the prompt and the append always agree; "
    "a redacted value is gone, so do not guess what was "
    "cut, and it is that redacted payload, not the "
    "original, that would be written. 'seq' is the next "
    "step number and 'prev_hash' the current chain head "
    "(all zeros means the log is empty and this would be "
    "its first record); the chain is order, not causation, "
    "so do not read a prev_hash as a causal parent, and "
    "seeing a would-be hash does not prove anything is "
    "recorded or the chain intact — use summarize_verify "
    "to check the log as it stands. Tokens are a plain "
    "int count or an input/output split and a record "
    "carries no cost (never a guessed number); a "
    "model_call with no model of its own would be priced "
    "in the summary against the session model named "
    "below. 'would_report' is the result line the tool "
    "or command would print. This prompt carries the "
    "would-be append only, no transcript of the session "
    "so far — use summarize_replay or "
    "summarize_session_json for the steps already "
    "recorded."
    "{scope}\n\n"
    "Records that would be appended:\n{result}"
)


SUMMARIZE_SAMPLE_PROMPT = (
    "Summarise what asking the connected client for a "
    "completion would send: what the messages ask, what "
    "the system prompt and model preferences steer it "
    "towards, and whether asking looks right. This is a "
    "preview of the blackbox_sample tool, not a sampling: "
    "nothing has been sampled, and asking for this prompt "
    "samples nothing and records nothing — the settings "
    "named below are the ones the request would carry if "
    "it were run, so do not report a completion, a model, "
    "a stop reason or a recorded model_call step as "
    "having happened. The params below are the same "
    "params the tool would send — through the shared "
    "`sampling_params`, messages normalised to text "
    "blocks and secrets redacted before sending like "
    "every request — so the prompt and the request "
    "always agree; a redacted value is gone, so do not "
    "guess what was cut, and it is that redacted text, "
    "not the original, that would be sent. "
    "modelPreferences are preferences the client may "
    "honour, not a model choice, so do not name the "
    "model that would answer; includeContext asks the "
    "client to add context that is not in the params "
    "below, so the client may see more than this "
    "preview. A real run can still be declined, or fail "
    "because the client does not support sampling — "
    "this preview works either way and proves neither. "
    "If it ran, the sampled text would be recorded in "
    "the session as a model_call step with the model "
    "and stop reason the client reports; that step is "
    "not in the log and carries no tokens or cost here, "
    "never a guessed number. This prompt carries the "
    "would-be request only, no transcript of the "
    "session so far — use summarize_replay or "
    "summarize_session_json for the steps already "
    "recorded."
    "{scope}\n\n"
    "Request that would be sent:\n{result}"
)


def _usd(cost):
    """A USD amount with no trailing zeros: 0.0049, not 0.004900."""
    return ("%.6f" % cost).rstrip("0").rstrip(".")


def _tree_lines(nodes, depth, lines):
    """A trace forest as indented lines, like `blackbox trace`."""
    for node in nodes:
        lines.append("%s[%d] %s" % ("  " * depth, node["seq"],
                                    node["label"]))
        _tree_lines(node["children"], depth + 1, lines)


class MCPServer:
    """A blackbox MCP server bound to one log file.

    `sampler` is an optional Sampler for MCP sampling: if given,
    the `blackbox_sample` tool (and `sample()`) ask the connected
    client for completions through it. When the server runs on
    stdio via serve(), a Sampler over the same stdio streams is
    attached automatically if none was given.
    """

    def __init__(self, log_path, task=None, model=None, sampler=None):
        self.log_path = log_path
        self.recorder = Recorder(log_path, task=task, model=model)
        self.sampler = sampler
        self._transport = None
        self._initialized = False

    def sample(self, messages, **kwargs):
        """Ask the connected client for one completion.

        Raises SamplingNotSupportedError when no sampler is
        attached (the server is not connected to a client that can
        sample), and the Sampler's other errors when the client
        declines or answers badly.
        """
        if self.sampler is None:
            raise SamplingNotSupportedError(
                "no sampling client attached: start the server with "
                "serve() over stdio, or pass a Sampler")
        return self.sampler.sample(messages, **kwargs)

    def handle_message(self, message):
        """Handle one decoded JSON-RPC message.

        Returns a response dict, or None for notifications (messages
        with no id), which get no reply.
        """
        if not isinstance(message, dict):
            return _error(None, INVALID_REQUEST,
                          "message must be a JSON object")
        method = message.get("method")
        msg_id = message.get("id")
        is_notification = "id" not in message
        if not isinstance(method, str):
            return _error(msg_id, INVALID_REQUEST,
                          "message has no method")
        if method.startswith("notifications/"):
            # Notifications are fire-and-forget; no reply ever.
            return None
        if method == "initialize":
            return self._initialize(msg_id, message.get("params") or {})
        if not self._initialized:
            return _error(msg_id, INVALID_REQUEST,
                          "client must initialize first")
        if method == "ping":
            return _result(msg_id, {})
        if method == "tools/list":
            return _result(msg_id, {"tools": TOOLS})
        if method == "tools/call":
            return self._tools_call(msg_id, message.get("params") or {})
        if method == "resources/list":
            return _result(msg_id, {"resources": RESOURCES})
        if method == "resources/templates/list":
            return _result(msg_id,
                           {"resourceTemplates": RESOURCE_TEMPLATES})
        if method == "resources/read":
            return self._resources_read(msg_id, message.get("params") or {})
        if method == "prompts/list":
            return _result(msg_id, {"prompts": PROMPTS})
        if method == "prompts/get":
            return self._prompts_get(msg_id, message.get("params") or {})
        return _error(msg_id, METHOD_NOT_FOUND,
                      "unknown method: %s" % method)

    def _initialize(self, msg_id, params):
        self._initialized = True
        return _result(msg_id, {
            "protocolVersion": PROTOCOL_VERSION,
            "capabilities": {"tools": {}, "resources": {}, "prompts": {}},
            "serverInfo": {"name": SERVER_NAME,
                           "version": SERVER_VERSION},
        })

    def _tools_call(self, msg_id, params):
        name = params.get("name")
        arguments = params.get("arguments") or {}
        if not isinstance(arguments, dict):
            return _error(msg_id, INVALID_PARAMS,
                          "arguments must be an object")
        if name == "blackbox_record":
            return self._tool_record(msg_id, arguments)
        if name == "blackbox_verify":
            return self._tool_verify(msg_id)
        if name == "blackbox_replay":
            return self._tool_replay(msg_id, arguments)
        if name == "blackbox_query":
            return self._tool_query(msg_id, arguments)
        if name == "blackbox_cost":
            return self._tool_cost(msg_id, arguments)
        if name == "blackbox_aggregates":
            return self._tool_aggregates(msg_id, arguments)
        if name == "blackbox_errors":
            return self._tool_errors(msg_id, arguments)
        if name == "blackbox_trace":
            return self._tool_trace(msg_id, arguments)
        if name == "blackbox_diff":
            return self._tool_diff(msg_id, arguments)
        if name == "blackbox_span":
            return self._tool_span(msg_id, arguments)
        if name == "blackbox_transcript":
            return self._tool_transcript(msg_id, arguments)
        if name == "blackbox_show":
            return self._tool_show(msg_id, arguments)
        if name == "blackbox_watch":
            return self._tool_watch(msg_id, arguments)
        if name == "blackbox_retention":
            return self._tool_retention(msg_id, arguments)
        if name == "blackbox_compact":
            return self._tool_compact(msg_id, arguments)
        if name == "blackbox_tail_sample":
            return self._tool_tail_sample(msg_id, arguments)
        if name == "blackbox_metrics":
            return self._tool_metrics(msg_id, arguments)
        if name == "blackbox_otel":
            return self._tool_otel(msg_id, arguments)
        if name == "blackbox_export":
            return self._tool_export(msg_id, arguments)
        if name == "blackbox_anomalies":
            return self._tool_anomalies(msg_id, arguments)
        if name == "blackbox_sampling":
            return self._tool_sampling(msg_id, arguments)
        if name == "blackbox_analyze":
            return self._tool_analyze(msg_id, arguments)
        if name == "blackbox_trace_tree":
            return self._tool_trace_tree(msg_id, arguments)
        if name == "blackbox_session_json":
            return self._tool_session_json(msg_id, arguments)
        if name == "blackbox_sample":
            return self._tool_sample(msg_id, arguments)
        return _error(msg_id, INVALID_PARAMS, "unknown tool: %r" % (name,))

    def _tool_result(self, msg_id, text, is_error=False):
        return _result(msg_id, {
            "content": [{"type": "text", "text": text}],
            "isError": is_error,
        })

    def _tool_record(self, msg_id, arguments):
        # One validation with the summarize_record prompt
        # (`_validate_record_arguments`), so the prompt previews
        # exactly the append this tool would accept: a bulk
        # 'steps' array like `blackbox record --stdin` /
        # `--file` (each step its own type/payload/tokens/ts,
        # never combined with the single-step arguments) or one
        # step, plus task / model session names like --task /
        # --model. Every step is validated before any is
        # recorded, so a bad batch records nothing and renames
        # nothing.
        try:
            steps, task, model = _validate_record_arguments(
                arguments, "blackbox_record")
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        # --task / --model parity: name the session before the
        # steps are recorded, so a model_call with no model of
        # its own is priced against the named model and the
        # summary on close carries both names, exactly as a CLI
        # record with the flags writes it. The names stick for
        # later steps (the session continues); no argument
        # keeps the current names, like the CLI defaulting to
        # the log's existing values.
        old_task, old_model = self.recorder.task, self.recorder.model
        if task is not None:
            self.recorder.task = task
        if model is not None:
            self.recorder.model = model
        try:
            seqs = [self.recorder.record(step["type"],
                                         step["payload"],
                                         tokens=step["tokens"],
                                         ts=step["ts"])
                    for step in steps]
        except ValueError as exc:
            # Unreachable after validation (a bad ts is caught
            # there); kept so a rejected call still renames
            # nothing if recording ever learns a new refusal.
            self.recorder.task = old_task
            self.recorder.model = old_model
            return _error(msg_id, INVALID_PARAMS, str(exc))
        # The CLI result line, sampled-out steps included —
        # formatted from the shared record_result dict that
        # `blackbox record --json` prints, so they agree.
        result = record_result(seqs,
                               [step["type"] for step in steps])
        return self._tool_result(msg_id,
                                 format_record_result(result))

    def _tool_verify(self, msg_id):
        result = verify(self.log_path)
        if result["ok"]:
            text = "OK: %d records, hash chain intact" % result["records"]
        else:
            text = "FAIL: %s" % result["error"]
        return self._tool_result(msg_id, text, is_error=not result["ok"])

    def _tool_replay(self, msg_id, arguments):
        """The session transcript, like `blackbox replay`.

        The same transcript — `_transcript` over the shared
        `_window_records` — so the tool, the command, the
        blackbox://session resource and the summarize_replay
        prompt always agree. With `since` / `until` / `last`
        only the steps in that time window, the same window as
        `blackbox replay`: `since` / `until` ISO 8601 timestamps
        with a timezone keeping the closed window [since,
        until], `last` a duration like "10m" keeping the steps
        from the last that long; the summary and checkpoint
        records are kept untouched, so the transcript still ends
        with the whole log's totals, and an empty window is an
        empty transcript, not an error. A bad bound, a reversed
        window, `last` combined with `since` / `until`, or a
        wrongly typed argument is an INVALID_PARAMS error, the
        tool-call analogue of the CLI's exit code 2. Read-only:
        it removes or changes nothing, and works on `.jsonl`
        logs and `.db` stores, like the command.
        """
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_replay %r must be a string"
                              % flag)
        try:
            text = self._transcript(last=last, since=since,
                                    until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        return self._tool_result(msg_id, text)

    def _query_summary(self, types=None, errors_only=False,
                       model=None, tool=None, min_tokens=None,
                       min_cost=None, since=None, until=None,
                       last=None, count_only=False):
        """The steps matching a query, as JSON-able data.

        The same filter the blackbox_query tool returns, the
        blackbox://session/query resource serves, the
        summarize_query prompt lists (through `_query_lines`)
        and `blackbox query` prints, through the shared
        `query_records` from query.py \u2014 so every surface always
        agrees on which steps pass the type / model / tool /
        errors-only / min-tokens / min-cost filters and the
        since / until / last window, combining with AND, model
        and tool matched case-insensitively. The result carries
        the matching raw records plus the match count, the
        session's step total, the token total, the priced cost
        total and how many matched model calls were unpriced \u2014
        the same footer the CLI prints; an unpriced call (a
        plain int token count or an unknown model) costs None,
        never a guessed number, and never matches min_cost.
        The summary record is excluded unless types lists
        summary, and a type, model or tool the session does not
        have is an empty match, not an error. With count_only
        only the match count is returned — no records, totals
        or cost — the same number `blackbox query --count`
        prints, so a caller that only needs how many steps
        match does not pay for the records. Read-only. A bad
        bound, a reversed window, or last combined with since /
        until raises ValueError.
        """
        since_dt = (_parse_bound(since, "--since")
                    if since is not None else None)
        until_dt = (_parse_bound(until, "--until")
                    if until is not None else None)
        if (since_dt is not None and until_dt is not None
                and since_dt > until_dt):
            raise ValueError("--since must not be after --until")
        records = load_records(self.log_path)
        matched = query_records(
            records, types=types, model=model, tool=tool,
            min_tokens=min_tokens, min_cost=min_cost,
            errors_only=errors_only, since=since, until=until,
            last=last)
        if count_only:
            return {"matched": len(matched)}
        steps = [r for r in records if r["type"] != "summary"]
        costs = [_record_cost(r) for r in matched]
        priced = [c for c in costs if c is not None]
        return {
            "matched": len(matched),
            "total": len(steps),
            "tokens": sum(_tokens_total(r.get("tokens"))
                          for r in matched),
            "cost_usd": sum(priced) if priced else None,
            "unpriced": sum(
                1 for r, c in zip(matched, costs)
                if r["type"] == "model_call" and c is None),
            "records": matched,
        }

    def _tool_query(self, msg_id, arguments):
        """Filter the session's steps, like `blackbox query`.

        The same filter as the CLI — `query_records` from query.py —
        so the tool and the command always agree: filters combine
        with AND, the summary is excluded unless "summary" is in
        type, a model_call with a plain int token count or an unknown
        model has no cost and never matches minCost. Tool arguments
        use the MCP wire names (camelCase); query_records takes
        snake_case. A bad bound, a reversed window, --last combined
        with --since / --until, or a wrongly typed argument is an
        INVALID_PARAMS error, the tool-call analogue of the CLI's
        exit code 2. The result is JSON: the matching raw records
        plus the match count, token total, priced cost total and how
        many matched model calls were unpriced — the same footer the
        CLI prints, through the shared `_query_summary`, so the
        tool, the blackbox://session/query resource and the
        summarize_query prompt always agree. With 'countOnly'
        only the match count is returned, like `blackbox query
        --count`.
        """
        types = arguments.get("type")
        if types is not None:
            if (not isinstance(types, list)
                    or not all(isinstance(t, str) for t in types)):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_query 'type' must be a list of "
                              "strings")
        model = arguments.get("model")
        if model is not None and not isinstance(model, str):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_query 'model' must be a string")
        tool = arguments.get("tool")
        if tool is not None and not isinstance(tool, str):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_query 'tool' must be a string")
        min_tokens = arguments.get("minTokens")
        if min_tokens is not None and (isinstance(min_tokens, bool)
                                       or not isinstance(min_tokens, int)):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_query 'minTokens' must be an integer")
        min_cost = arguments.get("minCost")
        if min_cost is not None and (isinstance(min_cost, bool)
                                     or not isinstance(min_cost, (int, float))):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_query 'minCost' must be a number")
        errors_only = arguments.get("errorsOnly", False)
        if not isinstance(errors_only, bool):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_query 'errorsOnly' must be a boolean")
        count_only = arguments.get("countOnly", False)
        if not isinstance(count_only, bool):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_query 'countOnly' must be a boolean")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_query %r must be a string"
                              % flag)
        try:
            summary = self._query_summary(
                types=types, model=model, tool=tool,
                min_tokens=min_tokens, min_cost=min_cost,
                errors_only=errors_only, since=since, until=until,
                last=last, count_only=count_only)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        return self._tool_result(
            msg_id, json.dumps(summary, indent=2, sort_keys=True))

    def _tool_cost(self, msg_id, arguments):
        """Cost totals for the session, like `blackbox costs`.

        The same computation — `cost_totals` over `_window_records`
        from aggregates.py — so the tool, the CLI report and the
        aggregates templates always agree: per model the shared
        `model_usage` and `cost_for`, so an unpriced call costs
        None, never a guessed number; per tool the cost of the
        model call that invoked it, by the same causal rule as
        `link_parents`. With no arguments the whole breakdown is
        returned, the same dict `blackbox costs --json` prints.
        With 'model' or 'tool' only that model's or tool's slice
        is returned, the same entry the aggregates/model,
        aggregates/tool, costs/model and costs/tool templates serve
        (`{"model": name, ...entry}`). With 'since' / 'until' /
        'last' only the steps in that window are totalled, the same
        window as `blackbox costs` and the aggregates templates;
        the window is applied to the session before the totals are
        computed, so a model or tool with no steps in the window
        is not in the session, and a tool whose invoking model call
        fell outside the window is still counted, with no cost —
        the windowed totals never charge spend from outside the
        window. A model or tool the session does not have, an
        empty name, a bad bound, a reversed window, --last
        combined with --since / --until, or a wrongly typed
        argument is an INVALID_PARAMS error, the tool-call
        analogue of the CLI's exit code 2.
        """
        model = arguments.get("model")
        if model is not None and not isinstance(model, str):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_cost 'model' must be a string")
        tool = arguments.get("tool")
        if tool is not None and not isinstance(tool, str):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_cost 'tool' must be a string")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_cost %r must be a string"
                              % flag)
        try:
            records = _window_records(
                load_records(self.log_path),
                last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        totals = cost_totals(records)
        result = {}
        if model is not None:
            if not model:
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_cost 'model' must not be empty")
            entry = totals["per_model"].get(model)
            if entry is None:
                return _error(msg_id, INVALID_PARAMS,
                              "no model %r in this session" % model)
            result["model"] = {"model": model}
            result["model"].update(entry)
        if tool is not None:
            if not tool:
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_cost 'tool' must not be empty")
            entry = totals["per_tool"].get(tool)
            if entry is None:
                return _error(msg_id, INVALID_PARAMS,
                              "no tool %r in this session" % tool)
            result["tool"] = {"tool": tool}
            result["tool"].update(entry)
        if not result:
            result = totals
        return self._tool_result(msg_id, json.dumps(
            result, indent=2, sort_keys=True))

    def _tool_aggregates(self, msg_id, arguments):
        """Session totals for the session, like `blackbox aggregates`.

        The same computation — `session_aggregates` over
        `_window_records` from aggregates.py — so the tool, the CLI
        report and the aggregates resource always agree: step count
        and duration, per-type and per-tool counts, per-model
        calls/tokens/cost, error steps, the slowest step, and how
        many records an earlier compaction removed or sampling
        dropped. With no arguments the whole session is returned,
        the same dict `blackbox aggregates --json` prints. With
        'model' or 'tool' only that model's or tool's slice is
        returned — the same entry the
        blackbox://session/aggregates/model/{model} and
        .../tool/{tool} templates serve and `blackbox
        aggregates --model` / `--tool --json` prints, through
        the shared
        `cost_slice` over `cost_totals`, so the tool, the
        templates and the command always agree and an unpriced
        call costs None, never a guessed number; at most one of
        'model' / 'tool' may be given, since each names one
        slice, the same rule as `blackbox costs --model` /
        `--tool` and the summarize_costs prompt. With 'since' /
        'until' / 'last' only the steps in that window are
        aggregated, the same window as `blackbox aggregates`
        and the blackbox://session/aggregates resource; the
        window is applied before the slice is read, like the
        aggregates templates, so a model or tool with no steps
        in the window is not in the session, and the summary
        and checkpoint records are kept untouched, so the
        bookkeeping still describes the whole log, not just the
        window. A model or tool the session does not have, an
        empty name, both 'model' and 'tool', a bad bound, a
        reversed window, --last combined with --since / --until,
        or a wrongly typed argument is an INVALID_PARAMS error,
        the tool-call analogue of the CLI's exit code 2.
        Read-only: it removes or changes nothing.
        """
        filters = [(kind, arguments.get(kind))
                   for kind in ("model", "tool")
                   if arguments.get(kind) is not None]
        for kind, name in filters:
            if not isinstance(name, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_aggregates %r must be a string"
                              % kind)
        if len(filters) > 1:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_aggregates 'model' and 'tool' "
                          "cannot be combined")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_aggregates %r must be a string"
                              % flag)
        try:
            records = _window_records(
                load_records(self.log_path),
                last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        if filters:
            kind, name = filters[0]
            if not name:
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_aggregates %r must not be "
                              "empty" % kind)
            result = cost_slice(cost_totals(records), kind, name)
            if result is None:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
        else:
            result = session_aggregates(records)
        return self._tool_result(msg_id, json.dumps(
            result, indent=2, sort_keys=True))

    def _tool_errors(self, msg_id, arguments):
        """The session's error steps, grouped, as JSON.

        The same computation — `session_errors` over
        `_window_records` from aggregates.py — so the tool, the
        blackbox://session/errors resource, the summarize_errors
        prompt and `blackbox errors` always agree: the error
        count, the error steps grouped by (type, tool, model)
        with counts and step numbers (groups newest first, step
        numbers newest first), and the error step numbers in log
        order — the same errors `blackbox query --errors-only`
        finds, so a session with no errors returns the empty
        groups, not an error. With no arguments the whole
        session is returned, the same dict `blackbox errors
        --json` prints. With 'type' only that step type's error
        steps are returned — the same slice `blackbox errors
        --type --json` prints and the
        blackbox://session/errors/type/{type} template serves,
        through the shared `errors_slice`; with 'tool' or
        'model' only that tool's or model's error steps — the
        same slice `blackbox errors --tool` / `--model --json`
        prints and the blackbox://session/errors/tool/{tool} /
        .../model/{model} template serves, through the same
        `errors_slice`. At most one of 'type' / 'tool' /
        'model' may be given, since each names one slice. A
        type, tool or model the session does not have (the
        summary record is not a step, so its type and its
        session model do not count), or an empty name, is an
        INVALID_PARAMS error, and a known name with no error
        steps returns the empty groups.
        With 'since' / 'until' / 'last' only
        the steps in that window are grouped, the same window
        as `blackbox errors` and the
        blackbox://session/errors resource, so a window that
        drops every error still leaves a known name with the
        empty groups, not an error; the summary record
        is never an error step, like the CLI. With 'limit' only
        the newest that many groups are returned — the same
        bound the summarize_errors prompt's limit argument
        applies (default 10 there; unbounded here), through the
        shared `limit_errors`, keeping the total error count and
        reporting how many groups were omitted, like
        `blackbox errors --limit --json`. A bad bound, a
        reversed window, --last combined with --since / --until,
        or a wrongly typed argument is an INVALID_PARAMS error,
        the tool-call analogue of the CLI's exit code 2.
        Read-only: it removes or changes nothing.
        """
        filters = [(kind, arguments.get(kind))
                   for kind in ("type", "tool", "model")
                   if arguments.get(kind) is not None]
        for kind, name in filters:
            if not isinstance(name, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_errors %r must be a string"
                              % kind)
        if len(filters) > 1:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_errors 'type', 'tool' and "
                          "'model' cannot be combined")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_errors %r must be a string"
                              % flag)
        limit = arguments.get("limit")
        if limit is not None and (isinstance(limit, bool)
                                  or not isinstance(limit, int)
                                  or limit < 1):
            return _error(msg_id, INVALID_PARAMS,
                          "limit must be a positive integer")
        records = load_records(self.log_path)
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
                    and str((record.get("payload") or {}).get(
                        kind, "") or "") == name
                    for record in records)
            if not name or not known:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
        try:
            records = _window_records(
                records, last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        data = session_errors(records)
        if kind is not None:
            data = errors_slice(data, kind, name)
        if limit is not None:
            data = limit_errors(data, limit)
        return self._tool_result(msg_id, json.dumps(
            data, indent=2, sort_keys=True))

    def _tool_retention(self, msg_id, arguments):
        """The session's retention state, like `summarize_retention`.

        The same computation — `session_retention` from compact.py —
        so the tool and the prompt always agree: what earlier
        compactions removed (and what the checkpoint certifies —
        the removed count and the head hash, never the removed
        records themselves), how much history is still in the log
        and how old it is, and what `blackbox compact --keep-days`
        / `--keep-n` would remove next, as dry runs. With no
        arguments the whole session, with 'keepDays' / 'keepN' the
        projections use those limits instead of the defaults
        (30 days / 1000 records), and with 'since' / 'until' /
        'last' only the steps in that window are counted, the same
        window as `blackbox replay`; the checkpoint line and the
        projections still describe the whole log, not just the
        window. With 'projection' ('keep-days' or 'keep-n') only
        that rule's projection is returned, through the shared
        `retention_slice` — the same slice dict `blackbox
        retention --projection --json` prints and the
        `blackbox://session/retention/keep-days/{days}` /
        `.../keep-n/{n}` templates serve, with 'keepDays' /
        'keepN' still setting the limit it dry-runs against; any
        other value is an INVALID_PARAMS error. A bad bound, a
        reversed window, --last combined
        with --since / --until, or a wrongly typed argument is an
        INVALID_PARAMS error, the tool-call analogue of the CLI's
        exit code 2. Read-only: it removes or changes nothing.
        """
        projection = arguments.get("projection")
        if projection is not None and projection not in (
                "keep-days", "keep-n"):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_retention 'projection' must be "
                          "'keep-days' or 'keep-n', got %r"
                          % (projection,))
        keep_days = arguments.get("keepDays", 30)
        keep_n = arguments.get("keepN", 1000)
        for label, value in (("keepDays", keep_days),
                             ("keepN", keep_n)):
            if (not isinstance(value, int) or isinstance(value, bool)
                    or value < 0):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_retention %r must be a "
                              "non-negative integer" % label)
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_retention %r must be a string"
                              % flag)
        try:
            data = session_retention(
                self.log_path, keep_days=keep_days, keep_n=keep_n,
                last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        if projection is not None:
            value = keep_days if projection == "keep-days" else keep_n
            data = retention_slice(data, projection, value)
        return self._tool_result(msg_id, json.dumps(
            data, indent=2, sort_keys=True))

    def _tool_compact(self, msg_id, arguments):
        """Compact the log itself, like `blackbox compact`.

        The write side of `blackbox_retention`'s dry-run projections:
        drop the records outside the limits and anchor them with a
        hash-chain checkpoint, through the shared `compact_log`, so
        the tool and the command always agree. 'keepDays' keeps
        records from the last that many days (a number, like
        --keep-days), 'keepN' keeps the newest that many records
        (like --keep-n); at least one is required, and with both a
        record must satisfy both to be kept, the same rule as the
        CLI. 'dryRun' true reports what would be removed without
        writing anything, like --dry-run. Returns the `compact_log`
        result as JSON; nothing to remove means changed is false and
        the log is left byte-identical. The removed records are
        gone: the checkpoint certifies only how many were removed
        and the head hash up to which they existed.

        The server holds a Recorder open on the log, and compaction
        rewrites it (a replaced file, or replaced SQLite rows) and
        re-chains the kept records from the checkpoint — so after a
        real compaction the Recorder reopens on the compacted log
        (`Recorder.reopen`), and recording continues on the new
        chain instead of appending to the old one. A dry run, and a
        compaction that changed nothing, leave the Recorder as it
        is. No limit, a negative, non-finite or wrongly typed limit,
        or a non-boolean 'dryRun' is an INVALID_PARAMS error and
        nothing is removed, the tool-call analogue of the CLI's
        exit code 2. Works on `.jsonl` logs and `.db` stores.
        """
        keep_days = arguments.get("keepDays")
        keep_n = arguments.get("keepN")
        dry_run = arguments.get("dryRun", False)
        if keep_days is not None and (
                isinstance(keep_days, bool)
                or not isinstance(keep_days, (int, float))
                or keep_days != keep_days
                or keep_days in (float("inf"), float("-inf"))
                or keep_days < 0):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_compact 'keepDays' must be a "
                          "non-negative finite number")
        if keep_n is not None and (
                not isinstance(keep_n, int)
                or isinstance(keep_n, bool) or keep_n < 0):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_compact 'keepN' must be a "
                          "non-negative integer")
        if not isinstance(dry_run, bool):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_compact 'dryRun' must be a "
                          "boolean")
        if keep_days is None and keep_n is None:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_compact needs 'keepDays' or "
                          "'keepN', like `blackbox compact` needs "
                          "--keep-days or --keep-n")
        try:
            result = compact_log(self.log_path, keep_days=keep_days,
                                 keep_n=keep_n, dry_run=dry_run)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        if result["changed"] and not dry_run:
            self.recorder.reopen()
        return self._tool_result(msg_id, json.dumps(
            result, indent=2, sort_keys=True))

    def _tool_trace(self, msg_id, arguments):
        """One step's full record, or a bounded window of
        consecutive steps around it.

        The record for step `seq` — the same record the
        blackbox://session/record/{seq} template serves, read
        from the same `load_records`, so the tool and the
        template always agree — plus, with `before` / `after`,
        the consecutive steps around it, in log order, clamped
        at the session's ends. With no `before` / `after` that
        is just the one step. With `since` / `until` / `last`
        the session is narrowed first through the shared
        `_window_records`, the same window as `blackbox trace`
        and the trace resource, so a step the window dropped is
        not in the session. With `type`, `model` or `tool` only
        that step type's, model's or tool's steps are kept
        before the record and its window are read — the same
        exact name match as the record/{seq} and trace/{seq}
        templates' ?type= / ?model= / ?tool= filters, through
        the shared `filter_trace_records` after the window, so `before` /
        `after` count consecutive steps within that slice,
        `total` is the slice's step count, the result names the
        slice under its filter kind, and a step the filter
        drops is not in the session; at most one of the three
        filters may be given, since each names one slice. The
        name is validated against the whole session before the
        window, like the record/{seq} template, so a window that
        drops every matching step still leaves a known name
        (the step is then simply not in the session). A type,
        model or tool the session does not have (the summary
        record is not a step, so its type and its session model
        do not count), an empty filter, or more than one
        filter is an error. A missing `seq`, a `seq` that is
        not an integer, a step the session does not have
        (including the summary record, which is bookkeeping,
        not a step), a negative `before` / `after`, a window
        over 100 steps, a bad bound, a reversed window, --last
        combined with --since / --until, or a wrongly typed
        argument is an INVALID_PARAMS error, the tool-call
        analogue of the CLI's exit code 2. Read-only: it
        removes or changes nothing.
        """
        seq = arguments.get("seq")
        if (seq is None or isinstance(seq, bool)
                or not isinstance(seq, int)):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_trace needs an integer 'seq'")
        before = arguments.get("before", 0)
        after = arguments.get("after", 0)
        for flag, value in (("before", before), ("after", after)):
            if (isinstance(value, bool) or not isinstance(value, int)
                    or value < 0):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_trace %r must be a "
                              "non-negative integer" % flag)
        if before + after + 1 > MAX_TRACE_WINDOW:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_trace window is at most %d steps "
                          "(before + after + 1)" % MAX_TRACE_WINDOW)
        filters = [(kind, arguments.get(kind))
                   for kind in ("type", "model", "tool")
                   if arguments.get(kind) is not None]
        for kind, name in filters:
            if not isinstance(name, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_trace %r must be a string"
                              % kind)
        if len(filters) > 1:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_trace 'type', 'model' and "
                          "'tool' cannot be combined")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_trace %r must be a string"
                              % flag)
        records = load_records(self.log_path)
        kind = name = None
        if filters:
            kind, name = filters[0]
            known = any(
                record.get("type") != "summary"
                for record in filter_trace_records(
                    records, kind, name))
            if not name or not known:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
        try:
            records = _window_records(
                records, last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        if kind is not None:
            records = filter_trace_records(records, kind, name)
        steps = [r for r in records
                 if r["type"] not in ("summary", "checkpoint")]
        index = next((i for i, r in enumerate(steps)
                      if r["seq"] == seq), None)
        if index is None:
            return _error(msg_id, INVALID_PARAMS,
                          "no step %d in this session" % seq)
        window = steps[max(0, index - before):index + after + 1]
        result = {
            "seq": seq,
            "before": before,
            "after": after,
            "count": len(window),
            "total": len(steps),
            "records": window,
        }
        if kind is not None:
            result[kind] = name
        return self._tool_result(msg_id, json.dumps(
            result, indent=2, sort_keys=True))

    def _diff_data(self, other_path, last=None, since=None, until=None):
        """The session-vs-other-run diff, as JSON-able data.

        Shared by the `blackbox_diff` tool and the diff resource
        reads, so the tool, the resource and the template always
        agree: the same `session_diff` from replay.py, over the
        same `_window_records` window, with the same pricing
        rules — an unpriced call costs None, never a guessed
        number. Returns (diff, None) on success, or (None, error
        message) when the other run cannot be read or the window
        is bad.
        """
        try:
            records_a = load_records(self.log_path)
            records_b = load_records(other_path)
        except (OSError, ValueError) as exc:
            return None, ("cannot read the other run's log %r: %s"
                          % (other_path, exc))
        try:
            records_a = _window_records(records_a, last=last,
                                        since=since, until=until)
            records_b = _window_records(records_b, last=last,
                                        since=since, until=until)
        except ValueError as exc:
            return None, str(exc)
        return session_diff(records_a, records_b,
                            default_model_a=self.recorder.model), None

    def _tool_diff(self, msg_id, arguments):
        """What changed between this session and another run, as
        JSON.

        The same diff `blackbox diff --json` prints and the
        blackbox://session/diff resource serves — the shared
        `session_diff` from replay.py, through `_diff_data`, so
        the tool, the command, the resource and the template
        always agree: changed, added and removed steps (position
        by position), the token totals of both runs, per-model
        token and cost deltas, and new vs fixed errors. With
        `since` / `until` / `last` only the steps in that window
        are compared — the same window as `blackbox diff`,
        applied to both runs, so two windows of one session can
        be compared by naming the same log as the other run. A
        missing or empty `otherPath`, a run that cannot be read,
        a bad bound, a reversed window, --last combined with
        --since / --until, or a wrongly typed argument is an
        INVALID_PARAMS error, the tool-call analogue of the CLI's
        exit code 2. Read-only: it removes or changes nothing.
        """
        other_path = arguments.get("otherPath")
        if not isinstance(other_path, str) or not other_path:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_diff needs a non-empty string "
                          "'otherPath': the path to the other run's "
                          "log (.jsonl or .db)")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_diff %r must be a string"
                              % flag)
        diff, error = self._diff_data(other_path, last=last,
                                      since=since, until=until)
        if error is not None:
            return _error(msg_id, INVALID_PARAMS, error)
        return self._tool_result(msg_id, json.dumps(
            diff, indent=2, sort_keys=True))

    def _tool_span(self, msg_id, arguments):
        """One step as a single OTLP span, or a bounded window of
        consecutive spans around it.

        Built by the shared `span_window` from otel.py — the same
        window the `blackbox span` CLI command prints and the
        blackbox://session/span/{seq} template serves one span of,
        so the tool, the CLI and the template always agree. With no
        `before` / `after` that is just the one span. With `since`
        / `until` / `last` the session is narrowed first through
        the shared `_window_records`, the same window as `blackbox
        trace` and the trace resource, so a step the window dropped
        is not in the session. With `type`, `model` or `tool`
        only that step type's, model's or tool's steps are kept
        before the span and its window are read — the same exact
        name match as the span/{seq} template's `?type=` /
        `?model=` / `?tool=` filters, through the shared
        `filter_trace_records` after the window, so `before` /
        `after` count consecutive steps within that slice,
        `total` is the slice's step count, the result names the
        slice under its filter kind, and a step the filter
        drops — including the summary and checkpoint records,
        which are bookkeeping, not steps — is not in the
        session; at most one of the three filters may be given,
        since each names one slice. The name is validated
        against the whole session before the window, like the
        span/{seq} template, so a window that drops every
        matching step still leaves a known name (the step is
        then simply not in the session). The filter only selects
        steps: each span is still built by `session_span` from
        the windowed session, so its trace id, end time (the
        next step in the log, not the next step in the slice)
        and causal parent are the unfiltered span's, byte for
        byte. A type, model or tool the session does not have
        (the summary record is not a step, so its type and its
        session model do not count), an empty filter, or more
        than one filter is an error. With `causal` true each
        span's parent comes from the causal trace reconstruction
        (`trace.link_parents`, computed on the windowed session)
        instead of the hash chain — the same parent-child tree
        `blackbox trace` prints for the window — and each span
        carries a `blackbox.causal_parent` attribute. A missing
        `seq`, a `seq` that is not an integer, a step the session
        does not have (including the summary record, which is
        bookkeeping, not a step), a negative `before` / `after`, a
        window over 100 steps, a bad bound, a reversed window,
        --last combined with --since / --until, a wrongly typed
        argument, or a step with no usable timestamp is an
        INVALID_PARAMS error, the tool-call analogue of the
        CLI's exit code 2. Read-only: it removes or changes
        nothing.
        """
        seq = arguments.get("seq")
        if (seq is None or isinstance(seq, bool)
                or not isinstance(seq, int)):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_span needs an integer 'seq'")
        before = arguments.get("before", 0)
        after = arguments.get("after", 0)
        for flag, value in (("before", before), ("after", after)):
            if (isinstance(value, bool) or not isinstance(value, int)
                    or value < 0):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_span %r must be a "
                              "non-negative integer" % flag)
        if before + after + 1 > MAX_TRACE_WINDOW:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_span window is at most %d steps "
                          "(before + after + 1)" % MAX_TRACE_WINDOW)
        filters = [(kind, arguments.get(kind))
                   for kind in ("type", "model", "tool")
                   if arguments.get(kind) is not None]
        for kind, name in filters:
            if not isinstance(name, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_span %r must be a string"
                              % kind)
        if len(filters) > 1:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_span 'type', 'model' and "
                          "'tool' cannot be combined")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_span %r must be a string"
                              % flag)
        causal = arguments.get("causal", False)
        if not isinstance(causal, bool):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_span 'causal' must be a boolean")
        records = load_records(self.log_path)
        if filters:
            kind, name = filters[0]
            known = any(
                record.get("type") != "summary"
                for record in filter_trace_records(
                    records, kind, name))
            if not name or not known:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
            try:
                records = _window_records(
                    records, last=last, since=since, until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            steps = [record for record in filter_trace_records(
                records, kind, name)
                if record["type"] not in ("summary", "checkpoint")]
            index = next((i for i, record in enumerate(steps)
                          if record["seq"] == seq), None)
            if index is None:
                return _error(msg_id, INVALID_PARAMS,
                              "no step %d in this session" % seq)
            window_steps = steps[max(0, index - before):
                                 index + after + 1]
            parents = link_parents(records) if causal else None
            try:
                spans = [session_span(
                    records, record["seq"], causal=causal,
                    parents=parents) for record in window_steps]
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            window = {"seq": seq, "before": before,
                      "after": after, "causal": causal,
                      "count": len(spans), "total": len(steps),
                      "spans": spans, kind: name}
            return self._tool_result(msg_id, json.dumps(
                window, indent=2, sort_keys=True))
        try:
            window = span_window(
                records, seq,
                before=before, after=after,
                last=last, since=since, until=until,
                causal=causal)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        return self._tool_result(msg_id, json.dumps(
            window, indent=2, sort_keys=True))

    def _tool_transcript(self, msg_id, arguments):
        """One step's formatted transcript line, or a bounded window
        of consecutive lines around it.

        Built by the shared `transcript_window` from replay.py —
        the same window the `blackbox transcript` CLI command
        prints and the blackbox://session/transcript/{seq}
        template serves, so the tool, the CLI and the template
        always agree. With no `before` / `after` that is just the
        one line. With `since` / `until` / `last` the session is
        narrowed first through the shared `_window_records`, the
        same window as `blackbox replay` and the transcript
        resource, so a step the window dropped is not in the
        session. With `type`, `model` or `tool` only that step
        type's, model's or tool's steps are kept before the line
        and its window are read — the same exact name match as
        the transcript/{seq} template's ?type= / ?model= /
        ?tool= filters, through the shared
        `filter_trace_records` after the window, so `before` /
        `after` count consecutive steps within that slice,
        `total` is the slice's step count, the result names the
        slice under its filter kind, and a step the filter
        drops — including the summary and checkpoint records,
        which are bookkeeping, not steps — is not in the
        session; at most one of the three filters may be given,
        since each names one slice. The name is validated
        against the whole session before the window, like the
        transcript/{seq} template, so a window that drops every
        matching step still leaves a known name (the step is
        then simply not in the session). A type, model or tool
        the session does not have (the summary record is not a
        step, so its type and its session model do not count),
        an empty filter, or more than one filter is an error.
        A missing `seq`, a `seq` that is not an integer,
        a step the session does not have (including the summary
        record, which is bookkeeping, not a step), a negative
        `before` / `after`, a window over 100 steps, a bad bound,
        a reversed window, --last combined with --since /
        --until, or a wrongly typed argument is an INVALID_PARAMS
        error, the tool-call analogue of the CLI's exit code 2.
        Read-only: it removes or changes nothing.
        """
        seq = arguments.get("seq")
        if (seq is None or isinstance(seq, bool)
                or not isinstance(seq, int)):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_transcript needs an integer 'seq'")
        before = arguments.get("before", 0)
        after = arguments.get("after", 0)
        for flag, value in (("before", before), ("after", after)):
            if (isinstance(value, bool) or not isinstance(value, int)
                    or value < 0):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_transcript %r must be a "
                              "non-negative integer" % flag)
        if before + after + 1 > MAX_TRACE_WINDOW:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_transcript window is at most %d steps "
                          "(before + after + 1)" % MAX_TRACE_WINDOW)
        filters = [(kind, arguments.get(kind))
                   for kind in ("type", "model", "tool")
                   if arguments.get(kind) is not None]
        for kind, name in filters:
            if not isinstance(name, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_transcript %r must be a string"
                              % kind)
        if len(filters) > 1:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_transcript 'type', 'model' and "
                          "'tool' cannot be combined")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_transcript %r must be a string"
                              % flag)
        records = load_records(self.log_path)
        if filters:
            kind, name = filters[0]
            known = any(
                record.get("type") != "summary"
                for record in filter_trace_records(
                    records, kind, name))
            if not name or not known:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
            try:
                records = _window_records(
                    records, last=last, since=since, until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            steps = [record for record in filter_trace_records(
                records, kind, name)
                if record["type"] not in ("summary", "checkpoint")]
            try:
                window = transcript_window(
                    steps, seq, before=before, after=after)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            window[kind] = name
            return self._tool_result(msg_id, json.dumps(
                window, indent=2, sort_keys=True))
        try:
            window = transcript_window(
                records, seq,
                before=before, after=after,
                last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        return self._tool_result(msg_id, json.dumps(
            window, indent=2, sort_keys=True))

    def _tool_show(self, msg_id, arguments):
        """One step's raw record, or a bounded window of records
        around it.

        Built by the shared `show_window` from replay.py — the
        same window the `blackbox show` CLI command prints and
        the blackbox://session/record/{seq} template serves, so
        the tool, the CLI and the template always agree, field
        for field. With no `before` / `after` that is just the
        one record. With `since` / `until` / `last` the session
        is narrowed first through the shared `_window_records`,
        the same window as `blackbox show`, so a step the window
        dropped is not in the session. With `type`, `model` or
        `tool` only that step type's, model's or tool's steps
        are kept before the record and its window are read —
        the same exact name match as the record/{seq}
        template's ?type= / ?model= / ?tool= filters, through
        the shared `filter_trace_records` after the window, so
        `before` / `after` count consecutive steps within that
        slice, `total` is the slice's step count, the result
        names the slice under its filter kind, and a step the
        filter drops is not in the session; at most one of the
        three filters may be given, since each names one slice.
        The name is validated against the whole session before
        the window, like the template, so a window that drops
        every matching step still leaves a known name (the step
        is then simply not in the session). The filter only
        selects steps: each record is still the unfiltered raw
        record, hash chain included, byte for byte. Unlike the
        span and transcript tools, the unfiltered window is
        over all records, so the summary and checkpoint
        records can be shown too — they are records in the log,
        even though they are bookkeeping, not steps — while a
        filtered read never serves them. A type, model or tool
        the session does not have (the summary record is not a
        step, so its type and its session model do not count),
        an empty filter, or more than one filter is an error.
        A missing `seq`, a `seq` that is not an integer, a
        step the session does not have, a negative `before` /
        `after`, a window over 100 records, a bad bound, a
        reversed window, --last combined with --since /
        --until, or a wrongly typed argument is an
        INVALID_PARAMS error, the tool-call analogue of the
        CLI's exit code 2. Read-only: it removes or changes
        nothing.
        """
        seq = arguments.get("seq")
        if (seq is None or isinstance(seq, bool)
                or not isinstance(seq, int)):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_show needs an integer 'seq'")
        before = arguments.get("before", 0)
        after = arguments.get("after", 0)
        for flag, value in (("before", before), ("after", after)):
            if (isinstance(value, bool) or not isinstance(value, int)
                    or value < 0):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_show %r must be a "
                              "non-negative integer" % flag)
        if before + after + 1 > MAX_TRACE_WINDOW:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_show window is at most %d records "
                          "(before + after + 1)" % MAX_TRACE_WINDOW)
        filters = [(kind, arguments.get(kind))
                   for kind in ("type", "model", "tool")
                   if arguments.get(kind) is not None]
        for kind, name in filters:
            if not isinstance(name, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_show %r must be a string"
                              % kind)
        if len(filters) > 1:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_show 'type', 'model' and "
                          "'tool' cannot be combined")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_show %r must be a string"
                              % flag)
        records = load_records(self.log_path)
        try:
            window = show_window(
                records, seq,
                before=before, after=after,
                last=last, since=since, until=until,
                type=arguments.get("type"),
                model=arguments.get("model"),
                tool=arguments.get("tool"))
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        return self._tool_result(msg_id, json.dumps(
            window, indent=2, sort_keys=True))

    def _tool_watch(self, msg_id, arguments):
        """The records after a given seq, as one poll of the tail.

        Built by the shared `watch_since` from watch.py — the
        request/response form of `blackbox watch`, through the
        same `_matches_filter` the tail prints by, so a poll and
        the command always agree on which steps pass. With no
        `afterSeq` the whole log is polled from the start; with
        one, only the records recorded after it, at most `limit`
        (default and maximum MAX_WATCH_RECORDS), in log order.
        The result carries `next_after_seq`, the cursor for the
        next poll: the last returned record's seq when matched
        records were left over, otherwise past every non-summary
        record scanned, filtered out or not — but never past the
        summary record, whose seq a resumed log reuses for its
        next step, so polling again returns the summary until
        the log resumes and then the step that took its place.
        With `type` (a list, like the repeatable `--type`),
        `model`, `tool`, `errorsOnly`, `minTokens` or `minCost`
        only the steps passing those filters are returned,
        combining with AND, the same match and cost rules as
        `blackbox watch` and `blackbox query` (model and tool
        match case-insensitively, a plain int token count or an
        unknown model has no cost and never matches `minCost`),
        and with `since` / `until` / `last` only the steps in
        that time window, the same window as `blackbox watch`
        — `since` / `until` ISO 8601 timestamps with a timezone
        keeping the closed window [since, until], `last` a
        duration like "10m" keeping the steps from the last
        that long, a lower bound fixed when the poll runs;
        the summary is returned only when `type` lists
        "summary", or with no filter at all, like the tail. A
        type, model or tool the session does not have yet is
        not an error — it may be recorded later, which is the
        point of polling — unlike the slice tools, which name a
        step that must already exist. An `afterSeq` that is not
        an integer of -1 or more, a `limit` outside 1 to
        MAX_WATCH_RECORDS, an empty or wrongly typed `type`
        list, a bad bound, a reversed window, `last` combined
        with `since` / `until`, or a wrongly typed argument is
        an INVALID_PARAMS error, the tool-call analogue of the
        CLI's exit code 2.
        Read-only: it removes or changes nothing, and works on
        `.jsonl` logs and `.db` stores, like the tail.
        """
        after_seq = arguments.get("afterSeq", -1)
        if (isinstance(after_seq, bool)
                or not isinstance(after_seq, int) or after_seq < -1):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_watch 'afterSeq' must be an "
                          "integer of -1 or more")
        limit = arguments.get("limit", MAX_WATCH_RECORDS)
        if (isinstance(limit, bool) or not isinstance(limit, int)
                or not 1 <= limit <= MAX_WATCH_RECORDS):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_watch 'limit' must be an integer "
                          "from 1 to %d" % MAX_WATCH_RECORDS)
        types = arguments.get("type")
        if types is not None:
            if (not isinstance(types, list) or not types
                    or not all(isinstance(t, str) for t in types)):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_watch 'type' must be a "
                              "non-empty list of strings")
        model = arguments.get("model")
        if model is not None and not isinstance(model, str):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_watch 'model' must be a string")
        tool = arguments.get("tool")
        if tool is not None and not isinstance(tool, str):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_watch 'tool' must be a string")
        errors_only = arguments.get("errorsOnly", False)
        if not isinstance(errors_only, bool):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_watch 'errorsOnly' must be a "
                          "boolean")
        min_tokens = arguments.get("minTokens")
        if min_tokens is not None and (isinstance(min_tokens, bool)
                                       or not isinstance(min_tokens,
                                                         int)):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_watch 'minTokens' must be an "
                          "integer")
        min_cost = arguments.get("minCost")
        if min_cost is not None and (isinstance(min_cost, bool)
                                     or not isinstance(min_cost,
                                                       (int, float))):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_watch 'minCost' must be a number")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since), ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_watch %r must be a string"
                              % flag)
        records = load_records(self.log_path)
        try:
            result = watch_since(
                records, after_seq=after_seq, limit=limit,
                types=types, errors_only=errors_only, model=model,
                tool=tool, min_tokens=min_tokens, min_cost=min_cost,
                since=since, until=until, last=last)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        return self._tool_result(msg_id, json.dumps(
            result, indent=2, sort_keys=True))

    def _tool_tail_sample(self, msg_id, arguments):
        """The session's tail-sampled OTLP export, as JSON.

        Built by the shared `export_tail_sampled_otlp` — the
        same dict `blackbox tail-sample` exports, the
        blackbox://session/tail-sample resource serves and the
        summarize_tail_sample prompt summarises, so the tool,
        the resource, the prompt and the CLI always agree.
        Arguments use the tool wire names (camelCase, like
        blackbox_watch's `afterSeq`): `serviceName` (default
        SERVICE_NAME), `keepRate` (default 0.5), `seed`
        (default 0, so the choice is reproducible rather than
        the CLI's random default, like the prompt and the
        resource), `slowMs` (default DEFAULT_SLOW_MS) and
        `maxCostUsd` (default DEFAULT_MAX_COST_USD) are the
        decision parameters, `causal` true pulls in a kept
        span's causal ancestors and takes parents from the
        causal trace reconstruction, and `since` / `until` /
        `last` narrow the session before the tail decision,
        so the triggers are judged on the windowed steps
        only; an empty window is an empty span list with a
        zeroed decision, not an error. An empty
        `serviceName`, a `keepRate` outside (0, 1], a
        non-integer `seed`, a decision parameter that is not
        a finite number, a bad bound, a reversed window,
        `last` combined with `since` / `until`, or a wrongly
        typed argument is an INVALID_PARAMS error, the
        tool-call analogue of the CLI's exit code 2.
        Read-only: it removes or changes nothing, and works
        on `.jsonl` logs and `.db` stores.
        """
        service_name = arguments.get("serviceName", SERVICE_NAME)
        if not isinstance(service_name, str) or not service_name:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_tail_sample 'serviceName' "
                          "must be a non-empty string")
        causal = arguments.get("causal", False)
        if not isinstance(causal, bool):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_tail_sample 'causal' must "
                          "be a boolean")
        seed = arguments.get("seed", 0)
        if isinstance(seed, bool) or not isinstance(seed, int):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_tail_sample 'seed' must be "
                          "an integer")
        numbers = {}
        for wire, default in (("keepRate", 0.5),
                              ("slowMs", DEFAULT_SLOW_MS),
                              ("maxCostUsd",
                               DEFAULT_MAX_COST_USD)):
            value = arguments.get(wire, default)
            if (isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or value != value
                    or value in (float("inf"), float("-inf"))):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_tail_sample %r must "
                              "be a finite number" % wire)
            numbers[wire] = value
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since),
                            ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_tail_sample %r must "
                              "be a string" % flag)
        try:
            data = export_tail_sampled_otlp(
                self.log_path, service_name=service_name,
                keep_rate=numbers["keepRate"], seed=seed,
                slow_ms=numbers["slowMs"],
                max_cost_usd=numbers["maxCostUsd"],
                causal=causal, last=last, since=since,
                until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        except OSError as exc:
            return _error(msg_id, INVALID_PARAMS,
                          "cannot read session: %s" % exc)
        return self._tool_result(msg_id, json.dumps(
            data, indent=2, sort_keys=True))

    def _tool_metrics(self, msg_id, arguments):
        """The session's OTLP metrics export, as JSON.

        Built by the shared `export_otlp_metrics` — the same
        dict `blackbox metrics` exports, the
        blackbox://session/metrics resource serves and the
        summarize_metrics prompt summarises, so the tool, the
        resource, the prompt and the CLI always agree.
        Arguments use the tool wire names (camelCase, like
        blackbox_tail_sample's `serviceName`): `serviceName`
        (default SERVICE_NAME) names the resource
        `service.name`, and `since` / `until` / `last` narrow
        the session before the metrics are computed, the same
        window as `blackbox metrics`, latency measured between
        the kept steps; an empty window is an empty metrics
        list, not an error, and a signal with no data points
        is absent, not zero. An empty `serviceName`, a bad
        bound, a reversed window, `last` combined with
        `since` / `until`, or a wrongly typed argument is an
        INVALID_PARAMS error, the tool-call analogue of the
        CLI's exit code 2. Read-only: it removes or changes
        nothing, and works on `.jsonl` logs and `.db` stores.
        """
        service_name = arguments.get("serviceName", SERVICE_NAME)
        if not isinstance(service_name, str) or not service_name:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_metrics 'serviceName' "
                          "must be a non-empty string")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since),
                            ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_metrics %r must "
                              "be a string" % flag)
        try:
            data = export_otlp_metrics(
                self.log_path, service_name, last=last,
                since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        except OSError as exc:
            return _error(msg_id, INVALID_PARAMS,
                          "cannot read session: %s" % exc)
        return self._tool_result(msg_id, json.dumps(
            data, indent=2, sort_keys=True))

    def _tool_otel(self, msg_id, arguments):
        """The session's OTLP span export, as JSON.

        Built by the shared `export_otlp` — the same dict
        `blackbox otel` exports, the blackbox://session/otel
        resource serves and the summarize_otel prompt
        summarises, so the tool, the resource, the prompt and
        the CLI always agree. Arguments use the tool wire
        names (camelCase, like blackbox_metrics'
        `serviceName`): `serviceName` (default SERVICE_NAME)
        names the resource `service.name`, `causal` true
        takes span parents from the causal trace
        reconstruction instead of the hash chain, and
        `since` / `until` / `last` narrow the session before
        spans are built, the same window as `blackbox otel`,
        the last kept step still running to the summary
        timestamp; an empty window is an empty span list,
        not an error. An empty `serviceName`, a non-boolean
        `causal`, a bad bound, a reversed window, `last`
        combined with `since` / `until`, or a wrongly typed
        argument is an INVALID_PARAMS error, the tool-call
        analogue of the CLI's exit code 2. Read-only: it
        removes or changes nothing, and works on `.jsonl`
        logs and `.db` stores.
        """
        service_name = arguments.get("serviceName", SERVICE_NAME)
        if not isinstance(service_name, str) or not service_name:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_otel 'serviceName' "
                          "must be a non-empty string")
        causal = arguments.get("causal", False)
        if not isinstance(causal, bool):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_otel 'causal' must "
                          "be a boolean")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since),
                            ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_otel %r must "
                              "be a string" % flag)
        try:
            data = export_otlp(
                self.log_path, service_name, causal=causal,
                last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        except OSError as exc:
            return _error(msg_id, INVALID_PARAMS,
                          "cannot read session: %s" % exc)
        return self._tool_result(msg_id, json.dumps(
            data, indent=2, sort_keys=True))

    def _tool_export(self, msg_id, arguments):
        """POST the session's spans to a collector, like
        `blackbox export --live`.

        The one CLI capability with no tool after
        `blackbox_compact` (v0.170.0): `blackbox export`'s
        file/stdout half is already `blackbox_otel`, but
        `--live` — POSTing the spans to an OTLP/HTTP
        collector — was CLI-only. Built on the shared
        `OtlpHttpExporter.export_log`, the same exporter
        the CLI drives, so the tool and the command post
        the same spans and retry the same way (connection
        errors and 429 / 5xx, exponential backoff; other
        4xx not retried). Arguments use the tool wire
        names: `endpoint` (default DEFAULT_OTLP_ENDPOINT,
        like --otlp-endpoint; http or https with a host,
        so a typo'd scheme fails here instead of inside
        urllib), `serviceName` (default SERVICE_NAME),
        `causal`, `maxRetries` (default
        DEFAULT_MAX_RETRIES, like --max-retries),
        `timeout` seconds per POST (default
        DEFAULT_TIMEOUT, like --timeout), and the
        `since` / `until` / `last` window, the same
        window as `blackbox export`. Returns the result
        as JSON — ok, endpoint, exported_spans,
        dropped_spans, posts, failed_posts, error — with
        isError set when the collector rejected or never
        answered, the tool analogue of the CLI's
        'export failed' line and non-zero exit; that is
        a result, not a protocol error. A bad endpoint,
        an empty `serviceName`, a non-boolean `causal`,
        a negative or non-integer `maxRetries`, a
        non-positive or non-finite `timeout`, a bad
        bound, a reversed window, `last` combined with
        `since` / `until`, or a wrongly typed argument
        is an INVALID_PARAMS error and nothing is
        posted, the tool-call analogue of the CLI's
        exit code 2. The window is validated by
        `export_log`'s shared `export_otlp` before any
        POST, so a bad window posts nothing either.
        Works on `.jsonl` logs and `.db` stores; the log
        itself is only read.
        """
        endpoint = arguments.get("endpoint",
                                 DEFAULT_OTLP_ENDPOINT)
        if not isinstance(endpoint, str) or not endpoint:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_export 'endpoint' "
                          "must be a non-empty string")
        parsed = urlparse(endpoint)
        if parsed.scheme not in ("http", "https") \
                or not parsed.netloc:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_export 'endpoint' "
                          "must be an http or https URL "
                          "with a host, like "
                          "http://localhost:4318/v1/traces")
        service_name = arguments.get("serviceName", SERVICE_NAME)
        if not isinstance(service_name, str) or not service_name:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_export 'serviceName' "
                          "must be a non-empty string")
        causal = arguments.get("causal", False)
        if not isinstance(causal, bool):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_export 'causal' must "
                          "be a boolean")
        max_retries = arguments.get("maxRetries",
                                    DEFAULT_MAX_RETRIES)
        if (isinstance(max_retries, bool)
                or not isinstance(max_retries, int)
                or max_retries < 0):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_export 'maxRetries' "
                          "must be a non-negative integer")
        timeout = arguments.get("timeout", DEFAULT_TIMEOUT)
        if (isinstance(timeout, bool)
                or not isinstance(timeout, (int, float))
                or timeout != timeout
                or timeout in (float("inf"), float("-inf"))
                or timeout <= 0):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_export 'timeout' must "
                          "be a positive finite number of "
                          "seconds")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since),
                            ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_export %r must "
                              "be a string" % flag)
        exporter = OtlpHttpExporter(
            endpoint, timeout=timeout,
            max_retries=max_retries, service_name=service_name)
        try:
            ok = exporter.export_log(
                self.log_path, causal=causal,
                last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        except OSError as exc:
            return _error(msg_id, INVALID_PARAMS,
                          "cannot read session: %s" % exc)
        result = {
            "ok": ok,
            "endpoint": endpoint,
            "exported_spans": exporter.exported_spans,
            "dropped_spans": exporter.dropped_spans,
            "posts": exporter.posts,
            "failed_posts": exporter.failed_posts,
            "error": exporter.last_error,
        }
        return self._tool_result(
            msg_id, json.dumps(result, indent=2, sort_keys=True),
            is_error=not ok)

    def _tool_anomalies(self, msg_id, arguments):
        """The session's suspicious steps, as JSON.

        The same findings the summarize_anomalies prompt
        lists and the blackbox://session/anomalies
        resource serves, through the shared
        `_anomaly_findings`, so the tool, the resource
        and the prompt always agree: error
        results, the same tool called with identical
        arguments more than once, tool calls with no
        matching result, and steps that had a secret
        redacted before writing. Each finding carries its
        `kind`, the step number(s) (`seq`, or `seqs` with
        `count` and `args` for a repeated call), the tool
        or step type where the heuristic names one, and
        the prompt's readable `message`; a repeated call
        may be a legitimate retry, so these are leads,
        not verdicts. With `since` / `until` / `last`
        only the steps in that window are checked, the
        same window as `blackbox query` and the
        summarize_anomalies prompt, so a suspicious step
        outside the window is not in these findings; a
        clean session or an empty window is an empty
        findings list, not an error. A bad bound, a
        reversed window, `last` combined with `since` /
        `until`, or a wrongly typed argument is an
        INVALID_PARAMS error, the tool-call analogue of
        the CLI's exit code 2. Read-only: it removes or
        changes nothing, and works on `.jsonl` logs and
        `.db` stores.
        """
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since),
                            ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_anomalies %r must "
                              "be a string" % flag)
        try:
            findings = self._anomaly_findings(
                last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        except OSError as exc:
            return _error(msg_id, INVALID_PARAMS,
                          "cannot read session: %s" % exc)
        return self._tool_result(msg_id, json.dumps(
            {"count": len(findings), "findings": findings},
            indent=2, sort_keys=True))

    def _tool_sampling(self, msg_id, arguments):
        """The session's tail-sampling decision, as JSON.

        The same decision the summarize_sampling prompt
        lists and the blackbox://session/sampling resource
        serves and `blackbox sampling` prints, through the
        shared `session_sampling` the prompt's
        `_sampling_lines` formats, so the tool, the resource,
        the prompt and the command always agree: kept vs sampled-out
        spans, which triggers fired, parent gaps, the kept
        and sampled-out step numbers, and a per-model /
        per-type breakdown of the sampled-out spans.
        Arguments use the tool wire names (camelCase, like
        blackbox_tail_sample's `keepRate`): `keepRate`
        (default 0.5), `seed` (default 0, so the choice is
        reproducible rather than the CLI's random default,
        like the prompt), `slowMs` (default
        DEFAULT_SLOW_MS) and `maxCostUsd` (default
        DEFAULT_MAX_COST_USD) are the decision parameters,
        and `since` / `until` / `last` narrow the session
        before the decision, the same window as `blackbox
        tail-sample`, so the triggers are judged on the
        windowed steps only; an empty session or window is
        a zeroed decision, not an error, and an unpriced
        session costs None, never a guessed number. The
        decision describes an export only: sampled-out
        spans are still in the log, and nothing is removed
        or changed. A `keepRate` outside (0, 1], a
        non-integer `seed`, a decision parameter that is
        not a finite number, a bad bound, a reversed
        window, `last` combined with `since` / `until`, or
        a wrongly typed argument is an INVALID_PARAMS
        error, the tool-call analogue of the CLI's exit
        code 2 — checked here too, not only in
        `tail_sample_records`, so an empty session still
        rejects a bad `keepRate`, like the prompt.
        Read-only, and works on `.jsonl` logs and `.db`
        stores. Not `blackbox_sample`, which asks the
        client for an LLM completion.
        """
        seed = arguments.get("seed", 0)
        if isinstance(seed, bool) or not isinstance(seed, int):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_sampling 'seed' must be "
                          "an integer")
        numbers = {}
        for wire, default in (("keepRate", 0.5),
                              ("slowMs", DEFAULT_SLOW_MS),
                              ("maxCostUsd",
                               DEFAULT_MAX_COST_USD)):
            value = arguments.get(wire, default)
            if (isinstance(value, bool)
                    or not isinstance(value, (int, float))
                    or value != value
                    or value in (float("inf"), float("-inf"))):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_sampling %r must "
                              "be a finite number" % wire)
            numbers[wire] = value
        if not 0 < numbers["keepRate"] <= 1:
            return _error(msg_id, INVALID_PARAMS,
                          "keepRate must be in (0, 1]")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since),
                            ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_sampling %r must "
                              "be a string" % flag)
        try:
            summary = self._sampling_summary(
                last=last, since=since, until=until,
                keep_rate=numbers["keepRate"], seed=seed,
                slow_ms=numbers["slowMs"],
                max_cost_usd=numbers["maxCostUsd"])
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        except OSError as exc:
            return _error(msg_id, INVALID_PARAMS,
                          "cannot read session: %s" % exc)
        return self._tool_result(msg_id, json.dumps(
            summary, indent=2, sort_keys=True))

    def _analyze_summary(self, focus=None, since=None, until=None,
                         last=None):
        """The session's analysis bundle, as JSON-able data.

        The same bundle `blackbox analyze` prints, the
        blackbox_analyze tool returns as JSON, the
        blackbox://session/analyze resource serves and the
        analyze_session prompt formats, through the shared
        `session_analyze` in analyze.py, so the command, the
        tool, the resource and the prompt always agree: the focus
        and its readable focus line (a known focus — errors, cost,
        tool usage — gets its canned line, anything else a
        plain "Focus on: ..." line, and no focus or an empty
        focus no line at all, like the prompt), the window
        asked for, the transcript of the steps in that window
        (the same since / until / last window as `blackbox
        replay`, through the shared `_window_records`, so the
        summary and checkpoint
        records are kept untouched and the transcript still
        ends with the whole log's totals), and the shared
        `verify` result for the whole log — narrowing the
        analysis never narrows the chain check. It calls no
        model: analysing the bundle is the client's job.
        Read-only. A bad bound, a reversed window, or last
        combined with since / until raises ValueError.
        """
        return session_analyze(self.log_path, focus=focus,
                               since=since, until=until, last=last)

    def _tool_analyze(self, msg_id, arguments):
        """The session's analysis bundle, as JSON.

        The same bundle the analyze_session prompt formats
        and the blackbox://session/analyze resource serves,
        through the shared `_analyze_summary`, so the tool,
        the resource and the prompt always agree: the focus
        line, the windowed transcript and the whole log's verification.
        With `focus` ('errors', 'cost', 'tool usage', or
        anything else) the bundle carries that focus line,
        and with `since` / `until` / `last` only the steps
        in that window are in the transcript, the same
        window as `blackbox replay`, while the verification
        still covers the whole log. It calls no model — the
        client analyses the bundle. An empty window is an
        empty transcript, not an error; a bad bound, a
        reversed window, `last` combined with `since` /
        `until`, or a wrongly typed argument is an
        INVALID_PARAMS error, the tool-call analogue of the
        CLI's exit code 2. Read-only: it removes or changes
        nothing, and works on `.jsonl` logs and `.db`
        stores.
        """
        focus = arguments.get("focus")
        if focus is not None and not isinstance(focus, str):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_analyze 'focus' must be "
                          "a string")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since),
                            ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_analyze %r must "
                              "be a string" % flag)
        try:
            summary = self._analyze_summary(
                focus=focus, since=since, until=until, last=last)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        except OSError as exc:
            return _error(msg_id, INVALID_PARAMS,
                          "cannot read session: %s" % exc)
        return self._tool_result(msg_id, json.dumps(
            summary, indent=2, sort_keys=True))

    def _tool_trace_tree(self, msg_id, arguments):
        """The session's reconstructed causal trace, as JSON.

        The same trace `blackbox trace --json` prints, the
        blackbox://session/trace resource serves and the
        summarize_trace prompt summarises, through the shared
        `session_trace` from trace.py, so the tool, the
        command, the resource and the prompt always agree:
        step count, root count and max depth, per-type counts,
        the slowest steps, error steps, parent gaps and the
        nested parent-child tree. With `seq` just the subtree
        rooted at that step — the same node the
        blackbox://session/trace/{seq} template serves,
        through the shared `trace_subtree`. With `type`,
        `model` or `tool` only that step type's, model's or
        tool's steps are traced before the tree is read — the
        same exact name match as `blackbox trace --type` /
        `--model` / `--tool`, through the shared
        `filter_trace_records` after the window, with the
        links rebuilt among the kept steps; at most one of
        the three filters may be given, since each names one
        slice. The name is validated against the whole
        session before the window, like the trace resource,
        so a window that drops every matching step still
        leaves a known name with the empty trace. With
        `since` / `until` / `last` the session is narrowed
        first through the shared `_window_records`, the same
        window as `blackbox trace`. An empty window is an
        empty trace, not an error. A `seq` that is not an
        integer, a step the session does not have (including
        the summary record, which is bookkeeping, not a
        step, and a step the window or the filter dropped),
        a type, model or tool the session does not have (the
        summary record is not a step, so its type and its
        session model do not count), an empty filter, more
        than one filter, a bad bound, a reversed window,
        `last` combined with `since` / `until`, or a wrongly
        typed argument is an INVALID_PARAMS error, the
        tool-call analogue of the CLI's exit code 2.
        Read-only: it removes or changes nothing, and works
        on `.jsonl` logs and `.db` stores.
        """
        seq = arguments.get("seq")
        if seq is not None and (isinstance(seq, bool)
                                or not isinstance(seq, int)):
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_trace_tree 'seq' must be "
                          "an integer")
        filters = [(kind, arguments.get(kind))
                   for kind in ("type", "model", "tool")
                   if arguments.get(kind) is not None]
        for kind, name in filters:
            if not isinstance(name, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_trace_tree %r must be "
                              "a string" % kind)
        if len(filters) > 1:
            return _error(msg_id, INVALID_PARAMS,
                          "blackbox_trace_tree 'type', "
                          "'model' and 'tool' cannot be "
                          "combined")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since),
                            ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_trace_tree %r must "
                              "be a string" % flag)
        records = load_records(self.log_path)
        kind = name = None
        if filters:
            kind, name = filters[0]
            known = any(
                record.get("type") != "summary"
                for record in filter_trace_records(
                    records, kind, name))
            if not name or not known:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
        try:
            records = _window_records(
                records, last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        if kind is not None:
            records = filter_trace_records(records, kind, name)
        if seq is None:
            result = session_trace(records)
        else:
            result = trace_subtree(records, seq)
            if result is None:
                return _error(msg_id, INVALID_PARAMS,
                              "no step %d in this session" % seq)
        return self._tool_result(msg_id, json.dumps(
            result, indent=2, sort_keys=True))

    def _tool_session_json(self, msg_id, arguments):
        """The session's raw records, as JSON, hash chain included.

        The same records the blackbox://session.json resource
        serves, `blackbox session-json` prints and the
        summarize_session_json prompt lists — through the
        shared `session_records`, dumped the same way — so the
        tool, the resource and the command always agree, byte
        for byte: every record
        in log order, summary and checkpoint included. With
        `since` / `until` / `last` only the steps in that
        window, the same window as `blackbox replay`; the
        summary and checkpoint records are kept untouched, so
        the bookkeeping still describes the whole log, and an
        empty window leaves just those records, not an error.
        A bad bound, a reversed window, `last` combined with
        `since` / `until`, or a wrongly typed argument is an
        INVALID_PARAMS error, the tool-call analogue of the
        CLI's exit code 2. Read-only: it removes or changes
        nothing, and works on `.jsonl` logs and `.db` stores.
        """
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("--since", since),
                            ("--until", until),
                            ("--last", last)):
            if value is not None and not isinstance(value, str):
                return _error(msg_id, INVALID_PARAMS,
                              "blackbox_session_json %r must "
                              "be a string" % flag)
        try:
            records = session_records(
                self.log_path, last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        return self._tool_result(msg_id, json.dumps(
            records, indent=2, sort_keys=True))

    def _tool_sample(self, msg_id, arguments):
        # One validation with the summarize_sample prompt
        # (`_validate_sample_arguments` over the shared
        # `sampling_params`), so the prompt previews exactly
        # the request this tool would send: bad arguments are
        # rejected before anything is sampled or recorded,
        # whether or not a sampling client is attached.
        try:
            messages, kwargs, _params = \
                _validate_sample_arguments(
                    arguments, "blackbox_sample")
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        try:
            result = self.sample(messages, **kwargs)
        except SamplingNotSupportedError as exc:
            return self._tool_result(msg_id, "sampling not supported: %s"
                                     % exc, is_error=True)
        except SamplingDeclinedError as exc:
            return self._tool_result(msg_id, "sampling declined: %s" % exc,
                                     is_error=True)
        except SamplingError as exc:
            return self._tool_result(msg_id, "sampling failed: %s" % exc,
                                     is_error=True)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        # A sampled completion is a model call in this session: record
        # it like any other, so the flight record stays complete. The
        # recorder redacts before writing, as always.
        self.recorder.record("model_call", {
            "model": result.model or "unknown",
            "text": result.text,
            "stop_reason": result.stop_reason,
        })
        return self._tool_result(msg_id, result.text)

    def _transcript(self, last=None, since=None, until=None, model=None,
                    tool=None, step_type=None, trace_filter=None,
                    trace_seq=None):
        """The session as a readable transcript, one step per line.

        last / since / until are the same --last / --since /
        --until window as `blackbox replay`, applied to the session
        through the shared `_window_records` before the transcript
        is built, so a step outside the window cannot change it;
        the summary and checkpoint records are kept untouched, like
        the CLI replay, so the transcript still ends with the whole
        log's totals. A bad bound, a reversed window, or --last
        combined with --since / --until raises ValueError — an
        INVALID_PARAMS error on a resource read, the resource-read
        analogue of the CLI replay's exit code 2. With no window
        arguments this is the unwindowed transcript the tools and
        prompts use. With model only that model's model_call steps
        are kept — the same match as `blackbox query --model` —
        so a per-model prompt shows the model in context; with
        tool only that tool's tool_call / tool_result steps are
        kept — the same match as `blackbox query --tool` — so a
        per-tool prompt shows the tool in context; with
        step_type only that type's steps are kept — the same
        match as `blackbox query --type` — so a per-type prompt
        shows the type in context; the
        summary and checkpoint records are still kept untouched,
        so the transcript still ends with the whole log's totals.
        With trace_filter, a (kind, name) pair, only the steps
        `filter_trace_records` keeps for that type / model / tool
        are kept — the same exact name match the trace resource's
        ?type= / ?model= / ?tool= filters and the
        `summarize_trace` prompt's type / model / tool arguments
        use, unlike the query match above, which is
        case-insensitive and restricts model / tool to their own
        step types — with the summary and checkpoint records
        still kept untouched. With trace_seq only the steps in
        the subtree rooted at that step are kept — the same
        node `blackbox trace --seq` prints, through the shared
        `trace_subtree`, read after the window and any
        trace_filter slice, so a step either dropped raises
        ValueError; the summary and checkpoint records are
        still kept untouched.
        """
        records = _window_records(load_records(self.log_path),
                                  last=last, since=since, until=until)
        if trace_filter is not None:
            kind, name = trace_filter
            kept = set(map(id, filter_trace_records(
                records, kind, name)))
            records = [r for r in records
                       if r["type"] in ("summary", "checkpoint")
                       or id(r) in kept]
        if trace_seq is not None:
            node = trace_subtree(records, trace_seq)
            if node is None:
                raise ValueError("no step %d in this session"
                                 % trace_seq)
            seqs = set()
            stack = [node]
            while stack:
                current = stack.pop()
                seqs.add(current["seq"])
                stack.extend(current["children"])
            records = [r for r in records
                       if r["type"] in ("summary", "checkpoint")
                       or r["seq"] in seqs]
        elif (trace_filter is None
                and (model is not None or tool is not None
                     or step_type is not None)):
            matched = query_records(
                records, model=model, tool=tool,
                types=[step_type] if step_type is not None else None)
            kept = set(map(id, matched))
            records = [r for r in records
                       if r["type"] in ("summary", "checkpoint")
                       or id(r) in kept]
        return "\n".join(format_record(r) for r in records)

    def _model_usage(self, records, default_model=None):
        """Per-model token usage for a list of records.

        The shared `model_usage` from replay.py — same rules as
        the Recorder's summary, so the cost summary, the diff
        prompt and the diff resource always agree on a model's
        tokens.
        """
        return model_usage(records, default_model)

    def _cost_lines(self, last=None, since=None, until=None, model=None,
                    tool=None, records=None):
        """Per-model token usage and USD cost, as readable lines.

        Computed from the recorded model_call records, with the same
        rules as the Recorder's summary: a plain int token count has
        no input/output split and is not priced, and an unknown model
        costs None, never a guessed number. With last / since /
        until only the steps in that window are totalled, through
        the shared `_window_records` — the same window as
        `blackbox costs` and the `blackbox_cost` tool — so the
        prompt, the tool and the CLI report always agree; a model
        with no steps in the window is not in the session. A bad
        bound, a reversed window, or --last combined with --since /
        --until raises ValueError. With model only that model's
        slice is returned — the same entry the
        `blackbox://session/costs/model/{model}` template serves
        and `blackbox costs --model` prints, through the shared
        `cost_slice` over `cost_totals` and the same
        `format_cost_slice` line the full report prints for that
        model — so the prompt, the template and the command always
        agree; a model the session does not have raises ValueError,
        and an unpriced model prints `unpriced`, never a guessed
        number. With tool only that tool's slice is returned the
        same way — the same entry the
        `blackbox://session/costs/tool/{tool}` template serves
        and `blackbox costs --tool` prints, through the shared
        `cost_slice` and `format_cost_slice`, so the prompt, the
        template and the command always agree; a tool the session
        does not have raises ValueError, and a tool whose
        attributed calls are all unpriced prints `unpriced`. With
        records given, those records are totalled as they stand
        instead of loading and windowing the log — how the
        filtered `summarize_trace` prompt prices only the steps
        its trace kept, never the steps the filter dropped.
        """
        if records is None:
            records = _window_records(load_records(self.log_path),
                                      last=last, since=since,
                                      until=until)
        if model is not None or tool is not None:
            kind, name = ("model", model) if model is not None \
                else ("tool", tool)
            totals = cost_totals(records)
            entry = cost_slice(totals, kind, name)
            if entry is None:
                raise ValueError("no %s %r in this session"
                                 % (kind, name))
            return format_cost_slice(kind, name, entry)
        usage = self._model_usage(records,
                                  default_model=self.recorder.model)
        if not usage:
            return "No model calls recorded yet."
        lines = []
        total = 0.0
        priced_any = False
        for model, entry in sorted(usage.items()):
            parts = []
            if entry["input_tokens"] or entry["output_tokens"]:
                parts.append("%d input + %d output tokens"
                             % (entry["input_tokens"],
                                entry["output_tokens"]))
            if entry["tokens"]:
                parts.append("%d tokens with no input/output split"
                             % entry["tokens"])
            cost = None
            if entry["input_tokens"] or entry["output_tokens"]:
                cost = cost_for(model, entry["input_tokens"],
                                entry["output_tokens"])
            if cost is not None:
                parts.append("$%s" % _usd(cost))
                total += cost
                priced_any = True
            elif entry["input_tokens"] or entry["output_tokens"]:
                parts.append("cost unknown: no published price "
                             "for this model")
            else:
                parts.append("not priced: no input/output split")
            lines.append("%s: %s" % (model, ", ".join(parts)))
        if priced_any:
            lines.append("Total priced cost: $%s" % _usd(total))
        return "\n".join(lines)

    def _anomaly_findings(self, last=None, since=None, until=None):
        """Suspicious steps in the session, as finding dicts.

        The shared `session_anomalies` from `anomalies.py` over
        the windowed records — the same findings the
        `blackbox anomalies` command prints, so the command, the
        blackbox_anomalies tool, the
        blackbox://session/anomalies resource and the
        summarize_anomalies prompt always agree: error results,
        the same tool called with identical arguments more than
        once, tool calls with no matching result, and steps that
        had a secret redacted before writing (the summary record
        is skipped — it is bookkeeping, not agent behaviour).
        Each finding carries its `kind`, the step number(s), the
        tool or step type where the heuristic names one, and a
        readable `message`. A repeated call may be a legitimate
        retry, so these are leads, not verdicts. With last /
        since / until only the steps in that window are checked,
        through the shared `_window_records` — the same window
        as `blackbox query` — so a suspicious step outside the
        window is not in these findings. A bad bound, a reversed
        window, or --last combined with --since / --until raises
        ValueError.
        """
        return session_anomalies(_window_records(
            load_records(self.log_path),
            last=last, since=since, until=until))

    def _anomaly_lines(self, last=None, since=None, until=None):
        """Suspicious steps in the session, as readable lines.

        The shared `format_anomalies` over `_anomaly_findings`
        — the same lines `blackbox anomalies` prints, so the
        summarize_anomalies prompt, the command, the
        blackbox_anomalies tool and the
        blackbox://session/anomalies resource always agree; a
        clean session says so instead of listing nothing. A bad
        bound, a reversed window, or --last combined with
        --since / --until raises ValueError.
        """
        return format_anomalies(self._anomaly_findings(
            last=last, since=since, until=until))

    def _sampling_summary(self, last=None, since=None, until=None,
                          keep_rate=0.5, seed=0,
                          slow_ms=DEFAULT_SLOW_MS,
                          max_cost_usd=DEFAULT_MAX_COST_USD):
        """The tail-sampling decision for the session, as data.

        The shared `session_sampling` from `tail_sampling.py`
        over the windowed records — the same decision
        `blackbox sampling` prints, the `blackbox_sampling`
        tool returns, the `blackbox://session/sampling`
        resource serves and the `summarize_sampling` prompt
        lists, so every surface always agrees. With last /
        since / until only the steps in that window are
        decided on, through the shared `_window_records` —
        the same window as `blackbox tail-sample` — so the
        triggers are judged on the windowed steps only and an
        error outside the window does not keep the trace
        whole. A bad bound, a reversed window, or --last
        combined with --since / --until raises ValueError.
        """
        return session_sampling(
            _window_records(load_records(self.log_path),
                            last=last, since=since, until=until),
            keep_rate=keep_rate, seed=seed, slow_ms=slow_ms,
            max_cost_usd=max_cost_usd)

    def _sampling_lines(self, last=None, since=None, until=None,
                        keep_rate=0.5, seed=0,
                        slow_ms=DEFAULT_SLOW_MS,
                        max_cost_usd=DEFAULT_MAX_COST_USD):
        """The tail-sampling decision for the session, as readable
        lines.

        The shared `format_sampling` over `_sampling_summary`
        — the same lines `blackbox sampling` prints, so the
        summarize_sampling prompt, the command, the
        blackbox_sampling tool and the
        blackbox://session/sampling resource always agree; an
        empty session or window says so instead of listing a
        zeroed decision. A bad bound, a reversed window, or
        --last combined with --since / --until raises
        ValueError.
        """
        return format_sampling(self._sampling_summary(
            last=last, since=since, until=until,
            keep_rate=keep_rate, seed=seed, slow_ms=slow_ms,
            max_cost_usd=max_cost_usd))

    def _trace_lines(self, last=None, since=None, until=None,
                     step_type=None, model=None, tool=None,
                     seq=None):
        """The session's reconstructed causal trace, as readable
        lines.

        Step count and span-type breakdown, the slowest steps (a
        step's duration is the time until the next step, as in the
        tail-sampling decision), the error steps, the parent gaps,
        and per-tool / per-model cost and token totals. The parent
        gaps are causal, not chain, gaps: a span the tail-sample
        defaults (keep rate 0.5, seed 0) would keep, whose causal
        parent from trace.link_parents would be sampled out — in a
        sampled export that span would dangle without its parent.
        A kept-all trace (a trigger fired) has no gaps. The trace
        tree itself is printed last, so the shape is visible, not
        just the counts. With last / since / until only the steps
        in that window are traced, through the shared
        `_window_records` — the same window as `blackbox trace`
        — so the links are rebuilt on the windowed steps only, a
        kept step whose parent fell outside the window becomes a
        root, the triggers are judged on the windowed steps only,
        and the transcript the prompt prints is the window's steps
        too. A bad bound, a reversed window, or --last combined
        with --since / --until raises ValueError. With step_type,
        model or tool (at most one — the caller checks) only that
        slice's steps are traced, through the shared
        `filter_trace_records` after the window — the same exact
        name match and the same rebuilt links as the trace
        resource's ?type= / ?model= / ?tool= filters, so the
        prompt and the resource always agree; the cost lines
        price only the kept steps too. With seq only the
        subtree rooted at that step is traced — the same node
        `blackbox trace --seq` prints and the
        `blackbox_trace_tree` tool's `seq` returns, through
        the shared `trace_subtree`, read after the window and
        any slice, so a step either dropped, a step the
        session does not have, or the summary record raises
        ValueError; the counts, slowest and error steps,
        parent gaps, cost lines and tree cover only the
        subtree's steps, with the root's parent outside it
        not counted as a gap.
        """
        records = _window_records(load_records(self.log_path),
                                  last=last, since=since, until=until)
        filters = [(kind, name) for kind, name in
                   (("type", step_type), ("model", model),
                    ("tool", tool)) if name is not None]
        if filters:
            records = filter_trace_records(records, *filters[0])
        subtree = None
        parents = None
        if seq is not None:
            subtree = trace_subtree(records, seq)
            if subtree is None:
                raise ValueError("no step %d in this session" % seq)
            parents = link_parents(records)
            parents[seq] = None
            seqs = set()
            stack = [subtree]
            while stack:
                current = stack.pop()
                seqs.add(current["seq"])
                stack.extend(current["children"])
            records = [r for r in records
                       if r["type"] in ("summary", "checkpoint")
                       or r["seq"] in seqs]
        steps = [r for r in records if r["type"] != "summary"]
        if not steps:
            return "No steps recorded yet."
        if parents is None:
            parents = link_parents(records)
        roots = [subtree] if subtree is not None else build_trace(records)
        lines = []
        lines.append("Trace: %d steps, %d root(s), max depth %d"
                     % (len(steps), len(roots),
                        max(_tree_depth(r) for r in roots)))
        by_type = {}
        for record in steps:
            by_type[record["type"]] = by_type.get(record["type"], 0) + 1
        lines.append("By type: %s" % ", ".join(
            "%s: %d" % (t, by_type[t]) for t in sorted(by_type)))
        durations = _span_durations_ms(records)
        timed = sorted(
            ((d, r) for d, r in zip(durations, steps) if d is not None),
            key=lambda pair: pair[0], reverse=True)[:3]
        if not timed:
            lines.append("Slowest steps: no timing available.")
        else:
            lines.append("Slowest steps:")
            for duration, record in timed:
                lines.append("  step %d: %s — %.1f ms"
                             % (record["seq"], _label(record), duration))
        errors = [r for r in steps if _is_error(r)]
        if not errors:
            lines.append("Error steps: none.")
        else:
            lines.append("Error steps:")
            for record in errors:
                payload = record.get("payload") or {}
                detail = ""
                if "error" in payload:
                    detail = ": %s" % _short(str(payload["error"]))
                lines.append("  step %d: %s%s"
                             % (record["seq"], _label(record), detail))
        kept, decision = tail_sample_records(
            records, keep_rate=0.5, seed=0)
        kept_seqs = {r["seq"] for r in kept}
        gaps = []
        for record in steps:
            parent = parents.get(record["seq"])
            if (record["seq"] in kept_seqs and parent is not None
                    and parent not in kept_seqs):
                gaps.append((record, parent))
        if decision["decision"] == "kept_all":
            lines.append(
                "Parent gaps: none — the trace would be kept whole "
                "(trigger: %s), so no parent is sampled out"
                % ", ".join(decision["reasons"]))
        elif not gaps:
            lines.append(
                "Parent gaps: none — every kept span's causal parent "
                "is kept too.")
        else:
            lines.append(
                "Parent gaps: %d kept span(s) whose causal parent "
                "would be sampled out (keep rate 0.5, seed 0):"
                % len(gaps))
            for record, parent in gaps:
                lines.append("  step %d: %s (causal parent step %d)"
                             % (record["seq"], _label(record), parent))
        lines.append("Cost and tokens (per model):")
        lines.append(self._cost_lines(records=records))
        tool_counts = {}
        for record in steps:
            if record["type"] != "tool_call":
                continue
            tool = (record.get("payload") or {}).get("tool") or "?"
            tool_counts[tool] = tool_counts.get(tool, 0) + 1
        if not tool_counts:
            lines.append("Tool calls: none.")
        else:
            lines.append("Tool calls:")
            for tool in sorted(tool_counts):
                lines.append("  %s: %d" % (tool, tool_counts[tool]))
        lines.append("Trace tree:")
        _tree_lines(roots, 0, lines)
        return "\n".join(lines)

    def _diff_lines(self, other_path, last=None, since=None,
                    until=None):
        """What changed between this session (run A) and another
        run (run B), as readable lines.

        Position-by-position, like `blackbox diff` (and using the
        same `diff_records`): a step at the same position with a
        different payload is changed, extra steps in run B are
        added, steps missing from run B are removed. Token and
        cost deltas are per model, with the same pricing rules as
        the cost summary — a plain int token count has no
        input/output split and is not priced, an unknown model
        costs None, never a guessed number. Error steps are
        compared by position too: an error run B has where run A
        had none is new, one run A had that run B does not is
        fixed. The summary record is skipped in both runs — it is
        bookkeeping, not a step. With last / since / until only
        the steps in that window are compared, through the shared
        `_window_records` — the same window as `blackbox diff`,
        applied to both runs, so the prompt, the tool and the CLI
        report always agree; a step outside the window cannot
        make the runs look different. A bad bound, a reversed
        window, or --last combined with --since / --until raises
        ValueError.
        """
        try:
            records_a = load_records(self.log_path)
            records_b = load_records(other_path)
        except (OSError, ValueError) as exc:
            raise ValueError("cannot read the other run's log %r: %s"
                             % (other_path, exc))
        records_a = _window_records(records_a, last=last,
                                    since=since, until=until)
        records_b = _window_records(records_b, last=last,
                                    since=since, until=until)
        steps_a = [r for r in records_a if r["type"] != "summary"]
        steps_b = [r for r in records_b if r["type"] != "summary"]
        if not steps_a and not steps_b:
            return "No steps in either run."
        findings = diff_records(records_a, records_b)
        lines = []
        lines.append(
            "Run A (this session): %d steps, %d tokens; run B "
            "(other run): %d steps, %d tokens (token diff %+d)"
            % (len(steps_a), findings["tokens_a"],
               len(steps_b), findings["tokens_b"],
               findings["tokens_b"] - findings["tokens_a"]))
        if (not findings["changed"] and not findings["added"]
                and not findings["removed"]):
            lines.append("IDENTICAL: %d steps match" % len(steps_a))
        for i in findings["changed"]:
            lines.append("CHANGED step %d:" % i)
            lines.append("  A: %s" % format_record(steps_a[i])
                         .replace("\n", "\n  "))
            lines.append("  B: %s" % format_record(steps_b[i])
                         .replace("\n", "\n  "))
        for i in findings["added"]:
            lines.append("ADDED step %d (only in run B): %s"
                         % (i, format_record(steps_b[i])
                            .replace("\n", " ")))
        for i in findings["removed"]:
            lines.append("REMOVED step %d (only in run A): %s"
                         % (i, format_record(steps_a[i])
                            .replace("\n", " ")))
        usage_a = self._model_usage(
            records_a, default_model=self.recorder.model)
        usage_b = self._model_usage(records_b)
        models = sorted(set(usage_a) | set(usage_b))
        if models:
            lines.append("Cost and token deltas (per model):")
            empty = {"input_tokens": 0, "output_tokens": 0,
                     "tokens": 0}
            for model in models:
                entry_a = usage_a.get(model, empty)
                entry_b = usage_b.get(model, empty)
                tokens_a = (entry_a["input_tokens"]
                            + entry_a["output_tokens"]
                            + entry_a["tokens"])
                tokens_b = (entry_b["input_tokens"]
                            + entry_b["output_tokens"]
                            + entry_b["tokens"])
                cost_a = (cost_for(model, entry_a["input_tokens"],
                                   entry_a["output_tokens"])
                          if entry_a["input_tokens"]
                          or entry_a["output_tokens"] else None)
                cost_b = (cost_for(model, entry_b["input_tokens"],
                                   entry_b["output_tokens"])
                          if entry_b["input_tokens"]
                          or entry_b["output_tokens"] else None)
                cost_text_a = ("$%s" % _usd(cost_a)
                               if cost_a is not None else "unpriced")
                cost_text_b = ("$%s" % _usd(cost_b)
                               if cost_b is not None else "unpriced")
                if cost_a is not None and cost_b is not None:
                    delta = cost_b - cost_a
                    if delta >= 0:
                        delta_text = "+$%s" % _usd(delta)
                    else:
                        delta_text = "-$%s" % _usd(-delta)
                    cost_text = "%s -> %s (%s)" % (
                        cost_text_a, cost_text_b, delta_text)
                else:
                    cost_text = "%s -> %s (cost delta unknown: " \
                        "unpriced in one run)" % (cost_text_a,
                                                  cost_text_b)
                lines.append(
                    "  %s: %d tokens -> %d tokens (%+d), %s"
                    % (model, tokens_a, tokens_b, tokens_b - tokens_a,
                       cost_text))
        new_errors = []
        fixed_errors = []
        for i in range(max(len(steps_a), len(steps_b))):
            error_a = i < len(steps_a) and _is_error(steps_a[i])
            error_b = i < len(steps_b) and _is_error(steps_b[i])
            if error_b and not error_a:
                new_errors.append(steps_b[i])
            elif error_a and not error_b:
                fixed_errors.append(steps_a[i])
        errors_a = [r for r in steps_a if _is_error(r)]
        errors_b = [r for r in steps_b if _is_error(r)]
        if not errors_a and not errors_b:
            lines.append("Error steps: none in either run.")
        else:
            if new_errors:
                lines.append("New errors (in run B, not run A):")
                for record in new_errors:
                    lines.append("  step %d: %s"
                                 % (record["seq"], _label(record)))
            if fixed_errors:
                lines.append("Errors fixed (in run A, not run B):")
                for record in fixed_errors:
                    lines.append("  step %d: %s"
                                 % (record["seq"], _label(record)))
            if not new_errors and not fixed_errors:
                lines.append("Error steps: same in both runs.")
        return "\n".join(lines)

    def _retention_lines(self, keep_days=30, keep_n=1000, last=None,
                         since=None, until=None, projection=None):
        """The session's retention / compaction state, as readable
        lines.

        Whether an earlier compaction already removed records
        (and what its checkpoint certifies), how much history is
        still in the log and how old it is, and what the default
        retention rules would remove next — as dry runs of
        `compact_log`, so asking for the summary removes nothing.
        The checkpoint and the summary record are bookkeeping, not
        steps; the projections count steps only. With last / since
        / until only the steps in that window are counted in the
        "Log in window" line, through the shared `_window_records`
        — the same window as `blackbox replay` — so a step outside
        the window does not change it; the checkpoint line and the
        projections still describe the whole log, not just the
        window, because the projections are dry runs of
        `compact_log` on the log itself, the same dry runs
        `blackbox compact --dry-run` prints. The lines are the
        `session_retention` dict from `compact.py` formatted by
        `format_retention`, the same formatter `blackbox retention`
        prints, so the prompt, the `blackbox_retention` tool and
        the CLI always agree. With projection ('keep-days' or
        'keep-n') only that rule's dry-run projection is
        returned, through the shared `retention_slice` and the
        same `format_retention_projection` line the full report
        prints for that rule — the same slice the
        `blackbox_retention` tool's 'projection' argument
        returns as JSON and `blackbox retention --projection`
        prints, with keep_days / keep_n still setting the limit
        it dry-runs against; any other value raises ValueError.
        Read-only — asking for the summary removes nothing. A
        bad bound, a reversed window, or --last combined with
        --since / --until raises ValueError.
        """
        if projection is not None and projection not in (
                "keep-days", "keep-n"):
            raise ValueError(
                "projection must be 'keep-days' or 'keep-n', got %r"
                % (projection,))
        data = session_retention(
            self.log_path, keep_days=keep_days, keep_n=keep_n,
            last=last, since=since, until=until)
        if projection is not None:
            value = (keep_days if projection == "keep-days"
                     else keep_n)
            result = retention_slice(data, projection, value)
            return ("retention projection (dry run — nothing is "
                    "removed):\n"
                    + format_retention_projection(result))
        return format_retention(data)

    def _aggregates_lines(self, last=None, since=None, until=None,
                          model=None, tool=None):
        """The session's totals at a glance, as readable lines.

        The same report `blackbox aggregates` prints
        (`format_aggregates` over `session_aggregates`): step count
        and duration, per-type and per-tool counts, per-model
        calls/tokens/cost, error steps, the slowest step, and how
        many records an earlier compaction removed or sampling
        dropped. With last / since / until only the steps in that
        window are totalled, through the shared `_window_records`
        — the same window as `blackbox aggregates` and the
        aggregates resource — so the prompt, the resource and the
        CLI report always agree; the summary and checkpoint records
        are kept untouched, so the compacted-away and sampled-out
        counts still describe the whole log, not just the window.
        With model or tool only that model's or tool's slice is
        returned — the same entry the
        `blackbox://session/aggregates/model/{model}` /
        `.../tool/{tool}` template serves, the
        `blackbox_aggregates` tool's `model` / `tool` argument
        returns and `blackbox aggregates --model` / `--tool`
        prints,
        through the shared `cost_slice` over `cost_totals` and the
        same `format_cost_slice` line the full report prints for
        that model or tool — so the prompt, the tool, the
        templates and the command always agree; the window is
        applied before the slice is read, like the aggregates
        templates, so a model or tool with no steps in the window
        is not in the session and raises ValueError, and an
        unpriced call prints `unpriced`, never a guessed number.
        Read-only — asking for the summary removes nothing. A bad
        bound, a reversed window, or --last combined with --since /
        --until raises ValueError.
        """
        records = _window_records(load_records(self.log_path),
                                  last=last, since=since, until=until)
        if model is not None or tool is not None:
            kind, name = ("model", model) if model is not None \
                else ("tool", tool)
            entry = cost_slice(cost_totals(records), kind, name)
            if entry is None:
                raise ValueError("no %s %r in this session"
                                 % (kind, name))
            return format_cost_slice(kind, name, entry)
        agg = session_aggregates(records)
        if not agg["steps"] and not agg["compacted_count"]:
            return "No steps recorded yet."
        return format_aggregates(agg)

    def _error_lines(self, limit=10, last=None, since=None, until=None,
                     step_type=None, tool=None, model=None):
        """The session's recent error steps, as readable lines.

        The same error rule as `blackbox query --errors-only`,
        through the shared `session_errors` from aggregates.py —
        an explicit error field, a status of "error", or a tool
        result mentioning an error — so the prompt, the
        blackbox://session/errors resource and the command always
        agree: the errors are grouped by (type, tool, model) with
        counts, groups newest first, and the step numbers inside
        a group newest first too. The summary record is never an
        error step — it is bookkeeping, not agent behaviour.
        With last / since / until only the steps in that window
        are grouped, through the shared `_window_records` — the
        same window as `blackbox query` — so a failure outside
        the window is not in these groups, and the transcript
        the prompt prints is the window's steps too. With
        step_type only that step type's error steps are grouped
        — the same slice `blackbox errors --type` prints, the
        `blackbox_errors` tool's `type` argument returns and the
        `blackbox://session/errors/type/{type}` template serves,
        through the shared `errors_slice` over `session_errors`
        — so the prompt, the command, the tool and the template
        always agree, and a type with no error steps returns the
        empty groups. With tool or model only that tool's or
        model's error steps are grouped the same way — the same
        slice `blackbox errors --tool` / `--model` prints, the
        `blackbox_errors` tool's `tool` / `model` argument
        returns and the
        `blackbox://session/errors/tool/{tool}` /
        `.../model/{model}` template serves, through the same
        `errors_slice`; at most one of step_type / tool / model
        may be given, since each names one slice, and a known
        tool or model with no error steps returns the empty
        groups. Read-only —
        asking for the summary removes nothing. A bad bound, a
        reversed window, or --last combined with --since / --until
        raises ValueError.
        """
        filters = [(kind, name) for kind, name in
                   (("type", step_type), ("tool", tool),
                    ("model", model)) if name is not None]
        if len(filters) > 1:
            raise ValueError(
                "'type', 'tool' and 'model' cannot be combined")
        records = _window_records(load_records(self.log_path),
                                  last=last, since=since, until=until)
        data = session_errors(records)
        if filters:
            kind, name = filters[0]
            data = errors_slice(data, kind, name)
        # The bound and the report are the shared ones, so the
        # prompt, `blackbox errors --limit`, the blackbox_errors
        # tool and the errors resource always agree.
        return format_errors(limit_errors(data, limit))

    def _watch_lines(self, after_seq=-1, limit=MAX_WATCH_RECORDS,
                     types=None, errors_only=False, model=None,
                     tool=None, min_tokens=None, min_cost=None,
                     since=None, until=None, last=None):
        """One poll of the session, as readable lines.

        The same poll the blackbox_watch tool returns and the
        blackbox://session/watch resource serves, through the
        shared `watch_since` from watch.py — so the
        summarize_watch prompt, the tool, the resource and the
        `blackbox watch` tail always agree on which records pass
        the type / model / tool / errors-only / min-tokens /
        min-cost filters and the since / until / last window,
        combining with AND. The header carries the cursor polled
        from, how many records are shown of how many matched,
        whether more were left for the next poll, the log's
        latest seq and `next_after_seq`, the cursor to poll from
        next, which never advances past the summary record; the
        records themselves are the same formatted lines
        `blackbox watch` prints. A type, model or tool the
        session does not have yet is an empty poll, not an error.
        Read-only — asking for the summary removes nothing. A bad
        cursor or limit, a bad bound, a reversed window, or last
        combined with since / until raises ValueError.
        """
        result = watch_since(
            load_records(self.log_path), after_seq=after_seq,
            limit=limit, types=types, errors_only=errors_only,
            model=model, tool=tool, min_tokens=min_tokens,
            min_cost=min_cost, since=since, until=until, last=last)
        lines = [
            "Polled after seq %d: %d record%s shown of %d matched; "
            "latest seq %d; next_after_seq %d%s."
            % (result["after_seq"], result["count"],
               "s" if result["count"] != 1 else "",
               result["matched"], result["latest_seq"],
               result["next_after_seq"],
               "; more matched records were left for the next poll"
               if result["has_more"] else "")]
        if not result["records"]:
            lines.append("No new records matched this poll yet.")
        lines.extend(format_record(record)
                     for record in result["records"])
        return "\n".join(lines)

    def _query_lines(self, types=None, errors_only=False, model=None,
                     tool=None, min_tokens=None, min_cost=None,
                     since=None, until=None, last=None,
                     count_only=False):
        """The steps matching a query, as readable lines.

        The same filter the blackbox_query tool returns and
        `blackbox query` prints, through the shared
        `_query_summary` over `query_records` from query.py — so
        the summarize_query prompt, the tool, the
        blackbox://session/query resource and the command
        always agree on which
        steps pass the type / model / tool / errors-only /
        min-tokens / min-cost filters and the since / until /
        last window, combining with AND, model and tool matched
        case-insensitively. The matched records are the same
        formatted lines `blackbox query` prints, and the footer
        carries its match count, token total, priced cost total
        and unpriced count — the same totals the tool returns.
        The summary record is excluded unless types lists
        summary, and a type, model or tool the session does not
        have is an empty match, not an error. With count_only
        only the match count line is returned, like `blackbox
        query --count` prints only the number. Read-only —
        asking for the summary removes nothing. A bad bound, a
        reversed window, or last combined with since / until
        raises ValueError.
        """
        summary = self._query_summary(
            types=types, model=model, tool=tool,
            min_tokens=min_tokens, min_cost=min_cost,
            errors_only=errors_only, since=since, until=until,
            last=last, count_only=count_only)
        if count_only:
            return "matched: %d" % summary["matched"]
        matched = summary["records"]
        lines = []
        if not matched:
            lines.append("No steps matched this query.")
        lines.extend(format_record(record) for record in matched)
        footer = "matched: %d of %d records, %d tokens" % (
            summary["matched"], summary["total"],
            summary["tokens"])
        if summary["cost_usd"] is not None:
            footer += ", $%.6f cost" % summary["cost_usd"]
        if summary["unpriced"]:
            footer += " (%d unpriced)" % summary["unpriced"]
        lines.append(footer)
        return "\n".join(lines)

    def _read_diff(self, msg_id, uri, other_path, last=None, since=None,
                   until=None):
        """The session-vs-other-run diff as a resource read.

        One implementation for both ways of naming the other run:
        the blackbox://session/diff?other_path=... resource and the
        blackbox://session/diff/{other_path} template. Both reuse
        `_diff_data` — the shared `session_diff` from replay.py —
        the same diff the `blackbox_diff` tool returns and the
        summarize_diff prompt summarises, so the template, the
        prompt, the tool and the resource always agree, and an
        unpriced call costs None, never a guessed number. last /
        since / until are the same --last / --since / --until
        window as `blackbox diff`, applied to both runs through
        the shared `_window_records` before they are compared
        position by position, so a step outside the window cannot
        make the runs look different; the summary and checkpoint
        records are kept untouched, like the CLI diff. A bad
        bound, a reversed window, or --last combined with --since
        / --until raises ValueError in `_window_records` and is
        an INVALID_PARAMS error here — the resource-read analogue
        of the CLI diff's exit code 2.
        """
        diff, error = self._diff_data(other_path, last=last,
                                      since=since, until=until)
        if error is not None:
            return _error(msg_id, INVALID_PARAMS, error)
        text = json.dumps(diff, indent=2, sort_keys=True)
        return _result(msg_id, {"contents": [
            {"uri": uri, "mimeType": "application/json",
             "text": text}]})

    def _read_trace_subtree(self, msg_id, uri, seq_text, last=None,
                            since=None, until=None, step_type=None,
                            model=None, tool=None):
        """One branch of the session's causal trace, as a resource
        read.

        One implementation for the blackbox://session/trace/{seq}
        template: the subtree rooted at step seq, from
        `trace_subtree` in trace.py — the same node
        `build_trace` builds for the whole session — so the
        template and the blackbox://session/trace resource always
        agree. last / since / until are the same --last / --since /
        --until window as `blackbox trace`, applied to the session
        through the shared `_window_records` before the subtree is
        built, so a step outside the window cannot change the
        branch; the summary and checkpoint records are kept
        untouched, like the CLI trace. With step_type, model or
        tool only that step type's, model's or tool's steps are
        traced before the subtree is read — the same exact name
        match and rebuilt links as the trace resource's ?type= /
        ?model= / ?tool= filters, through the shared
        `filter_trace_records` after the window, so the node is
        the one that filtered trace carries for the step and the
        template and the resource always agree; at most one of
        the three filters may be given, since each names one
        slice. The name is validated against the whole session
        before the window, like the trace resource, so a window
        that drops every matching step still leaves a known name
        (the step is then simply not in the session). A type,
        model or tool the session does not have (the summary
        record is not a step, so its type and its session model
        do not count), an empty filter, or more than one filter
        is an error. A step number that is not
        an integer, or a step the session does not have — including
        one the window or the filter dropped — is an error, and a
        bad bound, a
        reversed window, or --last combined with --since / --until
        raises ValueError in `_window_records` and is an
        INVALID_PARAMS error here — the resource-read analogue of
        the CLI trace's exit code 2.
        """
        try:
            seq = int(unquote(seq_text))
        except ValueError:
            return _error(
                msg_id, INVALID_PARAMS,
                "blackbox://session/trace/{seq} needs a step number, "
                "e.g. blackbox://session/trace/2")
        records = load_records(self.log_path)
        filters = [(kind, name) for kind, name in
                   (("type", step_type), ("model", model),
                    ("tool", tool)) if name is not None]
        if len(filters) > 1:
            return _error(
                msg_id, INVALID_PARAMS,
                "?type=, ?model= and ?tool= cannot be "
                "combined on blackbox://session/trace/{seq}")
        kind = name = None
        if filters:
            kind, name = filters[0]
            known = any(
                record.get("type") != "summary"
                for record in filter_trace_records(
                    records, kind, name))
            if not name or not known:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
        try:
            records = _window_records(
                records, last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        if kind is not None:
            records = filter_trace_records(records, kind, name)
        node = trace_subtree(records, seq)
        if node is None:
            return _error(msg_id, INVALID_PARAMS,
                          "no step %d in this session" % seq)
        text = json.dumps(node, indent=2, sort_keys=True)
        return _result(msg_id, {"contents": [
            {"uri": uri, "mimeType": "application/json",
             "text": text}]})

    def _read_cost_slice(self, msg_id, uri, kind, name_text,
                         namespace="aggregates",
                         since=None, until=None, last=None):
        """One model's or one tool's cost totals, as a resource
        read.

        One implementation for the cost slices:
        blackbox://session/aggregates/model/{model},
        blackbox://session/aggregates/tool/{tool},
        blackbox://session/costs/model/{model} and
        blackbox://session/costs/tool/{tool} — the namespace
        picks which prefix the URI carries. All reuse the shared
        `cost_slice` over `cost_totals` from aggregates.py — the
        same entry the `blackbox costs` report prints and
        `blackbox costs --tool` prints for one tool — so the
        templates, the tool and the command always agree, and an
        unpriced call costs None, never a guessed number. With
        `since` / `until` / `last`
        in the query string the session is narrowed first through
        the shared `_window_records`, so a model or tool with no
        steps in the window is not in the session, the same window
        as `blackbox costs`. A model or tool the session does not
        have, an empty name, a bad bound, a reversed window, or
        --last combined with --since / --until is an error.
        """
        name = unquote(name_text)
        if not name:
            return _error(
                msg_id, INVALID_PARAMS,
                "blackbox://session/%s/%s/{%s} needs a %s "
                "name, e.g. blackbox://session/%s/%s/%s"
                % (namespace, kind, kind, kind, namespace, kind,
                   "gpt-5" if kind == "model" else "search"))
        records = load_records(self.log_path)
        try:
            records = _window_records(
                records, last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        totals = cost_totals(records)
        result = cost_slice(totals, kind, name)
        if result is None:
            return _error(msg_id, INVALID_PARAMS,
                          "no %s %r in this session" % (kind, name))
        text = json.dumps(result, indent=2, sort_keys=True)
        return _result(msg_id, {"contents": [
            {"uri": uri, "mimeType": "application/json",
             "text": text}]})

    def _read_errors_slice(self, msg_id, uri, kind, name_text,
                           since=None, until=None, last=None,
                           limit_text=None):
        """One type's, one tool's or one model's error steps, as
        a resource read.

        One implementation for all three errors templates:
        blackbox://session/errors/type/{type},
        blackbox://session/errors/tool/{tool} and
        blackbox://session/errors/model/{model}: the grouped
        errors for one type, tool or model — the same slice
        `errors_slice` over `session_errors` from aggregates.py
        computes for the blackbox://session/errors resource, and
        the same slice `blackbox errors --type` prints, so the
        template, the tool and the command always agree. The name is the whole remainder of the
        URI, percent-decoded, so a tool or model name with a
        slash in it still names one tool or model. With `since` /
        `until` / `last` in the query string the session is
        narrowed first through the shared `_window_records`, so
        a failure outside the window cannot change them — the
        same window as `blackbox query`, so a window that drops
        every step leaves the type, tool or model with no errors
        in the window, the empty groups, not an error. A type,
        tool or model the session does not have, an empty name,
        a bad bound, a reversed window, or --last combined with
        --since / --until is an error; a type, tool or model
        the session has but with no error steps returns the
        empty groups. With `?limit=` in the query string only
        the newest that many groups are returned — the same
        bound the summarize_errors prompt's limit argument
        applies, through the shared `limit_errors`, keeping the
        total error count and reporting how many groups were
        omitted, like the errors resource; a limit that is not
        a positive integer is an error.
        """
        name = unquote(name_text)
        if not name:
            return _error(
                msg_id, INVALID_PARAMS,
                "blackbox://session/errors/%s/{%s} needs a %s "
                "name, e.g. blackbox://session/errors/%s/%s"
                % (kind, kind, kind, kind,
                   {"tool": "fetch", "model": "gpt-5",
                    "type": "tool_result"}[kind]))
        records = load_records(self.log_path)
        # The summary is bookkeeping, not a step, and its payload
        # names the session's model — so a model counts as known
        # only when a step (not the summary) names it, the same
        # way a tool counts as known only when a step names it.
        # A type lives on the record itself, not in its payload,
        # and the summary's type is "summary", so it is never a
        # type the session has.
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
        if not known:
            return _error(msg_id, INVALID_PARAMS,
                          "no %s %r in this session" % (kind, name))
        try:
            records = _window_records(
                records, last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        data = session_errors(records)
        result = errors_slice(data, kind, name)
        if limit_text is not None:
            try:
                result = limit_errors(result, int(limit_text))
            except ValueError:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "limit must be a positive integer")
        text = json.dumps(result, indent=2, sort_keys=True)
        return _result(msg_id, {"contents": [
            {"uri": uri, "mimeType": "application/json",
             "text": text}]})

    def _read_retention_slice(self, msg_id, uri, kind, value_text,
                              since=None, until=None, last=None):
        """One retention projection, as a resource read.

        One implementation for the retention projection
        templates: blackbox://session/retention/keep-days/{days}
        and blackbox://session/retention/keep-n/{n}: the dry-run
        result of `blackbox compact --keep-days {days}` or
        `--keep-n {n}` — the same projection `session_retention`
        computes for the blackbox://session/retention resource,
        through the shared `retention_slice` from compact.py, so
        the template and the resource always agree. The limit is
        the whole remainder of the URI, split off from the query
        string first. With `since` / `until` / `last` in the
        query string the window is validated the same way as the
        retention resource — the same window as `blackbox
        replay` — while the projection still describes the whole
        log, like the resource. A limit that is not a
        non-negative integer, a bad bound, a reversed window, or
        --last combined with --since / --until is an error.
        Read-only: it removes or changes nothing.
        """
        template = ("blackbox://session/retention/%s/{%s}"
                    % (kind, "days" if kind == "keep-days" else "n"))
        example = ("blackbox://session/retention/%s/%s"
                   % (kind, "30" if kind == "keep-days" else "2"))
        unit = ("days" if kind == "keep-days" else "records")
        if not value_text:
            return _error(
                msg_id, INVALID_PARAMS,
                "%s needs a number of %s, e.g. %s"
                % (template, unit, example))
        try:
            value = int(value_text)
        except ValueError:
            return _error(
                msg_id, INVALID_PARAMS,
                "blackbox://session/retention/%s/%s must "
                "be a non-negative integer" % (kind, value_text))
        if value < 0:
            return _error(
                msg_id, INVALID_PARAMS,
                "blackbox://session/retention/%s/%s must "
                "be a non-negative integer" % (kind, value_text))
        try:
            if kind == "keep-days":
                data = session_retention(
                    self.log_path, keep_days=value,
                    last=last, since=since, until=until)
            else:
                data = session_retention(
                    self.log_path, keep_n=value,
                    last=last, since=since, until=until)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        result = retention_slice(data, kind, value)
        if result is None:
            return _error(msg_id, INVALID_PARAMS,
                          "no --%s %d projection" % (kind, value))
        text = json.dumps(result, indent=2, sort_keys=True)
        return _result(msg_id, {"contents": [
            {"uri": uri, "mimeType": "application/json",
             "text": text}]})

    def _read_record(self, msg_id, uri, seq_text, before=None,
                     after=None, since=None, until=None, last=None,
                     step_type=None, model=None, tool=None):
        """One step's raw record, as a resource read.

        One implementation for the blackbox://session/record/{seq}
        template: the record `session_record` finds for step seq —
        the same record the blackbox://session.json resource
        carries for that step, and the same helper the `blackbox
        show` command and the `blackbox_show` tool call, so
        the template, the resource, the command and the tool
        always agree. With `before` / `after` in the
        query string the template returns a bounded window of
        consecutive records around the step instead — the same
        window dict `show_window` in replay.py builds for the
        `blackbox show` command and the `blackbox_show` tool,
        so the template, the command and the tool always agree — clamped at the session's ends and at most
        100 records, and with `since` / `until` / `last` the
        session is narrowed first, so a step the window dropped
        is not in the session. With `step_type`, `model` or
        `tool` only that step type's, model's or tool's steps
        are kept before the record and its window are read —
        the same exact name match as the `blackbox_show`
        tool's `type` / `model` / `tool` arguments, through
        the shared `filter_trace_records` after the window, so
        a filtered read returns the same window dict the tool
        returns (even with no `before` / `after`): `before` /
        `after` count consecutive steps within that slice,
        `total` is the slice's step count, the result names
        the slice under its filter kind, and a step the filter
        drops — including the summary and checkpoint records,
        which are bookkeeping, not steps — is not in the
        session; at most one of the three filters may be
        given, since each names one slice. The name is
        validated against the whole session before the window,
        like the tool, so a window that drops every matching
        step still leaves a known name (the step is then
        simply not in the session). A type, model or tool the
        session does not have (the summary record is not a
        step, so its type and its session model do not count),
        an empty filter, or more than one filter is an error.
        A step number that is not an
        integer, a step the session does not have, a `before` /
        `after` value that is not a non-negative integer (or a
        window over 100 records), a bad bound, a reversed window,
        or --last combined with --since / --until, is an error.
        """
        window_flags = {}
        for flag, value in (("before", before), ("after", after)):
            if value is None:
                continue
            try:
                parsed = int(value)
            except ValueError:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/record/{seq} %r must be a "
                    "non-negative integer" % flag)
            if parsed < 0:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/record/{seq} %r must be a "
                    "non-negative integer" % flag)
            window_flags[flag] = parsed
        for flag, value in (("since", since), ("until", until),
                            ("last", last)):
            if value is not None:
                window_flags[flag] = value
        try:
            seq = int(unquote(seq_text))
        except ValueError:
            return _error(
                msg_id, INVALID_PARAMS,
                "blackbox://session/record/{seq} needs a step number, "
                "e.g. blackbox://session/record/2")
        records = load_records(self.log_path)
        filters = [(kind, name) for kind, name in
                   (("type", step_type), ("model", model),
                    ("tool", tool)) if name is not None]
        if len(filters) > 1:
            return _error(
                msg_id, INVALID_PARAMS,
                "?type=, ?model= and ?tool= cannot be "
                "combined on blackbox://session/record/{seq}")
        if filters:
            kind, name = filters[0]
            known = any(
                record.get("type") != "summary"
                for record in filter_trace_records(
                    records, kind, name))
            if not name or not known:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
            try:
                records = _window_records(
                    records, last=last, since=since, until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            steps = [record for record in filter_trace_records(
                records, kind, name)
                if record["type"] not in ("summary", "checkpoint")]
            try:
                window = show_window(
                    steps, seq,
                    before=window_flags.get("before", 0),
                    after=window_flags.get("after", 0))
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            window[kind] = name
            text = json.dumps(window, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if window_flags:
            try:
                window = show_window(records, seq, **window_flags)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            text = json.dumps(window, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        record = session_record(records, seq)
        if record is None:
            return _error(msg_id, INVALID_PARAMS,
                          "no step %d in this session" % seq)
        text = json.dumps(record, indent=2, sort_keys=True)
        return _result(msg_id, {"contents": [
            {"uri": uri, "mimeType": "application/json",
             "text": text}]})

    def _read_transcript_step(self, msg_id, uri, seq_text, before=None,
                              after=None, since=None, until=None,
                              last=None, step_type=None, model=None,
                              tool=None):
        """One step's formatted transcript line, as a resource read.

        One implementation for the
        blackbox://session/transcript/{seq} template: the
        `session_transcript_step` line for step seq — the same
        line the blackbox://session resource carries for that
        step, and the same helper the blackbox_transcript tool
        calls, so the template and the tool always agree. With
        `before` / `after` in the query string the template
        returns a bounded window of consecutive lines around the
        step instead — the same window dict `transcript_window`
        in replay.py builds for the `blackbox transcript` CLI
        command and the `blackbox_transcript` tool, so the
        template, the tool and the command always agree —
        clamped at the session's ends and at most 100 lines, and
        with `since` / `until` / `last` the session is narrowed
        first, so a step the window dropped is not in the
        session. With `step_type`, `model` or `tool` only that
        step type's, model's or tool's steps are kept before
        the line and its window are read — the same exact name
        match as the record/{seq} template's `?type=` /
        `?model=` / `?tool=` filters, through the shared
        `filter_trace_records` after the window, so a filtered
        read returns the window dict (even with no `before` /
        `after`): `before` / `after` count consecutive steps
        within that slice, `total` is the slice's step count,
        the result names the slice under its filter kind, and
        a step the filter drops — including the summary and
        checkpoint records, which are bookkeeping, not steps —
        is not in the session; at most one of the three
        filters may be given, since each names one slice. The
        name is validated against the whole session before the
        window, like the record/{seq} template, so a window
        that drops every matching step still leaves a known
        name (the step is then simply not in the session). A
        type, model or tool the session does not have (the
        summary record is not a step, so its type and its
        session model do not count), an empty filter, or more
        than one filter is an error. A step number that is not
        an integer, a step the session does not have (including
        the summary record, which is bookkeeping, not a step),
        a `before` / `after`
        value that is not a non-negative integer (or a window
        over 100 lines), a bad bound, a reversed window, or
        --last combined with --since / --until, is an error.
        """
        window_flags = {}
        for flag, value in (("before", before), ("after", after)):
            if value is None:
                continue
            try:
                parsed = int(value)
            except ValueError:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/transcript/{seq} %r must be "
                    "a non-negative integer" % flag)
            if parsed < 0:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/transcript/{seq} %r must be "
                    "a non-negative integer" % flag)
            window_flags[flag] = parsed
        for flag, value in (("since", since), ("until", until),
                            ("last", last)):
            if value is not None:
                window_flags[flag] = value
        try:
            seq = int(unquote(seq_text))
        except ValueError:
            return _error(
                msg_id, INVALID_PARAMS,
                "blackbox://session/transcript/{seq} needs a step "
                "number, e.g. blackbox://session/transcript/2")
        records = load_records(self.log_path)
        filters = [(kind, name) for kind, name in
                   (("type", step_type), ("model", model),
                    ("tool", tool)) if name is not None]
        if len(filters) > 1:
            return _error(
                msg_id, INVALID_PARAMS,
                "?type=, ?model= and ?tool= cannot be "
                "combined on blackbox://session/transcript/{seq}")
        if filters:
            kind, name = filters[0]
            known = any(
                record.get("type") != "summary"
                for record in filter_trace_records(
                    records, kind, name))
            if not name or not known:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
            try:
                records = _window_records(
                    records, last=last, since=since, until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            steps = [record for record in filter_trace_records(
                records, kind, name)
                if record["type"] not in ("summary", "checkpoint")]
            try:
                window = transcript_window(
                    steps, seq,
                    before=window_flags.get("before", 0),
                    after=window_flags.get("after", 0))
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            window[kind] = name
            text = json.dumps(window, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if window_flags:
            try:
                window = transcript_window(records, seq, **window_flags)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            text = json.dumps(window, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        text = session_transcript_step(records, seq)
        if text is None:
            return _error(msg_id, INVALID_PARAMS,
                          "no step %d in this session" % seq)
        return _result(msg_id, {"contents": [
            {"uri": uri, "mimeType": "text/plain",
             "text": text}]})

    def _read_span(self, msg_id, uri, seq_text, causal=None,
                   before=None, after=None, since=None, until=None,
                   last=None, step_type=None, model=None, tool=None):
        """One step as a single OTLP span, as a resource read.

        One implementation for the blackbox://session/span/{seq}
        template: the span `session_span` in otel.py builds from
        the record — the same span builder the full `blackbox
        otel` export uses — so the template agrees with the
        export, the transcript and the raw record. The span id
        is the step number, the span name the step kind, start/end
        times come from the record's timestamps, and a model_call
        with an input/output split and a known price carries its
        USD cost — an unpriced call carries none, never a guessed
        number. With `causal` true the span's parent comes from
        the causal trace reconstruction instead of the hash chain
        — the same parent `blackbox trace` prints for the step —
        and the span carries a `blackbox.causal_parent`
        attribute, the same span the `blackbox span --causal` CLI
        command and the `blackbox_span` tool with `causal` true
        return for that step. With `before` / `after` in the
        query string the template returns a bounded window of
        consecutive spans around the step instead — the same
        window dict `span_window` in otel.py builds for the
        `blackbox span` CLI command and the `blackbox_span`
        tool, so the template, the tool and the command always
        agree — clamped at the session's ends and at most 100
        spans. With `since` / `until` / `last` the session is
        narrowed first through the shared `_window_records`,
        the same window as `blackbox span`, the `blackbox_span`
        tool and the record/{seq} and transcript/{seq}
        templates, so a step the window dropped is not in the
        session. With `step_type`, `model` or `tool` only that
        step type's, model's or tool's steps are kept before
        the span and its window are read — the same exact name
        match as the record/{seq} template's `?type=` /
        `?model=` / `?tool=` filters, through the shared
        `filter_trace_records` after the window, so a filtered
        read returns the window dict (even with no `before` /
        `after`): `before` / `after` count consecutive steps
        within that slice, `total` is the slice's step count,
        the result names the slice under its filter kind, and
        a step the filter drops — including the summary and
        checkpoint records, which are bookkeeping, not steps —
        is not in the session; at most one of the three
        filters may be given, since each names one slice. The
        name is validated against the whole session before the
        window, like the tool, so a window that drops every
        matching step still leaves a known name (the step is
        then simply not in the session). The filter only
        selects steps: each span is still built by
        `session_span` from the windowed session, so its trace
        id, end time (the next step in the window, not the
        next step in the slice) and causal parent are the
        unfiltered span's, byte for byte. A type, model or
        tool the session does not have (the summary record is
        not a step, so its type and its session model do not
        count), an empty filter, or more than one filter is
        an error. A step number that is not an integer, a step the
        session does not have, a step with no usable timestamp,
        a `causal` value that is not true/false, a `before` /
        `after` value that is not a non-negative integer (or a
        window over 100 spans), a bad bound, a reversed
        window, or `last` combined with `since` / `until`, is
        an error.
        """
        if causal is None:
            causal_flag = False
        elif causal in ("true", "1"):
            causal_flag = True
        elif causal in ("false", "0"):
            causal_flag = False
        else:
            return _error(
                msg_id, INVALID_PARAMS,
                "blackbox://session/span/{seq} 'causal' must be "
                "'true' or 'false'")
        window_flags = {}
        for flag, value in (("before", before), ("after", after)):
            if value is None:
                continue
            try:
                parsed = int(value)
            except ValueError:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/span/{seq} %r must be a "
                    "non-negative integer" % flag)
            if parsed < 0:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/span/{seq} %r must be a "
                    "non-negative integer" % flag)
            window_flags[flag] = parsed
        for flag, value in (("since", since), ("until", until),
                            ("last", last)):
            if value is not None:
                window_flags[flag] = value
        try:
            seq = int(unquote(seq_text))
        except ValueError:
            return _error(
                msg_id, INVALID_PARAMS,
                "blackbox://session/span/{seq} needs a step number, "
                "e.g. blackbox://session/span/2")
        records = load_records(self.log_path)
        filters = [(kind, name) for kind, name in
                   (("type", step_type), ("model", model),
                    ("tool", tool)) if name is not None]
        if len(filters) > 1:
            return _error(
                msg_id, INVALID_PARAMS,
                "?type=, ?model= and ?tool= cannot be "
                "combined on blackbox://session/span/{seq}")
        if filters:
            kind, name = filters[0]
            known = any(
                record.get("type") != "summary"
                for record in filter_trace_records(
                    records, kind, name))
            if not name or not known:
                return _error(msg_id, INVALID_PARAMS,
                              "no %s %r in this session"
                              % (kind, name))
            before = window_flags.get("before", 0)
            after = window_flags.get("after", 0)
            if before + after + 1 > MAX_SPAN_WINDOW:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "span window is at most %d steps "
                    "(before + after + 1)" % MAX_SPAN_WINDOW)
            try:
                records = _window_records(
                    records, last=last, since=since, until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            steps = [record for record in filter_trace_records(
                records, kind, name)
                if record["type"] not in ("summary", "checkpoint")]
            index = next((i for i, record in enumerate(steps)
                          if record["seq"] == seq), None)
            if index is None:
                return _error(msg_id, INVALID_PARAMS,
                              "no step %d in this session" % seq)
            window_steps = steps[max(0, index - before):
                                 index + after + 1]
            parents = (link_parents(records)
                       if causal_flag else None)
            try:
                spans = [session_span(
                    records, record["seq"], causal=causal_flag,
                    parents=parents) for record in window_steps]
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            window = {"seq": seq, "before": before,
                      "after": after, "causal": causal_flag,
                      "count": len(spans), "total": len(steps),
                      "spans": spans, kind: name}
            text = json.dumps(window, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if window_flags:
            try:
                window = span_window(
                    records, seq, causal=causal_flag, **window_flags)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            text = json.dumps(window, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        try:
            span = session_span(records, seq, causal=causal_flag)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        if span is None:
            return _error(msg_id, INVALID_PARAMS,
                          "no step %d in this session" % seq)
        text = json.dumps(span, indent=2, sort_keys=True)
        return _result(msg_id, {"contents": [
            {"uri": uri, "mimeType": "application/json",
             "text": text}]})

    def _resources_read(self, msg_id, params):
        uri = params.get("uri")
        if (uri == "blackbox://session"
                or uri.startswith("blackbox://session?")):
            # The --since / --until / --last window rides in the
            # query string, e.g. blackbox://session
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # through the shared _window_records before the
            # transcript is built, so a step outside the window
            # cannot change it; the summary and checkpoint records
            # are kept untouched, like the CLI replay, so the
            # transcript still ends with the whole log's totals. A
            # bad bound, a reversed window, or --last combined with
            # --since / --until is an INVALID_PARAMS error — the
            # resource-read analogue of the CLI replay's exit
            # code 2.
            query = parse_qs(urlparse(uri).query)
            try:
                text = self._transcript(
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "text/plain", "text": text}]})
        if (uri == "blackbox://session.json"
                or uri.startswith("blackbox://session.json?")):
            # The --since / --until / --last window rides in the
            # query string, e.g. blackbox://session.json
            # ?since=2026-11-24T01:00:00Z, and narrows the records
            # through the shared _window_records before they are
            # returned, so a step outside the window cannot change
            # them; the summary and checkpoint records are kept
            # untouched, like the CLI replay, so the bookkeeping
            # still describes the whole log. A bad bound, a reversed
            # window, or --last combined with --since / --until is
            # an INVALID_PARAMS error — the resource-read analogue
            # of the CLI replay's exit code 2.
            query = parse_qs(urlparse(uri).query)
            try:
                records = session_records(
                    self.log_path,
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            text = json.dumps(records, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/aggregates"
                or uri.startswith("blackbox://session/aggregates?")):
            # The --since / --until / --last window rides in the
            # query string, e.g. blackbox://session/aggregates
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # through the shared _window_records before the totals
            # are computed, so a step outside the window cannot
            # change them; the summary and checkpoint records are
            # kept untouched, like the CLI aggregates. A bad bound,
            # a reversed window, or --last combined with --since /
            # --until is an INVALID_PARAMS error — the
            # resource-read analogue of the CLI aggregates' exit
            # code 2. With ?model= or ?tool= only that model's or
            # tool's totals are returned — the same slice the
            # matching aggregates/model/{model} or
            # aggregates/tool/{tool} template serves, the
            # blackbox_aggregates tool's 'model' / 'tool'
            # argument returns, the summarize_aggregates
            # prompt's 'model' / 'tool' argument summarises and
            # `blackbox aggregates --model` / `--tool --json`
            # prints,
            # through the shared cost_slice over cost_totals, so
            # every surface always agrees and an unpriced call
            # costs None, never a guessed number. At most one of
            # the two filters may be given, since each names one
            # slice (keep_blank_values, so an empty ?model= is
            # seen and rejected, not ignored), and the window is
            # applied before the slice is read, like the
            # templates, the tool and the prompt, so a model or
            # tool with no steps in the window is not in the
            # session. A model or tool the session does not
            # have, an empty filter, or both filters is an
            # INVALID_PARAMS error too.
            records = load_records(self.log_path)
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            filters = [(kind, query[kind][0])
                       for kind in ("model", "tool")
                       if kind in query]
            if len(filters) > 1:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "?model= and ?tool= cannot be combined on "
                    "blackbox://session/aggregates")
            try:
                records = _window_records(
                    records,
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            if filters:
                kind, name = filters[0]
                agg = cost_slice(cost_totals(records), kind, name)
                if agg is None:
                    return _error(msg_id, INVALID_PARAMS,
                                  "no %s %r in this session"
                                  % (kind, name))
            else:
                agg = session_aggregates(records)
            text = json.dumps(agg, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/retention"
                or uri.startswith("blackbox://session/retention?")):
            # The --since / --until / --last window rides in the
            # query string, e.g. blackbox://session/retention
            # ?since=2026-11-24T01:00:00Z, and narrows only the
            # step count through the shared session_retention —
            # the checkpoint line and the projections still
            # describe the whole log, like the CLI retention
            # report and the blackbox_retention tool. ?keep_days=
            # / ?keep_n= set the limits the projections dry-run
            # against (defaults 30 / 1000), and
            # ?projection=keep-days / ?projection=keep-n returns
            # only that rule's dry-run projection through the
            # shared retention_slice — the same slice dict
            # `blackbox retention --projection --json` prints,
            # the blackbox_retention tool's 'projection'
            # argument returns and the retention templates
            # serve, with ?keep_days= / ?keep_n= still setting
            # the limit it dry-runs against. A bad bound, a
            # reversed window, --last combined with --since /
            # --until, an unknown ?projection=, or a limit that
            # is not a non-negative integer is an
            # INVALID_PARAMS error — the resource-read analogue
            # of the CLI retention's exit code 2.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            projection = query.get("projection", [None])[0]
            if projection is not None and projection not in (
                    "keep-days", "keep-n"):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/retention ?projection= "
                    "must be 'keep-days' or 'keep-n', got %r"
                    % (projection,))
            limits = {}
            for label, default in (("keep_days", 30),
                                   ("keep_n", 1000)):
                text = query.get(label, [None])[0]
                if text is None:
                    limits[label] = default
                    continue
                try:
                    value = int(text)
                except ValueError:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/retention ?%s= must be "
                        "a non-negative integer" % label)
                if value < 0:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/retention ?%s= must be "
                        "a non-negative integer" % label)
                limits[label] = value
            try:
                data = session_retention(
                    self.log_path,
                    keep_days=limits["keep_days"],
                    keep_n=limits["keep_n"],
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            if projection is not None:
                value = (limits["keep_days"]
                         if projection == "keep-days"
                         else limits["keep_n"])
                data = retention_slice(data, projection, value)
            text = json.dumps(data, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if uri.startswith("blackbox://session/retention/keep-days/"):
            # The resource template
            # blackbox://session/retention/keep-days/{days}: one
            # retention projection — what `blackbox compact
            # --keep-days {days}` would remove next as a dry run —
            # the same projection `session_retention` computes
            # for the blackbox://session/retention resource. The
            # number of days is the whole remainder of the URI, so
            # the --since / --until / --last window riding in the
            # query string after it, e.g. blackbox://session/
            # retention/keep-days/30?since=2026-11-24T01:00:00Z,
            # is split off before the number is read.
            name_part, _, query_text = uri.partition("?")
            days_text = name_part[
                len("blackbox://session/retention/keep-days/"):]
            query = parse_qs(query_text)
            return self._read_retention_slice(
                msg_id, uri, "keep-days", days_text,
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0])
        if uri.startswith("blackbox://session/retention/keep-n/"):
            # The resource template
            # blackbox://session/retention/keep-n/{n}: one
            # retention projection — what `blackbox compact
            # --keep-n {n}` would remove next as a dry run —
            # the same projection `session_retention` computes
            # for the blackbox://session/retention resource. The
            # number of records is the whole remainder of the
            # URI, so the --since / --until / --last window
            # riding in the query string after it, e.g.
            # blackbox://session/retention/keep-n/2
            # ?since=2026-11-24T01:00:00Z, is split off before
            # the number is read.
            name_part, _, query_text = uri.partition("?")
            n_text = name_part[
                len("blackbox://session/retention/keep-n/"):]
            query = parse_qs(query_text)
            return self._read_retention_slice(
                msg_id, uri, "keep-n", n_text,
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0])
        if (uri == "blackbox://session/costs"
                or uri.startswith("blackbox://session/costs?")):
            # The --since / --until / --last window rides in the
            # query string, e.g. blackbox://session/costs
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # through the shared _window_records before the totals
            # are computed, so a step outside the window cannot
            # change them — the same computation, `cost_totals`
            # from aggregates.py, as `blackbox costs --json` and
            # the blackbox_cost tool, so the resource, the tool
            # and the CLI always agree; the summary record is not
            # a step and is skipped, like the CLI. A bad bound, a
            # reversed window, or --last combined with --since /
            # --until is an INVALID_PARAMS error — the
            # resource-read analogue of the CLI costs' exit
            # code 2. With ?model= or ?tool= only that model's or
            # tool's totals are returned — the same slice the
            # matching costs/model/{model} or costs/tool/{tool}
            # template serves, the blackbox_cost tool's 'model' /
            # 'tool' argument returns, the summarize_costs
            # prompt's 'model' / 'tool' argument summarises and
            # `blackbox costs --model` / `--tool --json` prints,
            # through the shared cost_slice over cost_totals, so
            # every surface always agrees and an unpriced call
            # costs None, never a guessed number. At most one of
            # the two filters may be given, since each names one
            # slice (keep_blank_values, so an empty ?model= is
            # seen and rejected, not ignored), and the window is
            # applied before the slice is read, like the
            # templates and the prompt, so a model or tool with
            # no steps in the window is not in the session. A
            # model or tool the session does not have, an empty
            # filter, or both filters is an INVALID_PARAMS
            # error too.
            records = load_records(self.log_path)
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            filters = [(kind, query[kind][0])
                       for kind in ("model", "tool")
                       if kind in query]
            if len(filters) > 1:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "?model= and ?tool= cannot be combined on "
                    "blackbox://session/costs")
            try:
                records = _window_records(
                    records,
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            if filters:
                kind, name = filters[0]
                totals = cost_slice(cost_totals(records), kind, name)
                if totals is None:
                    return _error(msg_id, INVALID_PARAMS,
                                  "no %s %r in this session"
                                  % (kind, name))
            else:
                totals = cost_totals(records)
            text = json.dumps(totals, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if uri.startswith("blackbox://session/costs/model/"):
            # The resource template
            # blackbox://session/costs/model/{model}: the
            # per-model cost totals for one model — the same entry
            # `cost_totals` computes for the `blackbox costs`
            # report and the blackbox://session/costs resource.
            # The name is the whole remainder of the URI,
            # percent-decoded, so a model name with a slash in it
            # still names one model. The --since / --until / --last
            # window rides in the query string after the name,
            # e.g. blackbox://session/costs/model/gpt-5
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # before the totals are computed — so it is split off
            # before the name is read.
            name_part, _, query_text = uri.partition("?")
            name_text = name_part[
                len("blackbox://session/costs/model/"):]
            query = parse_qs(query_text)
            return self._read_cost_slice(
                msg_id, uri, "model", name_text, namespace="costs",
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0])
        if uri.startswith("blackbox://session/costs/tool/"):
            # The resource template
            # blackbox://session/costs/tool/{tool}: the
            # per-tool cost totals for one tool — the same entry
            # `cost_totals` computes for the `blackbox costs`
            # report and the blackbox://session/costs resource.
            # The name is the whole remainder of the URI,
            # percent-decoded, so a tool name with a slash in it
            # still names one tool. The --since / --until / --last
            # window rides in the query string after the name,
            # e.g. blackbox://session/costs/tool/search
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # before the totals are computed — so it is split off
            # before the name is read.
            name_part, _, query_text = uri.partition("?")
            name_text = name_part[
                len("blackbox://session/costs/tool/"):]
            query = parse_qs(query_text)
            return self._read_cost_slice(
                msg_id, uri, "tool", name_text, namespace="costs",
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0])
        if (uri == "blackbox://session/errors"
                or uri.startswith("blackbox://session/errors?")):
            # The --since / --until / --last window rides in the
            # query string, e.g. blackbox://session/errors
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # through the shared _window_records before the errors
            # are grouped, so a failure outside the window cannot
            # change them — the same computation, `session_errors`
            # from aggregates.py, as the summarize_errors prompt
            # (through the shared _error_lines) and `blackbox
            # query --errors-only`, so the resource, the prompt
            # and the CLI always agree; the summary record is never
            # an error step, like the CLI. With ?type=, ?tool= or
            # ?model= only that step type's, tool's or model's
            # error steps are returned — the same slice the
            # matching errors/type/{type}, errors/tool/{tool} or
            # errors/model/{model} template serves, `blackbox
            # errors --type` / `--tool` / `--model --json`
            # prints, the blackbox_errors tool's 'type' / 'tool'
            # / 'model' argument returns and the
            # summarize_errors prompt's 'type' / 'tool' /
            # 'model' argument summarises, through the shared
            # errors_slice over
            # session_errors, so every surface always agrees. At
            # most one of the three filters may be given, since
            # each names one slice. The name is validated against
            # the whole session before the window
            # (keep_blank_values, so an empty ?tool= is seen and
            # rejected, not ignored), so a window that drops every
            # error still leaves a known type, tool or model with
            # the empty groups, like the templates; a known name
            # with no error steps returns the empty groups too. A
            # type, tool or model the session does not have (the
            # summary record is not a step, so its type and its
            # session model do not count), an empty filter, more
            # than one filter, a bad bound, a reversed window, or
            # --last combined with --since / --until is an
            # INVALID_PARAMS error — the resource-read analogue of
            # the CLI query's exit code 2.
            records = load_records(self.log_path)
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            filters = [(kind, query[kind][0])
                       for kind in ("type", "tool", "model")
                       if kind in query]
            if len(filters) > 1:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "?type=, ?tool= and ?model= cannot be "
                    "combined on blackbox://session/errors")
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
                        and str((record.get("payload") or {})
                                .get(kind, "") or "") == name
                        for record in records)
                if not name or not known:
                    return _error(msg_id, INVALID_PARAMS,
                                  "no %s %r in this session"
                                  % (kind, name))
            try:
                records = _window_records(
                    records,
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            data = session_errors(records)
            if kind is not None:
                data = errors_slice(data, kind, name)
            # ?limit= bounds the groups to the newest that many
            # — the summarize_errors prompt's limit bound,
            # through the shared limit_errors, keeping the total
            # error count and reporting the omitted groups
            # (keep_blank_values above, so an empty ?limit= is
            # seen and rejected, not ignored).
            limit_text = query.get("limit", [None])[0]
            if limit_text is not None:
                try:
                    data = limit_errors(data, int(limit_text))
                except ValueError:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "limit must be a positive integer")
            text = json.dumps(data, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if uri.startswith("blackbox://session/errors/tool/"):
            # The resource template
            # blackbox://session/errors/tool/{tool}: the grouped
            # error steps for one tool — the same groups
            # `session_errors` computes for the
            # blackbox://session/errors resource, filtered to
            # that tool, so the template and the resource always
            # agree. The name is the whole remainder of the URI,
            # percent-decoded, so a tool name with a slash in it
            # still names one tool. The --since / --until / --last
            # window rides in the query string after the name,
            # e.g. blackbox://session/errors/tool/fetch
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # before the errors are grouped — so it is split off
            # before the name is read.
            name_part, _, query_text = uri.partition("?")
            tool_text = name_part[
                len("blackbox://session/errors/tool/"):]
            query = parse_qs(query_text, keep_blank_values=True)
            return self._read_errors_slice(
                msg_id, uri, "tool", tool_text,
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0],
                limit_text=query.get("limit", [None])[0])
        if uri.startswith("blackbox://session/errors/model/"):
            # The resource template
            # blackbox://session/errors/model/{model}: the grouped
            # error steps for one model — the same groups
            # `session_errors` computes for the
            # blackbox://session/errors resource, filtered to
            # that model, so the template and the resource always
            # agree. The name is the whole remainder of the URI,
            # percent-decoded, so a model name with a slash in it
            # still names one model. The --since / --until / --last
            # window rides in the query string after the name,
            # e.g. blackbox://session/errors/model/gpt-5
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # before the errors are grouped — so it is split off
            # before the name is read.
            name_part, _, query_text = uri.partition("?")
            model_text = name_part[
                len("blackbox://session/errors/model/"):]
            query = parse_qs(query_text, keep_blank_values=True)
            return self._read_errors_slice(
                msg_id, uri, "model", model_text,
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0],
                limit_text=query.get("limit", [None])[0])
        if uri.startswith("blackbox://session/errors/type/"):
            # The resource template
            # blackbox://session/errors/type/{type}: the grouped
            # error steps for one step type — the same groups
            # `session_errors` computes for the
            # blackbox://session/errors resource, filtered to
            # that type, so the template and the resource always
            # agree. The name is the whole remainder of the URI,
            # percent-decoded. The --since / --until / --last
            # window rides in the query string after the name,
            # e.g. blackbox://session/errors/type/tool_result
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # before the errors are grouped — so it is split off
            # before the name is read.
            name_part, _, query_text = uri.partition("?")
            type_text = name_part[
                len("blackbox://session/errors/type/"):]
            query = parse_qs(query_text, keep_blank_values=True)
            return self._read_errors_slice(
                msg_id, uri, "type", type_text,
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0],
                limit_text=query.get("limit", [None])[0])
        if (uri == "blackbox://session/trace"
                or uri.startswith("blackbox://session/trace?")):
            # The --since / --until / --last window rides in the
            # query string, e.g. blackbox://session/trace
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # through the shared _window_records before the trace
            # is built, so a step outside the window cannot change
            # the tree; the summary and checkpoint records are
            # kept untouched, like the CLI trace. A bad bound, a
            # reversed window, or --last combined with --since /
            # --until is an INVALID_PARAMS error — the
            # resource-read analogue of the CLI trace's exit
            # code 2. With ?type=, ?model= or ?tool= only that
            # step type's, model's or tool's steps are traced —
            # the same exact name match the errors resource's
            # filters use, through the shared
            # filter_trace_records over session_trace, so the
            # filtered trace is the same computation over fewer
            # steps and the links are rebuilt among the kept
            # steps, a kept step whose parent was filtered out
            # falling back to the previous kept step or becoming
            # a root, exactly as a windowed trace behaves. At
            # most one of the three filters may be given, since
            # each names one slice. The name is validated
            # against the whole session before the window
            # (keep_blank_values, so an empty ?tool= is seen and
            # rejected, not ignored), like the errors resource,
            # so a window that drops every matching step still
            # leaves a known name with the empty trace. A type,
            # model or tool the session does not have (the
            # summary record is not a step, so its type and its
            # session model do not count), an empty filter, or
            # more than one filter is an INVALID_PARAMS error
            # too.
            records = load_records(self.log_path)
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            filters = [(kind, query[kind][0])
                       for kind in ("type", "model", "tool")
                       if kind in query]
            if len(filters) > 1:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "?type=, ?model= and ?tool= cannot be "
                    "combined on blackbox://session/trace")
            kind = name = None
            if filters:
                kind, name = filters[0]
                known = any(
                    record.get("type") != "summary"
                    for record in filter_trace_records(
                        records, kind, name))
                if not name or not known:
                    return _error(msg_id, INVALID_PARAMS,
                                  "no %s %r in this session"
                                  % (kind, name))
            try:
                records = _window_records(
                    records,
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            if kind is not None:
                records = filter_trace_records(records, kind, name)
            trace = session_trace(records)
            text = json.dumps(trace, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if uri.startswith("blackbox://session/aggregates/model/"):
            # The resource template
            # blackbox://session/aggregates/model/{model}: the
            # per-model totals for one model — the same entry
            # `cost_totals` computes for the `blackbox costs`
            # report. The name is the whole remainder of the URI,
            # percent-decoded, so a model name with a slash in it
            # still names one model. The --since / --until / --last
            # window rides in the query string after the name,
            # e.g. blackbox://session/aggregates/model/gpt-5
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # before the totals are computed — so it is split off
            # before the name is read.
            name_part, _, query_text = uri.partition("?")
            name_text = name_part[
                len("blackbox://session/aggregates/model/"):]
            query = parse_qs(query_text)
            return self._read_cost_slice(
                msg_id, uri, "model", name_text,
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0])
        if uri.startswith("blackbox://session/aggregates/tool/"):
            # The resource template
            # blackbox://session/aggregates/tool/{tool}: the
            # per-tool totals for one tool — the same entry
            # `cost_totals` computes for the `blackbox costs`
            # report. The name is the whole remainder of the URI,
            # percent-decoded, so a tool name with a slash in it
            # still names one tool. The --since / --until / --last
            # window rides in the query string after the name,
            # e.g. blackbox://session/aggregates/tool/search
            # ?since=2026-11-24T01:00:00Z, and narrows the session
            # before the totals are computed — so it is split off
            # before the name is read.
            name_part, _, query_text = uri.partition("?")
            name_text = name_part[
                len("blackbox://session/aggregates/tool/"):]
            query = parse_qs(query_text)
            return self._read_cost_slice(
                msg_id, uri, "tool", name_text,
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0])
        if uri.startswith("blackbox://session/record/"):
            # The resource template blackbox://session/record/{seq}:
            # one step's raw record as JSON, the same record the
            # blackbox://session.json resource carries for that step.
            # The window flags ride in the query string after the
            # step number, e.g.
            # blackbox://session/record/2?before=1&after=1, which
            # returns a bounded window of consecutive records
            # around the step instead of the single record — the
            # same window dict the `blackbox show` command returns —
            # so they are split off before the step number is
            # parsed. With ?type=, ?model= or ?tool= the record
            # and its window are read within only that slice's
            # steps — the same filters as the blackbox_trace
            # tool (keep_blank_values, so an empty ?tool= is
            # seen and rejected, not ignored).
            seq_part, _, query_text = uri.partition("?")
            seq_text = seq_part[len("blackbox://session/record/"):]
            if not seq_text:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/record/{seq} needs a step "
                    "number, e.g. blackbox://session/record/2")
            query = parse_qs(query_text, keep_blank_values=True)
            return self._read_record(
                msg_id, uri, seq_text,
                before=query.get("before", [None])[0],
                after=query.get("after", [None])[0],
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0],
                step_type=query.get("type", [None])[0],
                model=query.get("model", [None])[0],
                tool=query.get("tool", [None])[0])
        if uri.startswith("blackbox://session/transcript/"):
            # The resource template
            # blackbox://session/transcript/{seq}: one step's
            # formatted transcript line, the same line the
            # blackbox://session resource carries for that step.
            # The window flags ride in the query string after the
            # step number, e.g.
            # blackbox://session/transcript/2?before=1&after=1,
            # which returns a bounded window of consecutive lines
            # around the step instead of the single line — the
            # same window dict the `blackbox transcript` command
            # returns — so they are split off before the step
            # number is parsed. With ?type=, ?model= or ?tool=
            # the line and its window are read within only that
            # slice's steps — the same filters as the
            # record/{seq} template (keep_blank_values, so an
            # empty ?tool= is seen and rejected, not ignored).
            seq_part, _, query_text = uri.partition("?")
            seq_text = seq_part[len("blackbox://session/transcript/"):]
            if not seq_text:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/transcript/{seq} needs a "
                    "step number, e.g. "
                    "blackbox://session/transcript/2")
            query = parse_qs(query_text, keep_blank_values=True)
            return self._read_transcript_step(
                msg_id, uri, seq_text,
                before=query.get("before", [None])[0],
                after=query.get("after", [None])[0],
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0],
                step_type=query.get("type", [None])[0],
                model=query.get("model", [None])[0],
                tool=query.get("tool", [None])[0])
        if uri.startswith("blackbox://session/span/"):
            # The resource template blackbox://session/span/{seq}:
            # one step as a single OTLP span — the same span the
            # `blackbox otel` export carries for that step, with
            # the step number as the span id and the step kind as
            # the span name. The `causal` flag rides in the query
            # string after the step number, e.g.
            # blackbox://session/span/2?causal=true, and so do
            # `before` / `after`, e.g.
            # blackbox://session/span/2?before=1&after=1, which
            # returns a bounded window of consecutive spans
            # around the step instead of the single span — the
            # same window dict the blackbox_span tool returns —
            # so they are split off before the step number is
            # parsed. With ?since=, ?until= or ?last= the
            # session is narrowed first, the same window as
            # `blackbox span`, so a step the window dropped is
            # not in the session. With ?type=, ?model= or
            # ?tool= the span and its window are read within
            # only that slice's steps — the same filters as
            # the record/{seq} template (keep_blank_values, so
            # an empty ?tool= is seen and rejected, not
            # ignored).
            seq_part, _, query_text = uri.partition("?")
            seq_text = seq_part[len("blackbox://session/span/"):]
            if not seq_text:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/span/{seq} needs a step "
                    "number, e.g. blackbox://session/span/2")
            query = parse_qs(query_text, keep_blank_values=True)
            return self._read_span(
                msg_id, uri, seq_text,
                causal=query.get("causal", [None])[0],
                before=query.get("before", [None])[0],
                after=query.get("after", [None])[0],
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                last=query.get("last", [None])[0],
                step_type=query.get("type", [None])[0],
                model=query.get("model", [None])[0],
                tool=query.get("tool", [None])[0])
        if uri.startswith("blackbox://session/trace/"):
            # The resource template blackbox://session/trace/{seq}:
            # the subtree rooted at step seq, the same node the
            # trace resource carries for that step. The --since /
            # --until / --last window rides in the query string
            # after the step number, e.g.
            # blackbox://session/trace/2?since=2026-11-24T01:00:00Z,
            # so it is split off before the step number is parsed.
            # With ?type=, ?model= or ?tool= the subtree is read
            # within only that slice's trace — the same filters
            # as the trace resource (keep_blank_values, so an
            # empty ?tool= is seen and rejected, not ignored).
            seq_part, _, query_text = uri.partition("?")
            seq_text = seq_part[len("blackbox://session/trace/"):]
            if not seq_text:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/trace/{seq} needs a step "
                    "number, e.g. blackbox://session/trace/2")
            query = parse_qs(query_text, keep_blank_values=True)
            return self._read_trace_subtree(
                msg_id, uri, seq_text,
                last=query.get("last", [None])[0],
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0],
                step_type=query.get("type", [None])[0],
                model=query.get("model", [None])[0],
                tool=query.get("tool", [None])[0])
        if (uri == "blackbox://session/diff"
                or uri.startswith("blackbox://session/diff?")):
            # A resource read takes no arguments, so the other
            # run's log path rides in the URI as a query
            # parameter: blackbox://session/diff?other_path=...
            # The --since / --until / --last window rides there
            # too, e.g. ?other_path=...&since=2026-11-24T01:00:00Z,
            # and narrows both runs before they are compared.
            query = parse_qs(urlparse(uri).query)
            other_path = query.get("other_path", [None])[0]
            if not other_path:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/diff needs an 'other_path' "
                    "query parameter: the path of the second run's "
                    "log, e.g. blackbox://session/diff"
                    "?other_path=data/run-b.jsonl")
            return self._read_diff(
                msg_id, uri, other_path,
                last=query.get("last", [None])[0],
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0])
        if uri.startswith("blackbox://session/diff/"):
            # The resource template blackbox://session/diff/
            # {other_path}: the other run's log path is the URI
            # path after the prefix, percent-decoded — an absolute
            # path keeps its leading slash, so
            # blackbox://session/diff//tmp/run-b.jsonl names
            # /tmp/run-b.jsonl. The --since / --until / --last
            # window rides in the query string after the path,
            # e.g. .../run-b.jsonl?since=2026-11-24T01:00:00Z,
            # so it is split off before the path is decoded.
            path_part, _, query_text = uri.partition("?")
            other_path = unquote(
                path_part[len("blackbox://session/diff/"):])
            if not other_path:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/diff/{other_path} needs the "
                    "other run's log path in the URI, e.g. "
                    "blackbox://session/diff/data/run-b.jsonl")
            query = parse_qs(query_text)
            return self._read_diff(
                msg_id, uri, other_path,
                last=query.get("last", [None])[0],
                since=query.get("since", [None])[0],
                until=query.get("until", [None])[0])
        if (uri == "blackbox://session/watch"
                or uri.startswith("blackbox://session/watch?")):
            # One poll of the session: the same dict the
            # blackbox_watch tool returns, through the shared
            # watch_since, so the resource, the tool and the
            # `blackbox watch` tail always agree. A resource read
            # takes no arguments, so the cursor and filters ride
            # in the query string with snake_case names, like
            # ?keep_days= on the retention resource:
            # ?after_seq= (default -1, the whole log), ?limit=
            # (1 to MAX_WATCH_RECORDS), repeatable ?type= (like
            # the repeatable --type), ?model=, ?tool=,
            # ?errors_only=true/false, ?min_tokens=, ?min_cost=
            # and the ?since= / ?until= / ?last= time window,
            # combining with AND. keep_blank_values, so an empty
            # ?type= / ?model= / ?tool= is seen and rejected, not
            # ignored; a type, model or tool the session does not
            # have yet is an empty poll, not an error, like the
            # tool. A bad cursor, limit or filter value, a bad
            # bound, a reversed window, or ?last= combined with
            # ?since= / ?until= is an INVALID_PARAMS error — the
            # resource-read analogue of the CLI watch's exit
            # code 2.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            ints = {}
            for label, default in (("after_seq", -1),
                                   ("limit", MAX_WATCH_RECORDS),
                                   ("min_tokens", None)):
                text = query.get(label, [None])[0]
                if text is None:
                    ints[label] = default
                    continue
                try:
                    ints[label] = int(text)
                except ValueError:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/watch ?%s= must be "
                        "an integer" % label)
            min_cost = None
            min_cost_text = query.get("min_cost", [None])[0]
            if min_cost_text is not None:
                try:
                    min_cost = float(min_cost_text)
                except ValueError:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/watch ?min_cost= "
                        "must be a number")
                if min_cost != min_cost or min_cost in (
                        float("inf"), float("-inf")):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/watch ?min_cost= "
                        "must be a finite number")
            errors_only_text = query.get("errors_only", [None])[0]
            if errors_only_text is None:
                errors_only = False
            elif errors_only_text in ("true", "1"):
                errors_only = True
            elif errors_only_text in ("false", "0"):
                errors_only = False
            else:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/watch ?errors_only= "
                    "must be 'true' or 'false'")
            types = query.get("type")
            if types is not None and not all(types):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/watch ?type= must not "
                    "be empty")
            model = query.get("model", [None])[0]
            tool = query.get("tool", [None])[0]
            for label, value in (("model", model), ("tool", tool)):
                if value is not None and not value:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/watch ?%s= must not "
                        "be empty" % label)
            try:
                result = watch_since(
                    load_records(self.log_path),
                    after_seq=ints["after_seq"],
                    limit=ints["limit"], types=types,
                    errors_only=errors_only, model=model, tool=tool,
                    min_tokens=ints["min_tokens"],
                    min_cost=min_cost,
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0],
                    last=query.get("last", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            text = json.dumps(result, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/metrics"
                or uri.startswith("blackbox://session/metrics?")):
            # The session's OTLP metrics export: the same dict
            # `blackbox metrics` exports and the summarize_metrics
            # prompt summarises, through the shared
            # export_otlp_metrics, so the resource, the prompt and
            # the CLI always agree. A resource read takes no
            # arguments, so ?service_name= (default SERVICE_NAME,
            # the CLI's --service-name and the prompt's
            # service_name argument) and the --since / --until /
            # --last window ride in the query string;
            # keep_blank_values, so an empty ?service_name= is
            # seen and rejected, not ignored, like the prompt's
            # empty service_name. An empty window is an empty
            # metrics list, not an error. A bad bound, a reversed
            # window, or ?last= combined with ?since= / ?until=
            # is an INVALID_PARAMS error — the resource-read
            # analogue of the CLI metrics' exit code 2.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            service_name = query.get("service_name",
                                     [SERVICE_NAME])[0]
            if not service_name:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/metrics ?service_name= "
                    "must not be empty")
            try:
                data = export_otlp_metrics(
                    self.log_path, service_name,
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = json.dumps(data, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/otel"
                or uri.startswith("blackbox://session/otel?")):
            # The session's OTLP span export: the same dict
            # `blackbox otel` exports and the summarize_otel
            # prompt summarises, through the shared export_otlp,
            # so the resource, the prompt and the CLI always
            # agree. A resource read takes no arguments, so
            # ?service_name= (default SERVICE_NAME, the CLI's
            # --service-name and the prompt's service_name
            # argument), ?causal=true (the CLI's --causal and the
            # prompt's causal argument; parents from the causal
            # trace reconstruction instead of the hash chain)
            # and the --since / --until / --last window ride in
            # the query string; keep_blank_values, so an empty
            # ?service_name= or ?causal= is seen and rejected,
            # not ignored, like the prompt's empty service_name
            # and non-boolean causal. An empty window is an
            # empty span list, not an error. A bad bound, a
            # reversed window, or ?last= combined with
            # ?since= / ?until= is an INVALID_PARAMS error —
            # the resource-read analogue of the CLI otel's
            # exit code 2.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            service_name = query.get("service_name",
                                     [SERVICE_NAME])[0]
            if not service_name:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/otel ?service_name= "
                    "must not be empty")
            causal_text = query.get("causal", [None])[0]
            if causal_text is None:
                causal = False
            elif causal_text in ("true", "1"):
                causal = True
            elif causal_text in ("false", "0"):
                causal = False
            else:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/otel ?causal= "
                    "must be 'true' or 'false'")
            try:
                data = export_otlp(
                    self.log_path, service_name, causal=causal,
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = json.dumps(data, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/tail-sample"
                or uri.startswith(
                    "blackbox://session/tail-sample?")):
            # The session's tail-sampled OTLP span export: the
            # same dict `blackbox tail-sample` exports and the
            # summarize_tail_sample prompt summarises, through
            # the shared export_tail_sampled_otlp, so the
            # resource, the prompt and the CLI always agree.
            # A resource read takes no arguments, so
            # ?service_name= (default SERVICE_NAME),
            # ?keep_rate= / ?seed= / ?slow_ms= /
            # ?max_cost_usd= (the decision parameters, seed
            # defaulting to 0 like the prompt so the choice
            # is reproducible rather than the CLI's random
            # default), ?causal=true (parents and ancestor
            # closure from the causal trace reconstruction)
            # and the --since / --until / --last window ride
            # in the query string; keep_blank_values, so an
            # empty value is seen and rejected, not ignored,
            # like the prompt's empty service_name. The
            # window narrows before the tail decision, so
            # the triggers are judged on the windowed steps
            # only; an empty window is an empty span list
            # with a zeroed decision, not an error. A
            # ?keep_rate= outside (0, 1], a ?seed= that is
            # not an integer, a decision parameter that is
            # not a finite number, a bad bound, a reversed
            # window, or ?last= combined with ?since= /
            # ?until= is an INVALID_PARAMS error — the
            # resource-read analogue of the CLI
            # tail-sample's exit code 2.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            service_name = query.get("service_name",
                                     [SERVICE_NAME])[0]
            if not service_name:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/tail-sample "
                    "?service_name= must not be empty")
            causal_text = query.get("causal", [None])[0]
            if causal_text is None:
                causal = False
            elif causal_text in ("true", "1"):
                causal = True
            elif causal_text in ("false", "0"):
                causal = False
            else:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/tail-sample ?causal= "
                    "must be 'true' or 'false'")
            seed_text = query.get("seed", ["0"])[0]
            try:
                seed = int(seed_text)
            except ValueError:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/tail-sample ?seed= "
                    "must be an integer")
            numbers = {}
            for label, default in (
                    ("keep_rate", 0.5),
                    ("slow_ms", DEFAULT_SLOW_MS),
                    ("max_cost_usd", DEFAULT_MAX_COST_USD)):
                text = query.get(label, [None])[0]
                if text is None:
                    numbers[label] = default
                    continue
                try:
                    value = float(text)
                except ValueError:
                    value = None
                if (value is None or value != value
                        or value in (float("inf"),
                                     float("-inf"))):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/tail-sample "
                        "?%s= must be a finite number" % label)
                numbers[label] = value
            try:
                data = export_tail_sampled_otlp(
                    self.log_path, service_name=service_name,
                    keep_rate=numbers["keep_rate"], seed=seed,
                    slow_ms=numbers["slow_ms"],
                    max_cost_usd=numbers["max_cost_usd"],
                    causal=causal,
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = json.dumps(data, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/anomalies"
                or uri.startswith(
                    "blackbox://session/anomalies?")):
            # The session's suspicious steps: the same findings
            # the blackbox_anomalies tool returns and the
            # summarize_anomalies prompt lists, through the
            # shared `_anomaly_findings`, so the resource, the
            # tool and the prompt always agree. A resource read
            # takes no arguments, so the --since / --until /
            # --last window rides in the query string;
            # keep_blank_values, so an empty ?since= / ?until= /
            # ?last= is seen and rejected, not ignored, like
            # the tool's bad bound. The window narrows before
            # the heuristics run, so a suspicious step outside
            # it is not in these findings; a clean session or
            # an empty window is an empty findings list, not
            # an error. A bad bound, a reversed window, or
            # ?last= combined with ?since= / ?until= is an
            # INVALID_PARAMS error — the resource-read
            # analogue of the CLI query's exit code 2.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            try:
                findings = self._anomaly_findings(
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = json.dumps(
                {"count": len(findings), "findings": findings},
                indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/sampling"
                or uri.startswith(
                    "blackbox://session/sampling?")):
            # The session's tail-sampling decision: the same
            # decision the blackbox_sampling tool returns and
            # the summarize_sampling prompt lists, through
            # the shared `session_sampling`, so the resource,
            # the tool, the prompt and `blackbox sampling`
            # always agree. A resource
            # read takes no arguments, so ?keep_rate= /
            # ?seed= / ?slow_ms= / ?max_cost_usd= (the
            # decision parameters, seed defaulting to 0 like
            # the prompt so the choice is reproducible rather
            # than the CLI's random default) and the --since /
            # --until / --last window ride in the query
            # string; keep_blank_values, so an empty value is
            # seen and rejected, not ignored, like the tool's
            # bad bound. The window narrows before the
            # decision, so the triggers are judged on the
            # windowed steps only; an empty session or window
            # is a zeroed decision, not an error, and an
            # unpriced session costs None, never a guessed
            # number. The decision describes an export only:
            # sampled-out spans are still in the log. A
            # ?keep_rate= outside (0, 1], a ?seed= that is
            # not an integer, a decision parameter that is
            # not a finite number, a bad bound, a reversed
            # window, or ?last= combined with ?since= /
            # ?until= is an INVALID_PARAMS error \u2014 the
            # resource-read analogue of the CLI
            # tail-sample's exit code 2.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            seed_text = query.get("seed", ["0"])[0]
            try:
                seed = int(seed_text)
            except ValueError:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/sampling ?seed= "
                    "must be an integer")
            numbers = {}
            for label, default in (
                    ("keep_rate", 0.5),
                    ("slow_ms", DEFAULT_SLOW_MS),
                    ("max_cost_usd", DEFAULT_MAX_COST_USD)):
                text = query.get(label, [None])[0]
                if text is None:
                    numbers[label] = default
                    continue
                try:
                    value = float(text)
                except ValueError:
                    value = None
                if (value is None or value != value
                        or value in (float("inf"),
                                     float("-inf"))):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/sampling "
                        "?%s= must be a finite number" % label)
                numbers[label] = value
            try:
                summary = self._sampling_summary(
                    last=query.get("last", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0],
                    keep_rate=numbers["keep_rate"], seed=seed,
                    slow_ms=numbers["slow_ms"],
                    max_cost_usd=numbers["max_cost_usd"])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = json.dumps(summary, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/query"
                or uri.startswith(
                    "blackbox://session/query?")):
            # The steps matching a query: the same dict the
            # blackbox_query tool returns and the
            # summarize_query prompt lists, through the shared
            # `_query_summary`, so the resource, the tool and
            # the prompt always agree. A resource read takes no
            # arguments, so the filters ride in the query
            # string with snake_case names, like ?keep_days= on
            # the retention resource: repeatable ?type= (like
            # the repeatable --type), ?model=, ?tool=,
            # ?errors_only=true/false, ?count_only=true/false
            # (only the match count, like `blackbox query
            # --count`), ?min_tokens=, ?min_cost= and the
            # ?since= / ?until= / ?last=
            # time window, combining with AND;
            # keep_blank_values, so an empty ?type= / ?model= /
            # ?tool= is seen and rejected, not ignored. The
            # summary is excluded unless ?type= lists summary,
            # an unpriced call never matches ?min_cost= and
            # costs None, never a guessed number, and a type,
            # model or tool the session does not have is an
            # empty match, not an error, like the tool and the
            # prompt. An empty filter, an ?errors_only= /
            # ?count_only= that is not true/false, a
            # ?min_tokens= that is not an
            # integer, a ?min_cost= that is not a finite
            # number, a bad bound, a reversed window, or
            # ?last= combined with ?since= / ?until= is an
            # INVALID_PARAMS error — the resource-read analogue
            # of the CLI query's exit code 2.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            min_tokens = None
            min_tokens_text = query.get("min_tokens", [None])[0]
            if min_tokens_text is not None:
                try:
                    min_tokens = int(min_tokens_text)
                except ValueError:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/query "
                        "?min_tokens= must be an integer")
            min_cost = None
            min_cost_text = query.get("min_cost", [None])[0]
            if min_cost_text is not None:
                try:
                    min_cost = float(min_cost_text)
                except ValueError:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/query ?min_cost= "
                        "must be a number")
                if min_cost != min_cost or min_cost in (
                        float("inf"), float("-inf")):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/query ?min_cost= "
                        "must be a finite number")
            errors_only_text = query.get("errors_only", [None])[0]
            if errors_only_text is None:
                errors_only = False
            elif errors_only_text in ("true", "1"):
                errors_only = True
            elif errors_only_text in ("false", "0"):
                errors_only = False
            else:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/query ?errors_only= "
                    "must be 'true' or 'false'")
            count_only_text = query.get("count_only", [None])[0]
            if count_only_text is None:
                count_only = False
            elif count_only_text in ("true", "1"):
                count_only = True
            elif count_only_text in ("false", "0"):
                count_only = False
            else:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/query ?count_only= "
                    "must be 'true' or 'false'")
            types = query.get("type")
            if types is not None and not all(types):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/query ?type= must not "
                    "be empty")
            model = query.get("model", [None])[0]
            tool = query.get("tool", [None])[0]
            for label, value in (("model", model),
                                 ("tool", tool)):
                if value is not None and not value:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "blackbox://session/query ?%s= must "
                        "not be empty" % label)
            try:
                summary = self._query_summary(
                    types=types, model=model, tool=tool,
                    min_tokens=min_tokens, min_cost=min_cost,
                    errors_only=errors_only,
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0],
                    last=query.get("last", [None])[0],
                    count_only=count_only)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = json.dumps(summary, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/verify"
                or uri.startswith(
                    "blackbox://session/verify?")):
            # The session's hash-chain verification: the same
            # shared `verify` result the blackbox_verify tool
            # reports and the summarize_verify prompt lists, so
            # the resource, the tool and the prompt always
            # agree. It takes no query parameters — the whole
            # log is verified, like the tool and the prompt —
            # so any parameter (a ?since= / ?until= / ?last=
            # window included) is an INVALID_PARAMS error, the
            # resource-read analogue of the prompt's
            # takes-no-arguments error, not a narrowed check;
            # keep_blank_values, so an empty ?since= is seen
            # and rejected, not ignored. A tampered or torn
            # log is a FAIL result (ok false, first_bad_seq
            # set), not a resource error, like the prompt, and
            # an empty log verifies with zero records. Works
            # on `.jsonl` logs and `.db` stores, read-only.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            if query:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "blackbox://session/verify takes no query "
                    "parameters: the whole log is verified, "
                    "like blackbox_verify")
            result = verify(self.log_path)
            text = json.dumps(result, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        if (uri == "blackbox://session/analyze"
                or uri.startswith(
                    "blackbox://session/analyze?")):
            # The session's analysis bundle: the same bundle
            # the blackbox_analyze tool returns and the
            # analyze_session prompt formats, through the
            # shared `_analyze_summary`, so the resource, the
            # tool and the prompt always agree. A resource
            # read takes no arguments, so ?focus= and the
            # --since / --until / --last window ride in the
            # query string; keep_blank_values, so an empty
            # ?since= / ?until= / ?last= is seen and
            # rejected, not ignored, like the tool's bad
            # bound, while an empty ?focus= is no focus, like
            # the tool and the prompt. The window narrows
            # the transcript only; the verification still
            # covers the whole log. An empty window is an
            # empty transcript, not an error, and it calls
            # no model. A bad bound, a reversed window, or
            # ?last= combined with ?since= / ?until= is an
            # INVALID_PARAMS error — the resource-read
            # analogue of the CLI replay's exit code 2.
            # Works on `.jsonl` logs and `.db` stores,
            # read-only.
            query = parse_qs(urlparse(uri).query,
                             keep_blank_values=True)
            try:
                summary = self._analyze_summary(
                    focus=query.get("focus", [None])[0],
                    since=query.get("since", [None])[0],
                    until=query.get("until", [None])[0],
                    last=query.get("last", [None])[0])
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = json.dumps(summary, indent=2, sort_keys=True)
            return _result(msg_id, {"contents": [
                {"uri": uri, "mimeType": "application/json",
                 "text": text}]})
        return _error(msg_id, INVALID_PARAMS,
                      "unknown resource: %r" % (uri,))

    def _prompts_get(self, msg_id, params):
        name = params.get("name")
        arguments = params.get("arguments") or {}
        if not isinstance(arguments, dict):
            return _error(msg_id, INVALID_PARAMS,
                          "arguments must be an object")
        description = next((p["description"] for p in PROMPTS
                            if p["name"] == name), None)
        if description is None:
            return _error(msg_id, INVALID_PARAMS,
                          "unknown prompt: %r" % (name,))
        if name == "summarize_costs":
            model = arguments.get("model")
            tool = arguments.get("tool")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_costs %r must be a string" % flag)
            if model is not None and (not isinstance(model, str)
                                     or not model):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_costs 'model' must be a non-empty "
                    "string")
            if tool is not None and (not isinstance(tool, str)
                                     or not tool):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_costs 'tool' must be a non-empty "
                    "string")
            if model is not None and tool is not None:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_costs 'model' and 'tool' cannot be "
                    "combined, like `blackbox costs --model` and "
                    "`--tool`")
            window = ""
            if model is not None:
                window += ("\n\nThis summary covers only model %s — "
                           "the same model slice `blackbox costs "
                           "--model` prints — so spend by other "
                           "models is not counted. The transcript "
                           "below is that model's steps; the summary "
                           "line at its end still totals the whole "
                           "log." % model)
            if tool is not None:
                window += ("\n\nThis summary covers only tool %s — "
                           "the same tool slice `blackbox costs "
                           "--tool` prints, charging the model "
                           "call that invoked it in full — so "
                           "spend attributed to other tools is "
                           "not counted. The transcript below is "
                           "that tool's steps; the summary line "
                           "at its end still totals the whole "
                           "log." % tool)
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window += ("\n\nThis summary covers only the steps in "
                           "the window (%s) — the same window "
                           "`blackbox costs` takes — so spend outside "
                           "the window is not counted. The transcript "
                           "below is the window's steps; the summary "
                           "line at its end still totals the whole "
                           "log." % ", ".join(parts))
            try:
                costs = self._cost_lines(last=last, since=since,
                                         until=until, model=model,
                                         tool=tool)
                transcript = self._transcript(last=last, since=since,
                                              until=until, model=model,
                                              tool=tool)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            text = SUMMARIZE_COSTS_PROMPT.format(
                window=window, costs=costs, transcript=transcript)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text", "text": text}}],
            })
        if name == "summarize_anomalies":
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_anomalies %r must be a string" % flag)
            window = ""
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window = ("\n\nThis summary covers only the steps in "
                          "the window (%s) — the same window "
                          "`blackbox query` takes — so suspicious "
                          "steps outside the window are not in these "
                          "findings. The transcript below is the "
                          "window's steps; the summary line at its "
                          "end still totals the whole log."
                          % ", ".join(parts))
            try:
                anomalies = self._anomaly_lines(last=last, since=since,
                                                until=until)
                transcript = self._transcript(last=last, since=since,
                                              until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_ANOMALIES_PROMPT.format(
                window=window, anomalies=anomalies,
                transcript=transcript)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text", "text": text}}],
            })
        if name == "summarize_sampling":
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_sampling %r must be a string" % flag)
            keep_rate = arguments.get("keep_rate", 0.5)
            seed = arguments.get("seed", 0)
            slow_ms = arguments.get("slow_ms", DEFAULT_SLOW_MS)
            max_cost_usd = arguments.get("max_cost_usd",
                                         DEFAULT_MAX_COST_USD)
            if isinstance(seed, bool) or not isinstance(seed, int):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_sampling 'seed' "
                              "must be an integer")
            for flag, value in (("keep_rate", keep_rate),
                                ("slow_ms", slow_ms),
                                ("max_cost_usd", max_cost_usd)):
                if (isinstance(value, bool)
                        or not isinstance(value, (int, float))
                        or value != value
                        or value in (float("inf"),
                                     float("-inf"))):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_sampling %r must be a "
                        "finite number" % flag)
            if not 0 < keep_rate <= 1:
                # Checked here too, not only in
                # tail_sample_records, so an empty session
                # (which never reaches the decision) still
                # rejects it, like summarize_tail_sample.
                return _error(msg_id, INVALID_PARAMS,
                              "keep_rate must be in (0, 1]")
            # Name every effective parameter, like
            # summarize_tail_sample: a quoted summary must say
            # which decision it summarises.
            window = ("\n\nTail decision parameters: "
                      "keep_rate %s, seed %s, slow_ms %s, "
                      "max_cost_usd %s — the same parameters "
                      "`blackbox tail-sample --keep-rate / "
                      "--seed / --slow-ms / --max-cost-usd` "
                      "takes."
                      % (keep_rate, seed, slow_ms, max_cost_usd))
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window += ("\n\nThis summary covers only the steps in "
                          "the window (%s) — the same window "
                          "`blackbox tail-sample` takes — so sampling "
                          "decisions outside the window are not in "
                          "this summary. The transcript below is the "
                          "window's steps; the summary line at its "
                          "end still totals the whole log."
                          % ", ".join(parts))
            try:
                sampling = self._sampling_lines(
                    last=last, since=since, until=until,
                    keep_rate=keep_rate, seed=seed,
                    slow_ms=slow_ms, max_cost_usd=max_cost_usd)
                transcript = self._transcript(last=last, since=since,
                                              until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_SAMPLING_PROMPT.format(
                window=window, sampling=sampling,
                transcript=transcript)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text", "text": text}}],
            })
        if name == "summarize_trace":
            step_type = arguments.get("type")
            model = arguments.get("model")
            tool = arguments.get("tool")
            seq = arguments.get("seq")
            if seq is not None and (isinstance(seq, bool)
                                    or not isinstance(seq, int)):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_trace 'seq' must be an "
                              "integer")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_trace %r must be a string" % flag)
            filters = [(kind, name) for kind, name in
                       (("type", step_type), ("model", model),
                        ("tool", tool)) if name is not None]
            for kind, name in filters:
                if not isinstance(name, str) or not name:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_trace %r must be a non-empty "
                        "string" % kind)
            if len(filters) > 1:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_trace 'type', 'model' and 'tool' "
                    "cannot be combined, like the trace "
                    "resource's ?type= / ?model= / ?tool= filters")
            window = ""
            if step_type is not None:
                window += ("\n\nThis summary covers only %s steps "
                           "— the same type slice the trace "
                           "resource's ?type= filter returns — so "
                           "steps of other types are not in this "
                           "trace and the links are rebuilt among "
                           "the kept steps. The transcript below "
                           "is that type's steps; the summary "
                           "line at its end still totals the "
                           "whole log." % step_type)
            if model is not None:
                window += ("\n\nThis summary covers only model %s "
                           "— the same model slice the trace "
                           "resource's ?model= filter returns — "
                           "so other models' steps are not in "
                           "this trace and the links are rebuilt "
                           "among the kept steps. The transcript "
                           "below is that model's steps; the "
                           "summary line at its end still totals "
                           "the whole log." % model)
            if tool is not None:
                window += ("\n\nThis summary covers only tool %s "
                           "— the same tool slice the trace "
                           "resource's ?tool= filter returns — "
                           "so other tools' steps are not in "
                           "this trace and the links are rebuilt "
                           "among the kept steps. The transcript "
                           "below is that tool's steps; the "
                           "summary line at its end still totals "
                           "the whole log." % tool)
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window += ("\n\nThis summary covers only the steps in "
                           "the window (%s) — the same window "
                           "`blackbox trace` takes — so steps outside "
                           "the window are not in this trace. The "
                           "transcript below is the window's steps; "
                           "the summary line at its end still totals "
                           "the whole log."
                           % ", ".join(parts))
            if seq is not None:
                window += ("\n\nThis summary covers only the "
                           "subtree rooted at step %d — the same "
                           "subtree `blackbox trace --seq %d` "
                           "prints — read after any slice and "
                           "window above, so steps outside that "
                           "subtree are not in this trace. The "
                           "transcript below is that subtree's "
                           "steps; the summary line at its end "
                           "still totals the whole log."
                           % (seq, seq))
            try:
                if filters:
                    # The name is checked against the whole
                    # session before the window, like the trace
                    # resource, so a window that drops every
                    # matching step still leaves a known name
                    # with the empty trace; the summary record
                    # is not a step, so its type and its
                    # session model do not count.
                    kind, name = filters[0]
                    known = any(
                        record.get("type") != "summary"
                        for record in filter_trace_records(
                            load_records(self.log_path), kind, name))
                    if not known:
                        raise ValueError(
                            "no %s %r in this session" % (kind, name))
                trace = self._trace_lines(last=last, since=since,
                                          until=until,
                                          step_type=step_type,
                                          model=model, tool=tool,
                                          seq=seq)
                transcript = self._transcript(
                    last=last, since=since, until=until,
                    trace_filter=filters[0] if filters else None,
                    trace_seq=seq)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_TRACE_PROMPT.format(
                window=window, trace=trace,
                transcript=transcript)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text", "text": text}}],
            })
        if name == "summarize_diff":
            other_path = arguments.get("other_path")
            if (not isinstance(other_path, str) or not other_path):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_diff needs an 'other_path' argument: "
                    "the path of the second run's log")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_diff %r must be a string" % flag)
            window = ""
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window = ("\n\nThis summary covers only the steps in "
                          "the window (%s) — the same window "
                          "`blackbox diff` takes — so steps outside "
                          "the window are not in this diff. The "
                          "transcripts below are the window's steps; "
                          "the summary line at each transcript's end "
                          "still totals the whole log."
                          % ", ".join(parts))
            try:
                transcript_a = self._transcript(last=last, since=since,
                                                until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            try:
                diff_text = self._diff_lines(other_path, last=last,
                                             since=since, until=until)
                other_transcript = "\n".join(
                    format_record(r)
                    for r in _window_records(load_records(other_path),
                                             last=last, since=since,
                                             until=until))
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read run B (%s): %s"
                              % (other_path, exc))
            text = SUMMARIZE_DIFF_PROMPT.format(
                window=window, diff=diff_text,
                transcript_a=transcript_a,
                transcript_b=other_transcript)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text", "text": text}}],
            })
        if name == "summarize_retention":
            projection = arguments.get("projection")
            if projection is not None and projection not in (
                    "keep-days", "keep-n"):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_retention 'projection' "
                              "must be 'keep-days' or 'keep-n', "
                              "got %r" % (projection,))
            keep_days = arguments.get("keep_days", 30)
            keep_n = arguments.get("keep_n", 1000)
            for label, value in (("keep_days", keep_days),
                                 ("keep_n", keep_n)):
                if (not isinstance(value, int) or isinstance(value, bool)
                        or value < 0):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "%s must be a non-negative integer" % label)
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_retention %r must be a string"
                        % flag)
            window = ""
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                if projection is not None:
                    window = ("\n\nThis summary covers only the "
                              "steps in the window (%s) — the same "
                              "window `blackbox replay` takes. The "
                              "retention projection still "
                              "describes the whole log, not just "
                              "the window: it is a dry run of "
                              "`blackbox compact` on the log "
                              "itself. The transcript below is the "
                              "window's steps; the summary line at "
                              "its end still totals the whole log."
                              % ", ".join(parts))
                else:
                    window = ("\n\nThis summary covers only the "
                              "steps in the window (%s) — the same "
                              "window `blackbox replay` takes — so "
                              "steps outside the window are not in "
                              "the \"Log in window\" line. The "
                              "checkpoint line and the retention "
                              "projections still describe the "
                              "whole log, not just the window: the "
                              "projections are dry runs of "
                              "`blackbox compact` on the log "
                              "itself. The transcript below is the "
                              "window's steps; the summary line at "
                              "its end still totals the whole log."
                              % ", ".join(parts))
            try:
                retention = self._retention_lines(
                    keep_days=keep_days, keep_n=keep_n,
                    last=last, since=since, until=until,
                    projection=projection)
                transcript = self._transcript(last=last, since=since,
                                              until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            if projection is None:
                scope = ("how much history is still in the log, "
                         "what earlier compactions already "
                         "removed (and what the checkpoint "
                         "certifies about them), and")
                projection_note = (
                    "what the default retention rules would "
                    "remove next. The projections below are dry "
                    "runs of `blackbox compact --keep-days %d` "
                    "and `blackbox compact --keep-n %d` — "
                    "nothing has been removed by asking for "
                    "this prompt." % (keep_days, keep_n))
            else:
                limit = (keep_days if projection == "keep-days"
                         else keep_n)
                scope = ("only one retention rule's dry-run "
                         "projection —")
                projection_note = (
                    "what the `--%s %d` retention rule would "
                    "remove next. The projection below is a dry "
                    "run of `blackbox compact --%s %d` only, "
                    "the same slice the `blackbox_retention` "
                    "tool's 'projection' argument returns and "
                    "`blackbox retention --projection %s` "
                    "prints — the other rule's projection is "
                    "not included, and nothing has been "
                    "removed by asking for this prompt."
                    % (projection, limit, projection, limit,
                       projection))
            text = SUMMARIZE_RETENTION_PROMPT.format(
                scope=scope, projection_note=projection_note,
                window=window, retention=retention,
                transcript=transcript)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text", "text": text}}],
            })
        if name == "summarize_aggregates":
            model = arguments.get("model")
            tool = arguments.get("tool")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_aggregates %r must be a string" % flag)
            if model is not None and (not isinstance(model, str)
                                     or not model):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_aggregates 'model' must be a "
                    "non-empty string")
            if tool is not None and (not isinstance(tool, str)
                                     or not tool):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_aggregates 'tool' must be a "
                    "non-empty string")
            if model is not None and tool is not None:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_aggregates 'model' and 'tool' cannot "
                    "be combined, like the `blackbox_aggregates` "
                    "tool's 'model' and 'tool' arguments")
            window = ""
            if model is not None:
                window += ("\n\nThis summary covers only model %s "
                           "— the same model slice the "
                           "`blackbox_aggregates` tool's 'model' "
                           "argument returns — so totals for other "
                           "models are not counted. The transcript "
                           "below is that model's steps; the summary "
                           "line at its end still totals the whole "
                           "log." % model)
            if tool is not None:
                window += ("\n\nThis summary covers only tool %s "
                           "— the same tool slice the "
                           "`blackbox_aggregates` tool's 'tool' "
                           "argument returns, charging the model "
                           "call that invoked it in full — so "
                           "totals attributed to other tools are "
                           "not counted. The transcript below is "
                           "that tool's steps; the summary line "
                           "at its end still totals the whole "
                           "log." % tool)
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window += ("\n\nThis summary covers only the steps in "
                          "the window (%s) — the same window "
                          "`blackbox aggregates` takes — so steps "
                          "outside the window are not in these totals. "
                          "The transcript below is the window's steps; "
                          "the summary line at its end still totals "
                          "the whole log, and the compacted-away and "
                          "sampled-out counts still describe the whole "
                          "log, not just the window."
                          % ", ".join(parts))
            try:
                aggregates = self._aggregates_lines(
                    last=last, since=since, until=until,
                    model=model, tool=tool)
                transcript = self._transcript(last=last, since=since,
                                              until=until,
                                              model=model, tool=tool)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_AGGREGATES_PROMPT.format(
                window=window, aggregates=aggregates,
                transcript=transcript)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text", "text": text}}],
            })
        if name == "summarize_errors":
            limit = arguments.get("limit", 10)
            if (not isinstance(limit, int) or isinstance(limit, bool)
                    or limit < 1):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "limit must be a positive integer")
            step_type = arguments.get("type")
            tool = arguments.get("tool")
            model = arguments.get("model")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_errors %r must be a string" % flag)
            filters = [(kind, name) for kind, name in
                       (("type", step_type), ("tool", tool),
                        ("model", model)) if name is not None]
            for kind, name in filters:
                if not isinstance(name, str) or not name:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_errors %r must be a non-empty "
                        "string" % kind)
            if len(filters) > 1:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_errors 'type', 'tool' and 'model' "
                    "cannot be combined")
            window = ""
            if step_type is not None:
                window += ("\n\nThis summary covers only %s steps "
                           "— the same type slice `blackbox errors "
                           "--type` prints — so error steps of "
                           "other types are not in these groups. "
                           "The transcript below is that type's "
                           "steps; the summary line at its end "
                           "still totals the whole log." % step_type)
            if tool is not None:
                window += ("\n\nThis summary covers only tool %s "
                           "— the same tool slice `blackbox errors "
                           "--tool` prints — so error steps for "
                           "other tools are not in these groups. "
                           "The transcript below is that tool's "
                           "steps; the summary line at its end "
                           "still totals the whole log." % tool)
            if model is not None:
                window += ("\n\nThis summary covers only model %s "
                           "— the same model slice `blackbox "
                           "errors --model` prints — so error "
                           "steps for other models are not in "
                           "these groups. The transcript below is "
                           "that model's steps; the summary line "
                           "at its end still totals the whole log."
                           % model)
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window += ("\n\nThis summary covers only the steps in "
                           "the window (%s) — the same window "
                           "`blackbox query --errors-only` takes — so "
                           "steps outside the window are not in these "
                           "groups. The transcript below is the "
                           "window's steps; the summary line at its "
                           "end still totals the whole log."
                           % ", ".join(parts))
            try:
                if filters:
                    kind, name = filters[0]
                    records = load_records(self.log_path)
                    if kind == "type":
                        known = any(
                            record.get("type") != "summary"
                            and record.get("type") == name
                            for record in records)
                    else:
                        known = any(
                            record.get("type") != "summary"
                            and str((record.get("payload") or {})
                                    .get(kind, "") or "") == name
                            for record in records)
                    if not known:
                        raise ValueError(
                            "no %s %r in this session" % (kind, name))
                errors = self._error_lines(limit=limit, last=last,
                                           since=since, until=until,
                                           step_type=step_type,
                                           tool=tool, model=model)
                transcript = self._transcript(last=last, since=since,
                                              until=until,
                                              step_type=step_type,
                                              tool=tool, model=model)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_ERRORS_PROMPT.format(
                limit=limit, errors=errors, window=window,
                transcript=transcript)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text", "text": text}}],
            })
        if name == "summarize_watch":
            after_seq = arguments.get("after_seq", -1)
            if (isinstance(after_seq, bool)
                    or not isinstance(after_seq, int)
                    or after_seq < -1):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_watch 'after_seq' must be an "
                    "integer of -1 or more")
            limit = arguments.get("limit", MAX_WATCH_RECORDS)
            if (isinstance(limit, bool)
                    or not isinstance(limit, int)
                    or not 1 <= limit <= MAX_WATCH_RECORDS):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_watch 'limit' must be an integer "
                    "from 1 to %d" % MAX_WATCH_RECORDS)
            types = arguments.get("type")
            if isinstance(types, str):
                types = [types] if types else None
                if types is None:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_watch 'type' must be a "
                        "non-empty string or list of strings")
            elif types is not None and (
                    not isinstance(types, list) or not types
                    or not all(isinstance(t, str) and t
                               for t in types)):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_watch 'type' must be a non-empty "
                    "string or list of strings")
            model = arguments.get("model")
            tool = arguments.get("tool")
            for flag, value in (("model", model), ("tool", tool)):
                if value is not None and (not isinstance(value, str)
                                          or not value):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_watch %r must be a non-empty "
                        "string" % flag)
            errors_only = arguments.get("errors_only", False)
            if not isinstance(errors_only, bool):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_watch 'errors_only' must be a "
                    "boolean")
            min_tokens = arguments.get("min_tokens")
            if min_tokens is not None and (
                    isinstance(min_tokens, bool)
                    or not isinstance(min_tokens, int)):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_watch 'min_tokens' must be an "
                    "integer")
            min_cost = arguments.get("min_cost")
            if min_cost is not None and (
                    isinstance(min_cost, bool)
                    or not isinstance(min_cost, (int, float))
                    or min_cost != min_cost
                    or min_cost in (float("inf"), float("-inf"))):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_watch 'min_cost' must be a finite "
                    "number")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_watch %r must be a string" % flag)
            scope = ("\n\nThis summary covers only one poll: the "
                     "records after seq %d, at most %d of them — "
                     "the same poll the blackbox_watch tool "
                     "returns — so records at or before the "
                     "cursor are not in it."
                     % (after_seq, limit))
            filters = []
            if types is not None:
                filters.append("type %s" % ", ".join(types))
            if model is not None:
                filters.append("model %s" % model)
            if tool is not None:
                filters.append("tool %s" % tool)
            if errors_only:
                filters.append("errors only")
            if min_tokens is not None:
                filters.append("at least %d tokens" % min_tokens)
            if min_cost is not None:
                filters.append("at least $%s cost"
                               % _usd(min_cost))
            if filters:
                scope += (" Only records passing the filters (%s) "
                          "are in the poll, combining with AND, "
                          "like `blackbox watch`; the cursor "
                          "still advances past the filtered-out "
                          "tail." % ", ".join(filters))
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                scope += (" Only the steps in the window (%s) are "
                          "in the poll — the same window "
                          "`blackbox watch` takes."
                          % ", ".join(parts))
            try:
                poll = self._watch_lines(
                    after_seq=after_seq, limit=limit, types=types,
                    errors_only=errors_only, model=model, tool=tool,
                    min_tokens=min_tokens, min_cost=min_cost,
                    since=since, until=until, last=last)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_WATCH_PROMPT.format(scope=scope,
                                                 poll=poll)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_query":
            types = arguments.get("type")
            if isinstance(types, str):
                types = [types] if types else None
                if types is None:
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_query 'type' must be a "
                        "non-empty string or list of strings")
            elif types is not None and (
                    not isinstance(types, list) or not types
                    or not all(isinstance(t, str) and t
                               for t in types)):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_query 'type' must be a non-empty "
                    "string or list of strings")
            model = arguments.get("model")
            tool = arguments.get("tool")
            for flag, value in (("model", model), ("tool", tool)):
                if value is not None and (not isinstance(value, str)
                                          or not value):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_query %r must be a non-empty "
                        "string" % flag)
            errors_only = arguments.get("errors_only", False)
            if not isinstance(errors_only, bool):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_query 'errors_only' must be a "
                    "boolean")
            count_only = arguments.get("count_only", False)
            if not isinstance(count_only, bool):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_query 'count_only' must be a "
                    "boolean")
            min_tokens = arguments.get("min_tokens")
            if min_tokens is not None and (
                    isinstance(min_tokens, bool)
                    or not isinstance(min_tokens, int)):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_query 'min_tokens' must be an "
                    "integer")
            min_cost = arguments.get("min_cost")
            if min_cost is not None and (
                    isinstance(min_cost, bool)
                    or not isinstance(min_cost, (int, float))
                    or min_cost != min_cost
                    or min_cost in (float("inf"), float("-inf"))):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_query 'min_cost' must be a finite "
                    "number")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_query %r must be a string" % flag)
            scope = ("\n\nThis summary covers only the steps "
                     "matching the query — the same filter the "
                     "blackbox_query tool returns — so steps "
                     "the filter dropped are not in it.")
            if count_only:
                scope += (" Only the match count is listed, "
                          "like `blackbox query --count`, not "
                          "the matching steps themselves.")
            filters = []
            if types is not None:
                filters.append("type %s" % ", ".join(types))
            if model is not None:
                filters.append("model %s" % model)
            if tool is not None:
                filters.append("tool %s" % tool)
            if errors_only:
                filters.append("errors only")
            if min_tokens is not None:
                filters.append("at least %d tokens" % min_tokens)
            if min_cost is not None:
                filters.append("at least $%s cost"
                               % _usd(min_cost))
            if filters:
                scope += (" Only steps passing the filters (%s) "
                          "are summarised, combining with AND, "
                          "like `blackbox query`."
                          % ", ".join(filters))
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                scope += (" Only the steps in the window (%s) "
                          "are summarised — the same window "
                          "`blackbox query` takes."
                          % ", ".join(parts))
            try:
                matches = self._query_lines(
                    types=types, errors_only=errors_only,
                    model=model, tool=tool,
                    min_tokens=min_tokens, min_cost=min_cost,
                    since=since, until=until, last=last,
                    count_only=count_only)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_QUERY_PROMPT.format(scope=scope,
                                                 matches=matches)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_verify":
            if arguments:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_verify takes no arguments: the "
                    "whole log is verified, like blackbox_verify")
            result = verify(self.log_path)
            if result["ok"]:
                headline = ("OK: %d records, hash chain intact"
                            % result["records"])
                if result.get("compacted"):
                    headline += (
                        " (compacted log: %d records removed, "
                        "checkpoint %s)"
                        % (result["compacted"],
                           result["checkpoint_hash"][:12]))
            else:
                headline = "FAIL: %s" % result["error"]
            verification = headline + "\n" + json.dumps(
                result, indent=2, sort_keys=True)
            text = SUMMARIZE_VERIFY_PROMPT.format(
                verification=verification)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_replay":
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_replay %r must be a string" % flag)
            window = ""
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window = ("\n\nThis summary covers only the steps in "
                          "the window (%s) — the same window "
                          "`blackbox replay` takes — so steps "
                          "outside the window are not in the "
                          "transcript below; the summary line at "
                          "its end still totals the whole log."
                          % ", ".join(parts))
            try:
                transcript = self._transcript(last=last, since=since,
                                              until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            text = SUMMARIZE_REPLAY_PROMPT.format(
                window=window, transcript=transcript)
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_span":
            seq = arguments.get("seq")
            if (seq is None or isinstance(seq, bool)
                    or not isinstance(seq, int)):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_span needs an integer "
                              "'seq'")
            before = arguments.get("before", 0)
            after = arguments.get("after", 0)
            for flag, value in (("before", before),
                                ("after", after)):
                if (isinstance(value, bool)
                        or not isinstance(value, int)
                        or value < 0):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_span %r must be a "
                        "non-negative integer" % flag)
            if before + after + 1 > MAX_SPAN_WINDOW:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_span window is at most %d steps "
                    "(before + after + 1)" % MAX_SPAN_WINDOW)
            filters = [(kind, arguments.get(kind))
                       for kind in ("type", "model", "tool")
                       if arguments.get(kind) is not None]
            for kind, filter_name in filters:
                if not isinstance(filter_name, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_span %r must be a string" % kind)
            if len(filters) > 1:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_span 'type', 'model' and 'tool' "
                    "cannot be combined")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_span %r must be a string" % flag)
            causal = arguments.get("causal", False)
            if not isinstance(causal, bool):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_span 'causal' must be a "
                              "boolean")
            scope = ("\n\nThis summary covers step %d" % seq)
            if before or after:
                scope += (" with %d step(s) before and %d after "
                          "it" % (before, after))
            scope += (" — the same window the blackbox_span "
                      "tool returns.")
            if filters:
                kind, filter_name = filters[0]
                scope += (" Only %s %s steps are in the window "
                          "(exact match, checked against the "
                          "whole session before any time "
                          "window), so before / after count "
                          "neighbours in that slice and total "
                          "is the slice's step count; each "
                          "span is still built from the whole "
                          "windowed session."
                          % (kind, filter_name))
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                scope += (" Only the steps in the window (%s) "
                          "are summarised — the same window "
                          "`blackbox span` takes — so a step "
                          "the window dropped is not in the "
                          "session." % ", ".join(parts))
            if causal:
                scope += (" Parents are causal: each span's "
                          "parentSpanId comes from the causal "
                          "trace reconstruction, not the hash "
                          "chain.")
            filter_kwargs = {kind: filter_name
                             for kind, filter_name in filters}
            try:
                window = span_window(
                    load_records(self.log_path), seq,
                    before=before, after=after,
                    last=last, since=since, until=until,
                    causal=causal, **filter_kwargs)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_SPAN_PROMPT.format(
                scope=scope,
                spans=json.dumps(window, indent=2, sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_show":
            seq = arguments.get("seq")
            if (seq is None or isinstance(seq, bool)
                    or not isinstance(seq, int)):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_show needs an integer "
                              "'seq'")
            before = arguments.get("before", 0)
            after = arguments.get("after", 0)
            for flag, value in (("before", before),
                                ("after", after)):
                if (isinstance(value, bool)
                        or not isinstance(value, int)
                        or value < 0):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_show %r must be a "
                        "non-negative integer" % flag)
            if before + after + 1 > MAX_SHOW_WINDOW:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_show window is at most %d records "
                    "(before + after + 1)" % MAX_SHOW_WINDOW)
            filters = [(kind, arguments.get(kind))
                       for kind in ("type", "model", "tool")
                       if arguments.get(kind) is not None]
            for kind, filter_name in filters:
                if not isinstance(filter_name, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_show %r must be a string" % kind)
            if len(filters) > 1:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_show 'type', 'model' and 'tool' "
                    "cannot be combined")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_show %r must be a string" % flag)
            scope = ("\n\nThis summary covers record %d" % seq)
            if before or after:
                scope += (" with %d record(s) before and %d after "
                          "it" % (before, after))
            scope += (" — the same window the blackbox_show "
                      "tool returns.")
            if filters:
                kind, filter_name = filters[0]
                scope += (" Only %s %s steps are in the window "
                          "(exact match, checked against the "
                          "whole session before any time "
                          "window), so before / after count "
                          "neighbours in that slice, total is "
                          "the slice's step count, and the "
                          "summary and checkpoint records are "
                          "never served; each record is still "
                          "the unfiltered raw record."
                          % (kind, filter_name))
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                scope += (" Only the steps in the window (%s) "
                          "are summarised — the same window "
                          "`blackbox show` takes — so a step "
                          "the window dropped is not in the "
                          "session; unfiltered, the summary "
                          "and checkpoint records are kept "
                          "untouched, since they describe the "
                          "whole log." % ", ".join(parts))
            filter_kwargs = {kind: filter_name
                             for kind, filter_name in filters}
            try:
                window = show_window(
                    load_records(self.log_path), seq,
                    before=before, after=after,
                    last=last, since=since, until=until,
                    **filter_kwargs)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_SHOW_PROMPT.format(
                scope=scope,
                records=json.dumps(window, indent=2,
                                   sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_transcript":
            seq = arguments.get("seq")
            if (seq is None or isinstance(seq, bool)
                    or not isinstance(seq, int)):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_transcript needs an "
                              "integer 'seq'")
            before = arguments.get("before", 0)
            after = arguments.get("after", 0)
            for flag, value in (("before", before),
                                ("after", after)):
                if (isinstance(value, bool)
                        or not isinstance(value, int)
                        or value < 0):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_transcript %r must be a "
                        "non-negative integer" % flag)
            if before + after + 1 > MAX_TRANSCRIPT_WINDOW:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_transcript window is at most %d "
                    "steps (before + after + 1)"
                    % MAX_TRANSCRIPT_WINDOW)
            filters = [(kind, arguments.get(kind))
                       for kind in ("type", "model", "tool")
                       if arguments.get(kind) is not None]
            for kind, filter_name in filters:
                if not isinstance(filter_name, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_transcript %r must be a "
                        "string" % kind)
            if len(filters) > 1:
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_transcript 'type', 'model' and "
                    "'tool' cannot be combined")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_transcript %r must be a "
                        "string" % flag)
            scope = ("\n\nThis summary covers step %d" % seq)
            if before or after:
                scope += (" with %d line(s) before and %d after "
                          "it" % (before, after))
            scope += (" — the same window the "
                      "blackbox_transcript tool returns.")
            if filters:
                kind, filter_name = filters[0]
                scope += (" Only %s %s steps are in the window "
                          "(exact match, checked against the "
                          "whole session before any time "
                          "window), so before / after count "
                          "neighbours in that slice, total is "
                          "the slice's step count, and the "
                          "summary and checkpoint records are "
                          "never served; each line is still "
                          "the unfiltered transcript line."
                          % (kind, filter_name))
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                scope += (" Only the steps in the window (%s) "
                          "are summarised — the same window "
                          "`blackbox transcript` takes — so a "
                          "step the window dropped is not in "
                          "the session." % ", ".join(parts))
            filter_kwargs = {kind: filter_name
                             for kind, filter_name in filters}
            try:
                window = transcript_window(
                    load_records(self.log_path), seq,
                    before=before, after=after,
                    last=last, since=since, until=until,
                    **filter_kwargs)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_TRANSCRIPT_PROMPT.format(
                scope=scope,
                lines=json.dumps(window, indent=2,
                                 sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_metrics":
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_metrics %r must be a string" % flag)
            service_name = arguments.get("service_name",
                                         SERVICE_NAME)
            if (not isinstance(service_name, str)
                    or not service_name):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_metrics 'service_name' must be a "
                    "non-empty string")
            window = ""
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window = ("\n\nThis summary covers only the steps in "
                          "the window (%s) — the same window "
                          "`blackbox metrics` takes — so calls "
                          "outside the window are not counted in "
                          "the metrics below; latency is measured "
                          "between the kept steps."
                          % ", ".join(parts))
            try:
                metrics = export_otlp_metrics(
                    self.log_path, service_name, last=last,
                    since=since, until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_METRICS_PROMPT.format(
                window=window,
                metrics=json.dumps(metrics, indent=2,
                                   sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_otel":
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_otel %r must be a string" % flag)
            service_name = arguments.get("service_name",
                                         SERVICE_NAME)
            if (not isinstance(service_name, str)
                    or not service_name):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_otel 'service_name' must be a "
                    "non-empty string")
            causal = arguments.get("causal", False)
            if not isinstance(causal, bool):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_otel 'causal' must be a "
                              "boolean")
            scope = ""
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                scope = ("\n\nThis summary covers only the steps in "
                         "the window (%s) — the same window "
                         "`blackbox otel` takes — so steps "
                         "outside the window are not spans "
                         "below; the last kept step still runs "
                         "to the summary timestamp."
                         % ", ".join(parts))
            if causal:
                scope += ("\n\nParents are causal: each span's "
                          "parentSpanId comes from the causal "
                          "trace reconstruction, not the hash "
                          "chain, the same tree `blackbox "
                          "trace` prints.")
            try:
                spans = export_otlp(
                    self.log_path, service_name, causal=causal,
                    last=last, since=since, until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_OTEL_PROMPT.format(
                scope=scope,
                spans=json.dumps(spans, indent=2, sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_tail_sample":
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_tail_sample %r must be a string"
                        % flag)
            service_name = arguments.get("service_name",
                                         SERVICE_NAME)
            if (not isinstance(service_name, str)
                    or not service_name):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_tail_sample 'service_name' "
                    "must be a non-empty string")
            causal = arguments.get("causal", False)
            if not isinstance(causal, bool):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_tail_sample 'causal' "
                              "must be a boolean")
            keep_rate = arguments.get("keep_rate", 0.5)
            seed = arguments.get("seed", 0)
            slow_ms = arguments.get("slow_ms", DEFAULT_SLOW_MS)
            max_cost_usd = arguments.get("max_cost_usd",
                                         DEFAULT_MAX_COST_USD)
            if isinstance(seed, bool) or not isinstance(seed, int):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_tail_sample 'seed' "
                              "must be an integer")
            for flag, value in (("keep_rate", keep_rate),
                                ("slow_ms", slow_ms),
                                ("max_cost_usd", max_cost_usd)):
                if (isinstance(value, bool)
                        or not isinstance(value, (int, float))
                        or value != value
                        or value in (float("inf"),
                                     float("-inf"))):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_tail_sample %r must be a "
                        "finite number" % flag)
            # The decision dict records keep_rate but not the
            # seed or thresholds, so name every effective
            # parameter: a quoted summary must say which
            # decision it summarises.
            scope = ("\n\nTail decision parameters: "
                     "keep_rate %s, seed %s, slow_ms %s, "
                     "max_cost_usd %s — the same parameters "
                     "`blackbox tail-sample --keep-rate / "
                     "--seed / --slow-ms / --max-cost-usd` "
                     "takes."
                     % (keep_rate, seed, slow_ms, max_cost_usd))
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                scope += ("\n\nThis summary covers only the steps in "
                          "the window (%s) — the same window "
                          "`blackbox tail-sample` takes — so "
                          "steps outside the window are not "
                          "spans below and the tail triggers "
                          "are judged on the windowed steps "
                          "only; the last kept step still runs "
                          "to the summary timestamp."
                          % ", ".join(parts))
            if causal:
                scope += ("\n\nSampling is causal: a kept span "
                          "pulls in its causal ancestors, "
                          "counted separately in the decision "
                          "as causal_ancestors_kept, and each "
                          "span's parentSpanId comes from the "
                          "causal trace reconstruction, not "
                          "the hash chain, the same tree "
                          "`blackbox trace` prints, so every "
                          "non-root kept span's parent is a "
                          "span in the export.")
            try:
                # Defaults keep rate 0.5, seed 0, like
                # summarize_sampling: the CLI's default seed
                # is random, and a prompt that changed on
                # every ask could not be quoted or checked
                # against the command's seeded run. Explicit
                # parameters override them, as on the CLI.
                spans = export_tail_sampled_otlp(
                    self.log_path, service_name=service_name,
                    keep_rate=keep_rate,
                    seed=seed, slow_ms=slow_ms,
                    max_cost_usd=max_cost_usd,
                    causal=causal, last=last, since=since,
                    until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_TAIL_SAMPLE_PROMPT.format(
                scope=scope,
                spans=json.dumps(spans, indent=2, sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_session_json":
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since), ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_session_json %r must be a string"
                        % flag)
            window = ""
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                window = ("\n\nThis summary covers only the steps in "
                          "the window (%s) — the same window "
                          "`blackbox session-json` takes — so steps "
                          "outside the window are not in the "
                          "records below; the summary and "
                          "checkpoint records are kept untouched, "
                          "so the bookkeeping still describes the "
                          "whole log, and an empty window leaves "
                          "just those records, not an error."
                          % ", ".join(parts))
            try:
                records = session_records(
                    self.log_path, last=last, since=since,
                    until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_SESSION_JSON_PROMPT.format(
                window=window,
                records=json.dumps(records, indent=2,
                                   sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_export":
            # Preview of blackbox_export / `blackbox export
            # --live`: validate the same delivery settings
            # the tool validates (endpoint, service_name,
            # causal, max_retries, timeout, window) and list
            # the same spans through the shared `export_otlp`
            # the exporter posts — but post nothing. A prompt
            # must never have the side effect it summarises,
            # so there is no OtlpHttpExporter here at all.
            endpoint = arguments.get("endpoint",
                                     DEFAULT_OTLP_ENDPOINT)
            if not isinstance(endpoint, str) or not endpoint:
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_export 'endpoint' "
                              "must be a non-empty string")
            parsed = urlparse(endpoint)
            if parsed.scheme not in ("http", "https") \
                    or not parsed.netloc:
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_export 'endpoint' "
                              "must be an http or https URL "
                              "with a host, like "
                              "http://localhost:4318/v1/traces")
            service_name = arguments.get("service_name",
                                         SERVICE_NAME)
            if (not isinstance(service_name, str)
                    or not service_name):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "summarize_export 'service_name' must be a "
                    "non-empty string")
            causal = arguments.get("causal", False)
            if not isinstance(causal, bool):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_export 'causal' must "
                              "be a boolean")
            max_retries = arguments.get("max_retries",
                                        DEFAULT_MAX_RETRIES)
            if (isinstance(max_retries, bool)
                    or not isinstance(max_retries, int)
                    or max_retries < 0):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_export 'max_retries' "
                              "must be a non-negative integer")
            timeout = arguments.get("timeout", DEFAULT_TIMEOUT)
            if (isinstance(timeout, bool)
                    or not isinstance(timeout, (int, float))
                    or timeout != timeout
                    or timeout in (float("inf"), float("-inf"))
                    or timeout <= 0):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_export 'timeout' must "
                              "be a positive finite number of "
                              "seconds")
            since = arguments.get("since")
            until = arguments.get("until")
            last = arguments.get("last")
            for flag, value in (("since", since),
                                ("until", until),
                                ("last", last)):
                if value is not None and not isinstance(value, str):
                    return _error(
                        msg_id, INVALID_PARAMS,
                        "summarize_export %r must be a string"
                        % flag)
            # Name every effective delivery setting: a quoted
            # preview must say where the export would go and
            # how it would be delivered.
            scope = ("\n\nExport preview: endpoint %s, "
                     "service_name %s, causal %s, "
                     "max_retries %s, timeout %s seconds — "
                     "the same settings `blackbox export "
                     "--live --otlp-endpoint / "
                     "--service-name / --causal / "
                     "--max-retries / --timeout` and the "
                     "blackbox_export tool take. Nothing "
                     "has been posted."
                     % (endpoint, service_name, causal,
                        max_retries, timeout))
            if (since is not None or until is not None
                    or last is not None):
                parts = []
                if since is not None:
                    parts.append("since %s" % since)
                if until is not None:
                    parts.append("until %s" % until)
                if last is not None:
                    parts.append("last %s" % last)
                scope += ("\n\nThis summary covers only the "
                          "steps in the window (%s) — the "
                          "same window `blackbox export` "
                          "takes — so steps outside the "
                          "window are not spans below and "
                          "would not be exported; the last "
                          "kept step still runs to the "
                          "summary timestamp."
                          % ", ".join(parts))
            if causal:
                scope += ("\n\nParents are causal: each "
                          "span's parentSpanId comes from "
                          "the causal trace reconstruction, "
                          "not the hash chain, the same "
                          "tree `blackbox trace` prints.")
            try:
                spans = export_otlp(
                    self.log_path, service_name, causal=causal,
                    last=last, since=since, until=until)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_EXPORT_PROMPT.format(
                scope=scope,
                spans=json.dumps(spans, indent=2, sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_compact":
            # Preview of blackbox_compact / `blackbox
            # compact`: validate the same limits the tool
            # validates (keep_days / keep_n, at least one,
            # both combined) and list the same dry-run
            # result through the shared `compact_log` —
            # but remove nothing. A prompt must never have
            # the side effect it summarises, so the only
            # compaction here is dry_run=True; unlike
            # summarize_retention, which projects each
            # rule separately, this is the one combined
            # result a real run would act on.
            keep_days = arguments.get("keep_days")
            keep_n = arguments.get("keep_n")
            if keep_days is not None and (
                    isinstance(keep_days, bool)
                    or not isinstance(keep_days, (int, float))
                    or keep_days != keep_days
                    or keep_days in (float("inf"),
                                     float("-inf"))
                    or keep_days < 0):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_compact 'keep_days' "
                              "must be a non-negative finite "
                              "number")
            if keep_n is not None and (
                    not isinstance(keep_n, int)
                    or isinstance(keep_n, bool)
                    or keep_n < 0):
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_compact 'keep_n' "
                              "must be a non-negative "
                              "integer")
            if keep_days is None and keep_n is None:
                return _error(msg_id, INVALID_PARAMS,
                              "summarize_compact needs "
                              "'keep_days' or 'keep_n', like "
                              "`blackbox compact` needs "
                              "--keep-days or --keep-n")
            # Name every effective limit: a quoted preview
            # must say which compaction it previews.
            parts = []
            if keep_days is not None:
                parts.append("keep_days %s" % keep_days)
            if keep_n is not None:
                parts.append("keep_n %s" % keep_n)
            scope = ("\n\nCompaction preview: %s — the same "
                     "limits `blackbox compact "
                     "--keep-days / --keep-n` and the "
                     "blackbox_compact tool take%s. "
                     "Nothing has been removed."
                     % (", ".join(parts),
                        "; with both, a record must "
                        "satisfy both to be kept"
                        if len(parts) == 2 else ""))
            try:
                result = compact_log(
                    self.log_path, keep_days=keep_days,
                    keep_n=keep_n, dry_run=True)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            except OSError as exc:
                return _error(msg_id, INVALID_PARAMS,
                              "cannot read session: %s" % exc)
            text = SUMMARIZE_COMPACT_PROMPT.format(
                scope=scope,
                result=json.dumps(result, indent=2,
                                  sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_record":
            # Preview of blackbox_record / `blackbox record`:
            # validate the same arguments the tool validates
            # (one step or a bulk 'steps' array, task / model
            # names) through the shared
            # `_validate_record_arguments`, and list the same
            # records through the shared
            # `Recorder.preview_records` — but append nothing
            # and rename nothing. A prompt must never have
            # the side effect it summarises, so there is no
            # record call in the prompt path at all.
            try:
                steps, task, model = _validate_record_arguments(
                    arguments, "summarize_record")
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            effective_task = (task if task is not None
                              else self.recorder.task)
            effective_model = (model if model is not None
                               else self.recorder.model)
            try:
                records = self.recorder.preview_records(steps)
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            if len(records) == 1:
                would_report = ("recorded step %d (%s)"
                                % (records[0]["seq"],
                                   records[0]["type"]))
            else:
                would_report = ("recorded %d steps (seqs %d-%d)"
                                % (len(records),
                                   records[0]["seq"],
                                   records[-1]["seq"]))
            result = {"count": len(records),
                      "model": effective_model,
                      "records": records,
                      "task": effective_task,
                      "would_report": would_report}
            # Name the effective session names and the form:
            # a quoted preview must say which append it
            # previews.
            scope = ("\n\nRecord preview: %s, task %s, "
                     "model %s — the same arguments "
                     "`blackbox record --type / --payload / "
                     "--tokens / --ts / --task / --model` "
                     "(or --stdin / --file for 'steps') and "
                     "the blackbox_record tool take. "
                     "Nothing has been recorded."
                     % ("%d step%s" % (len(records),
                                       "s" if len(records) != 1
                                       else ""),
                        effective_task, effective_model))
            if any(step["ts"] is None for step in steps):
                scope += ("\n\nA step with no 'ts' is "
                          "stamped with the time of this "
                          "preview; recording it later "
                          "would stamp it then, so its ts "
                          "and hash would differ from the "
                          "ones below.")
            else:
                scope += ("\n\nEvery step carries a 'ts', "
                          "so the records below are exact: "
                          "recording them now, with no "
                          "other step recorded first, "
                          "would append them byte for "
                          "byte.")
            text = SUMMARIZE_RECORD_PROMPT.format(
                scope=scope,
                result=json.dumps(result, indent=2,
                                  sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        if name == "summarize_sample":
            # Preview of blackbox_sample: validate the same
            # arguments the tool validates (messages plus the
            # sampling settings, snake_case here for the
            # tool's camelCase) through the shared
            # `_validate_sample_arguments` over
            # `sampling_params`, and list the same params —
            # but sample nothing and record nothing. A
            # prompt must never have the side effect it
            # summarises, so there is no sample call in the
            # prompt path at all; the preview works whether
            # or not a sampling client is attached.
            try:
                _messages, _kwargs, params = \
                    _validate_sample_arguments(
                        arguments, "summarize_sample")
            except ValueError as exc:
                return _error(msg_id, INVALID_PARAMS, str(exc))
            result = {"method": SAMPLING_METHOD,
                      "params": params}
            # Name every effective setting: a quoted preview
            # must say which request it previews. The
            # system prompt and messages themselves are in
            # the redacted params below, not echoed here.
            parts = ["%d message%s" % (len(params["messages"]),
                                       "s" if len(
                                           params["messages"]) != 1
                                       else ""),
                     "max_tokens %s" % params["maxTokens"]]
            if "systemPrompt" in params:
                parts.append("system_prompt given")
            if "modelPreferences" in params:
                parts.append("model_preferences given")
            if "includeContext" in params:
                parts.append("include_context %s"
                             % params["includeContext"])
            if "temperature" in params:
                parts.append("temperature %s"
                             % params["temperature"])
            if "stopSequences" in params:
                parts.append("%d stop sequence%s"
                             % (len(params["stopSequences"]),
                                "s" if len(
                                    params["stopSequences"]) != 1
                                else ""))
            scope = ("\n\nSample preview: %s — the same "
                     "arguments the blackbox_sample tool "
                     "takes as messages / systemPrompt / "
                     "modelPreferences / maxTokens / "
                     "includeContext / temperature / "
                     "stopSequences. Nothing has been "
                     "sampled."
                     % ", ".join(parts))
            text = SUMMARIZE_SAMPLE_PROMPT.format(
                scope=scope,
                result=json.dumps(result, indent=2,
                                  sort_keys=True))
            return _result(msg_id, {
                "description": description,
                "messages": [{"role": "user",
                              "content": {"type": "text",
                                          "text": text}}],
            })
        # analyze_session, the fallthrough prompt: an optional
        # focus, and an optional since / until / last window over
        # the transcript — the same window `blackbox replay`
        # takes, through the shared `_analyze_summary` (over
        # `_transcript` and `_window_records`) the
        # blackbox_analyze tool returns as JSON and the
        # blackbox://session/analyze resource serves, so the
        # prompt, the tool and the resource always agree on
        # the focus line, which
        # steps are in it and the verification. The summary and
        # checkpoint records are kept untouched, so the
        # transcript still ends with the whole log's totals, and
        # the verification below still covers the whole log:
        # narrowing the analysis never narrows the chain check.
        focus = arguments.get("focus")
        if focus is not None and not isinstance(focus, str):
            return _error(msg_id, INVALID_PARAMS,
                          "focus must be a string")
        since = arguments.get("since")
        until = arguments.get("until")
        last = arguments.get("last")
        for flag, value in (("since", since), ("until", until),
                            ("last", last)):
            if value is not None and not isinstance(value, str):
                return _error(
                    msg_id, INVALID_PARAMS,
                    "analyze_session %r must be a string" % flag)
        window = ""
        if (since is not None or until is not None
                or last is not None):
            parts = []
            if since is not None:
                parts.append("since %s" % since)
            if until is not None:
                parts.append("until %s" % until)
            if last is not None:
                parts.append("last %s" % last)
            window = ("\n\nThis analysis covers only the steps "
                      "in the window (%s) — the same window "
                      "`blackbox replay` takes — so steps outside "
                      "the window are not in the transcript "
                      "below and must not be judged from it; the "
                      "summary line at its end still totals the "
                      "whole log, and the verification below "
                      "still covers the whole log, not just "
                      "the window." % ", ".join(parts))
        try:
            summary = self._analyze_summary(
                focus=focus, since=since, until=until, last=last)
        except ValueError as exc:
            return _error(msg_id, INVALID_PARAMS, str(exc))
        except OSError as exc:
            return _error(msg_id, INVALID_PARAMS,
                          "cannot read session: %s" % exc)
        result = summary["verification"]
        if result["ok"]:
            verification = ("OK: %d records, hash chain intact"
                            % result["records"])
        else:
            verification = "FAIL: %s" % result["error"]
        text = ANALYZE_PROMPT.format(
            focus=summary["focus_line"] or "", window=window,
            transcript=summary["transcript"],
            verification=verification)
        return _result(msg_id, {
            "description": description,
            "messages": [{"role": "user",
                          "content": {"type": "text", "text": text}}],
        })

    def _read_line(self, stdin):
        """The next input line. When a stdio sampling transport is
        attached, read through it: it drains lines it queued while
        waiting for a sampling response first, so a sampling request
        issued mid-session does not swallow the client's messages."""
        if self._transport is not None:
            return self._transport.next_line()
        return stdin.readline()

    def serve(self, stdin=None, stdout=None):
        """Read JSON-RPC lines from stdin, write responses to stdout.

        Runs until EOF (or Ctrl-C / a broken pipe), then closes the
        recorder, which writes the summary record. A Sampler over
        the same stdio streams is attached automatically if none
        was given, so the blackbox_sample tool can ask the client
        for completions.
        """
        stdin = stdin if stdin is not None else sys.stdin
        stdout = stdout if stdout is not None else sys.stdout
        if self.sampler is None:
            self._transport = StdioTransport(stdin, stdout)
            self.sampler = Sampler(self._transport)
        try:
            while True:
                line = self._read_line(stdin)
                if not line:
                    break
                if not line.strip():
                    continue
                try:
                    message = json.loads(line)
                except json.JSONDecodeError:
                    response = _error(None, PARSE_ERROR,
                                      "line is not valid JSON")
                else:
                    if isinstance(message, dict) \
                            and "method" not in message:
                        # A response to a server-initiated request
                        # (e.g. a sampling response answered out of
                        # order and queued by the transport): not a
                        # request, nothing to answer.
                        continue
                    try:
                        response = self.handle_message(message)
                    except Exception as exc:  # keep the server alive
                        response = _error(message.get("id")
                                          if isinstance(message, dict)
                                          else None,
                                          INTERNAL_ERROR, str(exc))
                if response is not None:
                    stdout.write(json.dumps(response) + "\n")
                    stdout.flush()
        finally:
            self.close()

    def close(self):
        self.recorder.close()


def serve_stdio(log_path, task=None, model=None):
    """Run the MCP server on stdio for one log file."""
    MCPServer(log_path, task=task, model=model).serve()
