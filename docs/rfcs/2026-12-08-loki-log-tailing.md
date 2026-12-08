# Live tailing of Loki logs

**Status**: open

## Summary

Add `gcx logs tail`, a command that streams new Loki log lines to the terminal as they arrive. It uses Loki's native tail endpoint (`/loki/api/v1/tail`) over a WebSocket through Grafana's datasource proxy, so it authenticates with whatever credentials the active gcx context already uses, including an OAuth login, and does not poll with repeated range queries.

## Motivation

`gcx logs query` runs one range query and exits. To watch logs live, callers re-run it in a shell loop. That costs one query per interval, adds seconds of latency, repeats lines that fall in overlapping windows, and has no ordering guarantee at window edges. `logcli query --tail` avoids this but needs its own Loki endpoint and credentials, so it cannot reuse a gcx OAuth login. Agents have the same problem: they want new lines pushed to them without scripting a poll loop and de-duplication.

## Scope

In scope: a `gcx logs tail` command for log (not metric) LogQL, reconnect with resume, an optional replay window, and the selector-breadth guardrail.

Out of scope for this RFC: a `gcx datasources loki tail` command (see [Future possibilities](#future-possibilities)), a polling fallback, tailing metric queries, Grafana Live (`/api/live/ws`), and non-Loki signals.

## User experience

Follow a service's new lines:

```console
$ gcx logs tail '{app="checkout"} |= "error"'
2026-05-04T03:12:09.418Z {app=checkout pod=checkout-7d9} payment declined: card_expired
2026-05-04T03:12:11.002Z {app=checkout pod=checkout-4fb} upstream timeout after 5s
^C
```

By default only lines that arrive after the command starts are printed. `--since 5m` first replays the last five minutes of matching lines, then keeps following. `-o raw` prints line bodies only. `-o json`, and agent mode, print one JSON object per line (see [Output](#output)). Ctrl-C ends the stream and exits 0.

If the connection drops, gcx reconnects and carries on without repeating lines it already printed; a one-line notice goes to stderr. If the server or proxy does not allow WebSocket upgrades, the command exits non-zero and says so, with a hint to use `gcx logs query` in a loop. A metric expression such as `rate({app="checkout"}[5m])` is refused before any connection is made, with a pointer to `gcx logs metrics`.

## Technical design

### Transport

Tailing opens `GET /api/datasources/proxy/uid/<datasource-uid>/loki/api/v1/tail` with the parameters `query`, `start` and `limit`, and a WebSocket upgrade, using `gorilla/websocket`, which gcx already depends on. `NamespacedRESTConfig.AuthHeader` supplies the `Authorization` header the configured transport would send: a fresh OAuth access token (refreshed through the same lifecycle as every other OAuth request), a service-account bearer token, or basic-auth credentials. TLS settings and the HTTP proxy come from the same REST config. The upgrade also carries the `X-Grafana-Caller-Id` and `X-Query-Tags: Source=gcx` headers other Loki requests send.

In OAuth mode the REST host is a proxy endpoint with a path prefix. The tail path is appended to that prefix, as for ordinary requests, not substituted for it.

Each frame is Loki's tail message: `{"streams":[{"stream":{...labels},"values":[["<ns-timestamp>","<line>"]]}],"dropped_entries":[...]}`. gcx maps `streams` into the existing `loki.StreamEntry` shape so formatters are shared with `logs query`. `dropped_entries` (lines Loki discarded because the tail could not keep up) is reported, not silently ignored.

Loki pings tail clients about once a second (11 pings in 12 seconds were observed through the OAuth proxy on a tail with no matching lines). gcx treats a connection that delivers no frame, ping included, for 60 seconds as lost; a quiet tail held open for 80 seconds stayed connected.

### Evidence

A throwaway probe inside the gcx module, using the same HTTP wrappers gcx applies for OAuth, opened that URL against a non-production Grafana Cloud stack. The upgrade returned `101 Switching Protocols` and frames arrived continuously for 75 seconds (about 1,300 frames) until the probe's own read deadline closed it; neither Grafana nor the proxy dropped the connection. The implemented command then streamed a busy selector (about 1,400 lines a second) and a quiet one over the same OAuth context, ended with exit 0 on interrupt, and was refused by the stack's guardrail for a catch-all selector. This establishes the path for one OAuth context, one Grafana and one Loki datasource. It does not cover service-account tokens or basic auth against a real Grafana (unit tests cover the headers), other Grafana versions, or a token expiring mid-stream.

### Starting position

gcx always sends `start`, because Loki's own default replays the last hour. It is the moment the command starts, so only new lines are delivered, unless `--since <duration>` sets it earlier; Loki then replays matching entries before switching to live delivery. `--limit` (default 100, Loki's own default) caps that replay and the replay after a reconnect.

### Reconnect and resume

```mermaid
stateDiagram-v2
    [*] --> Connecting
    Connecting --> Streaming: 101 Switching Protocols
    Connecting --> Failed: upgrade refused / auth error
    Streaming --> Reconnecting: read error, close frame, token expiry
    Reconnecting --> Connecting: backoff, refresh token, start = last timestamp
    Reconnecting --> Failed: retry budget exhausted
    Streaming --> Done: interrupt
    Failed --> [*]
    Done --> [*]
```

On a disconnect gcx waits 1, 2, 4, 8 and then 16 seconds before up to five consecutive reconnect attempts, fetching a fresh credential for each, and reconnects with `start` set to the newest timestamp it emitted. The budget resets once a connection delivers a frame or stays open for 30 seconds, so a server that accepts the upgrade and closes straight away cannot cause an endless loop. A reconnect refused with a 4xx status, such as a revoked token, ends the tail at once; a 5xx is retried.

Because Loki timestamps are nanoseconds but not unique, lines at the resume timestamp are de-duplicated by comparing stream labels and line against the lines already emitted at that timestamp. Entries older than it are never replayed, so they need no check. Lines ingested late with a timestamp older than the resume point can be missed, and a gap holding more than `--limit` lines is truncated to its newest lines, because Loki replays the most recent entries; both are stated in the command help.

A first connection that is not upgraded is not retried, and nothing has been written to stdout yet, so it is an ordinary preflight error:

| Response | Reported as |
| --- | --- |
| 401, 403 | the shared HTTP status error: authentication or authorisation failed, exit 3 |
| 400 | invalid query, with Loki's message |
| 5xx | API error, suggesting the expression be checked with `gcx logs query`: a metric expression came back as an empty 502 through the Grafana Cloud OAuth proxy, while a syntax error came back as a 400 |
| anything else | endpoint not available: the server or a proxy did not accept the WebSocket upgrade; suggests polling with `gcx logs query` |

### Output

`logs tail` is declared `stream` in the output-class catalogue. It does not offer `table`, `wide`, `csv` or `graph`, since none can render an unbounded stream.

| Mode | Stdout |
| --- | --- |
| default (human) | `<RFC 3339 ns timestamp> {labels} <line>` per line |
| `-o raw` | the line body only |
| `-o json`, `-o agents`, agent mode | typed JSONL: one `gcx.stream_event` per line, ending with one `gcx.stream_end` |

Each JSONL line carries `type` and `schema_version: "1"`, the shared stream envelope, and an `event`:

```json
{"type":"gcx.stream_event","schema_version":"1","event":"log","stream":{"app":"checkout"},"timestamp":"1711893600000000000","line":"payment declined"}
{"type":"gcx.stream_event","schema_version":"1","event":"dropped","count":1000}
{"type":"gcx.stream_event","schema_version":"1","event":"reconnect","attempt":1,"maxAttempts":5,"delayMs":1000,"cause":"websocket: close 1006 (abnormal closure): unexpected EOF"}
{"type":"gcx.stream_end","schema_version":"1","ok":true}
```

A `log` event uses the `stream`, `timestamp`, `line`, `structuredMetadata` and `parsed` field names of `logs query -o json`. In human mode, reconnect notices go to stderr, and dropped-line counts are summed into at most one stderr warning every five seconds, since Loki reports drops on every frame while a busy tail falls behind. An interrupt produces `{"ok":true}` and exit 0. Exhausted retries produce `{"ok":false,"error":{"summary":...,"exitCode":1}}` and exit 1. A broken stdout ends the tail with the write error and no terminal line.

### Query guardrail

`logs query` runs a cost guardrail that estimates scanned bytes and checks the stream selector. Tailing scans no historical window unless `--since` is given, so `logs tail` applies only the selector-breadth check, which refuses a selector that matches too broadly unless `--force`. It runs `lokiguard.Assess` with no index/stats function and an empty budget, which leaves only that check and makes no extra request, under the tenant policy's mode (enforce, shadow or off). When `--since` is set, the full guardrail runs over the replay window, as for `logs query`.

A metric expression is refused before the guardrail or any connection, as a usage error. An expression is treated as a log query when it starts with a `{...}` stream selector after leading whitespace and `#` comment lines; Loki validates the rest.

## Drawbacks

- The feature depends on the Grafana datasource proxy accepting WebSocket upgrades. That held in the one environment tested, and could differ on other Grafana versions, proxies and token types.
- Resume is at-least-once with boundary de-duplication, not exactly-once; late-ingested lines can be missed after a reconnect.
- It adds a long-lived connection mode to a CLI whose log commands are otherwise one-shot, with its own failure and shutdown paths to test.
- A wide selector can push a high volume of output. The guardrail reduces this but cannot bound it.

## Rationale and alternatives

- **Separate `logs tail` command, not `logs query --follow`.** gcx declares one output class per command. `logs query` is `finite` (one JSON value); a followed stream is `stream`. One command with two classes would not fit the catalogue or its conformance tests. The cost is a command name that is not `--follow`, mitigated by mirroring `logcli`'s `--tail` terminology.
- **Fail when the upgrade is refused, not fall back to polling.** A silent fallback changes cost, latency and ordering without the caller knowing, and doubles the code to maintain. Callers who need polling already have `logs query`.
- **Native tail over the proxy, not Grafana Live.** Grafana Live is what Explore uses, but needs a Centrifuge client and depends on Grafana-version-specific channel naming. The native endpoint reuses Loki's own frame format.
- **Auto-reconnect with resume, not exit on disconnect.** A tail that dies every time an OAuth token expires is not useful for watching logs. Exiting would be simpler and never repeat lines, but pushes reconnect logic onto every caller.

## Prior art

- `logcli query --tail` (Loki's own client) uses the same endpoint, `start`, `limit` and `delay_for` parameters.
- `kubectl logs -f` is the behaviour most users expect from "follow": new lines only unless a replay is requested, exit on interrupt.
- gcx's existing stream-class commands (such as `gcx assistant prompt`) provide the agent-mode `gcx.stream_event` / `gcx.stream_end` envelope this command reuses.

## Unresolved questions

Design decisions:

1. `tail` is a new domain verb, recorded as an exception in the operation conformance fixture. [Command naming](../design/command-naming.md) requires explicit maintainer review and a written definition for it. Proposed definition: *stream the entries matching a log query as they arrive, until interrupted*.
2. Whether `--delay-for` (Loki's server-side reordering window) is exposed. It is left at Loki's default for now.

Technical validation:

1. Whether the proxy upgrade works with service-account tokens and basic auth against a real Grafana, and on self-hosted Grafana versions. Resolved by running `gcx logs tail` against each.
2. Whether a reconnect after an OAuth token expires mid-stream succeeds. Each reconnect fetches the token through the OAuth refresh lifecycle, so it should; resolved by holding a tail open past the token's expiry.

## Future possibilities

- A `gcx datasources loki tail` command mirroring the existing `query` pairing, sharing the implementation.
- A polling fallback for environments that block WebSocket upgrades.
- Tailing for other signals if their backends offer a push endpoint.

## Terminology

- **Tail**: Loki's push endpoint that returns new log entries matching a LogQL stream selector over a WebSocket.
- **Datasource proxy**: Grafana's `/api/datasources/proxy/uid/<uid>/...` route that forwards a request to the datasource's backend with the caller's Grafana credentials.
- **Output class**: gcx's declared stdout contract for a command (`finite`, `stream`, and so on), recorded in the output-class catalogue.
- **Stream selector**: the `{label="value"}` part of a LogQL expression that picks which log streams to read.
