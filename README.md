# MetricFlow

[![CI](https://github.com/b1luu/metricflow/actions/workflows/ci.yml/badge.svg)](https://github.com/b1luu/metricflow/actions/workflows/ci.yml)

A small real-time metrics ingestion and aggregation engine in Go — a mini
Datadog. Events are pushed in over HTTP; per-metric aggregates (count, average,
min, max, and p50/p90/p99) are kept live in memory over a rolling time window
and served back on demand.

Standard library only (`net/http`), no database, no external services.

## Install

Pick one:

- **A release binary** for Linux, macOS or Windows, from the
  [releases page](https://github.com/b1luu/metricflow/releases). Each archive
  also holds `metricflow-loadgen`, the load generator described below.
- **A container image:**

  ```
  docker run -p 8080:8080 ghcr.io/b1luu/metricflow
  ```

  To keep aggregates across restarts, give it a volume and a snapshot path:

  ```
  docker run -p 8080:8080 -v metricflow-data:/data \
    -e METRICFLOW_SNAPSHOT=/data/snap.bin ghcr.io/b1luu/metricflow
  ```

  The image runs as an unprivileged user with no shell, and stops cleanly on
  `docker stop`.
- **With Go:**

  ```
  go install github.com/b1luu/metricflow@latest
  ```

  That puts a `metricflow` binary in `$(go env GOPATH)/bin`.

Or build it from a clone, as below. `metricflow -version` says which version
you have.

## Run

```
go run .
```

`.` means the package in this directory, not one file. `go run main.go` does
not work and never will: `package main` is spread over a dozen files, and
compiling one of them alone leaves every type it refers to undefined.

To get a binary instead — which the `METRICFLOW_*` examples further down
assume:

```
go build -o metricflow .
./metricflow
```

Listens on `:8080`; set `METRICFLOW_ADDR` to change it. `Ctrl-C` (or
`SIGTERM`) drains in-flight requests, then exits; a second `Ctrl-C` kills
immediately.

## Configuration

Everything is set through environment variables, and every one is optional. A
value that is set but invalid **stops startup** with a message naming the
variable. It is never quietly replaced with the default.

| Variable | Default | What it sets |
| --- | --- | --- |
| `METRICFLOW_ADDR` | `:8080` | Address to listen on, as `host:port`. `127.0.0.1:9000` for one interface, `:9000` for all. |
| `METRICFLOW_SNAPSHOT` | off | File to save aggregates to every 10s and restore from at startup. See [Surviving a restart](#surviving-a-restart). |
| `METRICFLOW_RULES` | built-in rules | JSON file of alert rules, re-read on `SIGHUP`. See [Endpoints](#endpoints). |
| `METRICFLOW_MAX_INFLIGHT` | `256` | Requests handled at once before the rest are refused with `503`. See [Overload](#overload). |
| `METRICFLOW_MAX_METRICS` | `32768` | Distinct metric names the store holds. See [Cardinality](#cardinality). |

## Endpoints

| Method | Path      | Description                                             |
| ------ | --------- | ------------------------------------------------------ |
| GET    | `/health` | Liveness check. Returns `ok`. Never shed, never needs a client ID. |
| POST   | `/ingest` | Submit one metric event as a JSON body.                |
| POST   | `/ingest/batch` | Submit many events as newline-delimited JSON.    |
| GET    | `/stats`  | Per-metric count/avg/min/max and p50/p90/p99 over a time window (JSON, default 60s). Bounded — see below. |
| GET    | `/series` | Per-bucket values for named metrics, for plotting (JSON). |
| GET    | `/alerts` | State of every alert rule (JSON). Bounded and filterable. |

`/alerts` reports each rule as `ok`, `pending`, `firing`, or `nodata`, with
the value it last saw and when it entered that state. Rules are re-evaluated
every 10 seconds, so a threshold crossing shows up within one interval — and a
rule whose metric has no data reads as `nodata`, never as healthy.

**Ask for what is firing rather than reading all of it**, because a rules
file can hold thousands:

```
curl -s "localhost:8080/alerts?state=firing"
```

`/alerts` is bounded exactly as `/stats` is — `?limit=`, `?after=`, and
`matched` / `truncated` / `next` — and charged against the same per-client
query budget. An over-large limit is a `400`, and so is an unknown state: a
misspelled `?state=firingg` returning an empty list would look exactly like a
healthy fleet. See [DESIGN.md](DESIGN.md) §46.

**Rules come from a file.** Point `METRICFLOW_RULES` at one; leave it unset and
the built-in set is used.

```json
[
  {"name":"checkout-slow", "metric":"svc.checkout.latency_ms",
   "stat":"p99", "op":">", "value":250, "window":"30s", "for":"20s"}
]
```

`stat` is one of `avg`, `max`, `min`, `count`, `p50`, `p90`, `p99`, `increase`;
`op` is `>`, `>=`, `<` or `<=`. Durations are written as durations (`30s`,
`1m`), `window` defaults to the full retention window and `for` to firing at
once. **`value` is required**: a rule without one is refused, since a threshold
nobody wrote would otherwise be 0. Write `0` if that is what you mean.

A file that will not parse, or a rule that will not validate, **stops
startup** — an operator who mistyped a threshold should not find out from the
alert that never fired. Unknown field names are refused for the same reason:
`"windwo": "30s"` would otherwise be dropped in silence, leaving a rule that
watches 60 seconds instead of the 30 its author meant.

A file *replaces* the built-in set, which means the two rules watching the
server itself go with it. Startup says so rather than leaving you to notice:

```
WARNING: no rule watches the metricflow. namespace; the server's own
         shedding and cardinality are unalerted
```

**Edit the file and send `SIGHUP` to reload it — no restart.**

```
kill -HUP $(pidof metricflow)
```

A file that does not validate is **refused, and the running rules keep
running**. Startup is fatal on a bad file; a reload is not, because refusing
to keep serving would throw away a working server to protest a file nobody
has to apply. That is what makes reloading safe to reach for mid-incident,
which is when it is most useful and most likely to be mistyped.

A rule the reload did not change **keeps its state**. Without that, editing
one threshold would reset every rule to `nodata`, and the next evaluation
would walk them all back to `firing` — re-paging every alert that was already
up. Only a byte-identical rule carries state forward: a changed threshold or
window is a different question about the metric, and how long the old one had
been true says nothing about the new one.

Both outcomes are published as `metricflow.rules.reloads` and
`metricflow.rules.reload_failures`, so a change in alert behaviour can be
correlated against somebody having reloaded.

See [DESIGN.md](DESIGN.md) §38 and §44.

A rule may set `For`, requiring the breach to hold that long before it counts;
until then it sits in `pending` and logs nothing, so a metric flapping across
its threshold never raises an alert at all.

`for` asks for a problem that lasts, not one that is still inside the window. A
single bad event stays in a 60s window for over a minute, so a rule fires only
once newer data is bad as well. That has consequences for choosing it:

- **A metric that reports less than about once per window cannot fire a rule
  with `for`.** Nothing newer ever arrives to confirm it. Leave `for` out.
- It is accurate to about one 10-second bucket, so `10s` is weak protection.
- A steady problem fires on time. A noisy or sparse one may take up to a window
  longer.
- On a metric with little traffic, a normal slow request can still confirm a
  blip on `p99`, and so can a stray event on a `count` or `increase` with a low
  threshold. Prefer `p90`, a higher threshold or a longer `for` there.
- Two separate problems at least `for` apart in one window count as one that
  keeps coming back, and fire.
- `count` and `increase` rules using `<` or `<=` judge only finished buckets,
  so they can fire one check later.

Rules are checked every 10 seconds, so `for` takes effect on a check: `25s`
waits for the one at 30. Use multiples of 10. Up to a second of shortfall is
forgiven, because checks do not land exactly 10 seconds apart. So `20.5s` fires
on the check at 20, and `21s` on either that one or the one at 30.

Rules compare `avg`, `max`, `min`, `count`, or a percentile (`p50`/`p90`/`p99`).
For latency, a percentile is usually the right choice: a `max` rule fires on a
single unlucky request, while an `avg` rule stays quiet even when a real
fraction of users are suffering.

## Batch ingest

`POST /ingest/batch` takes newline-delimited JSON — one event object per line,
no enclosing array — and replies with what it did:

```json
{"accepted": 98, "rejected": 2, "errors": [{"index": 17, "error": "ts is required (unix milliseconds)"}]}
```

A bad event costs exactly itself. A firehose that discarded 98 good samples
because two were malformed would be worse than useless, so rejection is per
event — reported, never silent, with each reject's index in the batch you
sent. The error list is capped; the count is not. That includes a field of the
wrong type, such as `"value": "1"`: it is valid JSON, so the server can still
see where the next event starts.

`accepted` and `rejected` are accurate on **every** status this endpoint
returns, not just `200`. If a batch is cut short — by the 1 MiB body cap, the
10 000 event cap, a body that stops arriving (`408`, and safe to resend from
there), or malformed JSON that the parser cannot resync past — the
events before the break stay applied and the reply says how far it got in a
`fatal` field. That is what lets a client know exactly what to resend, and it
keeps the invariant the rest of the project holds: the events the server says
it accepted are exactly the events it recorded.

Batching is worth about 50x end to end, and the curve flattens around 100
events per request — past that you are buying very little and paying for it in
latency and in how much one dropped connection costs. See [DESIGN.md](DESIGN.md)
§25 for the measurements and for what the batch path deliberately does *not*
optimise.

## Surviving a restart

Set `METRICFLOW_SNAPSHOT` to a file path and the store is written there every
10s and restored at startup. Empty means off, which is the default.

```
METRICFLOW_SNAPSHOT=/var/lib/metricflow/snap.bin ./metricflow
```

What gets persisted is the *aggregates*, not the events — which follows from
the same choice §1 made. A write-ahead log at 5.8M events/sec would be
megabytes a second of disk to rebuild numbers the server already has; the
aggregates are the conclusion, and a metric reporting one steady value costs
about 830 bytes for the whole window (27 MB at full cardinality). Histograms go in the file too, so percentiles survive rather than
being silently flattened to averages.

A graceful shutdown loses nothing — it takes a snapshot as soon as it is told
to stop, and another once in-flight requests have drained. The first matters
under `docker stop`, which kills after 10 seconds, when a slow upload can hold
the drain for 15. If the process is killed mid-drain, only what those last
requests added is lost. A crash loses at most one interval. That bound is the design, not a
shortcoming: zero-loss durability means persisting every event before
acknowledging it, which is a different system.

The file is written temp-sync-rename so a reader never sees a partial one, and
carries a magic, a version and a checksum so a damaged one is refused rather
than misread — every single-bit flip and every truncation of a real snapshot
is rejected by a test.

**A snapshot has a size limit of 256 MiB**, and a store that encodes to more is
not saved at all. Narrow metrics never get near it; roughly 9,000 metrics
reporting latencies from 1 ms to 1 s do. The write is refused, logged and
counted in `metricflow.snapshot.write_failures`, and
`metricflow.snapshot.age_seconds` keeps climbing. Lower
`METRICFLOW_MAX_METRICS` to stay under it. See [DESIGN.md](DESIGN.md) §49.

Each write keeps the file it replaces as `snap.bin.prev`, so a snapshot that
turns out to be unreadable is not the only copy. Startup tries the current
file, then the one behind it:

```
snapshot: snap.bin is unusable: snapshot checksum is 6b1d4f02, want c0a93e17
restored 3 metrics (3 buckets) from snap.bin.prev; dropped: 0 stale, 0 over cap, 0 reserved
```

The header records the bucket grid the keys were written on, and a snapshot
from a different one is refused. Bucket keys are absolute unix seconds, so a
15-second bucket and a 10-second one look identical from the key alone — a
server with a changed `bucketWidth` used to restore an old snapshot onto the
wrong grid in silence, which `/series` then reported as points at irregular
intervals under a header claiming they were all the current width:

```
snap.bin is unusable: snapshot was written on a 15s bucket grid;
this server uses 10s
```

The header also holds the secret key that decides which shard each metric
lives on (§24). Keeping it means a full store still fits after a restart. If
the cap and the hash have not changed, nothing is dropped for being over the
cap. The log gives the reason for every dropped metric, and warns if any were
over the cap, because those may be refused until space frees up.

**Treat snapshot files as secrets.** Anyone who can read one can work out
metric names that all land on one shard, and those names keep working after a
restart.

- Files are written with mode `0600`, and a write fails if that cannot be set.
  On Windows, the directory's ACL decides who can read them, so restrict the
  directory. Protect backups and copies too.
- If `snap.bin.prev` already exists with wider permissions, it keeps them
  until it is replaced about 10 seconds after startup.
- Do not copy one snapshot to several servers, or they will share a key.
- To change the key, stop the server, move or delete **both** `snap.bin` and
  `snap.bin.prev`, then start it again. This loses the saved window, up to 60
  seconds.

**If the clock has gone back** since the snapshot was written, buckets dated
more than 10 seconds ahead are dropped with a warning. They would otherwise
count as recent in every query until the clock caught up.

**Upgrading from a v2 snapshot** keeps its data. v2 has no key, so metrics
move between shards once, and a nearly full store can drop some on that first
start. **Upgrading from v3** keeps everything. In both, `increase` rules treat
the old buckets as `max - min` until they age out, within about 80 seconds.

**Rolling back** to a version that does not read v4 starts empty unless
`snap.bin.prev` is still a recent older file, and it is replaced about 10
seconds after the upgraded server starts. To keep the option, copy `snap.bin`
somewhere safe before upgrading. Other format changes cost a
deployment one window, once. The version lives in the magic, so a format
change cannot be mistaken for corruption.

A bad *path* still stops startup — that is a configuration error, and refusing
is the only way to make it visible. A *corrupt file* does not. Refusing there
would turn a damaged cache into a crash loop nobody can break without deleting
a file by hand, so the server starts empty, warns loudly, and counts it.

Persistence reports on itself, under the same reserved prefix:

| metric | |
| --- | --- |
| `metricflow.snapshot.load_failures` | files found unusable, including ones the fallback rescued |
| `metricflow.snapshot.empty_starts` | startups that ended up with nothing |
| `metricflow.snapshot.write_failures` | writes that failed |
| `metricflow.snapshot.age_seconds` | time since the last successful write |
| `metricflow.snapshot.bytes` | size of the last one |

Age is the one worth alerting on: a snapshotter that has silently stopped
produces no failures at all, so a flat zero failure count looks healthy right
up until a restart finds nothing. See [DESIGN.md](DESIGN.md) §32 and §33.

## The server watching itself

MetricFlow records its own telemetry into its own store, under a reserved
`metricflow.` prefix — shedding, throttling, events accepted and rejected,
metrics swept, clients tracked, store size, goroutines. They are ordinary
metrics, so `/stats`, `?prefix=`, the retention window and the alerting rules
all reach them with no special casing:

```
curl -s "localhost:8080/stats?prefix=metricflow.&window=30s"
```

Counters are cumulative, so the increase across the window is `max - min` in
`/stats`, as long as nothing restarted. The `increase` alert stat allows for
that: a counter that falls below half its last value is read as starting again
from zero, much as Prometheus does. Give each host its own counter name, or two
hosts' totals will look like one counter restarting over and over. The server ships with two rules watching itself: sustained shedding,
and cardinality passing 80% of its ceiling.

Two things make this safe rather than decorative. **Clients cannot write the
reserved prefix**, or a service could forge the one signal an operator trusts
during an incident. And **the reserved prefix ignores the cardinality cap**,
because self-metrics must not be the first thing to fail when the store fills
— which is exactly when someone needs to see that it is full.

It does not replace an external check: everything here lives in the same
process as the thing it measures, so a crash takes the evidence with it. That
is what `/health` is for. See [DESIGN.md](DESIGN.md) §31.

## Parsing

Events are decoded by a hand-written parser for this one three-field schema
rather than by `encoding/json`. Reflection was 73% of the per-event ingest
cost; the parser is about 4x faster, which roughly doubles end-to-end
throughput at realistic batch sizes.

**Ingesting an event allocates nothing.** The store already holds every metric
name as a map key, and Go compiles `m[string(bytes)]` into a lookup that
hashes and compares the bytes in place without building a string — so an event
for a metric that already exists needs no name allocated. A string is built
only when a metric is created, because a map must own its key:

| batch of 10,000 events | before | after |
| --- | --- | --- |
| allocations | 10,051 | **15** |
| bytes | 85,944 | 5,428 |

Allocation no longer scales with how many events a request carries. See
[DESIGN.md](DESIGN.md) §40.

Writing a JSON parser is an easy way to be subtly wrong, and being wrong here
would change the wire format under existing clients. So it is not justified by
reading the spec carefully — it is held to `encoding/json` by differential
testing: a table of ~150 inputs plus a fuzz target requiring the two to agree
on every input, both on the decoded event and on whether it was valid at all.

That caught real bugs. The table found that a bare `null` is valid and that
skipping unknown fields by counting brackets accepts `{"a":{"b":}}`. The
fuzzer found the one no hand-written case would have: `encoding/json` does not
reject invalid UTF-8 in a string, it silently replaces each bad byte with
U+FFFD. Run it yourself:

```
go test -run=XXX -fuzz=FuzzParseEventAgreesWithEncodingJSON -fuzztime=60s
```

See [DESIGN.md](DESIGN.md) §30.

## Clients and fairness

A caller identifies itself with `X-Client-ID`. The server then budgets it
separately: at most 32 concurrent requests, and at most 64 *new* metric names
per 10 s. Both are shares of the global limits rather than replacements for
them — a client over its own share gets `429` while the server is still well
short of the `503` it returns when genuinely saturated.

This exists so one broken service cannot cost every other service its
monitoring. With a noisy client flooding metric names and a quiet client
starting mid-flood:

| | requests | events accepted |
| --- | --- | --- |
| noisy | 99.9% `429` | 1,920 |
| quiet | 100% `200` | 2,290,350, `verify: OK` |

The store went from empty to 132 metrics against a 32,768 ceiling. The same
flood previously filled that ceiling in seconds, after which the quiet
client's new names would all have been refused.

**It is not authentication.** The header is self-asserted, the same contract
Cortex and Mimir give `X-Scope-OrgID`: it isolates clients that are honest
about who they are, which is every client that is merely broken. An attacker
rotating the header falls back to the global limits, which still hold. A
deployment facing untrusted callers should set the header at a trusted proxy
and strip whatever the caller sent. See [DESIGN.md](DESIGN.md) §29.

### Queries are budgeted by work, not by request count

Concurrency alone is a weak limit on reads: a client well inside its share can
ask for a thousand metrics over and over, one request at a time, and look
perfectly well behaved by every other measure the server keeps.

So each client gets a budget of **50,000 metric-equivalents per 10 s** — the
cost of paging through the entire store once, which is the most expensive
thing a client is documented to do. One unit is the work of merging and
sorting one metric's buckets; walking 325 names costs the same as one unit,
which lets a single number price both halves of a query:

```
cost = metricsComputed + namesWalked/325
```

Both terms matter. Charging only for metrics returned would leave a client
free to run unlimited full-store scans behind a prefix that matches nothing —
real work, and free.

A dashboard polling six panels at `limit=100` spends around 1,200 of its
50,000. A client polling flat out is cut off with `429` and recovers at the
next epoch. The refusals are published as
`metricflow.clients.query_budget_refusals`, counted separately from
`requests.throttled` because they mean different things: throttled is *too
much at once*, this is *too much work*. See [DESIGN.md](DESIGN.md) §34 and §35.

## Querying

`/stats` is bounded. It computes at most 1000 metrics per request, whatever
the store holds, and says so:

```json
{"window":"1m0s","covers":"1m5s","metrics":{...},"matched":32768,"truncated":true,"next":"svc.api.z"}
```

`window` is what you asked for; **`covers` is what was actually looked at.**
A window is only honoured to the nearest bucket, so a request for a minute
reaches back between 60 and 69 seconds and returns seven buckets rather than
the six you would get by dividing. Rounding this way is deliberate — the
alternative drops a bucket that is partly inside the window, losing the most
recent data from an answer about the recent past — but the response says so
rather than leaving you to discover it. See [DESIGN.md](DESIGN.md) §43.

`?prefix=` narrows by name, `?limit=` narrows how many metrics are computed
(it may only narrow — asking for more is a `400`, not a silent clamp), and
`?after=` continues from a previous page's `next`.

A query string that does not decode is a `400` on every read endpoint. Write a
`%` in a metric name as `%25`: `?name=disk.used%25`.

### Time series

`/stats` merges the window into one number per metric. `/series` gives the
buckets back, which is the difference between knowing the average and knowing
the shape:

```
curl -s "localhost:8080/series?name=svc.checkout.latency_ms"
```

```
/stats    svc.spiky  avg=0.4      svc.steady  avg=0.4
/series   svc.spiky  0.0 0.0 0.0 0.0 2.4 0.0
          svc.steady 0.4 0.4 0.4 0.4 0.4 0.4
```

Each point carries the same fields as `/stats` plus the bucket's `start` in
unix seconds, and the response echoes its own resolution (`"bucket":"10s"`) so
you are not guessing how wide a point is. Nothing new is stored — these are
the buckets the engine has kept since the beginning, read out instead of
summed away.

`?name=` is **required** here and repeatable: a series over a prefix scan
would be the most expensive query this server can serve, and nobody plots a
thousand lines. A metric with no live data is omitted rather than returned as
zeroes, because a gap in a chart is not a run of zeroes. See
[DESIGN.md](DESIGN.md) §39.

**If you already know the name, ask for it directly.** `?name=` is repeatable
and skips the store walk entirely, because the store is sharded by metric name
so the shard is a function of the name:

```
curl -s "localhost:8080/stats?name=cpu.load&name=mem.used"
```

| | |
| --- | --- |
| one metric via `?prefix=` | 325 µs |
| one metric via `?name=` | **2.9 µs** — 114× |

It is also 100× cheaper against the per-client query budget, since that
charges for names walked as well as metrics computed. `?name=` cannot be
combined with `?prefix=` or `?after=`; a named query is never truncated and
returns no `next`, and a name that does not exist is simply absent rather than
an error. See [DESIGN.md](DESIGN.md) §37.

This exists because it was the last unbounded thing in the server. With the
store at its cardinality ceiling, one ~30-byte `GET /stats` used to cost
77 ms of CPU and 62 MB of allocation — and the concurrency limiter will admit
256 at once. It is now 3.7 ms and 1.2 MB, and the allocation count no longer
depends on how many metrics exist at all. A narrow `?prefix=` query is 325 µs,
and the same single metric by `?name=` is 2.9 µs.

Two details worth knowing as a client: `matched` counts metric *names*, so a
page can hold fewer metrics than its limit without being the last page (a
metric whose data has aged out is skipped); and `next` is the last name
*considered*, so following it never stalls on such a gap.

## Percentiles

`/stats` reports p50/p90/p99 alongside the summary numbers, each within 1% of
the true value. They come from a log-bucketed histogram kept per metric per
time bucket — bucket counts, never the events — so memory stays bounded
however long the process runs.

They exist because an average describes a distribution badly. 99 requests at
20 ms and one at 900 ms:

```
count=100  avg=28.8  min=20  max=900  p50=19.9  p90=19.9  p99=907
```

The average is stranded between the two modes and describes neither; the max
reflects one request. p99 is the number that says 1% of users waited nearly a
second.

`/stats` accepts an optional `?window=` (Go duration, e.g. `?window=30s`),
capped at the 60-second retention window. `/ingest` requires `name` and `ts`
(unix milliseconds; the event is bucketed by `ts`, which must fall between 60s
ago and ~10s ahead); `value` and `type` default to zero if omitted. Each route
accepts only the method shown above — anything else returns `405`.

Event body (`ts` is unix milliseconds; events are aggregated by `ts`, so a
late arrival still counts toward the minute it happened in):

```json
{ "name": "cpu.load", "value": 0.8, "type": "gauge", "ts": 1757200000000 }
```

## Example

```powershell
$ts = [DateTimeOffset]::UtcNow.ToUnixTimeMilliseconds()
Invoke-RestMethod -Method Post -Uri http://localhost:8080/ingest `
  -Body "{""name"":""cpu.load"",""value"":0.8,""ts"":$ts}"
Invoke-RestMethod http://localhost:8080/stats
# window  metrics
# ------  -------
# 1m0s    @{cpu.load=@{count=1; avg=0.8; min=0.8; max=0.8; p50=0.8; p90=0.8; p99=0.8}}

(Invoke-RestMethod http://localhost:8080/alerts).alerts
# rule          metric          state  value since
# ----          ------          -----  ----- -----
# cpu-hot       cpu.load        ok       0.8 2026-09-09T13:48:00
# cpu-spike     cpu.load        ok       0.8 2026-09-09T13:48:00
# slow-requests http.latency_ms nodata     0 2026-09-09T13:47:50
```

On non-Windows / with real curl:

```
curl -XPOST localhost:8080/ingest -d "{\"name\":\"cpu.load\",\"value\":0.8,\"ts\":$(date +%s)000}"
curl localhost:8080/stats
```

(PowerShell's `curl` is an alias for `Invoke-WebRequest`, which takes
different flags — use `curl.exe` or `Invoke-RestMethod` there.)

## Load testing

With the server running, drive it over real HTTP:

```
go run ./cmd/loadgen -duration 3s -workers 8 -bad 0.25
```
```
159639 requests in 3s  (53206 req/s)
  200    119726   75.0%
  400     33262   20.8%
  413      6651    4.2%
latency  p50 <529µs  p90 <529µs  p99 1.026ms  max 8.709ms
         (clock resolution 529µs - faster than that is unresolvable)
verify: OK - 119726 accepted, 119726 recorded
```

`-bad` mixes in deliberately invalid events. After the run, loadgen fetches
`/stats` and checks the server recorded exactly as many events as it said it
accepted, exiting non-zero if not — so it works as a CI gate, not just a demo.

**`-readers N` queries while the writers write**, which is the only way to
test the third part of the claim: fast queries out, *while* events are
arriving.

```
go run ./cmd/loadgen -duration 4s -workers 8 -batch 50 -readers 6
```
```
99194 queries  (24796 q/s)  read while the firehose was running
  200     50003   50.4%
  429     49191   49.6%
query latency  p50 <578µs  p90 <578µs  p99 1.047ms  max 11.847ms
50000 metric readings checked, all self-consistent
```

Latency only says reads are quick. A read racing a write does not come back
slow, it comes back **wrong** — so every reading is checked against things
that hold for any values at all: `min <= max`, `avg` inside it, ordered
percentiles, and for `/series` every point on the grid the response claims.
None can fail by unlucky timing, so a breach means the server described a
state it was never in, and the run exits non-zero.

(The `429`s above are the per-client query budget doing its job: six readers
looping with no think time share one client ID and one budget.)

`-batch N` sends N events per request instead of one, which is where the
throughput actually is:

```
go run ./cmd/loadgen -duration 3s -workers 8 -batch 100 -bad 0.25
```
```
40417 requests in 3.001s  (13469 req/s)
4041700 events  (1346945 events/s)  3031275 accepted, 1010425 rejected
  200     40417  100.0%
latency  p50 <550µs  p90 1.052ms  p99 1.393ms  max 11.621ms
verify: OK - 3031275 accepted, 3031275 recorded
```

Every request there is a `200` carrying both outcomes, so the accepted count
comes from the reply body rather than from the status code — and 3 031 275
accepted events were 3 031 275 recorded events.

## Overload

The server caps how many requests are in a handler at once and refuses the
excess with `503` and `Retry-After` — immediately, rather than queueing them.
Under sustained overload a queue does not reduce the work, it hides it:
latency grows without bound and the server spends its capacity on answers
nobody is waiting for any more. Refusing costs 179 ns against 1862 ns to
serve, so an overloaded server spends almost nothing on what it turns away.

A shed request never reaches the store, so the counts stay exact while it is
happening. `/health` is never shed — a health check that fails under load
makes a busy server look like a dead one, and whatever is watching responds by
killing it.

`METRICFLOW_MAX_INFLIGHT` sets the limit (default 256); a value that isn't a
positive integer stops the server rather than being ignored. To see it work:

```
METRICFLOW_MAX_INFLIGHT=4 ./metricflow
go run ./cmd/loadgen -duration 3s -workers 64 -batch 20 -expect-shed
```
```
282136 requests in 3.001s  (94002 req/s)
5642720 events  (1880035 events/s)  2154860 accepted, 0 rejected
shed  3487860 events in 174393 requests refused for capacity (503)
  200    107743   38.2%
  503    174393   61.8%
verify: OK - 2154860 accepted, 2154860 recorded
```

`-expect-shed` fails the run if the server never shed, so the check cannot
pass against a server with no limiter at all. Every request got an answer —
38% served, 62% refused in 179 ns — and the accepted count still matched the
store exactly. See [DESIGN.md](DESIGN.md) §26 for the timeouts, the
shed-don't-queue argument, and what this deliberately does not do.

## Cardinality

A metric name that carries a request ID or a UUID is how real metrics systems
die, so the store bounds both halves of the problem: at most 1024 distinct
names per shard (32 shards, so ~32k in total), and at most 256 bytes per name.
Capping only the count would bound nothing — a 1 MiB batch body means names
could be megabytes each.

**That cap bounds names, not memory**, and the difference is large. What a
metric costs depends on how widely its values are spread, measured with every
time bucket populated:

| values reported | per metric | a full store |
| --- | --- | --- |
| one value only | 1.9 KB | 59 MB |
| 1 ms – 1 s latency | 56.8 KB | 1,816 MB |
| 1e-3 – 1e9 wide | 109.2 KB | 3,496 MB |

So size the cap against what your fleet actually reports.
`metricflow.store.histogram_buckets` is the gauge that tells you which of
those rows you are on — `store.metrics` and `store.buckets` read identically
for all three. A single histogram is capped at 1024 buckets per sign, which
covers nine orders of magnitude; past that the *lowest* buckets collapse, so
p99 stays accurate and the fastest requests blur. See
[DESIGN.md](DESIGN.md) §47.

**`METRICFLOW_MAX_METRICS` sets the ceiling**, as a total; unset keeps 32,768.

```
METRICFLOW_MAX_METRICS=4096 ./metricflow
```
```
cardinality cap: 4096 metrics (128 per shard); up to 18 of those hold
the server's own metrics
```

Three things that line is telling you. The total is divided across 32 shards
and **rounds down**, so a cap is never exceeded — ask for 100 and you get 96.
Up to 18 names are the server's own telemetry, which is exempt from refusal
but still occupies the budget; negligible at the default, a third of it at
very small caps. And `cardinality-pressure` fires at 80% of *your* number,
not of the default — a server given a smaller cap is the one most likely to
fill, so the alert has to follow the cap rather than the constant.

A value below one per shard, or one that isn't a number, **stops startup**
rather than falling back to the default: a knob that quietly ignores you is
found at 3am. Changing the cap needs a restart, which snapshots make cheap.
See [DESIGN.md](DESIGN.md) §48.

Past the limit a **new** name is refused with `429` and `Retry-After`; in a
batch it is a per-event rejection marked `"retryable": true`, to distinguish
it from a contract violation that will never succeed. Metrics that already
exist keep taking writes no matter how full their shard is — a client
inventing names cannot degrade the metrics that were already there.

A sweeper runs every 10s and removes metrics whose buckets have all aged out,
so the limit is a high-water mark rather than a one-way door. Refusing costs
25 ns and zero allocations, four times cheaper than accepting a normal event.

```
go run ./cmd/loadgen -duration 4s -workers 8 -batch 50 -cardinality 20000 -expect-cardinality
```
```
6627050 events  (1656710 events/s)  2748157 accepted, 40043 rejected
cardinality  3878893 valid events refused because the store was full
  200     55764   42.1%
  429     76777   57.9%
verify: OK - 2748157 accepted, 2748157 recorded
```

The store filled to its cap, refused 3.8M events, kept serving — and every
event it said it accepted was recorded. See [DESIGN.md](DESIGN.md) §27 for why
the cap is per shard rather than global, and what it deliberately does not do.

## Test

```
go test ./...                              # unit + concurrency tests
go test ./... -race                        # needs a 64-bit C toolchain
go test -run=^$ -bench=. -benchmem         # throughput of the engine
```

One test, or a group — `-run` takes a regex:

```
go test -run TestACorruptSnapshotDoesNotStopStartup -v .
go test -run 'TestQueryCost|TestOvershoot' -v .
```

Repeat a test to find the flaky ones. A concurrency bug that shows up once in
twenty runs passes a single run every time, and this is how the shutdown bug
in §33 was found:

```
go test -run 'TestDataSurvives|TestACorrupt' -count=15 .
```

Benchmarks need `-benchtime` to settle; the default is too short to compare
two runs of anything that touches a lock:

```
go test -run XXX -bench BenchmarkStatsUnderIngest -benchtime 2s -count=5 .
```

CI runs these jobs on every push:

- `check`: gofmt, vet, a build, and `govulncheck` for known vulnerabilities
  this code reaches.
- `test`: the suite, the race detector, and a 45-second fuzz run against
  `encoding/json`. Anything the fuzzer finds is kept as a corpus.
- `e2e`: starts the server, drives it with `loadgen`, and checks a clean
  `SIGTERM` shutdown.
- `overload`: proves the shedding path on a deliberately tiny in-flight limit.
- `persistence`: kills a server, restarts it and checks every number came
  back, then damages the snapshot and checks the fallback.
- `querybudget`: fills a store with thousands of metrics, then proves a
  client hammering `/stats` is cut off while a quiet one beside it is not.
- `rulereload`: checks that `SIGHUP` re-reads the rules file.
- `cardinality`: runs a server with its own `METRICFLOW_MAX_METRICS`, and
  checks that a bad value stops startup.
- `docker`: builds the image, runs it with a snapshot volume, and checks it
  serves and writes its snapshot on `docker stop`.

## Mutation testing

Pull requests targeting `main` run [Gremlins](https://github.com/go-gremlins/gremlins)
(`v0.6.0`) in the `mutation-test` job (`.github/workflows/mutation.yml`)
after `go test ./...` passes. Gremlins injects small code mutations —
arithmetic operators, conditional boundaries and negations, increments/decrements,
and sign inversions — into the core `metricflow` server package and checks that
the test suite kills them.

On pull requests, CI runs in diff mode (`--diff=origin/<base>`) so only lines
changed in the PR are mutated (typically finishing in under a minute). Manual
`workflow_dispatch` and `merge_group` runs evaluate the entire server package.

Run the same checks locally:

```
make mutation        # full server package
make mutation-diff   # only lines changed since main (override with DIFF_BASE=...)
```

Or directly without `make` (for example in PowerShell):

```
go test ./... -count=1
go clean -testcache
go run github.com/go-gremlins/gremlins/cmd/gremlins@v0.6.0 unleash --config=.gremlins.yaml --output=gremlins-report.json
# add --diff=main to check only changed lines
```

(On high-core machines without Linux's `ulimit -v` guard, pass `--workers=4` to
avoid memory spikes from mutated parser loops.)

Thresholds live in [`.gremlins.yaml`](.gremlins.yaml) so local and CI runs
enforce the same gate:

- **Test efficacy**: `> 85%` (`killed / (killed + survived)`)
- **Mutant coverage**: `> 78%` (`(killed + survived) / (killed + survived + not covered)`)

The check fails if either score drops to or below its threshold.

## Design

Aggregates are stored as fixed-width time buckets (10s each, 6 in a 60-second
window) so "the last minute" collapses to a handful of small structs regardless
of event volume. Writes are serialised per metric: the store is split into 32
independently-locked shards, each padded to its own cache line, and a metric
lives in the shard its name hashes to — so two metrics are only ever in each
other's way if their names collide. See [DESIGN.md](DESIGN.md) for the
reasoning behind these and other choices.

## Status

Done: single-event and batch ingest with validation, windowed aggregation over event time, per-metric
stats with a configurable query window, percentiles from a bounded histogram,
an alerting layer with flap suppression, graceful shutdown, a fully
timed-out HTTP server that sheds load rather than queueing it, panic
recovery on both the request path and the background loops, a bounded and
pageable query path, per-client concurrency and name-rate budgets so one
noisy client cannot starve the rest, a fuzz-verified hand-written JSON parser
on the ingest path, telemetry the server records about itself and alerts on,
a bounded
metric cardinality with a sweeper to reclaim idle names, a store whose lock
is sharded by metric name (14.9x on concurrent writes to distinct metrics,
measured before and after), a batch endpoint that turns that into 50x end to
end (§25), and a load harness
(benchmarks, concurrency invariants, and an HTTP load generator that verifies
the server recorded exactly what it accepted).

Known limits, all deliberate and argued in [DESIGN.md](DESIGN.md): the store
is in memory, and persistence (§32) bounds what a crash costs rather than
eliminating it — up to one snapshot interval, and nothing at all on a graceful
shutdown; only the aggregates decided up front are
kept, so a statistic nobody planned for can't be back-filled (§1); percentiles
are accurate to 1% rather than exact, which is the price of not keeping events
(§23); `/stats` reads one shard at a time, so a response is not a single
instant across all metrics, though no individual metric is ever internally
torn (§24); and many goroutines writing the *same* metric still serialize,
because they contend for the same aggregate rather than for the locking
scheme — 159 ns/op against 10 ns/op for writes to distinct metrics (§24); and
client identity is self-asserted, so the per-client budgets isolate accidents
rather than attackers, and a caller rotating the header falls back to the
global limits (§29); query cost is bounded per request but per client only
through concurrency, so a client within its share can still issue expensive
queries back to back (§29); and listing
metrics is still O(cardinality) even when the answer is bounded, because
"which metrics exist" has no index behind it (§28).

## Contributing

Bug reports and pull requests are welcome — see
[CONTRIBUTING.md](CONTRIBUTING.md). Please report security problems privately,
as [SECURITY.md](SECURITY.md) describes.

## License

[Apache License 2.0](LICENSE).
