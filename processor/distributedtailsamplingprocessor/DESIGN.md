# Distributed Tail Sampling Processor: design

Status: draft for review (Phase 1). Cross-references such as `A6` and `E3` point to
[ASSUMPTIONS.md](./ASSUMPTIONS.md).

## 0. Orientation notes (Phase 0)

### 0.1 `tailsamplingprocessor` (behaviour this component mirrors)

- **Ingest to grouping.** `ConsumeTraces` splits each `ResourceSpans` by trace ID
  (`splitResourceSpansByTrace`) and sends `[]traceBatch` to a single event loop per shard
  (`num_shards`, routed by a hash of the trace ID). The loop owns `idToTrace` and a FIFO
  `deleteTraceQueue`.
- **Decision timing.** Each new trace goes into an `idbatcher` bucket. A 1 s ticker pops the
  bucket that is `decision_wait` old and evaluates those traces
  (`samplingPolicyOnTick`). `decision_wait_after_root_received` can shorten the wait once the
  root span has been seen.
- **Policy evaluation (`makeDecision`).** Drop policies are evaluated first. Then every other
  policy is evaluated (or until the first match with `sample_on_first_match`). If any policy
  returns `Sampled`, the trace is sampled. Among the sampled votes, the **smallest (least strict)
  threshold** wins and becomes the outgoing `th`, but only behind the
  `processor.tailsamplingprocessor.usetracestate` gate (see E3).
- **`sampling_strategy`.** `trace-complete` (the default) decides at the tick on the whole
  trace. `span-ingest` evaluates every incoming batch. A terminal `Sampled` result releases the
  trace immediately, and everything else waits for cleanup. Stateful policies are rejected in
  `span-ingest` mode. Our design is effectively "span-ingest for keep votes, trace-complete for
  release".
- **`decision_cache`.** Two LRU caches, `sampled_cache_size` and `non_sampled_cache_size`.
  `processCachedTrace` short-circuits late spans: forward them if the trace was sampled, drop
  them if not.
- **Memory.** At `num_traces`, the loop either evicts the oldest trace (`dropTrace`, so its spans
  are lost) or, with `block_on_overflow`, ticks until space is free.
- **Shutdown.** Closing `workChan` makes the loop decide every pending trace immediately,
  unless `drop_pending_traces_on_shutdown` is set.
- **Policies used here:**
  - `status_code.status_codes: [OK|ERROR|UNSET]`: keep if any span has one of these statuses.
  - `latency.threshold_ms` / `upper_threshold_ms`: **trace-level**. It measures min start to max
    end across all spans seen so far, not a single span's duration. This matters for us (E1).
  - `probabilistic.sampling_percentage` / `hash_salt`: a salted FNV hash of the trace ID by
    default (this is the behaviour we copy, E2). Behind the `usetracestate` gate it uses `ot=rv` (or `TraceIDToRandomness`) with
    `pkg/sampling` thresholds, but only when the trace carries OTel sampling info (E2).
- The evaluators live in `tailsamplingprocessor/internal/sampling` and can't be imported.
  `status_code` is reimplemented, and `latency` is reimplemented per span (E1). The FNV hash and
  threshold helpers of `probabilistic` are copied verbatim for identical decisions (E12).

### 0.2 `adaptivetailsamplingprocessor` (structural template)

- Layout: `config.go`, `config.schema.yaml`, `factory.go`, `processor.go`, `cache.go`,
  `internal/{metadata,metadatatest}` (generated), `internal/sampler`, `doc.go`, `metadata.yaml`,
  `documentation.md` (generated), `Makefile` (`include ../../Makefile.Common`), and tests that
  include `readme_examples_test.go`, which checks that the YAML in the README parses.
- `metadata.yaml`: metrics named `processor_adaptive_tail_sampling_<thing>`, `stability:
  development` per metric, `{unit}` curly-brace units, `tests.skip_context_propagation: true`.
  We use the prefix `processor_distributed_tail_sampling_`.
- Factory: `processor.NewFactory(metadata.Type, createDefaultConfig, processor.WithTraces(…,
  metadata.TracesStability))`, with a plain `newProcessor(set, cfg, next)`.
- Tracestate: it reads the strictest incoming `ot=th` and the first `ot=rv` (falling back to
  the trace ID). It then combines the incoming threshold with its own rate (`effectiveThreshold`)
  so the outgoing `th` is never less strict than the incoming one, and counts unparseable
  tracestate in a metric. We use the same composition rule.
- README outline worth copying: How it works, Configuration, per-policy sections, Decision
  cache, Buffer overflow and eviction, Deployment considerations, Known limitations,
  Relationship to `tail_sampling`, Interoperability with upstream sampling.

### 0.3 Dependencies

`github.com/redis/go-redis/v9 v9.24.1` is used by `redisreceiver`, `redisstorageextension` and
`redisfleettrackerextension`. `github.com/alicebob/miniredis/v2 v2.41.0` is used by
`redisfleettrackerextension`. Neither existing Redis component supports Cluster, and to match
them, this processor starts with a single `endpoint` too (E6). Unit tests use miniredis; the
Phase 7 harness runs a real Redis. If Cluster support is added later, it needs a real cluster in tests,
optionally in an `integrationtest` sub-module following the `redisfleettrackerextension`
pattern. See E8.

### 0.4 `pkg/sampling`

The helpers we need are all exported: `TraceIDToRandomness`, `NewW3CTraceState(...).OTelValue()`,
`RValueRandomness`, `TValueThreshold`, `ProbabilityToThreshold`, `Threshold.ShouldSample`,
`ThresholdLessThan` / `ThresholdGreater`, `UpdateTValueWithSampling` (which refuses to make `th`
less strict) and `AlwaysSampleThreshold` (`th=0`).

---

## 1. Overview

```
            round-robin LB (no trace affinity)
           /               |                \
   collector A        collector B        collector C
   buffer spans       buffer spans       buffer spans
   eval keep pols     eval keep pols     eval keep pols
        \  SET NX first_seen / SET keep / INCR rate  /
         \____________________|_____________________/
                            Redis
        at deadline: MGET keep  -> release or drop local spans
```

Each collector buffers **only the spans it received**. Only decisions are shared. A trace is
complete downstream when every collector holding part of it reaches the same verdict, and the
design is built around making that verdict consistent.

## 2. Key schema (1.1)

All keys for a trace share a hash tag on the trace ID. A single endpoint doesn't need it, but it means adding Redis Cluster later (E6) puts a trace's keys in one slot without changing the schema:

| Key | Written by | Value | TTL |
|-----|-----------|-------|-----|
| `{prefix}:{tenant}:{<traceID hex>}:first_seen` | Every collector on first sight, `SET NX` | Unix ms of the first sighting | `2 × (decision_wait + decision_grace)` (E7) |
| `{prefix}:{tenant}:{<traceID hex>}:keep` | A collector whose keep policy matched, `SET NX` | Name of the policy that kept the trace (E4) | `key_ttl` |
| `{prefix}:rl:{tenant}:{window index}` | `INCR` before a keep write | Count of keeps in the window | `2 × window` |

`{prefix}` defaults to `dts`. Only the trace ID is inside the braces, which is what makes it the
Cluster hash tag. The tenant comes from `tenant_key` (A2, A11).

## 3. One-way decision (1.2)

Collectors only ever write `keep`. There is no `drop` key, so there is no write–write race and
no overwrite. The final verdict for a trace is:

```
kept = keepKeyExists(trace)            // Redis, any collector
    || probabilistic.Keep(trace)       // local, deterministic, no Redis
```

A missing key never means "drop" on its own. It means "no keep policy has matched yet", and the
probabilistic policy still applies.

## 4. Probabilistic policy (1.3)

- Evaluated locally and **never touches Redis**.
- **Same algorithm as `tailsamplingprocessor`'s default mode (E2, option B):** keep if
  `FNV-1a(hash_salt + traceID bytes) <= floor(MaxUint64 × sampling_percentage/100)`.
  `hash_salt` defaults to `default-hash-seed`, as in `tailsamplingprocessor`. The same config
  therefore keeps **the same traces** in both processors, which makes migration easy.
- The decision depends only on the trace ID and config. **Tracestate is never consulted**, so a
  collector holding spans 1–3 and one holding spans 4–6 always agree, even when only some services
  put sampling information in tracestate. That isn't true of `tailsamplingprocessor`'s
  `usetracestate` mode, which switches algorithm per trace (see E2).
- Trade-off: FNV decisions don't nest with W3C (`rv`-based) head samplers. Kept traces still carry
  the nominal `th` for `sampling_percentage`, as `tailsamplingprocessor` does on its FNV path.
- Future (option C, only if needed): an opt-in pure W3C mode (`ot=rv`, otherwise
  `TraceIDToRandomness`, with `pkg/sampling` thresholds) for deployments that use W3C head
  sampling.

### Outgoing `th` (5.5)

On a kept trace, every span gets
`th_out = combine(th_in, min_threshold(votes))` (E3, matches `tailsamplingprocessor`). Here:

- any keep-policy vote (local or from Redis) is `th=0`, so `th_out = th_in`
- a probabilistic-only keep uses the policy's threshold
- `combine` uses `UpdateTValueWithSampling`, so the outgoing value is never less strict than the
  upstream head-sampling `th`. Unparseable tracestate is left alone and counted.

## 5. Evaluation timing (1.4)

1. **Ingest (per batch, on the ingest goroutine).** Group spans by trace and append them to the
   buffer. On **first sight** of a trace, queue a `first_seen` write and set the provisional
   deadline `local_now + decision_wait + decision_grace`. Evaluate `status_code` and `latency` on
   the **new spans only**. On the first local match for a trace, mark it `localKeep` and queue
   `MarkKeep`, subject to `AllowRate`. Each trace writes `keep` at most once per collector. Ingest
   never waits for Redis: writes go to a bounded queue that a writer goroutine flushes as
   pipelines (every `N` ops or every 5 ms).
2. **Anchor.** The `first_seen` pipeline (`SET NX` + `GET`, one round trip, works on Redis 6)
   returns the shared anchor. The deadline becomes `anchor + decision_wait + decision_grace`. If
   the anchor is earlier than our own sighting (it usually is), the deadline moves earlier. A late
   span that reaches a collector that never saw the trace finds an old anchor, so its deadline is
   already past and it is decided at the next tick (this is the "then Redis" path in §7).
3. **Deadline (tick every 1 s, matching `tailsamplingprocessor`; see §9 for the exact tick).** Collect
   the due traces, read their `keep` keys in batches of `read_batch_size`, and keep a trace if
   Redis says keep **or** the probabilistic policy says keep. Otherwise drop it. Record each
   verdict in the decision cache.

`decision_grace` covers write propagation, the tick granularity and clock skew (A3). By the time
any collector reads, every keep write made at ingest before the other collectors' deadlines has
landed.

## 6. Read strategy (1.5)

**Chosen: (a) batched reads per tick.** This is `MGET` over up to `read_batch_size` keys. If
Cluster support is added (E6), it becomes pipelined `GET`s, which go-redis groups per node.

Reasons: there is no extra moving part, and the cost is one read per (trace, collector) at its
deadline, which is predictable. It also tolerates collectors joining and leaving without
consumer-group management. The `decisionStore.GetDecisions` interface is the hook: option
(b), a keep-stream subscriber that maintains a local keep-set, would implement the same method,
returning hits from the local set and falling back to `MGET` for misses during warm-up. It
becomes worth doing once Redis read ops per second dominate (see the Phase 7 benchmark).

## 7. Late spans (1.6)

A span for a trace that is no longer buffered:

1. **Local decision cache** (LRU, `decision_cache.sampled_cache_size` /
   `non_sampled_cache_size`, as in `tailsamplingprocessor`). On a sampled hit, forward the span
   with the cached `th`. On a not-sampled hit, drop it. A keep-policy match on a late span still
   triggers `MarkKeep`, so collectors still waiting can benefit.
2. **Cache miss.** Buffer the span as a "new" trace. Its `first_seen` anchor comes back old, so it
   is decided at the next tick through **Redis**, then the **probabilistic** policy.

`key_ttl` (the keep key) must be greater than `decision_wait + decision_grace` (validated).
The default of 5 m covers late spans well past the buffer window.

## 8. Global rate limiting (1.7)

- Configured as `rate_limit.traces_per_window` per tenant per `rate_limit.window` (0 disables it).
- Before the first `MarkKeep` for a trace: pipeline `INCR {prefix}:rl:{tenant}:{floor(now/window)}`
  and `PEXPIRE …  2×window`. If the count exceeds the limit, the keep is not written, the
  trace falls back to probabilistic, and `rate_limited_keeps` is incremented.
- It counts **traces**, not spans. A trace already in the local decision cache, or already marked
  `localKeep`, is not counted again. Cross-collector double counting is possible but rare (L2).
- Only keep policies are limited. `probabilistic` is already bounded by its percentage.

## 9. Memory and buffering (1.8)

The buffering model is `tailsamplingprocessor`'s, with Redis kept off the hot path:

- **One event loop** owns all trace state: a `traceID -> traceState` map, a FIFO
  `deleteTraceQueue` for eviction, the decision cache, and the `idbatcher` deadline ring
  (copied, E19). `ConsumeTraces` splits each batch by trace with the copied split code and
  sends it on `workChan`, which holds `runtime.NumCPU()` batches, as in `tailsamplingprocessor`.
- **The I/O worker** is the only goroutine that calls Redis. The event loop hands it jobs
  without blocking. Each round, the worker combines every queued job (up to 4096) into one
  `FirstSeen` call, rate checks plus one `MarkKeep` call, and the reads, in that order. It posts
  the results back to the event loop, which applies them.
  The job queue holds `num_traces` jobs. A job that does not fit is handled as if Redis were
  unreachable.
- **Deadlines.** The batcher has `ceil((decision_wait + decision_grace) / 1s)` one-second
  batches. As in `tailsamplingprocessor`, a trace is decided on tick `numBatches + 1` after it is
  first seen: never early, at most one tick late. When the shared `first_seen` anchor arrives, the
  trace moves to an earlier batch if the shared deadline is sooner (`MoveToEarlierBatch`).
  Deadlines never move later.
- **`num_traces`** (default 50 000) bounds buffered traces. On overflow:
  - `block_on_overflow: false` (the default): the oldest trace is evicted. Unlike
    `tailsamplingprocessor`, which always drops it, an undecided trace that is **already known to
    be kept** is forwarded: either a keep policy matched here (and its keep was written, is
    queued, or failed under `keep_local`), or `probabilistic` keeps it. Anything else is dropped.
    Eviction never reads Redis (E21, L3).
  - `block_on_overflow: true`: ingest waits, while ticks and Redis results keep being processed,
    until space frees up. Decided traces held only for late spans (decision cache disabled) are
    freed first. If shutdown starts while ingest is waiting, the wait ends and shutdown proceeds.
- **`maximum_trace_size_bytes`**: as in `tailsamplingprocessor`, a trace whose buffered spans
  grow past the limit is dropped before its decision. The size is only measured when the limit
  is set.
- After a decision, the trace's spans are released and the trace leaves memory **if** the
  decision cache recorded it. Otherwise it stays, holding no spans, so late spans still follow
  the decision until it is evicted, exactly as in `tailsamplingprocessor`.
- `expected_new_traces_per_sec` pre-sizes the batcher's maps, as in `tailsamplingprocessor`.

### 9.1 Failure modes (1.9)

| Failure | Behaviour |
|---------|-----------|
| Redis unreachable or slow | Every call has a timeout (`read_timeout` / `write_timeout`, default 200 ms). Failing traces follow `redis_unavailable_behavior`. Probabilistic keeps working unchanged. The `redis_errors` and `decisions{redis_available=false}` metrics are incremented. Logs are rate-limited at `warn`. |
| `keep_local` (default, A6) | Keep the trace if **this collector** matched a keep policy, or if probabilistic says keep. Other collectors drop their parts, so the trace may be partial. Rate limiting falls back to a local token bucket (L1). |
| `probabilistic_only` | Only the probabilistic policy decides. Traces stay complete, but error and latency traces are missed during the outage. |
| Primary failover (e.g. ElastiCache) | Writes and reads fail for a few seconds, and `redis_unavailable_behavior` applies (L8). Errors are reported **per key** (E5), so a future Cluster mode can fall back only for the unreachable slots. |
| Collector restart mid-trace | Buffered spans are lost (L4). Keep keys and anchors survive in Redis, so spans arriving after the restart are decided correctly. |
| Shutdown with pending traces | Matches `tailsamplingprocessor`. With `drop_pending_traces_on_shutdown: false` (the default), every pending trace is decided immediately with one final batched read, bounded by the shutdown context. Then the writer is flushed and the Redis client closed. With `true`, pending traces are dropped. `goleak` verifies that no goroutines leak. |

**Why `keep_local` is the default (confirmed 2026-12-06):** with the default config (no `probabilistic` policy),
`probabilistic_only` drops **every** trace during an outage, errors included. That silently loses
exactly the data operators care about most. A partial error trace still shows the failing span,
and it is visibly partial. Users who prefer completeness can opt into `probabilistic_only`.

## 10. Config schema (1.10)

```yaml
processors:
  distributed_tail_sampling:
    decision_wait: 30s               # same as tail_sampling
    decision_grace: 2s               # new: covers write propagation and clock skew
    num_traces: 50000                # same as tail_sampling
    expected_new_traces_per_sec: 0   # same as tail_sampling
    drop_pending_traces_on_shutdown: false  # same as tail_sampling
    decision_cache:                  # same as tail_sampling
      sampled_cache_size: 100000
      non_sampled_cache_size: 100000
    tenant_key: ""                   # attribute name; resource attributes checked first, then span attributes
    key_prefix: dts
    key_ttl: 5m                      # TTL of keep keys; must be > decision_wait + decision_grace
    read_batch_size: 1000
    redis_unavailable_behavior: keep_local   # keep_local (default) | probabilistic_only
    rate_limit:
      traces_per_window: 0           # 0 = unlimited; per tenant
      window: 1s
    redis:
      endpoint: localhost:6379       # primary endpoint, never a reader or replica endpoint (A13)
      username: ""
      password: ""                   # configopaque.String, never logged
      db: 0
      tls:                           # configtls.ClientConfig
        insecure: true
      dial_timeout: 1s
      read_timeout: 200ms
      write_timeout: 200ms
      pool_size: 0                   # 0 = go-redis default (10 × GOMAXPROCS)
    policies:                        # required, at least one
      - name: errors
        type: status_code
        status_code: { status_codes: [ERROR] }
      - name: slow-spans
        type: latency
        latency: { threshold_ms: 2000, upper_threshold_ms: 0 }   # PER SPAN (E1)
      - name: baseline
        type: probabilistic
        probabilistic: { sampling_percentage: 5, hash_salt: "" }  # same algorithm as tail_sampling (E2)
```

Differences from `tailsamplingprocessor`: the per-span `latency` (E1); the
added `decision_grace`, `redis`, `key_*`, `tenant_key`, `rate_limit` and
`redis_unavailable_behavior` fields; and the omitted `sampling_strategy`, `sample_on_first_match`,
`block_on_overflow`, `num_shards`, `tail_storage` and `decision_wait_after_root_received`.
Rate limiting is global, not a `rate_limiting` policy, because a policy-level limiter is
per-collector by nature.

Validation (3.2): at least one policy; unique non-empty names; a known type; non-empty
`status_codes` from {OK, ERROR, UNSET}; `threshold_ms > 0` and `upper_threshold_ms` either 0 or
greater than `threshold_ms`; `sampling_percentage` in [0, 100]; `endpoint` set; `key_ttl > decision_wait + decision_grace`; `decision_wait > 0`;
`read_batch_size > 0`; a known `redis_unavailable_behavior`.

## 11. Internal structure

```
config.go factory.go processor.go     public surface is only Config + NewFactory
internal/store      DecisionStore interface, RedisStore, FakeStore (tests)
internal/policy     status_code and latency keep policies, probabilistic (FNV), th writer
internal/idbatcher  deadline batches (copied from tailsamplingprocessor)
processor.go        event loop: buffering, eviction, deadlines, decisions, shutdown
ioworker.go         the only goroutine that calls the store; batches calls per round
split.go            ingest split by trace ID (copied from tailsamplingprocessor)
cache.go            decision cache (golang-lru/v2, as in adaptive_tail_sampling)
redis_client.go     builds the go-redis client (TLS, timeouts) from the redis: block
internal/metadata   mdatagen output
```

```go
// internal/store: every batch method returns one result per input, in order.
type Key struct{ Tenant string; TraceID pcommon.TraceID }
type DecisionStore interface {
    FirstSeen(ctx context.Context, keys []Key, now time.Time) []FirstSeenResult // {Time, Err}
    MarkKeep(ctx context.Context, reqs []KeepRequest) []error                   // {Key, Policy}
    GetDecisions(ctx context.Context, keys []Key) []Decision                    // {Keep, Policy, Err}
    AllowRate(ctx context.Context, tenant string, now time.Time) (bool, error)
    Close() error
}
```

Implementations: `RedisStore` (go-redis, one round trip per call, each call bounded by
`redis.write_timeout + redis.read_timeout`) and `FakeStore` (in memory, with whole-store and
per-key failure injection; several processors can share one to simulate a fleet).

All time comes from an injectable clock, so tests never use `time.Sleep`.
