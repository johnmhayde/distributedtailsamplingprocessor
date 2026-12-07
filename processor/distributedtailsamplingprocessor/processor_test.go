// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configtls"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/sampling"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/idbatcher"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"
)

var errRedisDown = errors.New("redis down")

// fakeClock is a manually advanced clock shared by the processors of a test.
type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func newFakeClock() *fakeClock { return &fakeClock{now: time.Unix(1_700_000_000, 0)} }

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// collector is one processor under test, standing for one collector.
type collector struct {
	t    *testing.T
	p    *distributedTailSamplingProcessor
	sink *consumertest.TracesSink
}

// testConfig is a valid config with a 3s decision_wait and a 1s grace. As in
// the tail_sampling processor, a trace is decided on tick numBatches+1 after it
// is first seen, here the fifth: never early, at most one tick late.
func testConfig() *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.Redis.Endpoint = "unused:6379"
	cfg.DecisionWait = 3 * time.Second
	cfg.DecisionGrace = time.Second
	cfg.Policies = []PolicyCfg{
		errorsPolicy(),
		{Name: "slow", Type: Latency, LatencyCfg: LatencyCfg{ThresholdMs: 1000}},
	}
	return cfg
}

func newCollector(t *testing.T, cfg *Config, st store.DecisionStore, clock *fakeClock) *collector {
	t.Helper()
	return newCollectorWithSettings(t, processortest.NewNopSettings(metadata.Type), cfg, st, clock)
}

func newCollectorWithSettings(t *testing.T, set processor.Settings, cfg *Config, st store.DecisionStore, clock *fakeClock) *collector {
	t.Helper()
	require.NoError(t, cfg.Validate())
	sink := new(consumertest.TracesSink)
	p, err := newDistributedTailSamplingProcessor(set, cfg, sink,
		withStore(st), withClock(clock.Now), withManualTicks())
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	c := &collector{t: t, p: p, sink: sink}
	t.Cleanup(func() { c.shutdown() })
	return c
}

func (c *collector) shutdown() {
	if c.p.doneChan == nil {
		return
	}
	select {
	case <-c.p.doneChan:
		return // already shut down
	default:
	}
	require.NoError(c.t, c.p.Shutdown(context.Background()))
}

// consume sends spans and waits until the processor has handled them and all
// resulting store work is applied.
func (c *collector) consume(td ptrace.Traces) {
	c.t.Helper()
	require.NoError(c.t, c.p.ConsumeTraces(c.t.Context(), td))
	c.sync()
}

func (c *collector) sync() {
	done := make(chan struct{})
	c.p.syncChan <- done
	<-done
}

// tick runs one decision tick and waits for its reads to be applied.
func (c *collector) tick() {
	done := make(chan struct{})
	c.p.tickChan <- done
	<-done
}

// spanIDs returns the IDs of all forwarded spans of the trace.
func (c *collector) forwarded(id pcommon.TraceID) []ptrace.Span {
	var spans []ptrace.Span
	for _, td := range c.sink.AllTraces() {
		for _, rs := range td.ResourceSpans().All() {
			for _, ss := range rs.ScopeSpans().All() {
				for _, s := range ss.Spans().All() {
					if s.TraceID() == id {
						spans = append(spans, s)
					}
				}
			}
		}
	}
	return spans
}

// fleetTick advances the clock one second and ticks every collector.
func fleetTick(clock *fakeClock, cs ...*collector) {
	clock.Advance(time.Second)
	for _, c := range cs {
		c.tick()
	}
}

type spanSpec struct {
	spanID   uint64
	status   ptrace.StatusCode
	duration time.Duration
	tenant   string
	ts       string // incoming tracestate
}

func traces(id pcommon.TraceID, specs ...spanSpec) ptrace.Traces {
	td := ptrace.NewTraces()
	for _, sp := range specs {
		rs := td.ResourceSpans().AppendEmpty()
		if sp.tenant != "" {
			rs.Resource().Attributes().PutStr("tenant.id", sp.tenant)
		}
		s := rs.ScopeSpans().AppendEmpty().Spans().AppendEmpty()
		s.SetTraceID(id)
		s.SetSpanID(uInt64ToSpanID(sp.spanID))
		s.Status().SetCode(sp.status)
		start := pcommon.Timestamp(1_700_000_000 * time.Second)
		s.SetStartTimestamp(start)
		s.SetEndTimestamp(start + pcommon.Timestamp(sp.duration))
		s.TraceState().FromRaw(sp.ts)
	}
	return td
}

func healthy(spanID uint64) spanSpec { return spanSpec{spanID: spanID, duration: time.Millisecond} }

func failing(spanID uint64) spanSpec {
	return spanSpec{spanID: spanID, status: ptrace.StatusCodeError, duration: time.Millisecond}
}

func TestKeepPolicyKeepsTraceAtDeadline(t *testing.T) {
	clock := newFakeClock()
	st := store.NewFakeStore(0, time.Second)
	c := newCollector(t, testConfig(), st, clock)
	id := uInt64ToTraceID(1)

	c.consume(traces(id, healthy(1), failing(2)))
	policyName, ok := st.Kept(store.Key{TraceID: id})
	require.True(t, ok, "the keep is written on ingest, before the deadline")
	assert.Equal(t, "errors", policyName)

	for range 4 {
		fleetTick(clock, c)
		assert.Empty(t, c.forwarded(id), "nothing is released before decision_wait + decision_grace")
	}
	fleetTick(clock, c)
	spans := c.forwarded(id)
	require.Len(t, spans, 2)
	for _, s := range spans {
		assert.Equal(t, "ot=th:0", s.TraceState().AsRaw(), "keep policies imply th=0")
	}
}

func TestHealthyTraceDroppedWithoutBaseline(t *testing.T) {
	clock := newFakeClock()
	c := newCollector(t, testConfig(), store.NewFakeStore(0, time.Second), clock)
	id := uInt64ToTraceID(1)

	c.consume(traces(id, healthy(1), healthy(2)))
	for range 6 {
		fleetTick(clock, c)
	}
	assert.Empty(t, c.forwarded(id))
	assert.Empty(t, c.p.idToTrace, "dropped traces leave memory when the decision is cached")
}

func TestLatencyPolicyIsPerSpan(t *testing.T) {
	clock := newFakeClock()
	st := store.NewFakeStore(0, time.Second)
	c := newCollector(t, testConfig(), st, clock)
	slow, fast := uInt64ToTraceID(1), uInt64ToTraceID(2)

	c.consume(traces(slow, spanSpec{spanID: 1, duration: 1500 * time.Millisecond}))
	c.consume(traces(fast, spanSpec{spanID: 2, duration: 999 * time.Millisecond}))
	policyName, ok := st.Kept(store.Key{TraceID: slow})
	assert.True(t, ok)
	assert.Equal(t, "slow", policyName)
	_, ok = st.Kept(store.Key{TraceID: fast})
	assert.False(t, ok)
}

func TestFleetKeepsCompleteTrace(t *testing.T) {
	// Spans of one trace scattered over three collectors; only collector B
	// sees the error. All three release their parts.
	clock := newFakeClock()
	st := store.NewFakeStore(0, time.Second)
	a := newCollector(t, testConfig(), st, clock)
	b := newCollector(t, testConfig(), st, clock)
	c := newCollector(t, testConfig(), st, clock)
	id := uInt64ToTraceID(7)

	a.consume(traces(id, healthy(1), healthy(2)))
	fleetTick(clock, a, b, c)
	c.consume(traces(id, healthy(3)))
	fleetTick(clock, a, b, c)
	b.consume(traces(id, failing(4))) // arrives after A finished evaluating its own spans

	for range 4 {
		fleetTick(clock, a, b, c)
	}
	assert.Len(t, a.forwarded(id), 2)
	assert.Len(t, b.forwarded(id), 1)
	assert.Len(t, c.forwarded(id), 1)
}

func TestSharedAnchorMovesDeadlineEarlier(t *testing.T) {
	clock := newFakeClock()
	st := store.NewFakeStore(0, time.Second)
	a := newCollector(t, testConfig(), st, clock)
	b := newCollector(t, testConfig(), st, clock)
	id := uInt64ToTraceID(9)

	a.consume(traces(id, failing(1)))
	fleetTick(clock, a, b)
	fleetTick(clock, a, b)
	// B first sees the trace two seconds after A. On its own clock it would
	// decide on its fifth tick (tick 7); with A's anchor it decides with A.
	b.consume(traces(id, healthy(2)))
	fleetTick(clock, a, b)
	fleetTick(clock, a, b)
	assert.Empty(t, a.forwarded(id))
	assert.Empty(t, b.forwarded(id))
	fleetTick(clock, a, b) // tick 5
	assert.Len(t, a.forwarded(id), 1)
	assert.Len(t, b.forwarded(id), 1, "B decides on the shared deadline, not 4s after its own sighting")
}

func TestProbabilisticPolicy(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.Policies = append(cfg.Policies, PolicyCfg{
		Name: "baseline", Type: Probabilistic,
		ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: 10},
	})
	c := newCollector(t, cfg, store.NewFakeStore(0, time.Second), clock)

	// Find one trace the 10% policy keeps and one it does not.
	var in, out pcommon.TraceID
	for i := uint64(1); in.IsEmpty() || out.IsEmpty(); i++ {
		id := uInt64ToTraceID(i)
		if c.p.probabilistic[0].Keep(id) {
			in = id
		} else {
			out = id
		}
	}
	c.consume(traces(in, healthy(1)))
	c.consume(traces(out, healthy(2)))
	for range 5 {
		fleetTick(clock, c)
	}

	spans := c.forwarded(in)
	require.Len(t, spans, 1)
	th, err := sampling.ProbabilityToThreshold(0.1)
	require.NoError(t, err)
	assert.Equal(t, "ot=th:"+th.TValue(), spans[0].TraceState().AsRaw())
	assert.Empty(t, c.forwarded(out))
}

func TestKeepPolicyThresholdWinsOverProbabilistic(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.Policies = append(cfg.Policies, PolicyCfg{
		Name: "everything", Type: Probabilistic,
		ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: 50},
	})
	c := newCollector(t, cfg, store.NewFakeStore(0, time.Second), clock)
	var id pcommon.TraceID
	for i := uint64(1); id.IsEmpty(); i++ {
		if cand := uInt64ToTraceID(i); c.p.probabilistic[0].Keep(cand) {
			id = cand
		}
	}

	c.consume(traces(id, failing(1)))
	for range 5 {
		fleetTick(clock, c)
	}
	spans := c.forwarded(id)
	require.Len(t, spans, 1)
	assert.Equal(t, "ot=th:0", spans[0].TraceState().AsRaw(), "the least strict threshold among keep votes")
}

func TestUpstreamThresholdIsPreserved(t *testing.T) {
	clock := newFakeClock()
	c := newCollector(t, testConfig(), store.NewFakeStore(0, time.Second), clock)
	id := uInt64ToTraceID(1)

	f := failing(1)
	f.ts = "ot=th:c" // head-sampled upstream at 25%
	c.consume(traces(id, f))
	for range 5 {
		fleetTick(clock, c)
	}
	spans := c.forwarded(id)
	require.Len(t, spans, 1)
	assert.Equal(t, "ot=th:c", spans[0].TraceState().AsRaw())
}

func TestLateSpans(t *testing.T) {
	clock := newFakeClock()
	st := store.NewFakeStore(0, time.Second)
	c := newCollector(t, testConfig(), st, clock)
	keptID, droppedID := uInt64ToTraceID(1), uInt64ToTraceID(2)

	c.consume(traces(keptID, failing(1)))
	c.consume(traces(droppedID, healthy(2)))
	for range 5 {
		fleetTick(clock, c)
	}
	require.Len(t, c.forwarded(keptID), 1)
	require.Empty(t, c.forwarded(droppedID))

	// Late spans follow the cached decision immediately.
	c.consume(traces(keptID, healthy(3)))
	assert.Len(t, c.forwarded(keptID), 2)
	assert.Equal(t, "ot=th:0", c.forwarded(keptID)[1].TraceState().AsRaw())

	c.consume(traces(droppedID, healthy(4)))
	assert.Empty(t, c.forwarded(droppedID))

	// A late error on a dropped trace still records a keep for collectors
	// that have not decided yet, but this collector's spans stay dropped.
	c.consume(traces(droppedID, failing(5)))
	assert.Empty(t, c.forwarded(droppedID))
	_, ok := st.Kept(store.Key{TraceID: droppedID})
	assert.True(t, ok)
}

func TestLateSpansWithoutDecisionCache(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.DecisionCache = DecisionCacheConfig{}
	c := newCollector(t, cfg, store.NewFakeStore(0, time.Second), clock)
	keptID, droppedID := uInt64ToTraceID(1), uInt64ToTraceID(2)

	c.consume(traces(keptID, failing(1)))
	c.consume(traces(droppedID, healthy(2)))
	for range 5 {
		fleetTick(clock, c)
	}
	// As in tail_sampling, decided traces stay in memory until evicted, so
	// late spans still follow the decision.
	assert.Len(t, c.p.idToTrace, 2)
	c.consume(traces(keptID, healthy(3)))
	c.consume(traces(droppedID, healthy(4)))
	assert.Len(t, c.forwarded(keptID), 2)
	assert.Empty(t, c.forwarded(droppedID))
}

func TestLateSpanOnNewCollectorUsesSharedDecision(t *testing.T) {
	// A span arriving long after the trace was decided, on a collector that
	// never saw it: the old anchor makes it due at once, and the shared keep
	// is read on the next tick.
	clock := newFakeClock()
	st := store.NewFakeStore(0, time.Second)
	a := newCollector(t, testConfig(), st, clock)
	id := uInt64ToTraceID(3)
	a.consume(traces(id, failing(1)))
	for range 5 {
		fleetTick(clock, a)
	}
	require.Len(t, a.forwarded(id), 1)

	clock.Advance(time.Minute)
	b := newCollector(t, testConfig(), st, clock)
	b.consume(traces(id, healthy(2)))
	fleetTick(clock, b)
	assert.Len(t, b.forwarded(id), 1)
}

func TestRedisUnavailable(t *testing.T) {
	tests := []struct {
		name            string
		behavior        RedisUnavailableBehavior
		wantErrorKept   bool
		wantProbKept    bool
		wantHealthyKept bool
	}{
		{name: "keep_local", behavior: KeepLocal, wantErrorKept: true, wantProbKept: true},
		{name: "probabilistic_only", behavior: ProbabilisticOnly, wantErrorKept: false, wantProbKept: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clock := newFakeClock()
			cfg := testConfig()
			cfg.RedisUnavailableBehavior = tt.behavior
			cfg.Policies = append(cfg.Policies, PolicyCfg{
				Name: "baseline", Type: Probabilistic,
				ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: 10},
			})
			st := store.NewFakeStore(0, time.Second)
			st.FailAll(errRedisDown)
			c := newCollector(t, cfg, st, clock)

			var errID, probID, healthyID pcommon.TraceID
			for i := uint64(1); errID.IsEmpty() || probID.IsEmpty() || healthyID.IsEmpty(); i++ {
				id := uInt64ToTraceID(i)
				switch {
				case c.p.probabilistic[0].Keep(id):
					probID = id
				case errID.IsEmpty():
					errID = id
				default:
					healthyID = id
				}
			}
			c.consume(traces(errID, failing(1)))
			c.consume(traces(probID, healthy(2)))
			c.consume(traces(healthyID, healthy(3)))
			for range 5 {
				fleetTick(clock, c)
			}
			assert.Equal(t, tt.wantErrorKept, len(c.forwarded(errID)) == 1, "error trace")
			assert.Equal(t, tt.wantProbKept, len(c.forwarded(probID)) == 1, "probabilistic trace")
			assert.Equal(t, tt.wantHealthyKept, len(c.forwarded(healthyID)) == 1, "healthy trace")
			assert.True(t, c.p.redisFailed)
		})
	}
}

func TestRedisRecovers(t *testing.T) {
	clock := newFakeClock()
	st := store.NewFakeStore(0, time.Second)
	st.FailAll(errRedisDown)
	c := newCollector(t, testConfig(), st, clock)
	c.consume(traces(uInt64ToTraceID(1), healthy(1)))
	assert.True(t, c.p.redisFailed)

	st.FailAll(nil)
	c.consume(traces(uInt64ToTraceID(2), healthy(2)))
	assert.False(t, c.p.redisFailed)
}

func TestRedisFailsOnlyForSomeTraces(t *testing.T) {
	// A key-level failure (e.g. one unreachable slot) only affects that trace.
	clock := newFakeClock()
	st := store.NewFakeStore(0, time.Second)
	a := newCollector(t, testConfig(), st, clock)
	b := newCollector(t, testConfig(), st, clock)
	broken, fine := uInt64ToTraceID(1), uInt64ToTraceID(2)

	a.consume(traces(broken, failing(1)))
	a.consume(traces(fine, failing(2)))
	st.FailKey(store.Key{TraceID: broken}, errRedisDown)
	b.consume(traces(broken, healthy(3)))
	b.consume(traces(fine, healthy(4)))
	for range 5 {
		fleetTick(clock, a, b)
	}
	assert.Len(t, b.forwarded(fine), 1, "unaffected trace is decided normally")
	assert.Empty(t, b.forwarded(broken), "B cannot read the keep and has no local reason to keep")
	assert.Len(t, a.forwarded(broken), 1, "A matched locally and keep_local applies")
}

func TestRateLimit(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.RateLimit = RateLimitConfig{TracesPerWindow: 2, Window: time.Minute}
	st := store.NewFakeStore(2, time.Minute)
	c := newCollector(t, cfg, st, clock)

	ids := []pcommon.TraceID{uInt64ToTraceID(1), uInt64ToTraceID(2), uInt64ToTraceID(3)}
	for i, id := range ids {
		c.consume(traces(id, failing(uint64(i))))
	}
	// A second error span on a kept trace does not count again.
	c.consume(traces(ids[0], failing(10)))
	for range 5 {
		fleetTick(clock, c)
	}
	assert.Len(t, c.forwarded(ids[0]), 2)
	assert.Len(t, c.forwarded(ids[1]), 1)
	assert.Empty(t, c.forwarded(ids[2]), "over the rate limit")
	assert.Equal(t, 3, st.Calls().AllowRate)
}

func TestRateLimitFallsBackToLocalLimiter(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.RateLimit = RateLimitConfig{TracesPerWindow: 1, Window: time.Minute}
	st := store.NewFakeStore(1, time.Minute)
	st.FailAll(errRedisDown)
	c := newCollector(t, cfg, st, clock)

	first, second := uInt64ToTraceID(1), uInt64ToTraceID(2)
	c.consume(traces(first, failing(1)))
	c.consume(traces(second, failing(2)))
	for range 5 {
		fleetTick(clock, c)
	}
	assert.Len(t, c.forwarded(first), 1, "keep_local keeps the first error")
	assert.Empty(t, c.forwarded(second), "the local limiter still caps keeps")
}

func TestTenantScopesKeys(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.TenantKey = "tenant.id"
	st := store.NewFakeStore(0, time.Second)
	c := newCollector(t, cfg, st, clock)
	id := uInt64ToTraceID(1)

	f := failing(1)
	f.tenant = "acme"
	c.consume(traces(id, f))
	_, ok := st.Kept(store.Key{Tenant: "acme", TraceID: id})
	assert.True(t, ok)
	_, ok = st.Kept(store.Key{TraceID: id})
	assert.False(t, ok)
}

func TestTenantFromSpanAttribute(t *testing.T) {
	cfg := testConfig()
	cfg.TenantKey = "tenant.id"
	p := &distributedTailSamplingProcessor{cfg: cfg}

	rs := ptrace.NewResourceSpans()
	spans := rs.ScopeSpans().AppendEmpty().Spans()
	spans.AppendEmpty()
	spans.AppendEmpty().Attributes().PutStr("tenant.id", "from-span")
	assert.Equal(t, "from-span", p.tenantOf(rs))

	rs.Resource().Attributes().PutStr("tenant.id", "from-resource")
	assert.Equal(t, "from-resource", p.tenantOf(rs))

	assert.Empty(t, p.tenantOf(ptrace.NewResourceSpans()))
}

func TestEvictionForwardsKnownKeptTraces(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.NumTraces = 2
	c := newCollector(t, cfg, store.NewFakeStore(0, time.Second), clock)
	errID, healthyID, third, fourth := uInt64ToTraceID(1), uInt64ToTraceID(2), uInt64ToTraceID(3), uInt64ToTraceID(4)

	c.consume(traces(errID, failing(1)))
	c.consume(traces(healthyID, healthy(2)))
	c.consume(traces(third, healthy(3))) // evicts errID: known kept, forwarded now
	assert.Len(t, c.forwarded(errID), 1)
	c.consume(traces(fourth, healthy(4))) // evicts healthyID: dropped
	assert.Empty(t, c.forwarded(healthyID))
	assert.Len(t, c.p.idToTrace, 2)

	// Evicted traces are decided: late spans follow the cached decision.
	c.consume(traces(errID, healthy(5)))
	assert.Len(t, c.forwarded(errID), 2)
}

func TestBlockOnOverflowWaitsForSpace(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.NumTraces = 1
	cfg.BlockOnOverflow = true
	c := newCollector(t, cfg, store.NewFakeStore(0, time.Second), clock)
	first, second := uInt64ToTraceID(1), uInt64ToTraceID(2)

	blocked := make(chan struct{})
	c.p.onWaitForSpace = func() { close(blocked) }

	c.consume(traces(first, failing(1)))
	require.NoError(t, c.p.ConsumeTraces(t.Context(), traces(second, healthy(2))))
	// Wait until the event loop is blocked on the second trace; it stays
	// blocked until the first is decided, while ticks keep running.
	<-blocked
	for range 5 {
		fleetTick(clock, c)
	}
	c.sync()
	assert.Len(t, c.forwarded(first), 1, "the first trace is decided normally, not evicted")
	_, buffered := c.p.idToTrace[second]
	assert.True(t, buffered, "the second trace is buffered once space is free")
}

func TestShutdownWhileBlockedOnOverflow(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.NumTraces = 1
	cfg.BlockOnOverflow = true
	c := newCollector(t, cfg, store.NewFakeStore(0, time.Second), clock)
	blocked := make(chan struct{})
	c.p.onWaitForSpace = func() { close(blocked) }
	first, second := uInt64ToTraceID(1), uInt64ToTraceID(2)

	c.consume(traces(first, failing(1)))
	require.NoError(t, c.p.ConsumeTraces(t.Context(), traces(second, failing(2))))
	<-blocked
	c.shutdown() // must not hang; pending traces are still decided
	assert.Len(t, c.forwarded(first), 1)
	assert.Len(t, c.forwarded(second), 1)
}

func TestMaximumTraceSize(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.MaximumTraceSizeBytes = 200
	c := newCollector(t, cfg, store.NewFakeStore(0, time.Second), clock)
	id := uInt64ToTraceID(1)

	c.consume(traces(id, failing(1)))
	c.consume(traces(id, healthy(2), healthy(3), healthy(4), healthy(5)))
	for range 5 {
		fleetTick(clock, c)
	}
	assert.Empty(t, c.forwarded(id), "oversized traces are dropped, as in tail_sampling")
	_, isKept, found := c.p.cache.lookup(id)
	assert.True(t, found)
	assert.False(t, isKept)
}

func TestShutdownDecidesPendingTraces(t *testing.T) {
	clock := newFakeClock()
	c := newCollector(t, testConfig(), store.NewFakeStore(0, time.Second), clock)
	errID, healthyID := uInt64ToTraceID(1), uInt64ToTraceID(2)

	c.consume(traces(errID, failing(1)))
	c.consume(traces(healthyID, healthy(2)))
	c.shutdown()
	assert.Len(t, c.forwarded(errID), 1)
	assert.Empty(t, c.forwarded(healthyID))
}

func TestShutdownDropsPendingTraces(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.DropPendingTracesOnShutdown = true
	st := store.NewFakeStore(0, time.Second)
	c := newCollector(t, cfg, st, clock)
	id := uInt64ToTraceID(1)

	c.consume(traces(id, failing(1)))
	c.shutdown()
	assert.Empty(t, c.forwarded(id))
	_, ok := st.Kept(store.Key{TraceID: id})
	assert.True(t, ok, "queued keep writes are still flushed for other collectors")
}

func TestShutdownCancelsSlowStoreCalls(t *testing.T) {
	clock := newFakeClock()
	st := &blockingStore{FakeStore: store.NewFakeStore(0, time.Second), release: make(chan struct{})}
	c := newCollector(t, testConfig(), st, clock)
	id := uInt64ToTraceID(1)
	c.consume(traces(id, failing(1)))

	st.block.Store(true)
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // shutdown deadline already passed
	require.NoError(t, c.p.Shutdown(ctx))
	assert.Len(t, c.forwarded(id), 1, "keep_local applies when the final read is cancelled")
}

// blockingStore makes GetDecisions wait until its context is done, like a
// Redis that has stopped answering.
type blockingStore struct {
	*store.FakeStore
	block   atomicBool
	release chan struct{}
}

func (s *blockingStore) GetDecisions(ctx context.Context, keys []store.Key) []store.Decision {
	if !s.block.Load() {
		return s.FakeStore.GetDecisions(ctx, keys)
	}
	<-ctx.Done()
	out := make([]store.Decision, len(keys))
	for i := range out {
		out[i].Err = ctx.Err()
	}
	return out
}

type atomicBool struct {
	mu sync.Mutex
	v  bool
}

func (b *atomicBool) Store(v bool) { b.mu.Lock(); b.v = v; b.mu.Unlock() }

func (b *atomicBool) Load() bool { b.mu.Lock(); defer b.mu.Unlock(); return b.v }

func TestQueueFullFallsBack(t *testing.T) {
	// When the I/O queue is full, store work is refused and handled as if
	// Redis were unreachable. Driven directly on one goroutine: no event loop
	// or worker runs, and the queue has no free slot.
	for _, tt := range []struct {
		behavior RedisUnavailableBehavior
		wantKept bool
	}{
		{KeepLocal, true},
		{ProbabilisticOnly, false},
	} {
		t.Run(string(tt.behavior), func(t *testing.T) {
			cfg := testConfig()
			cfg.RedisUnavailableBehavior = tt.behavior
			sink := new(consumertest.TracesSink)
			p, err := newDistributedTailSamplingProcessor(processortest.NewNopSettings(metadata.Type), cfg, sink)
			require.NoError(t, err)
			p.ctx = t.Context()
			p.decisionBatcher, err = idbatcher.New(5, 0)
			require.NoError(t, err)
			p.ioJobs = make(chan ioJob) // unbuffered with no reader: always full

			id := uInt64ToTraceID(1)
			for _, tb := range splitResourceSpansByTrace(traces(id, failing(1)).ResourceSpans().At(0)) {
				p.processTrace(tb)
			}
			require.Contains(t, p.idToTrace, id)
			assert.Equal(t, keepFailed, p.idToTrace[id].keepStatus)
			assert.True(t, p.redisFailed)

			// The decision read cannot be queued either: decided at once.
			p.requestDecisions(idbatcher.Batch{id: {}})
			assert.Equal(t, tt.wantKept, sink.SpanCount() == 1)
		})
	}
}

func TestStartFailsOnStoreError(t *testing.T) {
	cfg := testConfig()
	p, err := newDistributedTailSamplingProcessor(processortest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())
	require.NoError(t, err)
	p.newStore = func(context.Context) (store.DecisionStore, error) { return nil, errRedisDown }
	assert.ErrorIs(t, p.Start(t.Context(), componenttest.NewNopHost()), errRedisDown)
	assert.NoError(t, p.Shutdown(t.Context()))
}

func TestBuildPoliciesRejectsInvalid(t *testing.T) {
	_, _, err := buildPolicies([]PolicyCfg{{Name: "x", Type: StatusCode}})
	assert.Error(t, err)
	_, _, err = buildPolicies([]PolicyCfg{{Name: "x", Type: "always_sample"}})
	assert.ErrorContains(t, err, "unknown type")
}

func TestKnownKept(t *testing.T) {
	ten, err := sampling.ProbabilityToThreshold(0.1)
	require.NoError(t, err)
	tests := []struct {
		name       string
		state      traceState
		behavior   RedisUnavailableBehavior
		wantPolicy string
		wantTh     sampling.Threshold
		wantOK     bool
	}{
		{name: "pending", state: traceState{keepPolicy: "errors", keepStatus: keepPending}, behavior: KeepLocal, wantPolicy: "errors", wantTh: sampling.AlwaysSampleThreshold, wantOK: true},
		{name: "written", state: traceState{keepPolicy: "errors", keepStatus: keepWritten}, behavior: ProbabilisticOnly, wantPolicy: "errors", wantTh: sampling.AlwaysSampleThreshold, wantOK: true},
		{name: "failed_keep_local", state: traceState{keepPolicy: "errors", keepStatus: keepFailed}, behavior: KeepLocal, wantPolicy: "errors", wantTh: sampling.AlwaysSampleThreshold, wantOK: true},
		{name: "failed_probabilistic_only", state: traceState{keepPolicy: "errors", keepStatus: keepFailed}, behavior: ProbabilisticOnly},
		{name: "rate_limited", state: traceState{keepPolicy: "errors", keepStatus: keepRateLimited}, behavior: KeepLocal},
		{name: "rate_limited_but_probabilistic", state: traceState{keepPolicy: "errors", keepStatus: keepRateLimited, probPolicy: "base", probThreshold: ten}, behavior: KeepLocal, wantPolicy: "base", wantTh: ten, wantOK: true},
		{name: "nothing", behavior: KeepLocal},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			name, _, th, ok := tt.state.knownKept(tt.behavior)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantPolicy, name)
			assert.Equal(t, tt.wantTh, th)
		})
	}
}

func TestEvictsProbabilisticTrace(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	cfg.NumTraces = 1
	cfg.Policies = append(cfg.Policies, PolicyCfg{
		Name: "all", Type: Probabilistic, ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: 100},
	})
	c := newCollector(t, cfg, store.NewFakeStore(0, time.Second), clock)
	first := uInt64ToTraceID(1)
	c.consume(traces(first, healthy(1)))
	c.consume(traces(uInt64ToTraceID(2), healthy(2)))
	spans := c.forwarded(first)
	require.Len(t, spans, 1)
	assert.Equal(t, "ot=th:0", spans[0].TraceState().AsRaw(), "100% maps to th=0")
}

func TestBlockOnOverflowEvictsDecidedTraceFirst(t *testing.T) {
	// Without a decision cache, decided traces stay in memory for late spans;
	// a blocked ingest frees them before waiting.
	clock := newFakeClock()
	cfg := testConfig()
	cfg.NumTraces = 1
	cfg.BlockOnOverflow = true
	cfg.DecisionCache = DecisionCacheConfig{}
	c := newCollector(t, cfg, store.NewFakeStore(0, time.Second), clock)
	first, second := uInt64ToTraceID(1), uInt64ToTraceID(2)

	c.consume(traces(first, failing(1)))
	for range 5 {
		fleetTick(clock, c)
	}
	require.Len(t, c.forwarded(first), 1)
	c.consume(traces(second, healthy(2)))
	_, buffered := c.p.idToTrace[second]
	assert.True(t, buffered)
	_, stillThere := c.p.idToTrace[first]
	assert.False(t, stillThere)
}

func TestForwardErrorIsLogged(t *testing.T) {
	clock := newFakeClock()
	cfg := testConfig()
	p, err := newDistributedTailSamplingProcessor(processortest.NewNopSettings(metadata.Type), cfg,
		consumertest.NewErr(errors.New("downstream full")),
		withStore(store.NewFakeStore(0, time.Second)), withClock(clock.Now), withManualTicks())
	require.NoError(t, err)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	c := &collector{t: t, p: p, sink: new(consumertest.TracesSink)}
	c.consume(traces(uInt64ToTraceID(1), failing(1)))
	for range 5 {
		fleetTick(clock, c) // releasing the trace must not fail or block
	}
	require.NoError(t, p.Shutdown(t.Context()))
}

func TestNewRedisStore(t *testing.T) {
	srv := miniredis.RunT(t)
	cfg := testConfig()
	cfg.Redis.Endpoint = srv.Addr()
	p, err := newDistributedTailSamplingProcessor(processortest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())
	require.NoError(t, err)
	s, err := p.newRedisStore(t.Context())
	require.NoError(t, err)
	require.NoError(t, s.Close())

	// Unreachable at startup: a warning, not an error.
	cfg.Redis.Endpoint = "127.0.0.1:0"
	s, err = p.newRedisStore(t.Context())
	require.NoError(t, err)
	require.NoError(t, s.Close())

	// Invalid TLS settings fail.
	cfg.Redis.TLS = configtls.ClientConfig{Config: configtls.Config{CAFile: "testdata/missing.pem"}}
	_, err = p.newRedisStore(t.Context())
	assert.Error(t, err)
}
