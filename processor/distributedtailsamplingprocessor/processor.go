// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor"

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"runtime"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/sampling"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/idbatcher"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/policy"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"
)

// errQueueFull is reported for a store call that could not be queued because
// the I/O queue was full. It is handled like an unreachable Redis.
var errQueueFull = errors.New("redis work queue is full")

// decision is the final outcome for a trace on this collector.
type decision int

const (
	undecided decision = iota
	kept
	dropped
)

// traceState is everything this collector holds for one trace. It mirrors the
// tail_sampling processor's TraceData, plus the distributed-decision state.
type traceState struct {
	batches   ptrace.Traces
	spanCount int64
	sizeBytes uint64
	tenant    string

	arrival       time.Time
	deleteElement *list.Element
	batchID       uint64

	// keepPolicy is the first keep policy that matched a span seen here.
	keepPolicy string
	keepStatus keepStatus
	// probPolicy is the probabilistic policy that keeps this trace, if any.
	// It depends only on the trace ID, so it is computed once.
	probPolicy    string
	probThreshold sampling.Threshold

	// lateArrival is set when this collector first saw the trace after its
	// shared deadline had already passed.
	lateArrival bool
	// deciding is set while the shared decision is being read.
	deciding  bool
	decision  decision
	threshold sampling.Threshold
}

// knownKept reports whether the trace will be kept whatever other collectors
// do: a keep policy matched here and its keep was (or will be) recorded, or
// the probabilistic policy keeps it.
func (t *traceState) knownKept(behavior RedisUnavailableBehavior) (policyName, source string, th sampling.Threshold, ok bool) {
	switch t.keepStatus {
	case keepPending, keepWritten:
		return t.keepPolicy, sourceLocalKeep, sampling.AlwaysSampleThreshold, true
	case keepFailed:
		if behavior == KeepLocal {
			return t.keepPolicy, sourceLocalKeep, sampling.AlwaysSampleThreshold, true
		}
	}
	if t.probPolicy != "" {
		return t.probPolicy, sourceProbabilistic, t.probThreshold, true
	}
	return "", sourceNone, sampling.Threshold{}, false
}

type distributedTailSamplingProcessor struct {
	ctx    context.Context
	cancel context.CancelFunc

	set       processor.Settings
	logger    *zap.Logger
	telemetry *metadata.TelemetryBuilder
	// trigger is recorded on decisions: deadline, or shutdown once stopping.
	trigger      string
	cfg          *Config
	nextConsumer consumer.Traces

	keepPolicies  []policy.KeepPolicy
	probabilistic []*policy.Probabilistic

	// Event-loop state, as in the tail_sampling processor.
	idToTrace        map[pcommon.TraceID]*traceState
	deleteTraceQueue *list.List
	decisionBatcher  idbatcher.Batcher
	cache            *decisionCache
	tickerFrequency  time.Duration
	manualTicks      bool
	// waitingForSpace is set while ingest is blocked by block_on_overflow;
	// no further spans are taken from workChan until space is found.
	waitingForSpace bool
	numBatches      uint64

	workChan chan []traceBatch
	doneChan chan struct{}
	// stopping is closed when Shutdown starts. Ingest blocked by
	// block_on_overflow gives up waiting so that shutdown can proceed.
	stopping chan struct{}
	// onWaitForSpace, if set, is called when ingest starts waiting for space.
	// Tests use it to know the event loop is blocked.
	onWaitForSpace func()
	// tickChan triggers a tick, waits for its reads to be applied, and
	// responds on the provided channel. Used in tests for determinism.
	tickChan chan chan struct{}
	// syncChan waits until all store work queued so far has been applied.
	syncChan chan chan struct{}

	// Store access, through the I/O worker.
	newStore    func(context.Context) (store.DecisionStore, error)
	store       store.DecisionStore
	ioJobs      chan ioJob
	ioResults   chan ioResult
	ioCancel    context.CancelFunc
	redisFailed bool

	now func() time.Time
}

// option customizes the processor in tests.
type option func(*distributedTailSamplingProcessor)

// withStore replaces the Redis store, typically with a store.FakeStore.
func withStore(s store.DecisionStore) option {
	return func(p *distributedTailSamplingProcessor) {
		p.newStore = func(context.Context) (store.DecisionStore, error) { return s, nil }
	}
}

// withClock replaces the wall clock.
func withClock(now func() time.Time) option {
	return func(p *distributedTailSamplingProcessor) { p.now = now }
}

// withManualTicks disables the ticker: tests drive every tick through
// tickChan, together with withClock.
func withManualTicks() option {
	return func(p *distributedTailSamplingProcessor) { p.manualTicks = true }
}

func newDistributedTailSamplingProcessor(set processor.Settings, cfg *Config, next consumer.Traces, opts ...option) (*distributedTailSamplingProcessor, error) {
	keep, prob, err := buildPolicies(cfg.Policies)
	if err != nil {
		return nil, err
	}
	c, err := newDecisionCache(cfg.DecisionCache)
	if err != nil {
		return nil, err
	}
	tb, err := metadata.NewTelemetryBuilder(set.TelemetrySettings)
	if err != nil {
		return nil, err
	}
	p := &distributedTailSamplingProcessor{
		set:              set,
		logger:           set.Logger,
		telemetry:        tb,
		trigger:          triggerDeadline,
		ctx:              context.Background(),
		cfg:              cfg,
		nextConsumer:     next,
		keepPolicies:     keep,
		probabilistic:    prob,
		idToTrace:        make(map[pcommon.TraceID]*traceState, cfg.NumTraces),
		deleteTraceQueue: list.New(),
		cache:            c,
		tickerFrequency:  time.Second,
		workChan:         make(chan []traceBatch, runtime.NumCPU()),
		stopping:         make(chan struct{}),
		tickChan:         make(chan chan struct{}),
		syncChan:         make(chan chan struct{}),
		now:              time.Now,
	}
	p.newStore = p.newRedisStore
	for _, o := range opts {
		o(p)
	}
	return p, nil
}

func buildPolicies(cfgs []PolicyCfg) ([]policy.KeepPolicy, []*policy.Probabilistic, error) {
	var keep []policy.KeepPolicy
	var prob []*policy.Probabilistic
	for i := range cfgs {
		c := &cfgs[i]
		switch c.Type {
		case StatusCode:
			sc, err := policy.NewStatusCode(c.Name, c.StatusCodeCfg.StatusCodes)
			if err != nil {
				return nil, nil, err
			}
			keep = append(keep, sc)
		case Latency:
			keep = append(keep, policy.NewLatency(c.Name, c.LatencyCfg.ThresholdMs, c.LatencyCfg.UpperThresholdMs))
		case Probabilistic:
			prob = append(prob, policy.NewProbabilistic(c.Name, c.ProbabilisticCfg.HashSalt, c.ProbabilisticCfg.SamplingPercentage))
		default:
			return nil, nil, fmt.Errorf("policy %q: unknown type %q", c.Name, c.Type)
		}
	}
	return keep, prob, nil
}

func (p *distributedTailSamplingProcessor) newRedisStore(ctx context.Context) (store.DecisionStore, error) {
	client, err := newRedisClient(ctx, &p.cfg.Redis)
	if err != nil {
		return nil, err
	}
	window := p.cfg.DecisionWait + p.cfg.DecisionGrace
	s, err := store.NewRedisStore(client, store.RedisOptions{
		KeyPrefix:     p.cfg.KeyPrefix,
		KeepTTL:       p.cfg.KeyTTL,
		FirstSeenTTL:  2 * window,
		ReadBatchSize: p.cfg.ReadBatchSize,
		RateLimit:     p.cfg.RateLimit.TracesPerWindow,
		RateWindow:    p.cfg.RateLimit.Window,
		CallTimeout:   callTimeout(&p.cfg.Redis),
	})
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	if err := s.Ping(ctx); err != nil {
		// Like the redis_fleet_tracker extension, an unreachable Redis does
		// not prevent startup: redis_unavailable_behavior applies until it
		// becomes reachable.
		p.logger.Warn("Redis is not reachable at startup; continuing", zap.String("endpoint", p.cfg.Redis.Endpoint), zap.Error(err))
	}
	return s, nil
}

// Start implements component.Component.
func (p *distributedTailSamplingProcessor) Start(ctx context.Context, _ component.Host) error {
	s, err := p.newStore(ctx)
	if err != nil {
		return err
	}
	p.store = s

	// One batch per tick of decision_wait + decision_grace, rounded up.
	window := p.cfg.DecisionWait + p.cfg.DecisionGrace
	p.numBatches = max(1, uint64((window+p.tickerFrequency-1)/p.tickerFrequency))
	p.decisionBatcher, err = idbatcher.New(p.numBatches, p.cfg.ExpectedNewTracesPerSec)
	if err != nil {
		return err
	}

	p.ctx, p.cancel = context.WithCancel(context.Background())
	ioCtx, ioCancel := context.WithCancel(context.Background())
	p.ioCancel = ioCancel
	p.ioJobs = make(chan ioJob, p.cfg.NumTraces)
	p.ioResults = make(chan ioResult, runtime.NumCPU())
	w := &ioWorker{
		store:     p.store,
		jobs:      p.ioJobs,
		results:   p.ioResults,
		now:       p.now,
		rateLimit: newLocalRateLimiter(p.cfg.RateLimit.TracesPerWindow, p.cfg.RateLimit.Window),
		telemetry: p.telemetry,
	}
	go w.run(ioCtx)

	p.doneChan = make(chan struct{})
	go p.loop()
	return nil
}

// Shutdown implements component.Component. Pending traces are decided (or
// dropped, with drop_pending_traces_on_shutdown) before it returns. If ctx
// ends first, outstanding store calls are cancelled so shutdown completes.
func (p *distributedTailSamplingProcessor) Shutdown(ctx context.Context) error {
	defer p.telemetry.Shutdown()
	if p.doneChan == nil {
		return nil
	}
	// All receivers are shut down before processors, so nothing sends anymore.
	close(p.stopping)
	close(p.workChan)
	select {
	case <-p.doneChan:
	case <-ctx.Done():
		p.ioCancel()
		<-p.doneChan
	}
	p.ioCancel()
	p.cancel()
	return p.store.Close()
}

// Capabilities implements consumer.Traces.
func (*distributedTailSamplingProcessor) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: true}
}

// ConsumeTraces implements consumer.Traces. Spans are split by trace ID and
// handed to the event loop, as in the tail_sampling processor.
func (p *distributedTailSamplingProcessor) ConsumeTraces(_ context.Context, td ptrace.Traces) error {
	var batches []traceBatch
	for _, rss := range td.ResourceSpans().All() {
		batches = append(batches, splitResourceSpansByTrace(rss)...)
	}
	if len(batches) > 0 {
		p.workChan <- batches
	}
	return nil
}

func (p *distributedTailSamplingProcessor) loop() {
	defer close(p.doneChan)
	tickChan, stop := p.newTicker()
	defer stop()
	for p.iter(tickChan, p.workChan) {
	}
}

func (p *distributedTailSamplingProcessor) newTicker() (<-chan time.Time, func()) {
	if p.manualTicks {
		return nil, func() {}
	}
	ticker := time.NewTicker(p.tickerFrequency)
	return ticker.C, ticker.Stop
}

// drainWork processes span batches that are already queued, without waiting.
// Ticks and syncs call it first, so a decision accounts for every span received
// before it, and tests are deterministic.
func (p *distributedTailSamplingProcessor) drainWork() {
	if p.waitingForSpace {
		return
	}
	for {
		select {
		case batch, ok := <-p.workChan:
			if !ok {
				return
			}
			for _, tb := range batch {
				p.processTrace(tb)
			}
		default:
			return
		}
	}
}

func (p *distributedTailSamplingProcessor) iter(tickChan <-chan time.Time, workChan <-chan []traceBatch) bool {
	// While blocked by block_on_overflow (workChan is nil), stop waiting when
	// shutdown starts; the main loop then sees workChan closed.
	var stopping chan struct{}
	if workChan == nil {
		stopping = p.stopping
	}
	select {
	case <-p.ctx.Done():
		return false
	case <-stopping:
		return false
	case batch, ok := <-workChan:
		if !ok {
			p.shutdownPending()
			return false
		}
		for _, tb := range batch {
			p.processTrace(tb)
		}
	case <-tickChan:
		p.drainWork()
		p.onTick()
	case done := <-p.tickChan:
		p.drainWork()
		p.onTick()
		p.requestSync(done)
	case done := <-p.syncChan:
		p.drainWork()
		p.requestSync(done)
	case res := <-p.ioResults:
		p.applyResult(res)
	}
	return true
}

// processTrace handles the spans of one trace from one incoming batch.
func (p *distributedTailSamplingProcessor) processTrace(tb traceBatch) {
	if d, isKept, found := p.cache.lookup(tb.id); found {
		p.handleDecidedSpans(tb, resolutionDecisionCache, isKept, d.threshold)
		return
	}

	t, ok := p.idToTrace[tb.id]
	if !ok {
		if uint64(len(p.idToTrace)) >= p.cfg.NumTraces {
			p.waitForSpace()
		}
		t = p.newTrace(tb)
	}

	if t.decision != undecided {
		// Decided, but the decision cache is disabled or has forgotten it.
		p.handleDecidedSpans(tb, resolutionDecidedTrace, t.decision == kept, t.threshold)
		return
	}

	if p.cfg.MaximumTraceSizeBytes > 0 {
		var m ptrace.ProtoMarshaler
		t.sizeBytes += uint64(m.ResourceSpansSize(tb.rss))
		if t.sizeBytes > p.cfg.MaximumTraceSizeBytes {
			p.logger.Debug("Dropping trace larger than maximum_trace_size_bytes", zap.Stringer("id", tb.id))
			p.telemetry.ProcessorDistributedTailSamplingTracesDroppedTooLarge.Add(p.ctx, 1)
			p.decisionBatcher.RemoveFromBatch(tb.id, t.batchID)
			p.releaseDropped(tb.id, t)
			return
		}
	}

	if t.keepPolicy == "" {
		if name, ok := p.matchKeepPolicy(tb.rss); ok {
			t.keepPolicy = name
			t.keepStatus = p.enqueueKeep(store.Key{Tenant: t.tenant, TraceID: tb.id}, name)
		}
	}

	t.spanCount += tb.spanCount
	appendToTraces(t.batches, tb.rss)
}

func (p *distributedTailSamplingProcessor) newTrace(tb traceBatch) *traceState {
	t := &traceState{
		batches: ptrace.NewTraces(),
		tenant:  p.tenantOf(tb.rss),
		arrival: p.now(),
	}
	for _, pr := range p.probabilistic {
		if !pr.Keep(tb.id) {
			continue
		}
		// Least strict threshold among the policies that keep the trace
		// (ASSUMPTIONS.md, E3).
		if t.probPolicy == "" || sampling.ThresholdLessThan(pr.Threshold(), t.probThreshold) {
			t.probPolicy = pr.Name()
			t.probThreshold = pr.Threshold()
		}
	}
	p.idToTrace[tb.id] = t
	p.telemetry.ProcessorDistributedTailSamplingNewTraceIDReceived.Add(p.ctx, 1)
	t.batchID = p.decisionBatcher.AddToCurrentBatch(tb.id)
	t.deleteElement = p.deleteTraceQueue.PushBack(tb.id)

	key := store.Key{Tenant: t.tenant, TraceID: tb.id}
	if !p.enqueue(ioJob{firstSeen: &key}) {
		// Without the shared anchor the local deadline applies.
		p.rejected(opFirstSeen)
	}
	return t
}

// handleDecidedSpans forwards or drops spans of a trace that is already
// decided. A keep-worthy span on a dropped trace still records a keep, so
// collectors that have not decided yet can keep their parts.
func (p *distributedTailSamplingProcessor) handleDecidedSpans(tb traceBatch, resolution string, isKept bool, th sampling.Threshold) {
	p.telemetry.ProcessorDistributedTailSamplingLateSpans.Add(p.ctx, tb.spanCount, attrLateSpans(resolution, isKept))
	if isKept {
		td := ptrace.NewTraces()
		appendToTraces(td, tb.rss)
		policy.WriteEffectiveThreshold(td, th, p.countUnparseable)
		p.forwardSpans(td)
		return
	}
	if name, ok := p.matchKeepPolicy(tb.rss); ok {
		p.enqueueKeep(store.Key{Tenant: p.tenantOf(tb.rss), TraceID: tb.id}, name)
	}
}

func (p *distributedTailSamplingProcessor) matchKeepPolicy(rss ptrace.ResourceSpans) (string, bool) {
	for _, kp := range p.keepPolicies {
		if kp.Matches(rss) {
			return kp.Name(), true
		}
	}
	return "", false
}

// tenantOf returns the tenant of a batch: the tenant_key attribute on the
// resource, or else on the first span that has it.
func (p *distributedTailSamplingProcessor) tenantOf(rss ptrace.ResourceSpans) string {
	if p.cfg.TenantKey == "" {
		return ""
	}
	if v, ok := rss.Resource().Attributes().Get(p.cfg.TenantKey); ok {
		return v.AsString()
	}
	for _, ss := range rss.ScopeSpans().All() {
		for _, s := range ss.Spans().All() {
			if v, ok := s.Attributes().Get(p.cfg.TenantKey); ok {
				return v.AsString()
			}
		}
	}
	return ""
}

func (p *distributedTailSamplingProcessor) enqueueKeep(key store.Key, policyName string) keepStatus {
	if !p.enqueue(ioJob{keep: &keepJob{key: key, policy: policyName}}) {
		p.rejected(opMarkKeep)
		p.telemetry.ProcessorDistributedTailSamplingKeepWrites.Add(p.ctx, 1, attrKeepResult[resultFailed])
		return keepFailed
	}
	return keepPending
}

// enqueue hands a job to the I/O worker without blocking the event loop.
func (p *distributedTailSamplingProcessor) enqueue(j ioJob) bool {
	select {
	case p.ioJobs <- j:
		return true
	default:
		return false
	}
}

// requestSync asks the I/O worker to report back once every job queued so far
// is done; done is closed when that report is applied.
func (p *distributedTailSamplingProcessor) requestSync(done chan struct{}) {
	select {
	case p.ioJobs <- ioJob{barrier: done}:
	case <-p.ctx.Done():
		close(done)
	}
}

// waitForSpace makes room for a new trace, as in the tail_sampling processor.
func (p *distributedTailSamplingProcessor) waitForSpace() {
	if p.cfg.BlockOnOverflow {
		p.waitingForSpace = true
		defer func() { p.waitingForSpace = false }()
		if p.onWaitForSpace != nil {
			p.onWaitForSpace()
		}
		tickChan, stop := p.newTicker()
		defer stop()
		for uint64(len(p.idToTrace)) >= p.cfg.NumTraces {
			// Traces that are decided but kept in memory only for their late
			// spans can go first.
			if p.evictDecidedFront() {
				continue
			}
			if !p.iter(tickChan, nil) {
				return
			}
		}
		return
	}

	front := p.deleteTraceQueue.Front()
	if front == nil {
		p.logger.Error("deleteTraceQueue is empty, but we're waiting for space. This is a bug!")
		return
	}
	p.evict(front.Value.(pcommon.TraceID))
}

func (p *distributedTailSamplingProcessor) evictDecidedFront() bool {
	front := p.deleteTraceQueue.Front()
	if front == nil {
		return false
	}
	id := front.Value.(pcommon.TraceID)
	t, ok := p.idToTrace[id]
	if !ok || t.decision == undecided {
		return false
	}
	p.dropTrace(id)
	return true
}

// evict removes a trace to make room. Unlike the tail_sampling processor, an
// undecided trace that is already known to be kept is forwarded instead of
// dropped, so other collectors' parts are not left incomplete
// (ASSUMPTIONS.md, E21). The shared decision is not read, so eviction never
// waits for Redis.
func (p *distributedTailSamplingProcessor) evict(id pcommon.TraceID) {
	t, ok := p.idToTrace[id]
	if !ok {
		// Should not happen; drop the stale queue entry to avoid looping.
		p.deleteTraceQueue.Remove(p.deleteTraceQueue.Front())
		return
	}
	if t.decision == undecided {
		p.decisionBatcher.RemoveFromBatch(id, t.batchID)
		name, source, th, ok := t.knownKept(p.cfg.RedisUnavailableBehavior)
		p.telemetry.ProcessorDistributedTailSamplingTracesEvicted.Add(p.ctx, 1, attrSampled(ok))
		p.recordDecision(ok, source, name, triggerEviction)
		if ok {
			p.logger.Debug("Evicting trace known to be kept", zap.Stringer("id", id), zap.String("policy", name))
			p.releaseKept(id, t, name, th)
		} else {
			p.releaseDropped(id, t)
		}
	}
	p.dropTrace(id)
}

// onTick starts the decision for every trace whose deadline has passed.
func (p *distributedTailSamplingProcessor) onTick() {
	p.telemetry.ProcessorDistributedTailSamplingTracesOnMemory.Record(p.ctx, int64(len(p.idToTrace)))
	batch, _ := p.decisionBatcher.CloseCurrentAndTakeFirstBatch()
	p.requestDecisions(batch)
}

func (p *distributedTailSamplingProcessor) requestDecisions(batch idbatcher.Batch) {
	keys := make([]store.Key, 0, len(batch))
	for id := range batch {
		t, ok := p.idToTrace[id]
		if !ok || t.decision != undecided || t.deciding {
			continue
		}
		t.deciding = true
		keys = append(keys, store.Key{Tenant: t.tenant, TraceID: id})
	}
	if len(keys) == 0 {
		return
	}
	if !p.enqueue(ioJob{read: keys}) {
		p.rejected(opGetDecisions)
		for _, k := range keys {
			p.decide(k.TraceID, store.Decision{Err: errQueueFull})
		}
	}
}

func (p *distributedTailSamplingProcessor) applyResult(res ioResult) {
	for _, r := range res.firstSeen {
		p.applyAnchor(r)
	}
	for _, r := range res.keeps {
		if t, ok := p.idToTrace[r.id]; ok && t.keepStatus == keepPending {
			t.keepStatus = r.status
		}
		switch r.status {
		case keepWritten:
			p.telemetry.ProcessorDistributedTailSamplingKeepWrites.Add(p.ctx, 1, attrKeepResult[resultWritten])
		case keepRateLimited:
			p.telemetry.ProcessorDistributedTailSamplingKeepWrites.Add(p.ctx, 1, attrKeepResult[resultRateLimited])
		case keepFailed:
			p.telemetry.ProcessorDistributedTailSamplingKeepWrites.Add(p.ctx, 1, attrKeepResult[resultFailed])
			p.noteRedisFailure(errors.New("keep write failed"))
		}
	}
	for _, r := range res.reads {
		p.decide(r.id, r.decision)
	}
	for _, done := range res.barriers {
		close(done)
	}
}

// applyAnchor moves a trace's deadline to first_seen + decision_wait +
// decision_grace once the shared anchor is known. Deadlines only ever move
// earlier: a later anchor than our own sighting is ignored.
func (p *distributedTailSamplingProcessor) applyAnchor(r firstSeenResult) {
	if r.err != nil {
		p.noteRedisFailure(r.err)
		return
	}
	p.noteRedisSuccess()
	t, ok := p.idToTrace[r.id]
	if !ok || t.decision != undecided || t.deciding {
		return
	}
	deadline := r.anchor.Add(p.cfg.DecisionWait + p.cfg.DecisionGrace)
	if !t.arrival.Before(deadline) {
		t.lateArrival = true
	}
	remaining := deadline.Sub(p.now())
	var ticks uint64
	if remaining > 0 {
		ticks = uint64((remaining + p.tickerFrequency - 1) / p.tickerFrequency)
	}
	t.batchID = p.decisionBatcher.MoveToEarlierBatch(r.id, t.batchID, ticks)
}

// decide applies the final decision for a trace: kept if any collector
// recorded a keep, or the probabilistic policy keeps it; otherwise dropped.
// If the shared decision could not be read, redis_unavailable_behavior applies.
func (p *distributedTailSamplingProcessor) decide(id pcommon.TraceID, d store.Decision) {
	t, ok := p.idToTrace[id]
	if !ok || t.decision != undecided {
		return
	}
	t.deciding = false
	if d.Err != nil {
		p.noteRedisFailure(d.Err)
	} else {
		p.noteRedisSuccess()
	}

	var (
		source, name string
		th           sampling.Threshold
	)
	switch {
	case d.Err == nil && d.Keep:
		source, name, th = sourceRedisKeep, d.Policy, sampling.AlwaysSampleThreshold
	case t.keepStatus == keepFailed && p.cfg.RedisUnavailableBehavior == KeepLocal,
		d.Err != nil && p.cfg.RedisUnavailableBehavior == KeepLocal && (t.keepStatus == keepPending || t.keepStatus == keepWritten):
		source, name, th = sourceLocalKeep, t.keepPolicy, sampling.AlwaysSampleThreshold
	case t.probPolicy != "":
		source, name, th = sourceProbabilistic, t.probPolicy, t.probThreshold
	default:
		source = sourceNone
	}
	isKept := source != sourceNone

	p.recordDecision(isKept, source, name, p.trigger)
	if d.Err != nil {
		p.telemetry.ProcessorDistributedTailSamplingDecisionsRedisUnavailable.Add(p.ctx, 1, attrSampled(isKept))
	}
	if t.lateArrival {
		p.telemetry.ProcessorDistributedTailSamplingLateSpans.Add(p.ctx, t.spanCount, attrLateSpans(resolutionRedis, isKept))
	}
	if isKept {
		p.releaseKept(id, t, name, th)
	} else {
		p.releaseDropped(id, t)
	}
}

func (p *distributedTailSamplingProcessor) recordDecision(isKept bool, source, policyName, trigger string) {
	p.telemetry.ProcessorDistributedTailSamplingGlobalCountTracesSampled.Add(p.ctx, 1, attrGlobal(isKept))
	p.telemetry.ProcessorDistributedTailSamplingDecisions.Add(p.ctx, 1, attrDecision(isKept, source, policyName, trigger))
}

// rejected counts a store operation refused because the I/O queue was full.
func (p *distributedTailSamplingProcessor) rejected(op string) {
	p.telemetry.ProcessorDistributedTailSamplingRedisJobsRejected.Add(p.ctx, 1, attrOperation[op])
	p.noteRedisFailure(errQueueFull)
}

func (p *distributedTailSamplingProcessor) countUnparseable() {
	p.telemetry.ProcessorDistributedTailSamplingCountSpansWithUnparseableTracestate.Add(p.ctx, 1)
}

// releaseKept forwards a kept trace's spans with the effective threshold and
// records the decision, as the tail_sampling processor's releaseSampledTrace.
func (p *distributedTailSamplingProcessor) releaseKept(id pcommon.TraceID, t *traceState, policyName string, th sampling.Threshold) {
	t.decision = kept
	t.threshold = th
	policy.WriteEffectiveThreshold(t.batches, th, p.countUnparseable)
	p.forwardSpans(t.batches)
	t.batches = ptrace.NewTraces()
	if p.cache.recordKept(id, cachedDecision{policy: policyName, threshold: th}) {
		p.dropTrace(id)
	}
}

// releaseDropped discards a trace's spans and records the decision, as the
// tail_sampling processor's releaseNotSampledTrace.
func (p *distributedTailSamplingProcessor) releaseDropped(id pcommon.TraceID, t *traceState) {
	t.decision = dropped
	t.batches = ptrace.NewTraces()
	if p.cache.recordDropped(id) {
		p.dropTrace(id)
	}
}

// dropTrace removes the trace from memory, if it is there.
func (p *distributedTailSamplingProcessor) dropTrace(id pcommon.TraceID) {
	t, ok := p.idToTrace[id]
	if !ok {
		return
	}
	delete(p.idToTrace, id)
	if t.deleteElement != nil {
		p.deleteTraceQueue.Remove(t.deleteElement)
	}
}

func (p *distributedTailSamplingProcessor) forwardSpans(td ptrace.Traces) {
	if td.ResourceSpans().Len() == 0 {
		return
	}
	if err := p.nextConsumer.ConsumeTraces(p.ctx, td); err != nil {
		p.logger.Warn("Error sending spans to destination", zap.Error(err))
	}
}

// shutdownPending finishes every pending trace when the processor stops:
// decided with one final read (or dropped, with
// drop_pending_traces_on_shutdown), after which the I/O worker is drained.
func (p *distributedTailSamplingProcessor) shutdownPending() {
	p.trigger = triggerShutdown
	p.decisionBatcher.Stop()
	if !p.cfg.DropPendingTracesOnShutdown {
		for {
			batch, more := p.decisionBatcher.CloseCurrentAndTakeFirstBatch()
			p.requestDecisions(batch)
			if !more {
				break
			}
		}
	}
	close(p.ioJobs)
	for res := range p.ioResults {
		p.applyResult(res)
	}
	if p.cfg.DropPendingTracesOnShutdown {
		for id, t := range p.idToTrace {
			if t.decision == undecided {
				p.recordDecision(false, sourceNone, "", triggerShutdown)
				p.releaseDropped(id, t)
			}
		}
	}
}

func (p *distributedTailSamplingProcessor) noteRedisFailure(err error) {
	if !p.redisFailed {
		p.redisFailed = true
		p.logger.Warn("Redis is unavailable; applying redis_unavailable_behavior",
			zap.String("behavior", string(p.cfg.RedisUnavailableBehavior)), zap.Error(err))
	}
}

func (p *distributedTailSamplingProcessor) noteRedisSuccess() {
	if p.redisFailed {
		p.redisFailed = false
		p.logger.Info("Redis is available again")
	}
}

func appendToTraces(dest ptrace.Traces, rss ptrace.ResourceSpans) {
	rs := dest.ResourceSpans().AppendEmpty()
	rss.MoveTo(rs)
}
