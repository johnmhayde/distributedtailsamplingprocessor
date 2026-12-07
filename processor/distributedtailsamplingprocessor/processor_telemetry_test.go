// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/idbatcher"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/metadatatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"
)

var ignore = []metricdatatest.Option{metricdatatest.IgnoreTimestamp(), metricdatatest.IgnoreExemplars()}

func point(v int64, kv ...attribute.KeyValue) metricdata.DataPoint[int64] {
	return metricdata.DataPoint[int64]{Value: v, Attributes: attribute.NewSet(kv...)}
}

func decisionAttrs(sampled bool, source, policyName, trigger string) []attribute.KeyValue {
	return []attribute.KeyValue{
		attribute.Bool("sampled", sampled),
		attribute.String("decision_source", source),
		attribute.String("policy", policyName),
		attribute.String("trigger", trigger),
	}
}

func newTelemetryCollector(t *testing.T, cfg *Config, st store.DecisionStore) (*collector, *componenttest.Telemetry, *fakeClock) {
	t.Helper()
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() {
		require.NoError(t, tt.Shutdown(context.Background())) //nolint:usetesting // cleanup after ctx cancel
	})
	clock := newFakeClock()
	return newCollectorWithSettings(t, metadatatest.NewSettings(tt), cfg, st, clock), tt, clock
}

func TestTelemetryDeadlineDecisions(t *testing.T) {
	c, tt, clock := newTelemetryCollector(t, testConfig(), store.NewFakeStore(0, time.Second))
	c.consume(traces(uInt64ToTraceID(1), failing(1)))
	c.consume(traces(uInt64ToTraceID(2), healthy(2), healthy(3)))
	for range 5 {
		fleetTick(clock, c)
	}

	metadatatest.AssertEqualProcessorDistributedTailSamplingNewTraceIDReceived(t, tt,
		[]metricdata.DataPoint[int64]{point(2)}, ignore...)
	metadatatest.AssertEqualProcessorDistributedTailSamplingGlobalCountTracesSampled(t, tt,
		[]metricdata.DataPoint[int64]{
			point(1, attribute.Bool("sampled", true), attribute.String("decision", "sampled")),
			point(1, attribute.Bool("sampled", false), attribute.String("decision", "not_sampled")),
		}, ignore...)
	metadatatest.AssertEqualProcessorDistributedTailSamplingDecisions(t, tt,
		[]metricdata.DataPoint[int64]{
			point(1, decisionAttrs(true, sourceRedisKeep, "errors", triggerDeadline)...),
			point(1, decisionAttrs(false, sourceNone, "", triggerDeadline)...),
		}, ignore...)
	metadatatest.AssertEqualProcessorDistributedTailSamplingKeepWrites(t, tt,
		[]metricdata.DataPoint[int64]{point(1, attribute.String("result", resultWritten))}, ignore...)
	// Recorded at the start of each tick, before that tick's decisions.
	metadatatest.AssertEqualProcessorDistributedTailSamplingTracesOnMemory(t, tt,
		[]metricdata.DataPoint[int64]{point(2)}, ignore...)
	metadatatest.AssertEqualProcessorDistributedTailSamplingRedisOperationDuration(t, tt,
		[]metricdata.HistogramDataPoint[int64]{
			{Attributes: attribute.NewSet(attribute.String("operation", opFirstSeen))},
			{Attributes: attribute.NewSet(attribute.String("operation", opMarkKeep))},
			{Attributes: attribute.NewSet(attribute.String("operation", opAllowRate))},
			{Attributes: attribute.NewSet(attribute.String("operation", opGetDecisions))},
		}, append(ignore, metricdatatest.IgnoreValue())...)
}

func TestTelemetryRedisUnavailable(t *testing.T) {
	cfg := testConfig()
	cfg.RateLimit = RateLimitConfig{TracesPerWindow: 10, Window: time.Second}
	st := store.NewFakeStore(10, time.Second)
	st.FailAll(errRedisDown)
	c, tt, clock := newTelemetryCollector(t, cfg, st)
	c.consume(traces(uInt64ToTraceID(1), failing(1)))
	c.consume(traces(uInt64ToTraceID(2), healthy(2)))
	for range 5 {
		fleetTick(clock, c)
	}

	metadatatest.AssertEqualProcessorDistributedTailSamplingDecisions(t, tt,
		[]metricdata.DataPoint[int64]{
			point(1, decisionAttrs(true, sourceLocalKeep, "errors", triggerDeadline)...),
			point(1, decisionAttrs(false, sourceNone, "", triggerDeadline)...),
		}, ignore...)
	metadatatest.AssertEqualProcessorDistributedTailSamplingDecisionsRedisUnavailable(t, tt,
		[]metricdata.DataPoint[int64]{
			point(1, attribute.Bool("sampled", true)),
			point(1, attribute.Bool("sampled", false)),
		}, ignore...)
	metadatatest.AssertEqualProcessorDistributedTailSamplingRedisErrors(t, tt,
		[]metricdata.DataPoint[int64]{
			point(2, attribute.String("operation", opFirstSeen)),
			point(1, attribute.String("operation", opAllowRate)),
			point(1, attribute.String("operation", opMarkKeep)),
			point(2, attribute.String("operation", opGetDecisions)),
		}, ignore...)
	metadatatest.AssertEqualProcessorDistributedTailSamplingKeepWrites(t, tt,
		[]metricdata.DataPoint[int64]{point(1, attribute.String("result", resultFailed))}, ignore...)
}

func TestTelemetryRateLimited(t *testing.T) {
	cfg := testConfig()
	cfg.RateLimit = RateLimitConfig{TracesPerWindow: 1, Window: time.Minute}
	c, tt, _ := newTelemetryCollector(t, cfg, store.NewFakeStore(1, time.Minute))
	c.consume(traces(uInt64ToTraceID(1), failing(1)))
	c.consume(traces(uInt64ToTraceID(2), failing(2)))

	metadatatest.AssertEqualProcessorDistributedTailSamplingKeepWrites(t, tt,
		[]metricdata.DataPoint[int64]{
			point(1, attribute.String("result", resultWritten)),
			point(1, attribute.String("result", resultRateLimited)),
		}, ignore...)
}

func TestTelemetryLateSpans(t *testing.T) {
	st := store.NewFakeStore(0, time.Second)
	c, tt, clock := newTelemetryCollector(t, testConfig(), st)
	keptID, droppedID := uInt64ToTraceID(1), uInt64ToTraceID(2)
	c.consume(traces(keptID, failing(1)))
	c.consume(traces(droppedID, healthy(2)))
	for range 5 {
		fleetTick(clock, c)
	}
	c.consume(traces(keptID, healthy(3), healthy(4)))
	c.consume(traces(droppedID, healthy(5)))

	// A collector that first sees a trace after its shared deadline.
	clock.Advance(time.Minute)
	late := newCollectorWithSettings(t, metadatatest.NewSettings(tt), testConfig(), st, clock)
	late.consume(traces(keptID, healthy(6)))
	fleetTick(clock, late)

	metadatatest.AssertEqualProcessorDistributedTailSamplingLateSpans(t, tt,
		[]metricdata.DataPoint[int64]{
			point(2, attribute.String("resolution", resolutionDecisionCache), attribute.Bool("sampled", true)),
			point(1, attribute.String("resolution", resolutionDecisionCache), attribute.Bool("sampled", false)),
			point(1, attribute.String("resolution", resolutionRedis), attribute.Bool("sampled", true)),
		}, ignore...)
}

func TestTelemetryEvictionAndSize(t *testing.T) {
	cfg := testConfig()
	cfg.NumTraces = 1
	cfg.MaximumTraceSizeBytes = 200
	c, tt, _ := newTelemetryCollector(t, cfg, store.NewFakeStore(0, time.Second))
	c.consume(traces(uInt64ToTraceID(1), failing(1)))
	c.consume(traces(uInt64ToTraceID(2), healthy(2))) // evicts trace 1, known kept
	c.consume(traces(uInt64ToTraceID(3), healthy(3))) // evicts trace 2, dropped
	c.consume(traces(uInt64ToTraceID(3), healthy(4), healthy(5), healthy(6), healthy(7)))

	metadatatest.AssertEqualProcessorDistributedTailSamplingTracesEvicted(t, tt,
		[]metricdata.DataPoint[int64]{
			point(1, attribute.Bool("sampled", true)),
			point(1, attribute.Bool("sampled", false)),
		}, ignore...)
	metadatatest.AssertEqualProcessorDistributedTailSamplingDecisions(t, tt,
		[]metricdata.DataPoint[int64]{
			point(1, decisionAttrs(true, sourceLocalKeep, "errors", triggerEviction)...),
			point(1, decisionAttrs(false, sourceNone, "", triggerEviction)...),
		}, ignore...)
	metadatatest.AssertEqualProcessorDistributedTailSamplingTracesDroppedTooLarge(t, tt,
		[]metricdata.DataPoint[int64]{point(1)}, ignore...)
}

func TestTelemetryShutdown(t *testing.T) {
	c, tt, _ := newTelemetryCollector(t, testConfig(), store.NewFakeStore(0, time.Second))
	c.consume(traces(uInt64ToTraceID(1), failing(1)))
	c.shutdown()
	metadatatest.AssertEqualProcessorDistributedTailSamplingDecisions(t, tt,
		[]metricdata.DataPoint[int64]{point(1, decisionAttrs(true, sourceRedisKeep, "errors", triggerShutdown)...)}, ignore...)
}

func TestTelemetryShutdownDropPending(t *testing.T) {
	cfg := testConfig()
	cfg.DropPendingTracesOnShutdown = true
	c, tt, _ := newTelemetryCollector(t, cfg, store.NewFakeStore(0, time.Second))
	c.consume(traces(uInt64ToTraceID(1), healthy(1)))
	c.shutdown()
	metadatatest.AssertEqualProcessorDistributedTailSamplingDecisions(t, tt,
		[]metricdata.DataPoint[int64]{point(1, decisionAttrs(false, sourceNone, "", triggerShutdown)...)}, ignore...)
}

func TestTelemetryUnparseableTracestate(t *testing.T) {
	c, tt, clock := newTelemetryCollector(t, testConfig(), store.NewFakeStore(0, time.Second))
	f := failing(1)
	f.ts = "ot=th:zz"
	c.consume(traces(uInt64ToTraceID(1), f))
	for range 5 {
		fleetTick(clock, c)
	}
	metadatatest.AssertEqualProcessorDistributedTailSamplingCountSpansWithUnparseableTracestate(t, tt,
		[]metricdata.DataPoint[int64]{point(1)}, ignore...)
}

func TestTelemetryJobsRejected(t *testing.T) {
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() {
		require.NoError(t, tt.Shutdown(context.Background())) //nolint:usetesting // cleanup after ctx cancel
	})
	cfg := testConfig()
	p, err := newDistributedTailSamplingProcessor(metadatatest.NewSettings(tt), cfg, new(consumertest.TracesSink))
	require.NoError(t, err)
	p.decisionBatcher, err = idbatcher.New(5, 0)
	require.NoError(t, err)
	p.ioJobs = make(chan ioJob) // always full

	id := uInt64ToTraceID(1)
	for _, tb := range splitResourceSpansByTrace(traces(id, failing(1)).ResourceSpans().At(0)) {
		p.processTrace(tb)
	}
	p.onTick()
	p.requestDecisions(idbatcher.Batch{id: {}})

	metadatatest.AssertEqualProcessorDistributedTailSamplingRedisJobsRejected(t, tt,
		[]metricdata.DataPoint[int64]{
			point(1, attribute.String("operation", opFirstSeen)),
			point(1, attribute.String("operation", opMarkKeep)),
			point(1, attribute.String("operation", opGetDecisions)),
		}, ignore...)
}
