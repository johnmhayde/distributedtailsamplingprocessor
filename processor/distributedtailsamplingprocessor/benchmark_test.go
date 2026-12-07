// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor

import (
	"fmt"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/idbatcher"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"
)

// benchBatch builds one incoming batch: numTraces traces of spansPerTrace
// healthy spans each, in one ResourceSpans.
func benchBatch(numTraces, spansPerTrace int, offset uint64) ptrace.Traces {
	td := ptrace.NewTraces()
	ss := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty()
	start := pcommon.Timestamp(1_700_000_000 * time.Second)
	for i := range numTraces {
		id := uInt64ToTraceID(offset + uint64(i))
		for j := range spansPerTrace {
			s := ss.Spans().AppendEmpty()
			s.SetTraceID(id)
			s.SetSpanID(uInt64ToSpanID(uint64(i*spansPerTrace + j + 1)))
			s.SetStartTimestamp(start)
			s.SetEndTimestamp(start + pcommon.Timestamp(time.Millisecond))
		}
	}
	return td
}

// BenchmarkIngest measures the event loop's ingest path: splitting a batch by
// trace, buffering it and evaluating the keep and probabilistic policies on
// it. Store calls are queued to a channel nobody reads, so Redis is not part
// of the measurement.
func BenchmarkIngest(b *testing.B) {
	for _, size := range []struct{ traces, spans int }{{10, 5}, {100, 5}, {1000, 1}} {
		b.Run(fmt.Sprintf("traces=%d/spans=%d", size.traces, size.spans), func(b *testing.B) {
			cfg := testConfig()
			cfg.NumTraces = uint64(size.traces) * uint64(b.N+1)
			cfg.Policies = append(cfg.Policies, PolicyCfg{
				Name: "baseline", Type: Probabilistic, ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: 10},
			})
			p, err := newDistributedTailSamplingProcessor(processortest.NewNopSettings(metadata.Type), cfg, nil)
			require.NoError(b, err)
			p.decisionBatcher, err = idbatcher.New(5, uint64(size.traces))
			require.NoError(b, err)
			p.ioJobs = make(chan ioJob) // always full: enqueue never blocks

			batches := make([]ptrace.Traces, b.N)
			for i := range batches {
				batches[i] = benchBatch(size.traces, size.spans, uint64(i*size.traces))
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				for _, rs := range batches[i].ResourceSpans().All() {
					for _, tb := range splitResourceSpansByTrace(rs) {
						p.processTrace(tb)
					}
				}
			}
			b.ReportMetric(float64(b.N*size.traces*size.spans)/b.Elapsed().Seconds(), "spans/s")
		})
	}
}

func benchRedisStore(b *testing.B) *store.RedisStore {
	b.Helper()
	srv := miniredis.RunT(b)
	client := redis.NewClient(&redis.Options{Addr: srv.Addr(), ContextTimeoutEnabled: true})
	s, err := store.NewRedisStore(client, store.RedisOptions{
		KeyPrefix:     "bench",
		KeepTTL:       time.Minute,
		FirstSeenTTL:  time.Minute,
		ReadBatchSize: 1000,
		CallTimeout:   5 * time.Second,
	})
	require.NoError(b, err)
	b.Cleanup(func() { _ = s.Close() })
	return s
}

// BenchmarkMarkKeep measures one pipelined MarkKeep call per batch, against
// miniredis (in-process, so this is client and protocol cost, not network).
func BenchmarkMarkKeep(b *testing.B) {
	for _, n := range []int{1, 100, 1000} {
		b.Run(fmt.Sprintf("batch=%d", n), func(b *testing.B) {
			s := benchRedisStore(b)
			reqs := make([]store.KeepRequest, n)
			b.ReportAllocs()
			b.ResetTimer()
			for i := range b.N {
				for j := range reqs {
					reqs[j] = store.KeepRequest{Key: store.Key{TraceID: uInt64ToTraceID(uint64(i*n + j))}, Policy: "errors"}
				}
				for _, err := range s.MarkKeep(b.Context(), reqs) {
					if err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportMetric(float64(b.N*n)/b.Elapsed().Seconds(), "traces/s")
		})
	}
}

// BenchmarkGetDecisions measures one batched read (MGET chunks in one
// pipeline) of keys of which 10% are kept, against miniredis.
func BenchmarkGetDecisions(b *testing.B) {
	for _, n := range []int{1, 100, 1000, 5000} {
		b.Run(fmt.Sprintf("batch=%d", n), func(b *testing.B) {
			s := benchRedisStore(b)
			keys := make([]store.Key, n)
			var keeps []store.KeepRequest
			for j := range keys {
				keys[j] = store.Key{TraceID: uInt64ToTraceID(uint64(j))}
				if j%10 == 0 {
					keeps = append(keeps, store.KeepRequest{Key: keys[j], Policy: "errors"})
				}
			}
			s.MarkKeep(b.Context(), keeps)
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				for _, d := range s.GetDecisions(b.Context(), keys) {
					if d.Err != nil {
						b.Fatal(d.Err)
					}
				}
			}
			b.ReportMetric(float64(b.N*n)/b.Elapsed().Seconds(), "traces/s")
		})
	}
}
