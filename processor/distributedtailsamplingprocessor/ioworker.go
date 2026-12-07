// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor"

import (
	"context"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"
)

// maxJobsPerFlush caps how many queued jobs the worker combines into one round
// of store calls.
const maxJobsPerFlush = 4096

// ioJob is one unit of work for the I/O worker. Exactly one field is set.
type ioJob struct {
	firstSeen *pcommon.TraceID
	keep      *keepJob
	read      []pcommon.TraceID
	barrier   chan struct{}
}

type keepJob struct {
	id     pcommon.TraceID
	policy string
}

// keepStatus tracks this collector's keep write for a trace.
type keepStatus int

const (
	keepNone        keepStatus = iota // no keep policy matched here
	keepPending                       // queued, outcome unknown
	keepWritten                       // written to the store
	keepRateLimited                   // over the rate limit, not written
	keepFailed                        // the store could not be reached
)

// ioResult carries the outcome of one round of store calls back to the event
// loop. The event loop owns all trace state, so results are applied there.
type ioResult struct {
	firstSeen []firstSeenResult
	keeps     []keepResult
	reads     []readResult
	barriers  []chan struct{}
}

type firstSeenResult struct {
	id     pcommon.TraceID
	anchor time.Time
	err    error
}

type keepResult struct {
	id     pcommon.TraceID
	status keepStatus
}

type readResult struct {
	id       pcommon.TraceID
	decision store.Decision
}

// ioWorker performs all store calls off the event loop, so ingest never waits
// for Redis. Jobs are processed in arrival order within each round, with
// writes before reads.
type ioWorker struct {
	store     store.DecisionStore
	jobs      <-chan ioJob
	results   chan<- ioResult
	now       func() time.Time
	rateLimit *localRateLimiter
	telemetry *metadata.TelemetryBuilder
}

// observe records how long one store call took and how many of its traces failed.
func (w *ioWorker) observe(ctx context.Context, op string, start time.Time, failed int) {
	w.telemetry.ProcessorDistributedTailSamplingRedisOperationDuration.Record(ctx, time.Since(start).Microseconds(), attrOperation[op])
	if failed > 0 {
		w.telemetry.ProcessorDistributedTailSamplingRedisErrors.Add(ctx, int64(failed), attrOperation[op])
	}
}

// run processes jobs until the jobs channel is closed, then closes results.
func (w *ioWorker) run(ctx context.Context) {
	defer close(w.results)
	for job := range w.jobs {
		batch := []ioJob{job}
	drain:
		for len(batch) < maxJobsPerFlush {
			select {
			case j, ok := <-w.jobs:
				if !ok {
					break drain
				}
				batch = append(batch, j)
			default:
				break drain
			}
		}
		w.results <- w.process(ctx, batch)
	}
}

func (w *ioWorker) process(ctx context.Context, batch []ioJob) ioResult {
	var (
		res        ioResult
		firstSeen  []pcommon.TraceID
		keepJobs   []keepJob
		readIDs    []pcommon.TraceID
		readGroups int
	)
	for _, j := range batch {
		switch {
		case j.firstSeen != nil:
			firstSeen = append(firstSeen, *j.firstSeen)
		case j.keep != nil:
			keepJobs = append(keepJobs, *j.keep)
		case j.read != nil:
			readIDs = append(readIDs, j.read...)
			readGroups++
		case j.barrier != nil:
			res.barriers = append(res.barriers, j.barrier)
		}
	}

	if len(firstSeen) > 0 {
		start := time.Now()
		anchors := w.store.FirstSeen(ctx, firstSeen, w.now())
		res.firstSeen = make([]firstSeenResult, len(firstSeen))
		failed := 0
		for i, a := range anchors {
			res.firstSeen[i] = firstSeenResult{id: firstSeen[i], anchor: a.Time, err: a.Err}
			if a.Err != nil {
				failed++
			}
		}
		w.observe(ctx, opFirstSeen, start, failed)
	}

	if len(keepJobs) > 0 {
		res.keeps = w.writeKeeps(ctx, keepJobs)
	}

	// Reads come after writes, so this collector's own keeps are visible.
	if len(readIDs) > 0 {
		start := time.Now()
		decisions := w.store.GetDecisions(ctx, readIDs)
		res.reads = make([]readResult, len(readIDs))
		failed := 0
		for i, d := range decisions {
			res.reads[i] = readResult{id: readIDs[i], decision: d}
			if d.Err != nil {
				failed++
			}
		}
		w.observe(ctx, opGetDecisions, start, failed)
	}
	return res
}

// writeKeeps applies the rate limit to each keep request, then writes the
// allowed ones in one call. If the shared limiter cannot be reached, a local
// limiter stands in for it (ASSUMPTIONS.md, L1).
func (w *ioWorker) writeKeeps(ctx context.Context, jobs []keepJob) []keepResult {
	now := w.now()
	results := make([]keepResult, len(jobs))
	allowed := make([]store.KeepRequest, 0, len(jobs))
	allowedIdx := make([]int, 0, len(jobs))
	for i, j := range jobs {
		results[i].id = j.id
		start := time.Now()
		ok, err := w.store.AllowRate(ctx, now)
		if err != nil {
			w.observe(ctx, opAllowRate, start, 1)
			ok = w.rateLimit.allow(now)
		} else {
			w.observe(ctx, opAllowRate, start, 0)
		}
		if !ok {
			results[i].status = keepRateLimited
			continue
		}
		allowed = append(allowed, store.KeepRequest{TraceID: j.id, Policy: j.policy})
		allowedIdx = append(allowedIdx, i)
	}
	if len(allowed) == 0 {
		return results
	}
	start := time.Now()
	errs := w.store.MarkKeep(ctx, allowed)
	failed := 0
	for k, err := range errs {
		if err != nil {
			results[allowedIdx[k]].status = keepFailed
			failed++
		} else {
			results[allowedIdx[k]].status = keepWritten
		}
	}
	w.observe(ctx, opMarkKeep, start, failed)
	return results
}

// localRateLimiter is a fixed-window counter, used only while the shared
// limiter in Redis is unreachable. It limits this collector alone.
type localRateLimiter struct {
	limit  int64
	window time.Duration
	count  int64
	cur    int64
}

func newLocalRateLimiter(limit int64, window time.Duration) *localRateLimiter {
	return &localRateLimiter{limit: limit, window: window}
}

func (l *localRateLimiter) allow(now time.Time) bool {
	if l.limit <= 0 {
		return true
	}
	if w := now.UnixNano() / int64(l.window); w != l.cur {
		l.cur = w
		l.count = 0
	}
	l.count++
	return l.count <= l.limit
}
