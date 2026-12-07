// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package store // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"

import (
	"context"
	"sync"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// FakeStore is an in-memory DecisionStore for tests. Several processors can
// share one FakeStore to simulate collectors sharing Redis. Keys never expire.
type FakeStore struct {
	mu        sync.Mutex
	firstSeen map[pcommon.TraceID]time.Time
	keeps     map[pcommon.TraceID]string
	rates     map[int64]int64

	rateLimit  int64
	rateWindow time.Duration

	failAll  error
	failKeys map[pcommon.TraceID]error

	calls FakeCalls
}

// FakeCalls counts calls made to a FakeStore.
type FakeCalls struct {
	FirstSeen, MarkKeep, GetDecisions, AllowRate int
}

var _ DecisionStore = (*FakeStore)(nil)

// NewFakeStore returns an empty FakeStore. A rateLimit of 0 disables rate limiting.
func NewFakeStore(rateLimit int64, rateWindow time.Duration) *FakeStore {
	return &FakeStore{
		firstSeen:  map[pcommon.TraceID]time.Time{},
		keeps:      map[pcommon.TraceID]string{},
		rates:      map[int64]int64{},
		rateLimit:  rateLimit,
		rateWindow: rateWindow,
		failKeys:   map[pcommon.TraceID]error{},
	}
}

// FailAll makes every call fail with err, simulating Redis being unreachable.
// A nil err restores normal behavior.
func (f *FakeStore) FailAll(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAll = err
}

// FailKey makes calls for one trace fail with err, simulating a partial outage.
// A nil err restores normal behavior for that trace.
func (f *FakeStore) FailKey(id pcommon.TraceID, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.failKeys, id)
		return
	}
	f.failKeys[id] = err
}

// Kept reports whether the trace has a keep entry, and the policy that wrote it.
func (f *FakeStore) Kept(id pcommon.TraceID) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	p, ok := f.keeps[id]
	return p, ok
}

// Calls returns how many times each method was called.
func (f *FakeStore) Calls() FakeCalls {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *FakeStore) errFor(id pcommon.TraceID) error {
	if f.failAll != nil {
		return f.failAll
	}
	return f.failKeys[id]
}

// FirstSeen implements DecisionStore.
func (f *FakeStore) FirstSeen(_ context.Context, ids []pcommon.TraceID, now time.Time) []FirstSeenResult {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls.FirstSeen++
	results := make([]FirstSeenResult, len(ids))
	for i, id := range ids {
		if err := f.errFor(id); err != nil {
			results[i].Err = err
			continue
		}
		t, ok := f.firstSeen[id]
		if !ok {
			t = now.Truncate(time.Millisecond) // Redis stores milliseconds
			f.firstSeen[id] = t
		}
		results[i].Time = t
	}
	return results
}

// MarkKeep implements DecisionStore.
func (f *FakeStore) MarkKeep(_ context.Context, reqs []KeepRequest) []error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls.MarkKeep++
	errs := make([]error, len(reqs))
	for i, r := range reqs {
		if err := f.errFor(r.TraceID); err != nil {
			errs[i] = err
			continue
		}
		if _, ok := f.keeps[r.TraceID]; !ok {
			f.keeps[r.TraceID] = r.Policy
		}
	}
	return errs
}

// GetDecisions implements DecisionStore.
func (f *FakeStore) GetDecisions(_ context.Context, ids []pcommon.TraceID) []Decision {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls.GetDecisions++
	decisions := make([]Decision, len(ids))
	for i, id := range ids {
		if err := f.errFor(id); err != nil {
			decisions[i].Err = err
			continue
		}
		if p, ok := f.keeps[id]; ok {
			decisions[i] = Decision{Keep: true, Policy: p}
		}
	}
	return decisions
}

// AllowRate implements DecisionStore.
func (f *FakeStore) AllowRate(_ context.Context, now time.Time) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls.AllowRate++
	if f.rateLimit <= 0 {
		return true, nil // like RedisStore, a disabled limit never contacts Redis
	}
	if f.failAll != nil {
		return false, f.failAll
	}
	b := now.UnixNano() / int64(f.rateWindow)
	f.rates[b]++
	return f.rates[b] <= f.rateLimit, nil
}

// Close implements DecisionStore.
func (*FakeStore) Close() error { return nil }
