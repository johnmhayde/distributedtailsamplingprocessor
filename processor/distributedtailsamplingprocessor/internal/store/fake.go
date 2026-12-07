// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package store // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"

import (
	"context"
	"sync"
	"time"
)

// FakeStore is an in-memory DecisionStore for tests. Several processors can
// share one FakeStore to simulate collectors sharing Redis. Keys never expire.
type FakeStore struct {
	mu        sync.Mutex
	firstSeen map[Key]time.Time
	keeps     map[Key]string
	rates     map[rateBucket]int64

	rateLimit  int64
	rateWindow time.Duration

	failAll  error
	failKeys map[Key]error

	calls FakeCalls
}

// FakeCalls counts calls made to a FakeStore.
type FakeCalls struct {
	FirstSeen, MarkKeep, GetDecisions, AllowRate int
}

type rateBucket struct {
	tenant string
	window int64
}

var _ DecisionStore = (*FakeStore)(nil)

// NewFakeStore returns an empty FakeStore. A rateLimit of 0 disables rate limiting.
func NewFakeStore(rateLimit int64, rateWindow time.Duration) *FakeStore {
	return &FakeStore{
		firstSeen:  map[Key]time.Time{},
		keeps:      map[Key]string{},
		rates:      map[rateBucket]int64{},
		rateLimit:  rateLimit,
		rateWindow: rateWindow,
		failKeys:   map[Key]error{},
	}
}

// FailAll makes every call fail with err, simulating Redis being unreachable.
// A nil err restores normal behavior.
func (f *FakeStore) FailAll(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failAll = err
}

// FailKey makes calls for one key fail with err, simulating a partial outage.
// A nil err restores normal behavior for that key.
func (f *FakeStore) FailKey(k Key, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err == nil {
		delete(f.failKeys, k)
		return
	}
	f.failKeys[k] = err
}

// Kept reports whether the trace has a keep entry, and the policy that wrote it.
func (f *FakeStore) Kept(k Key) (string, bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	k.Tenant = SanitizeTenant(k.Tenant)
	p, ok := f.keeps[k]
	return p, ok
}

// Calls returns how many times each method was called.
func (f *FakeStore) Calls() FakeCalls {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func (f *FakeStore) errFor(k Key) error {
	if f.failAll != nil {
		return f.failAll
	}
	return f.failKeys[k]
}

// FirstSeen implements DecisionStore.
func (f *FakeStore) FirstSeen(_ context.Context, keys []Key, now time.Time) []FirstSeenResult {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls.FirstSeen++
	results := make([]FirstSeenResult, len(keys))
	for i, k := range keys {
		if err := f.errFor(k); err != nil {
			results[i].Err = err
			continue
		}
		k.Tenant = SanitizeTenant(k.Tenant)
		t, ok := f.firstSeen[k]
		if !ok {
			t = now.Truncate(time.Millisecond) // Redis stores milliseconds
			f.firstSeen[k] = t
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
		if err := f.errFor(r.Key); err != nil {
			errs[i] = err
			continue
		}
		k := r.Key
		k.Tenant = SanitizeTenant(k.Tenant)
		if _, ok := f.keeps[k]; !ok {
			f.keeps[k] = r.Policy
		}
	}
	return errs
}

// GetDecisions implements DecisionStore.
func (f *FakeStore) GetDecisions(_ context.Context, keys []Key) []Decision {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls.GetDecisions++
	decisions := make([]Decision, len(keys))
	for i, k := range keys {
		if err := f.errFor(k); err != nil {
			decisions[i].Err = err
			continue
		}
		k.Tenant = SanitizeTenant(k.Tenant)
		if p, ok := f.keeps[k]; ok {
			decisions[i] = Decision{Keep: true, Policy: p}
		}
	}
	return decisions
}

// AllowRate implements DecisionStore.
func (f *FakeStore) AllowRate(_ context.Context, tenant string, now time.Time) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls.AllowRate++
	if f.rateLimit <= 0 {
		return true, nil // like RedisStore, a disabled limit never contacts Redis
	}
	if f.failAll != nil {
		return false, f.failAll
	}
	b := rateBucket{tenant: SanitizeTenant(tenant), window: now.UnixNano() / int64(f.rateWindow)}
	f.rates[b]++
	return f.rates[b] <= f.rateLimit, nil
}

// Close implements DecisionStore.
func (*FakeStore) Close() error { return nil }
