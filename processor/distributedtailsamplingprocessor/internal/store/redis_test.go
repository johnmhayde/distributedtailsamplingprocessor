// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

var (
	traceA = pcommon.TraceID{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c}
	traceB = pcommon.TraceID{0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c, 0x0d, 0x0e, 0x0f, 0x10}
	traceC = pcommon.TraceID{0xff, 0xfe, 0xfd, 0xfc, 0xfb, 0xfa, 0xf9, 0xf8, 0xf7, 0xf6, 0xf5, 0xf4, 0xf3, 0xf2, 0xf1, 0xf0}
)

func testOptions() RedisOptions {
	return RedisOptions{
		KeyPrefix:     "dts",
		KeepTTL:       5 * time.Minute,
		FirstSeenTTL:  64 * time.Second,
		ReadBatchSize: 1000,
		RateLimit:     0,
		RateWindow:    time.Second,
		CallTimeout:   time.Second,
	}
}

func newTestStore(t *testing.T, opts RedisOptions) (*RedisStore, *miniredis.Miniredis) {
	t.Helper()
	srv := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{
		Addr:                  srv.Addr(),
		MaxRetries:            -1, // fail fast so error tests are deterministic
		ContextTimeoutEnabled: true,
	})
	s, err := NewRedisStore(client, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })
	return s, srv
}

func TestNewRedisStoreValidatesOptions(t *testing.T) {
	tests := []struct {
		name    string
		modify  func(*RedisOptions)
		wantErr string
	}{
		{name: "valid", modify: func(*RedisOptions) {}},
		{name: "empty_prefix", modify: func(o *RedisOptions) { o.KeyPrefix = "" }, wantErr: "key prefix"},
		{name: "zero_keep_ttl", modify: func(o *RedisOptions) { o.KeepTTL = 0 }, wantErr: "key TTLs"},
		{name: "zero_first_seen_ttl", modify: func(o *RedisOptions) { o.FirstSeenTTL = 0 }, wantErr: "key TTLs"},
		{name: "zero_batch", modify: func(o *RedisOptions) { o.ReadBatchSize = 0 }, wantErr: "read batch size"},
		{name: "zero_timeout", modify: func(o *RedisOptions) { o.CallTimeout = 0 }, wantErr: "call timeout"},
		{name: "rate_without_window", modify: func(o *RedisOptions) { o.RateLimit = 5; o.RateWindow = 0 }, wantErr: "rate window"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opts := testOptions()
			tt.modify(&opts)
			client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
			defer client.Close()
			_, err := NewRedisStore(client, opts)
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestKeyNames(t *testing.T) {
	ks := keyspace{prefix: "dts"}
	assert.Equal(t, "dts:acme:{5b8efff798038103d269b633813fc60c}:keep", ks.keepKey(Key{Tenant: "acme", TraceID: traceA}))
	assert.Equal(t, "dts:_:{5b8efff798038103d269b633813fc60c}:first_seen", ks.firstSeenKey(Key{TraceID: traceA}))
	assert.Equal(t, "dts:a_b__c_:{5b8efff798038103d269b633813fc60c}:keep", ks.keepKey(Key{Tenant: "a:b{}c}", TraceID: traceA}))
	assert.Equal(t, "dts:rl:acme:42", ks.rateKey("acme", 42))
	assert.Equal(t, "dts:rl:_:-1", ks.rateKey("", -1))
}

func TestSanitizeTenant(t *testing.T) {
	tests := map[string]string{
		"":         "_",
		"acme":     "acme",
		"a:b":      "a_b",
		"{tag}":    "_tag_",
		"team-ä.1": "team-ä.1",
	}
	for in, want := range tests {
		assert.Equal(t, want, SanitizeTenant(in), "input %q", in)
	}
}

func TestFirstSeenFirstWriterWins(t *testing.T) {
	s, srv := newTestStore(t, testOptions())
	ctx := t.Context()
	early := time.UnixMilli(1_700_000_000_000)
	late := early.Add(3 * time.Second)

	res := s.FirstSeen(ctx, []Key{{Tenant: "t", TraceID: traceA}}, early)
	require.Len(t, res, 1)
	require.NoError(t, res[0].Err)
	assert.True(t, early.Equal(res[0].Time))

	// A second collector seeing the trace later gets the original anchor,
	// while a new trace in the same batch gets its own.
	res = s.FirstSeen(ctx, []Key{{Tenant: "t", TraceID: traceA}, {Tenant: "t", TraceID: traceB}}, late)
	require.Len(t, res, 2)
	require.NoError(t, res[0].Err)
	require.NoError(t, res[1].Err)
	assert.True(t, early.Equal(res[0].Time))
	assert.True(t, late.Equal(res[1].Time))

	key := "dts:t:{5b8efff798038103d269b633813fc60c}:first_seen"
	got, err := srv.Get(key)
	require.NoError(t, err)
	assert.Equal(t, "1700000000000", got)
	assert.Equal(t, 64*time.Second, srv.TTL(key))

	// After the TTL, a late sighting starts a new anchor.
	srv.FastForward(65 * time.Second)
	res = s.FirstSeen(ctx, []Key{{Tenant: "t", TraceID: traceA}}, late)
	require.NoError(t, res[0].Err)
	assert.True(t, late.Equal(res[0].Time))
}

func TestFirstSeenEmpty(t *testing.T) {
	s, _ := newTestStore(t, testOptions())
	assert.Empty(t, s.FirstSeen(t.Context(), nil, time.Now()))
}

func TestMarkKeepAndGetDecisions(t *testing.T) {
	s, srv := newTestStore(t, testOptions())
	ctx := t.Context()

	errs := s.MarkKeep(ctx, []KeepRequest{
		{Key: Key{Tenant: "t", TraceID: traceA}, Policy: "errors"},
		{Key: Key{Tenant: "t", TraceID: traceB}, Policy: "slow"},
	})
	require.Equal(t, []error{nil, nil}, errs)

	// A second writer does not overwrite the first policy name.
	require.Equal(t, []error{nil}, s.MarkKeep(ctx, []KeepRequest{{Key: Key{Tenant: "t", TraceID: traceA}, Policy: "slow"}}))

	key := "dts:t:{5b8efff798038103d269b633813fc60c}:keep"
	got, err := srv.Get(key)
	require.NoError(t, err)
	assert.Equal(t, "errors", got)
	assert.Equal(t, 5*time.Minute, srv.TTL(key))

	decisions := s.GetDecisions(ctx, []Key{
		{Tenant: "t", TraceID: traceA},
		{Tenant: "t", TraceID: traceC},
		{Tenant: "t", TraceID: traceB},
		{Tenant: "other", TraceID: traceA},
	})
	assert.Equal(t, []Decision{
		{Keep: true, Policy: "errors"},
		{},
		{Keep: true, Policy: "slow"},
		{},
	}, decisions)
}

func TestMarkKeepAndGetDecisionsEmpty(t *testing.T) {
	s, _ := newTestStore(t, testOptions())
	assert.Empty(t, s.MarkKeep(t.Context(), nil))
	assert.Empty(t, s.GetDecisions(t.Context(), nil))
}

func TestGetDecisionsChunksReads(t *testing.T) {
	opts := testOptions()
	opts.ReadBatchSize = 2
	s, srv := newTestStore(t, opts)
	ctx := t.Context()

	keys := make([]Key, 5)
	for i := range keys {
		keys[i] = Key{Tenant: "t", TraceID: pcommon.TraceID{byte(i + 1)}}
	}
	require.Equal(t, []error{nil, nil}, s.MarkKeep(ctx, []KeepRequest{{Key: keys[1], Policy: "p1"}, {Key: keys[4], Policy: "p4"}}))

	before := srv.CommandCount()
	decisions := s.GetDecisions(ctx, keys)
	assert.Equal(t, []Decision{{}, {Keep: true, Policy: "p1"}, {}, {}, {Keep: true, Policy: "p4"}}, decisions)
	assert.Equal(t, 3, srv.CommandCount()-before, "five keys with a batch size of two take three MGETs")
}

func TestAllowRate(t *testing.T) {
	opts := testOptions()
	opts.RateLimit = 2
	opts.RateWindow = 10 * time.Second
	s, srv := newTestStore(t, opts)
	ctx := t.Context()
	start := time.Unix(1_700_000_000, 0) // a window boundary for a 10s window

	for i, want := range []bool{true, true, false, false} {
		ok, err := s.AllowRate(ctx, "acme", start.Add(time.Duration(i)*time.Second))
		require.NoError(t, err)
		assert.Equal(t, want, ok, "call %d", i)
	}

	// Another tenant has its own budget.
	ok, err := s.AllowRate(ctx, "other", start)
	require.NoError(t, err)
	assert.True(t, ok)

	// The next window starts fresh.
	ok, err = s.AllowRate(ctx, "acme", start.Add(10*time.Second))
	require.NoError(t, err)
	assert.True(t, ok)

	assert.Equal(t, 20*time.Second, srv.TTL("dts:rl:acme:170000000"))
}

func TestAllowRateDisabledSkipsRedis(t *testing.T) {
	s, srv := newTestStore(t, testOptions())
	before := srv.CommandCount()
	ok, err := s.AllowRate(t.Context(), "acme", time.Now())
	require.NoError(t, err)
	assert.True(t, ok)
	assert.Equal(t, before, srv.CommandCount())
}

func TestPing(t *testing.T) {
	s, srv := newTestStore(t, testOptions())
	require.NoError(t, s.Ping(t.Context()))
	srv.Close()
	assert.Error(t, s.Ping(t.Context()))
}

func TestRedisErrorsAreReportedPerKey(t *testing.T) {
	opts := testOptions()
	opts.RateLimit = 10
	s, srv := newTestStore(t, opts)
	ctx := t.Context()
	keys := []Key{{Tenant: "t", TraceID: traceA}, {Tenant: "t", TraceID: traceB}}

	srv.SetError("LOADING Redis is loading the dataset in memory")

	for _, r := range s.FirstSeen(ctx, keys, time.Now()) {
		assert.ErrorContains(t, r.Err, "LOADING")
	}
	for _, err := range s.MarkKeep(ctx, []KeepRequest{{Key: keys[0], Policy: "p"}, {Key: keys[1], Policy: "p"}}) {
		assert.ErrorContains(t, err, "LOADING")
	}
	for _, d := range s.GetDecisions(ctx, keys) {
		assert.False(t, d.Keep)
		assert.ErrorContains(t, d.Err, "LOADING")
	}
	_, err := s.AllowRate(ctx, "t", time.Now())
	assert.ErrorContains(t, err, "LOADING")

	// Recovery: the same store works again once Redis does.
	srv.SetError("")
	for _, r := range s.FirstSeen(ctx, keys, time.Now()) {
		assert.NoError(t, r.Err)
	}
}

func TestFirstSeenPartialFailure(t *testing.T) {
	s, srv := newTestStore(t, testOptions())
	// A key holding the wrong type makes only that key's commands fail.
	_, err := srv.Lpush("dts:t:{5b8efff798038103d269b633813fc60c}:first_seen", "x")
	require.NoError(t, err)

	res := s.FirstSeen(t.Context(), []Key{{Tenant: "t", TraceID: traceA}, {Tenant: "t", TraceID: traceB}}, time.Now())
	assert.ErrorContains(t, res[0].Err, "WRONGTYPE")
	assert.NoError(t, res[1].Err)
	assert.False(t, res[1].Time.IsZero())
}

func TestConnectionLossAndRecovery(t *testing.T) {
	s, srv := newTestStore(t, testOptions())
	ctx := t.Context()
	key := Key{Tenant: "t", TraceID: traceA}
	require.Equal(t, []error{nil}, s.MarkKeep(ctx, []KeepRequest{{Key: key, Policy: "errors"}}))

	srv.Close()
	d := s.GetDecisions(ctx, []Key{key})
	require.Error(t, d[0].Err)
	assert.False(t, d[0].Keep)

	require.NoError(t, srv.Restart())
	d = s.GetDecisions(ctx, []Key{key})
	require.NoError(t, d[0].Err)
	assert.True(t, d[0].Keep, "the keep written before the outage is still readable")
}

// blackholeServer accepts connections and never replies, like a Redis that
// has stopped responding.
func blackholeServer(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)

	var wg sync.WaitGroup
	var mu sync.Mutex
	var conns []net.Conn
	wg.Go(func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			mu.Lock()
			conns = append(conns, c)
			mu.Unlock()
		}
	})
	t.Cleanup(func() {
		_ = ln.Close()
		wg.Wait()
		mu.Lock()
		defer mu.Unlock()
		for _, c := range conns {
			_ = c.Close()
		}
	})
	return ln.Addr().String()
}

// isTimeout reports whether err comes from a deadline. Depending on where the
// deadline hits, go-redis reports the context error or a socket i/o timeout
// (it turns the context deadline into the socket deadline).
func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

func TestCallTimeout(t *testing.T) {
	opts := testOptions()
	opts.CallTimeout = 50 * time.Millisecond
	opts.RateLimit = 1
	client := redis.NewClient(&redis.Options{
		Addr:                  blackholeServer(t),
		MaxRetries:            -1,
		ContextTimeoutEnabled: true,
		// Socket timeouts are deliberately long so that only the per-call
		// context deadline can end the calls below.
		ReadTimeout:  time.Minute,
		WriteTimeout: time.Minute,
	})
	s, err := NewRedisStore(client, opts)
	require.NoError(t, err)
	t.Cleanup(func() { _ = s.Close() })

	ctx := t.Context()
	key := Key{Tenant: "t", TraceID: traceA}
	calls := map[string]func() error{
		"FirstSeen":    func() error { return s.FirstSeen(ctx, []Key{key}, time.Now())[0].Err },
		"MarkKeep":     func() error { return s.MarkKeep(ctx, []KeepRequest{{Key: key, Policy: "p"}})[0] },
		"GetDecisions": func() error { return s.GetDecisions(ctx, []Key{key})[0].Err },
		"AllowRate": func() error {
			_, err := s.AllowRate(ctx, "t", time.Now())
			return err
		},
		"Ping": func() error { return s.Ping(ctx) },
	}
	for name, call := range calls {
		t.Run(name, func(t *testing.T) {
			start := time.Now()
			err := call()
			assert.True(t, isTimeout(err), "want a timeout error, got %v", err)
			// Generous bound: the point is that the call does not wait for the
			// one-minute socket timeout.
			assert.Less(t, time.Since(start), 5*time.Second)
		})
	}
}
