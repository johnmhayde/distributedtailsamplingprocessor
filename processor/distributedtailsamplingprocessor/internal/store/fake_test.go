// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
)

func TestFakeStoreMatchesRedisSemantics(t *testing.T) {
	f := NewFakeStore(0, time.Second)
	ctx := t.Context()
	a := traceA
	b := traceB
	early := time.Unix(1_700_000_000, 123_456_789)

	res := f.FirstSeen(ctx, []pcommon.TraceID{a}, early)
	require.NoError(t, res[0].Err)
	assert.Equal(t, early.Truncate(time.Millisecond), res[0].Time, "anchors have millisecond precision, as in Redis")

	res = f.FirstSeen(ctx, []pcommon.TraceID{a, b}, early.Add(time.Second))
	assert.Equal(t, early.Truncate(time.Millisecond), res[0].Time)
	assert.Equal(t, early.Add(time.Second).Truncate(time.Millisecond), res[1].Time)

	require.Equal(t, []error{nil, nil}, f.MarkKeep(ctx, []KeepRequest{{TraceID: a, Policy: "errors"}, {TraceID: a, Policy: "slow"}}))
	policy, ok := f.Kept(a)
	assert.True(t, ok)
	assert.Equal(t, "errors", policy, "the first writer's policy wins")

	assert.Equal(t, []Decision{{Keep: true, Policy: "errors"}, {}}, f.GetDecisions(ctx, []pcommon.TraceID{a, b}))

	ok, err := f.AllowRate(ctx, early)
	require.NoError(t, err)
	assert.True(t, ok, "rate limiting is disabled")

	assert.Equal(t, FakeCalls{FirstSeen: 2, MarkKeep: 1, GetDecisions: 1, AllowRate: 1}, f.Calls())
	assert.NoError(t, f.Close())
}

func TestFakeStoreDisabledRateLimitIgnoresFailures(t *testing.T) {
	f := NewFakeStore(0, time.Second)
	f.FailAll(errors.New("redis down"))
	ok, err := f.AllowRate(t.Context(), time.Now())
	assert.NoError(t, err)
	assert.True(t, ok)
}

func TestFakeStoreRateLimit(t *testing.T) {
	f := NewFakeStore(2, 10*time.Second)
	start := time.Unix(1_700_000_000, 0)
	for i, want := range []bool{true, true, false} {
		ok, err := f.AllowRate(t.Context(), start.Add(time.Duration(i)*time.Second))
		require.NoError(t, err)
		assert.Equal(t, want, ok, "call %d", i)
	}
	ok, err := f.AllowRate(t.Context(), start.Add(10*time.Second))
	require.NoError(t, err)
	assert.True(t, ok, "a new window starts fresh")
}

func TestFakeStoreFailures(t *testing.T) {
	f := NewFakeStore(5, time.Second)
	ctx := t.Context()
	a := traceA
	b := traceB
	errDown := errors.New("redis down")
	errSlot := errors.New("slot unavailable")

	f.FailAll(errDown)
	assert.ErrorIs(t, f.FirstSeen(ctx, []pcommon.TraceID{a}, time.Now())[0].Err, errDown)
	assert.ErrorIs(t, f.MarkKeep(ctx, []KeepRequest{{TraceID: a, Policy: "p"}})[0], errDown)
	assert.ErrorIs(t, f.GetDecisions(ctx, []pcommon.TraceID{a})[0].Err, errDown)
	_, err := f.AllowRate(ctx, time.Now())
	assert.ErrorIs(t, err, errDown)
	f.FailAll(nil)

	f.FailKey(a, errSlot)
	res := f.FirstSeen(ctx, []pcommon.TraceID{a, b}, time.Now())
	assert.ErrorIs(t, res[0].Err, errSlot)
	assert.NoError(t, res[1].Err)
	errs := f.MarkKeep(ctx, []KeepRequest{{TraceID: a, Policy: "p"}, {TraceID: b, Policy: "p"}})
	assert.ErrorIs(t, errs[0], errSlot)
	assert.NoError(t, errs[1])
	d := f.GetDecisions(ctx, []pcommon.TraceID{a, b})
	assert.ErrorIs(t, d[0].Err, errSlot)
	assert.Equal(t, Decision{Keep: true, Policy: "p"}, d[1])

	f.FailKey(a, nil)
	assert.NoError(t, f.GetDecisions(ctx, []pcommon.TraceID{a})[0].Err)
	_, kept := f.Kept(a)
	assert.False(t, kept, "a failed write leaves no keep behind")
}
