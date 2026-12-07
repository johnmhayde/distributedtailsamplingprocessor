// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

type testSpan struct {
	status   ptrace.StatusCode
	duration time.Duration
}

func resourceSpans(spans ...testSpan) ptrace.ResourceSpans {
	rs := ptrace.NewResourceSpans()
	ss := rs.ScopeSpans().AppendEmpty()
	start := pcommon.Timestamp(1_700_000_000 * time.Second)
	for _, ts := range spans {
		s := ss.Spans().AppendEmpty()
		s.Status().SetCode(ts.status)
		s.SetStartTimestamp(start)
		s.SetEndTimestamp(start + pcommon.Timestamp(ts.duration))
	}
	return rs
}

func TestStatusCode(t *testing.T) {
	tests := []struct {
		name  string
		codes []string
		spans []testSpan
		want  bool
	}{
		{name: "error_matches", codes: []string{"ERROR"}, spans: []testSpan{{status: ptrace.StatusCodeOk}, {status: ptrace.StatusCodeError}}, want: true},
		{name: "no_error", codes: []string{"ERROR"}, spans: []testSpan{{status: ptrace.StatusCodeOk}, {status: ptrace.StatusCodeUnset}}},
		{name: "ok_or_unset", codes: []string{"OK", "UNSET"}, spans: []testSpan{{status: ptrace.StatusCodeUnset}}, want: true},
		{name: "empty_batch", codes: []string{"ERROR"}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p, err := NewStatusCode("p", tt.codes)
			require.NoError(t, err)
			assert.Equal(t, "p", p.Name())
			assert.Equal(t, tt.want, p.Matches(resourceSpans(tt.spans...)))
		})
	}
}

func TestStatusCodeInvalid(t *testing.T) {
	_, err := NewStatusCode("p", nil)
	assert.ErrorContains(t, err, "expected at least one status code")
	_, err = NewStatusCode("p", []string{"error"})
	assert.ErrorContains(t, err, `unknown status code "error"`)
}

func TestLatencyIsPerSpan(t *testing.T) {
	tests := []struct {
		name      string
		threshold int64
		upper     int64
		spans     []testSpan
		want      bool
	}{
		{name: "one_slow_span", threshold: 100, spans: []testSpan{{duration: 50 * time.Millisecond}, {duration: 101 * time.Millisecond}}, want: true},
		{name: "equal_is_not_over", threshold: 100, spans: []testSpan{{duration: 100 * time.Millisecond}}},
		{name: "sub_ms_truncated", threshold: 100, spans: []testSpan{{duration: 100*time.Millisecond + 999*time.Microsecond}}},
		{name: "within_upper", threshold: 100, upper: 200, spans: []testSpan{{duration: 200 * time.Millisecond}}, want: true},
		{name: "above_upper", threshold: 100, upper: 200, spans: []testSpan{{duration: 201 * time.Millisecond}}},
		{name: "negative_duration_ignored", threshold: 100, spans: []testSpan{{duration: -time.Second}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			p := NewLatency("slow", tt.threshold, tt.upper)
			assert.Equal(t, "slow", p.Name())
			assert.Equal(t, tt.want, p.Matches(resourceSpans(tt.spans...)))
		})
	}
}

func TestLatencyIgnoresTraceSpread(t *testing.T) {
	// Two 10ms spans a whole second apart: trace-level latency would be about
	// one second, but no single span is slow (ASSUMPTIONS.md, E1).
	rs := ptrace.NewResourceSpans()
	ss := rs.ScopeSpans().AppendEmpty()
	base := pcommon.Timestamp(1_700_000_000 * time.Second)
	for _, offset := range []time.Duration{0, time.Second} {
		s := ss.Spans().AppendEmpty()
		s.SetStartTimestamp(base + pcommon.Timestamp(offset))
		s.SetEndTimestamp(base + pcommon.Timestamp(offset+10*time.Millisecond))
	}
	assert.False(t, NewLatency("slow", 500, 0).Matches(rs))
}
