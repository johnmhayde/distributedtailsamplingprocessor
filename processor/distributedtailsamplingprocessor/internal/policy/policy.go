// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package policy holds the sampling policies of the distributed tail sampling
// processor. Keep policies (status code, latency) are evaluated on each batch of
// spans as it arrives. The probabilistic policy depends only on the trace ID, so
// every collector reaches the same answer for the same trace.
package policy // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/policy"

import (
	"fmt"
	"slices"
	"time"

	"go.opentelemetry.io/collector/pdata/ptrace"
)

// KeepPolicy decides from individual spans whether their trace must be kept.
type KeepPolicy interface {
	// Name is the configured policy name.
	Name() string
	// Matches reports whether any span in rs makes the trace worth keeping.
	Matches(rs ptrace.ResourceSpans) bool
}

type statusCode struct {
	name  string
	codes []ptrace.StatusCode
}

// NewStatusCode returns a policy that matches spans with any of the given
// status codes (OK, ERROR or UNSET).
func NewStatusCode(name string, codes []string) (KeepPolicy, error) {
	if len(codes) == 0 {
		return nil, fmt.Errorf("policy %q: expected at least one status code", name)
	}
	p := &statusCode{name: name, codes: make([]ptrace.StatusCode, len(codes))}
	for i, c := range codes {
		switch c {
		case "OK":
			p.codes[i] = ptrace.StatusCodeOk
		case "ERROR":
			p.codes[i] = ptrace.StatusCodeError
		case "UNSET":
			p.codes[i] = ptrace.StatusCodeUnset
		default:
			return nil, fmt.Errorf("policy %q: unknown status code %q, supported: OK, ERROR, UNSET", name, c)
		}
	}
	return p, nil
}

func (p *statusCode) Name() string { return p.name }

func (p *statusCode) Matches(rs ptrace.ResourceSpans) bool {
	return anySpan(rs, func(s ptrace.Span) bool {
		return slices.Contains(p.codes, s.Status().Code())
	})
}

type latency struct {
	name               string
	threshold, ceiling time.Duration
}

// NewLatency returns a policy that matches spans whose own duration is longer
// than thresholdMs and, if upperThresholdMs is not 0, at most upperThresholdMs.
// Unlike the tail_sampling processor, durations are per span, not per trace
// (see ASSUMPTIONS.md, E1).
func NewLatency(name string, thresholdMs, upperThresholdMs int64) KeepPolicy {
	return &latency{
		name:      name,
		threshold: time.Duration(thresholdMs) * time.Millisecond,
		ceiling:   time.Duration(upperThresholdMs) * time.Millisecond,
	}
}

func (p *latency) Name() string { return p.name }

func (p *latency) Matches(rs ptrace.ResourceSpans) bool {
	return anySpan(rs, func(s ptrace.Span) bool {
		start, end := s.StartTimestamp(), s.EndTimestamp()
		if end < start {
			return false
		}
		// Truncate to whole milliseconds, like the tail_sampling processor.
		d := time.Duration(end - start).Truncate(time.Millisecond)
		if p.ceiling == 0 {
			return d > p.threshold
		}
		return d > p.threshold && d <= p.ceiling
	})
}

func anySpan(rs ptrace.ResourceSpans, match func(ptrace.Span) bool) bool {
	for _, ss := range rs.ScopeSpans().All() {
		for _, s := range ss.Spans().All() {
			if match(s) {
				return true
			}
		}
	}
	return false
}
