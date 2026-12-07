// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package policy // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/policy"

import (
	"strings"

	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/sampling"
)

// WriteEffectiveThreshold rewrites the OpenTelemetry tracestate `th` field on
// every span in td to encode th. Spans whose existing th is already stricter
// are left unchanged (UpdateTValueWithSampling refuses to lower probability).
// onUnparseable is called once per span whose tracestate cannot be parsed;
// such spans are skipped.
//
// Adapted from WriteEffectiveThreshold in
// processor/tailsamplingprocessor/internal/sampling/util.go (ASSUMPTIONS.md,
// E19): the metric counter parameter is replaced by a callback.
func WriteEffectiveThreshold(td ptrace.Traces, th sampling.Threshold, onUnparseable func()) {
	for _, rs := range td.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, span := range ss.Spans().All() {
				ts, err := sampling.NewW3CTraceState(span.TraceState().AsRaw())
				if err != nil {
					onUnparseable()
					continue
				}
				if err := ts.OTelValue().UpdateTValueWithSampling(th); err != nil {
					// UpdateTValueWithSampling only returns
					// ErrInconsistentSampling: the existing
					// threshold is stricter and the spec forbids
					// lowering it. Leave the span as-is.
					continue
				}
				var w strings.Builder
				// Serialize writes to a strings.Builder, which never
				// returns an error.
				_ = ts.Serialize(&w)
				span.TraceState().FromRaw(w.String())
			}
		}
	}
}
