// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/sampling"
)

func TestWriteEffectiveThreshold(t *testing.T) {
	ten, err := sampling.ProbabilityToThreshold(0.1)
	require.NoError(t, err)
	quarter, err := sampling.ProbabilityToThreshold(0.25)
	require.NoError(t, err)
	tv := ten.TValue() // full-precision encoding of 10%

	tests := []struct {
		name            string
		in              string
		th              sampling.Threshold
		want            string
		wantUnparseable int
	}{
		{name: "empty_gets_th", in: "", th: ten, want: "ot=th:" + tv},
		{name: "keep_policy_th0", in: "", th: sampling.AlwaysSampleThreshold, want: "ot=th:0"},
		{name: "preserves_other_vendors", in: "vendor=x,ot=rv:abcdefabcdefab", th: ten, want: "ot=rv:abcdefabcdefab;th:" + tv + ",vendor=x"},
		{name: "stricter_upstream_kept", in: "ot=th:" + tv, th: quarter, want: "ot=th:" + tv},
		{name: "looser_upstream_tightened", in: "ot=th:c", th: ten, want: "ot=th:" + tv},
		{name: "unparseable_skipped", in: "ot=th:zz", th: ten, want: "ot=th:zz", wantUnparseable: 1},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			td := ptrace.NewTraces()
			span := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
			span.TraceState().FromRaw(tt.in)
			unparseable := 0
			WriteEffectiveThreshold(td, tt.th, func() { unparseable++ })
			assert.Equal(t, tt.want, span.TraceState().AsRaw())
			assert.Equal(t, tt.wantUnparseable, unparseable)
		})
	}
}
