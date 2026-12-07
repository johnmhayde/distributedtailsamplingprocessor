// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package policy

import (
	"encoding/binary"
	"math/rand/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/sampling"
)

var (
	traceA = pcommon.TraceID{0x5b, 0x8e, 0xff, 0xf7, 0x98, 0x03, 0x81, 0x03, 0xd2, 0x69, 0xb6, 0x33, 0x81, 0x3f, 0xc6, 0x0c}
	traceB = pcommon.TraceID{0xff, 0xfe, 0xfd, 0xfc, 0xfb, 0xfa, 0xf9, 0xf8, 0xf7, 0xf6, 0xf5, 0xf4, 0xf3, 0xf2, 0xf1, 0xf0}
)

// The expected values below were produced by hashTraceID and
// calculateThreshold in processor/tailsamplingprocessor/internal/sampling.
// If this test fails, the copies have drifted from the original.
func TestHashMatchesTailSamplingProcessor(t *testing.T) {
	tests := []struct {
		salt string
		id   pcommon.TraceID
		want uint64
	}{
		{defaultHashSalt, pcommon.TraceID{}, 16254958829412527165},
		{defaultHashSalt, traceA, 10804547627798090743},
		{defaultHashSalt, traceB, 8527132473421521149},
		{"my-salt", pcommon.TraceID{}, 7959615859348368966},
		{"my-salt", traceA, 18380332472284992548},
		{"my-salt", traceB, 6419728244404921830},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, hashTraceID(tt.salt, tt.id[:]), "salt %q, trace %s", tt.salt, tt.id)
	}
}

func TestThresholdMatchesTailSamplingProcessor(t *testing.T) {
	tests := map[float64]uint64{
		0:    0,
		0.05: 922337203685477631,
		0.1:  1844674407370955263,
		0.5:  9223372036854775807,
		1:    18446744073709551615,
	}
	for ratio, want := range tests {
		assert.Equal(t, want, calculateThreshold(ratio), "ratio %v", ratio)
	}
}

func TestProbabilisticDecisions(t *testing.T) {
	// With the default salt, traceA hashes above the 50% threshold and traceB below it.
	p := NewProbabilistic("baseline", "", 50)
	assert.Equal(t, "baseline", p.Name())
	assert.False(t, p.Keep(traceA))
	assert.True(t, p.Keep(traceB))

	all := NewProbabilistic("all", "", 100)
	none := NewProbabilistic("none", "", 0)
	for _, id := range []pcommon.TraceID{{}, traceA, traceB} {
		assert.True(t, all.Keep(id))
	}
	assert.False(t, none.Keep(traceA))
	assert.False(t, none.Keep(traceB))
}

func TestProbabilisticSaltChangesSelection(t *testing.T) {
	a := NewProbabilistic("a", "salt-a", 50)
	b := NewProbabilistic("b", "salt-b", 50)
	differ := 0
	for i := range 1000 {
		id := idFromInts(uint64(i), uint64(i)*7919)
		if a.Keep(id) != b.Keep(id) {
			differ++
		}
	}
	assert.Greater(t, differ, 300, "different salts should select largely different traces")
}

func TestProbabilisticRate(t *testing.T) {
	const n = 200_000
	rng := rand.New(rand.NewPCG(1, 2)) // fixed seed: deterministic
	p := NewProbabilistic("p", "", 10)
	kept := 0
	for range n {
		if p.Keep(idFromInts(rng.Uint64(), rng.Uint64())) {
			kept++
		}
	}
	assert.InDelta(t, 0.10, float64(kept)/n, 0.005)
}

func TestProbabilisticThreshold(t *testing.T) {
	tests := []struct {
		pct  float64
		want sampling.Threshold
	}{
		{100, sampling.AlwaysSampleThreshold},
		{150, sampling.AlwaysSampleThreshold}, // rejected by config validation; clamped like tail_sampling
		{0, sampling.NeverSampleThreshold},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.want, NewProbabilistic("p", "", tt.pct).Threshold(), "pct %v", tt.pct)
	}
	ten, err := sampling.ProbabilityToThreshold(0.1)
	assert.NoError(t, err)
	assert.Equal(t, ten, NewProbabilistic("p", "", 10).Threshold())
}

func idFromInts(hi, lo uint64) pcommon.TraceID {
	var id pcommon.TraceID
	binary.BigEndian.PutUint64(id[:8], hi)
	binary.BigEndian.PutUint64(id[8:], lo)
	return id
}
