// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"
)

// TestProbabilisticDecisionsAgreeAcrossCollectors checks task 5.8: two
// independently built processors reach the same probabilistic decision for
// every trace ID, without sharing any state (each has its own store), and an
// incoming tracestate rv on only one collector's spans changes nothing.
func TestProbabilisticDecisionsAgreeAcrossCollectors(t *testing.T) {
	const (
		numTraces = 2000
		pct       = 20.0
	)
	for _, salt := range []string{"", "my-salt"} {
		t.Run(fmt.Sprintf("salt=%q", salt), func(t *testing.T) {
			newCfg := func() *Config {
				cfg := testConfig()
				cfg.NumTraces = numTraces
				cfg.Policies = []PolicyCfg{{
					Name: "baseline", Type: Probabilistic,
					ProbabilisticCfg: ProbabilisticCfg{HashSalt: salt, SamplingPercentage: pct},
				}}
				return cfg
			}
			clock := newFakeClock()
			a := newCollector(t, newCfg(), store.NewFakeStore(0, time.Second), clock)
			b := newCollector(t, newCfg(), store.NewFakeStore(0, time.Second), clock)

			rng := rand.New(rand.NewPCG(42, uint64(len(salt)))) // fixed seed: deterministic
			ids := make([]pcommon.TraceID, numTraces)
			for i := range ids {
				ids[i] = idFromRand(rng)
				withRV := healthy(2)
				withRV.ts = fmt.Sprintf("ot=rv:%014x", rng.Uint64()&0xffffffffffffff)
				a.consume(traces(ids[i], healthy(1)))
				b.consume(traces(ids[i], withRV))
			}
			for range 5 {
				fleetTick(clock, a, b)
			}

			keptA, keptB := 0, 0
			for _, id := range ids {
				inA, inB := len(a.forwarded(id)) == 1, len(b.forwarded(id)) == 1
				require.Equal(t, inA, inB, "collectors disagree on trace %s", id)
				if inA {
					keptA++
				}
				if inB {
					keptB++
				}
			}
			assert.Equal(t, keptA, keptB)
			assert.InDelta(t, pct/100, float64(keptA)/numTraces, 0.03, "kept share is close to sampling_percentage")
		})
	}
}

func idFromRand(rng *rand.Rand) pcommon.TraceID {
	var id pcommon.TraceID
	for i := range id {
		id[i] = byte(rng.Uint32())
	}
	return id
}
