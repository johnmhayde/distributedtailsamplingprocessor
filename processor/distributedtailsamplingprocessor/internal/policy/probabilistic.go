// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package policy // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/policy"

import (
	"hash/fnv"
	"math"
	"math/big"

	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/sampling"
)

// defaultHashSalt, hashTraceID and calculateThreshold are copied verbatim from
// processor/tailsamplingprocessor/internal/sampling/probabilistic.go so that a
// probabilistic policy keeps exactly the traces the tail_sampling processor
// keeps for the same configuration (ASSUMPTIONS.md, E2 and E12). Tests pin
// their outputs to values produced by the original code.
const defaultHashSalt = "default-hash-seed"

// Probabilistic keeps a fixed share of traces chosen by hashing the trace ID.
// It never consults tracestate, so every collector agrees on every trace.
type Probabilistic struct {
	name      string
	salt      string
	threshold uint64
	otel      sampling.Threshold
}

// NewProbabilistic returns a probabilistic policy that keeps samplingPercentage
// percent of traces.
func NewProbabilistic(name, hashSalt string, samplingPercentage float64) *Probabilistic {
	if hashSalt == "" {
		hashSalt = defaultHashSalt
	}
	ratio := samplingPercentage / 100
	otel, err := sampling.ProbabilityToThreshold(ratio)
	if err != nil {
		// Same clamping as the tail_sampling processor: ratios at or above 1
		// always sample; ratios below the minimum (including 0) never do.
		if ratio >= 1 {
			otel = sampling.AlwaysSampleThreshold
		} else {
			otel = sampling.NeverSampleThreshold
		}
	}
	return &Probabilistic{
		name:      name,
		salt:      hashSalt,
		threshold: calculateThreshold(ratio),
		otel:      otel,
	}
}

// Name is the configured policy name.
func (p *Probabilistic) Name() string { return p.name }

// Keep reports whether the trace is in the kept share.
func (p *Probabilistic) Keep(id pcommon.TraceID) bool {
	return hashTraceID(p.salt, id[:]) <= p.threshold
}

// Threshold is the W3C sampling threshold equivalent to the configured
// percentage. Kept traces report it in tracestate, as the tail_sampling
// processor does on its hash-based path.
func (p *Probabilistic) Threshold() sampling.Threshold { return p.otel }

func calculateThreshold(ratio float64) uint64 {
	// Use big.Float and big.Int to calculate threshold because directly convert
	// math.MaxUint64 to float64 will cause digits/bits to be cut off if the converted value
	// doesn't fit into bits that are used to store digits for float64 in Golang
	boundary := new(big.Float).SetInt(new(big.Int).SetUint64(math.MaxUint64))
	res, _ := boundary.Mul(boundary, big.NewFloat(ratio)).Uint64()
	return res
}

func hashTraceID(salt string, b []byte) uint64 {
	hasher := fnv.New64a()
	// the implementation fnv.Write() never returns an error, see hash/fnv/fnv.go
	_, _ = hasher.Write([]byte(salt))
	_, _ = hasher.Write(b)
	return hasher.Sum64()
}
