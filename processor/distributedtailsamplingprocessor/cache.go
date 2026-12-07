// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor"

import (
	"fmt"

	lru "github.com/hashicorp/golang-lru/v2"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/sampling"
)

// cachedDecision is what a kept trace's late spans need: the policy that kept
// the trace and the threshold its spans were released with.
type cachedDecision struct {
	policy    string
	threshold sampling.Threshold
}

// decisionCache remembers recent decisions so that spans arriving after their
// trace was decided are handled without buffering them again. It has the same
// semantics as the tail_sampling processor's decision_cache (two LRU caches; a
// size of 0 disables that side) and follows the adaptive_tail_sampling
// processor's implementation on golang-lru/v2. A nil inner cache is disabled.
type decisionCache struct {
	sampled    *lru.Cache[pcommon.TraceID, cachedDecision]
	nonSampled *lru.Cache[pcommon.TraceID, struct{}]
}

func newDecisionCache(cfg DecisionCacheConfig) (*decisionCache, error) {
	c := &decisionCache{}
	if cfg.SampledCacheSize > 0 {
		s, err := lru.New[pcommon.TraceID, cachedDecision](cfg.SampledCacheSize)
		if err != nil {
			return nil, fmt.Errorf("sampled cache: %w", err)
		}
		c.sampled = s
	}
	if cfg.NonSampledCacheSize > 0 {
		ns, err := lru.New[pcommon.TraceID, struct{}](cfg.NonSampledCacheSize)
		if err != nil {
			return nil, fmt.Errorf("non-sampled cache: %w", err)
		}
		c.nonSampled = ns
	}
	return c, nil
}

// lookup returns the recorded decision for id. found is false if neither cache
// knows the trace; kept tells which cache it was in.
func (c *decisionCache) lookup(id pcommon.TraceID) (d cachedDecision, kept, found bool) {
	if c.sampled != nil {
		if d, ok := c.sampled.Get(id); ok {
			return d, true, true
		}
	}
	if c.nonSampled != nil {
		if _, ok := c.nonSampled.Get(id); ok {
			return cachedDecision{}, false, true
		}
	}
	return cachedDecision{}, false, false
}

// recordKept remembers that id was kept. It reports whether the decision is now
// cached, i.e. whether late spans will be recognized.
func (c *decisionCache) recordKept(id pcommon.TraceID, d cachedDecision) bool {
	if c.sampled == nil {
		return false
	}
	c.sampled.Add(id, d)
	return true
}

// recordDropped remembers that id was dropped. It reports whether the decision
// is now cached.
func (c *decisionCache) recordDropped(id pcommon.TraceID) bool {
	if c.nonSampled == nil {
		return false
	}
	c.nonSampled.Add(id, struct{}{})
	return true
}
