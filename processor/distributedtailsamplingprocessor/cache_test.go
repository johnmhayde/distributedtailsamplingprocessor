// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/sampling"
)

func TestDecisionCache(t *testing.T) {
	c, err := newDecisionCache(DecisionCacheConfig{SampledCacheSize: 2, NonSampledCacheSize: 1})
	require.NoError(t, err)

	idA, idB, idC := uInt64ToTraceID(1), uInt64ToTraceID(2), uInt64ToTraceID(3)
	_, _, found := c.lookup(idA)
	assert.False(t, found)

	assert.True(t, c.recordKept(idA, cachedDecision{policy: "errors", threshold: sampling.AlwaysSampleThreshold}))
	d, kept, found := c.lookup(idA)
	assert.True(t, found)
	assert.True(t, kept)
	assert.Equal(t, "errors", d.policy)

	assert.True(t, c.recordDropped(idB))
	_, kept, found = c.lookup(idB)
	assert.True(t, found)
	assert.False(t, kept)

	// The non-sampled cache holds one entry, so idC evicts idB.
	assert.True(t, c.recordDropped(idC))
	_, _, found = c.lookup(idB)
	assert.False(t, found)
}

func TestDecisionCacheDisabled(t *testing.T) {
	c, err := newDecisionCache(DecisionCacheConfig{})
	require.NoError(t, err)
	id := uInt64ToTraceID(1)
	assert.False(t, c.recordKept(id, cachedDecision{}))
	assert.False(t, c.recordDropped(id))
	_, _, found := c.lookup(id)
	assert.False(t, found)
}
