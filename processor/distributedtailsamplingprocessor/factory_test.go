// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/processor/processortest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/metadata"
)

func TestFactoryType(t *testing.T) {
	assert.Equal(t, metadata.Type, NewFactory().Type())
}

func TestFactoryDefaultConfig(t *testing.T) {
	cfg := NewFactory().CreateDefaultConfig().(*Config)
	assert.Equal(t, 30*time.Second, cfg.DecisionWait)
	assert.Equal(t, 2*time.Second, cfg.DecisionGrace)
	assert.Equal(t, uint64(50_000), cfg.NumTraces)
	assert.Equal(t, 100_000, cfg.DecisionCache.SampledCacheSize)
	assert.Equal(t, 100_000, cfg.DecisionCache.NonSampledCacheSize)
	assert.Equal(t, "dts", cfg.KeyPrefix)
	assert.Equal(t, 5*time.Minute, cfg.KeyTTL)
	assert.Equal(t, 1000, cfg.ReadBatchSize)
	assert.Equal(t, KeepLocal, cfg.RedisUnavailableBehavior)
	assert.Equal(t, int64(0), cfg.RateLimit.TracesPerWindow)
	assert.Equal(t, time.Second, cfg.RateLimit.Window)
	assert.True(t, cfg.Redis.TLS.Insecure)
	assert.Equal(t, time.Second, cfg.Redis.DialTimeout)
	assert.Equal(t, 200*time.Millisecond, cfg.Redis.ReadTimeout)
	assert.Equal(t, 200*time.Millisecond, cfg.Redis.WriteTimeout)
	assert.Empty(t, cfg.Policies)
}

func TestFactoryCreateTraces(t *testing.T) {
	f := NewFactory()
	cfg := f.CreateDefaultConfig().(*Config)
	cfg.Redis.Endpoint = "127.0.0.1:0" // never connects
	cfg.Policies = []PolicyCfg{errorsPolicy()}
	p, err := f.CreateTraces(t.Context(), processortest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())
	require.NoError(t, err)
	assert.True(t, p.Capabilities().MutatesData)
	require.NoError(t, p.Start(t.Context(), componenttest.NewNopHost()))
	require.NoError(t, p.Shutdown(t.Context()))
}
