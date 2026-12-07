// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configtls"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/confmaptest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/metadata"
)

func TestLoadConfig(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	cfg := NewFactory().CreateDefaultConfig()
	sub, err := cm.Sub(component.NewID(metadata.Type).String())
	require.NoError(t, err)
	require.NoError(t, sub.Unmarshal(cfg))
	require.NoError(t, confmap.Validate(cfg))

	expected := &Config{
		DecisionWait:                10 * time.Second,
		DecisionGrace:               time.Second,
		NumTraces:                   100_000,
		ExpectedNewTracesPerSec:     1000,
		DropPendingTracesOnShutdown: false,
		DecisionCache: DecisionCacheConfig{
			SampledCacheSize:    50_000,
			NonSampledCacheSize: 50_000,
		},
		TenantKey:                "tenant.id",
		KeyPrefix:                "dts-test",
		KeyTTL:                   2 * time.Minute,
		ReadBatchSize:            500,
		RedisUnavailableBehavior: ProbabilisticOnly,
		RateLimit: RateLimitConfig{
			TracesPerWindow: 100,
			Window:          time.Second,
		},
		Redis: RedisConfig{
			Endpoint: "redis.example.com:6379",
			Username: "collector",
			Password: configopaque.String("secret"),
			DB:       2,
			TLS: configtls.ClientConfig{
				Config: configtls.Config{CAFile: "/etc/ssl/redis-ca.pem"},
			},
			DialTimeout:  2 * time.Second,
			ReadTimeout:  100 * time.Millisecond,
			WriteTimeout: 150 * time.Millisecond,
			PoolSize:     20,
		},
		Policies: []PolicyCfg{
			{
				Name:          "errors",
				Type:          StatusCode,
				StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}},
			},
			{
				Name:       "slow-spans",
				Type:       Latency,
				LatencyCfg: LatencyCfg{ThresholdMs: 2000},
			},
			{
				Name:             "baseline",
				Type:             Probabilistic,
				ProbabilisticCfg: ProbabilisticCfg{HashSalt: "my-salt", SamplingPercentage: 5},
			},
		},
	}
	assert.Equal(t, expected, cfg)
}
