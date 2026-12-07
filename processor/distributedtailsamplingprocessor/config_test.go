// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor

import (
	"fmt"
	"math"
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

func errorsPolicy() PolicyCfg {
	return PolicyCfg{
		Name:          "errors",
		Type:          StatusCode,
		StatusCodeCfg: StatusCodeCfg{StatusCodes: []string{"ERROR"}},
	}
}

func TestLoadConfig(t *testing.T) {
	minimal := createDefaultConfig().(*Config)
	minimal.Redis.Endpoint = "localhost:6379"
	minimal.Policies = []PolicyCfg{errorsPolicy()}

	tests := []struct {
		id              component.ID
		expected        component.Config
		unmarshalErr    string
		validateErrList []string
	}{
		{
			id: component.NewID(metadata.Type),
			expected: &Config{
				DecisionWait:                10 * time.Second,
				DecisionGrace:               time.Second,
				NumTraces:                   100_000,
				BlockOnOverflow:             true,
				ExpectedNewTracesPerSec:     1000,
				MaximumTraceSizeBytes:       1 << 20,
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
					errorsPolicy(),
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
			},
		},
		{
			id:       component.NewIDWithName(metadata.Type, "minimal"),
			expected: minimal,
		},
		{
			id:              component.NewIDWithName(metadata.Type, "no_policies"),
			validateErrList: []string{"at least one policy must be configured"},
		},
		{
			id:              component.NewIDWithName(metadata.Type, "short_key_ttl"),
			validateErrList: []string{"key_ttl (32s) must be greater than decision_wait + decision_grace (32s)"},
		},
		{
			id:              component.NewIDWithName(metadata.Type, "unknown_policy_type"),
			validateErrList: []string{`policies[0] ("attrs"): unknown policy type "string_attribute"`},
		},
		{
			id:           component.NewIDWithName(metadata.Type, "unknown_field"),
			unmarshalErr: "sampling_percent",
		},
	}

	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	for _, tt := range tests {
		t.Run(tt.id.String(), func(t *testing.T) {
			cfg := createDefaultConfig()
			sub, err := cm.Sub(tt.id.String())
			require.NoError(t, err)

			err = sub.Unmarshal(cfg)
			if tt.unmarshalErr != "" {
				assert.ErrorContains(t, err, tt.unmarshalErr)
				return
			}
			require.NoError(t, err)

			err = confmap.Validate(cfg)
			if len(tt.validateErrList) > 0 {
				for _, want := range tt.validateErrList {
					assert.ErrorContains(t, err, want)
				}
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.expected, cfg)
		})
	}
}

func TestConfigValidate(t *testing.T) {
	validConfig := func() *Config {
		cfg := createDefaultConfig().(*Config)
		cfg.Redis.Endpoint = "localhost:6379"
		cfg.Policies = []PolicyCfg{errorsPolicy()}
		return cfg
	}

	tests := []struct {
		name    string
		modify  func(*Config)
		wantErr []string
	}{
		{
			name:   "valid_minimal",
			modify: func(*Config) {},
		},
		{
			name: "valid_all_policy_types",
			modify: func(c *Config) {
				c.Policies = append(c.Policies,
					PolicyCfg{Name: "slow", Type: Latency, LatencyCfg: LatencyCfg{ThresholdMs: 100, UpperThresholdMs: 500}},
					PolicyCfg{Name: "all", Type: Probabilistic, ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: 100}},
					PolicyCfg{Name: "none", Type: Probabilistic, ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: 0}},
				)
			},
		},
		{
			name: "valid_rate_limit",
			modify: func(c *Config) {
				c.RateLimit = RateLimitConfig{TracesPerWindow: 10, Window: time.Second}
			},
		},
		{
			name:    "zero_decision_wait",
			modify:  func(c *Config) { c.DecisionWait = 0 },
			wantErr: []string{"decision_wait must be greater than 0"},
		},
		{
			name:    "negative_decision_grace",
			modify:  func(c *Config) { c.DecisionGrace = -time.Second },
			wantErr: []string{"decision_grace must not be negative"},
		},
		{
			name:    "zero_num_traces",
			modify:  func(c *Config) { c.NumTraces = 0 },
			wantErr: []string{"num_traces must be greater than 0"},
		},
		{
			name: "negative_cache_sizes",
			modify: func(c *Config) {
				c.DecisionCache = DecisionCacheConfig{SampledCacheSize: -1, NonSampledCacheSize: -1}
			},
			wantErr: []string{
				"decision_cache.sampled_cache_size must not be negative",
				"decision_cache.non_sampled_cache_size must not be negative",
			},
		},
		{
			name:    "empty_key_prefix",
			modify:  func(c *Config) { c.KeyPrefix = "" },
			wantErr: []string{"key_prefix must not be empty"},
		},
		{
			name:    "key_prefix_with_hash_tag",
			modify:  func(c *Config) { c.KeyPrefix = "dts{x}" },
			wantErr: []string{`key_prefix "dts{x}" must not contain '{' or '}'`},
		},
		{
			name: "key_ttl_equal_to_window",
			modify: func(c *Config) {
				c.KeyTTL = c.DecisionWait + c.DecisionGrace
			},
			wantErr: []string{"key_ttl (32s) must be greater than decision_wait + decision_grace (32s)"},
		},
		{
			name:    "zero_read_batch_size",
			modify:  func(c *Config) { c.ReadBatchSize = 0 },
			wantErr: []string{"read_batch_size must be greater than 0"},
		},
		{
			name:    "unknown_redis_unavailable_behavior",
			modify:  func(c *Config) { c.RedisUnavailableBehavior = "drop_all" },
			wantErr: []string{`redis_unavailable_behavior "drop_all" is invalid`},
		},
		{
			name:    "negative_rate_limit",
			modify:  func(c *Config) { c.RateLimit.TracesPerWindow = -1 },
			wantErr: []string{"rate_limit.traces_per_window must not be negative"},
		},
		{
			name: "rate_limit_without_window",
			modify: func(c *Config) {
				c.RateLimit = RateLimitConfig{TracesPerWindow: 10}
			},
			wantErr: []string{"rate_limit.window must be greater than 0"},
		},
		{
			name:    "missing_redis_endpoint",
			modify:  func(c *Config) { c.Redis.Endpoint = "" },
			wantErr: []string{"redis.endpoint must be set"},
		},
		{
			name: "invalid_redis_numbers",
			modify: func(c *Config) {
				c.Redis.DB = -1
				c.Redis.PoolSize = -1
				c.Redis.DialTimeout = 0
				c.Redis.ReadTimeout = 0
				c.Redis.WriteTimeout = -time.Second
			},
			wantErr: []string{
				"redis.db must not be negative",
				"redis.pool_size must not be negative",
				"redis.dial_timeout must be greater than 0",
				"redis.read_timeout must be greater than 0",
				"redis.write_timeout must be greater than 0",
			},
		},
		{
			name:    "no_policies",
			modify:  func(c *Config) { c.Policies = nil },
			wantErr: []string{"at least one policy must be configured"},
		},
		{
			name: "policy_without_name",
			modify: func(c *Config) {
				c.Policies[0].Name = ""
			},
			wantErr: []string{"policies[0]: name must not be empty"},
		},
		{
			name: "duplicate_policy_names",
			modify: func(c *Config) {
				c.Policies = append(c.Policies, errorsPolicy())
			},
			wantErr: []string{`policies[1]: duplicate policy name "errors"`},
		},
		{
			name: "unknown_policy_type",
			modify: func(c *Config) {
				c.Policies[0].Type = "always_sample"
			},
			wantErr: []string{`policies[0] ("errors"): unknown policy type "always_sample"`},
		},
		{
			name: "status_code_empty",
			modify: func(c *Config) {
				c.Policies[0].StatusCodeCfg.StatusCodes = nil
			},
			wantErr: []string{"status_code.status_codes must contain at least one status code"},
		},
		{
			name: "status_code_unknown",
			modify: func(c *Config) {
				c.Policies[0].StatusCodeCfg.StatusCodes = []string{"ERROR", "error"}
			},
			wantErr: []string{`unknown status code "error", supported: OK, ERROR, UNSET`},
		},
		{
			name: "latency_zero_threshold",
			modify: func(c *Config) {
				c.Policies = []PolicyCfg{{Name: "slow", Type: Latency}}
			},
			wantErr: []string{"latency.threshold_ms must be greater than 0"},
		},
		{
			name: "latency_upper_not_above_lower",
			modify: func(c *Config) {
				c.Policies = []PolicyCfg{{Name: "slow", Type: Latency, LatencyCfg: LatencyCfg{ThresholdMs: 500, UpperThresholdMs: 500}}}
			},
			wantErr: []string{"latency.upper_threshold_ms must be 0 or greater than latency.threshold_ms"},
		},
		{
			name: "probabilistic_above_100",
			modify: func(c *Config) {
				c.Policies = []PolicyCfg{{Name: "p", Type: Probabilistic, ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: 100.5}}}
			},
			wantErr: []string{"probabilistic.sampling_percentage must be between 0 and 100, got 100.5"},
		},
		{
			name: "probabilistic_negative",
			modify: func(c *Config) {
				c.Policies = []PolicyCfg{{Name: "p", Type: Probabilistic, ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: -1}}}
			},
			wantErr: []string{"probabilistic.sampling_percentage must be between 0 and 100, got -1"},
		},
		{
			name: "probabilistic_nan",
			modify: func(c *Config) {
				c.Policies = []PolicyCfg{{Name: "p", Type: Probabilistic, ProbabilisticCfg: ProbabilisticCfg{SamplingPercentage: math.NaN()}}}
			},
			wantErr: []string{"probabilistic.sampling_percentage must be between 0 and 100, got NaN"},
		},
		{
			name: "reports_every_error",
			modify: func(c *Config) {
				c.NumTraces = 0
				c.Redis.Endpoint = ""
				c.Policies = nil
			},
			wantErr: []string{
				"num_traces must be greater than 0",
				"redis.endpoint must be set",
				"at least one policy must be configured",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validConfig()
			tt.modify(cfg)
			err := cfg.Validate()
			if len(tt.wantErr) == 0 {
				assert.NoError(t, err)
				return
			}
			for _, want := range tt.wantErr {
				assert.ErrorContains(t, err, want)
			}
		})
	}
}

func TestDefaultConfigNeedsEndpointAndPolicies(t *testing.T) {
	err := createDefaultConfig().(*Config).Validate()
	assert.ErrorContains(t, err, "redis.endpoint must be set")
	assert.ErrorContains(t, err, "at least one policy must be configured")
}

func TestPasswordIsRedacted(t *testing.T) {
	cfg := createDefaultConfig().(*Config)
	cfg.Redis.Password = "hunter2"

	conf := confmap.New()
	require.NoError(t, conf.Marshal(cfg))
	assert.NotContains(t, fmt.Sprint(conf.ToStringMap()), "hunter2")
	assert.Equal(t, "[REDACTED]", conf.Get("redis::password"))
}
