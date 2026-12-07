// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor"

import (
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configtls"
	"go.opentelemetry.io/collector/confmap"
)

// PolicyType indicates the type of sampling policy.
type PolicyType string

const (
	// StatusCode keeps traces that contain a span with one of the configured status codes.
	StatusCode PolicyType = "status_code"
	// Latency keeps traces that contain a span whose own duration exceeds the threshold.
	// Unlike the tail_sampling processor, the duration is measured per span, not per trace.
	Latency PolicyType = "latency"
	// Probabilistic keeps a deterministic percentage of traces, decided from the trace ID
	// with the same algorithm as the tail_sampling processor.
	Probabilistic PolicyType = "probabilistic"
)

// RedisUnavailableBehavior selects how keep policies behave when Redis cannot be reached.
type RedisUnavailableBehavior string

const (
	// KeepLocal keeps a trace if this collector matched a keep policy locally, or if the
	// probabilistic policy keeps it. Traces may be partial.
	KeepLocal RedisUnavailableBehavior = "keep_local"
	// ProbabilisticOnly decides only with the probabilistic policy. Traces stay complete,
	// but traces matched by keep policies are missed.
	ProbabilisticOnly RedisUnavailableBehavior = "probabilistic_only"
)

// Config holds the configuration for the distributed tail sampling processor.
type Config struct {
	// DecisionWait is how long to wait after a trace is first seen by any collector
	// before deciding whether to keep it.
	DecisionWait time.Duration `mapstructure:"decision_wait"`
	// DecisionGrace is added to DecisionWait to absorb keep-write propagation,
	// tick granularity and clock skew between collectors.
	DecisionGrace time.Duration `mapstructure:"decision_grace"`
	// NumTraces is the maximum number of traces buffered in memory at once.
	NumTraces uint64 `mapstructure:"num_traces"`
	// BlockOnOverflow determines the behavior when NumTraces is reached. If true,
	// ingest waits for space; otherwise the oldest trace is evicted to make space.
	// An evicted trace is forwarded if it is already known to be kept (a keep
	// policy matched on this collector, or the probabilistic policy keeps it)
	// and dropped otherwise.
	BlockOnOverflow bool `mapstructure:"block_on_overflow"`
	// ExpectedNewTracesPerSec is used to pre-size internal data structures.
	ExpectedNewTracesPerSec uint64 `mapstructure:"expected_new_traces_per_sec"`
	// MaximumTraceSizeBytes is the largest size, in bytes, of the spans of one
	// trace buffered on this collector. A trace that grows past it is dropped
	// before its decision to keep memory predictable. 0 disables the limit.
	MaximumTraceSizeBytes uint64 `mapstructure:"maximum_trace_size_bytes"`
	// DropPendingTracesOnShutdown drops buffered traces on shutdown instead of
	// deciding them immediately.
	DropPendingTracesOnShutdown bool `mapstructure:"drop_pending_traces_on_shutdown"`
	// DecisionCache sizes the caches of recent decisions used for late spans.
	DecisionCache DecisionCacheConfig `mapstructure:"decision_cache"`
	// TenantKey is the name of a resource or span attribute whose value scopes Redis
	// keys and rate limits. Resource attributes are checked first. Empty disables tenancy.
	TenantKey string `mapstructure:"tenant_key"`
	// KeyPrefix is prepended to every Redis key.
	KeyPrefix string `mapstructure:"key_prefix"`
	// KeyTTL is the time to live of keep keys in Redis. It must be greater than
	// DecisionWait + DecisionGrace.
	KeyTTL time.Duration `mapstructure:"key_ttl"`
	// ReadBatchSize is the maximum number of keys read from Redis in one request.
	ReadBatchSize int `mapstructure:"read_batch_size"`
	// RedisUnavailableBehavior selects how keep policies behave when Redis cannot be reached.
	RedisUnavailableBehavior RedisUnavailableBehavior `mapstructure:"redis_unavailable_behavior"`
	// RateLimit caps how many traces keep policies may keep.
	RateLimit RateLimitConfig `mapstructure:"rate_limit"`
	// Redis configures the connection to the shared decision store.
	Redis RedisConfig `mapstructure:"redis"`
	// Policies are the sampling policies. A trace is kept if any policy keeps it.
	Policies []PolicyCfg `mapstructure:"policies"`

	// prevent unkeyed literal initialization
	_ struct{}
}

// DecisionCacheConfig sizes the LRU caches of recent decisions.
type DecisionCacheConfig struct {
	// SampledCacheSize is the number of kept trace IDs remembered. 0 disables the cache.
	SampledCacheSize int `mapstructure:"sampled_cache_size"`
	// NonSampledCacheSize is the number of dropped trace IDs remembered. 0 disables the cache.
	NonSampledCacheSize int `mapstructure:"non_sampled_cache_size"`

	// prevent unkeyed literal initialization
	_ struct{}
}

// RateLimitConfig caps how many traces keep policies may keep, per tenant.
type RateLimitConfig struct {
	// TracesPerWindow is the maximum number of traces kept by keep policies in one
	// window, per tenant. 0 disables rate limiting.
	TracesPerWindow int64 `mapstructure:"traces_per_window"`
	// Window is the length of a rate-limit window.
	Window time.Duration `mapstructure:"window"`

	// prevent unkeyed literal initialization
	_ struct{}
}

// RedisConfig configures the Redis connection. Field names match the
// redis_fleet_tracker extension.
type RedisConfig struct {
	// Endpoint is the Redis primary address as host:port. For ElastiCache, use the
	// primary endpoint, never the reader endpoint.
	Endpoint string `mapstructure:"endpoint"`
	// Username is the Redis ACL user name.
	Username string `mapstructure:"username"`
	// Password is the Redis password or AUTH token.
	Password configopaque.String `mapstructure:"password"`
	// DB is the Redis database index.
	DB int `mapstructure:"db"`
	// TLS configures the client TLS settings.
	TLS configtls.ClientConfig `mapstructure:"tls"`
	// DialTimeout bounds establishing a new connection.
	DialTimeout time.Duration `mapstructure:"dial_timeout"`
	// ReadTimeout bounds every read from Redis.
	ReadTimeout time.Duration `mapstructure:"read_timeout"`
	// WriteTimeout bounds every write to Redis.
	WriteTimeout time.Duration `mapstructure:"write_timeout"`
	// PoolSize is the maximum number of connections. 0 uses the client library default.
	PoolSize int `mapstructure:"pool_size"`

	// prevent unkeyed literal initialization
	_ struct{}
}

// PolicyCfg holds the configuration of one sampling policy. Field names match the
// tail_sampling processor.
type PolicyCfg struct {
	// Name is the unique name of the policy.
	Name string `mapstructure:"name"`
	// Type is the type of the policy.
	Type PolicyType `mapstructure:"type"`
	// StatusCodeCfg configures a status_code policy.
	StatusCodeCfg StatusCodeCfg `mapstructure:"status_code"`
	// LatencyCfg configures a latency policy.
	LatencyCfg LatencyCfg `mapstructure:"latency"`
	// ProbabilisticCfg configures a probabilistic policy.
	ProbabilisticCfg ProbabilisticCfg `mapstructure:"probabilistic"`

	// prevent unkeyed literal initialization
	_ struct{}
}

// StatusCodeCfg configures a status_code policy.
type StatusCodeCfg struct {
	// StatusCodes are the span status codes to match: OK, ERROR or UNSET.
	StatusCodes []string `mapstructure:"status_codes"`

	// prevent unkeyed literal initialization
	_ struct{}
}

// LatencyCfg configures a latency policy. Durations are measured per span.
type LatencyCfg struct {
	// ThresholdMs is the lower bound, in milliseconds, that a span's duration must exceed.
	ThresholdMs int64 `mapstructure:"threshold_ms"`
	// UpperThresholdMs is an optional inclusive upper bound in milliseconds. 0 means no upper bound.
	UpperThresholdMs int64 `mapstructure:"upper_threshold_ms"`

	// prevent unkeyed literal initialization
	_ struct{}
}

// ProbabilisticCfg configures a probabilistic policy.
type ProbabilisticCfg struct {
	// HashSalt is mixed into the trace ID hash. Using the same salt as a tail_sampling
	// processor gives the same decisions.
	HashSalt string `mapstructure:"hash_salt"`
	// SamplingPercentage is the percentage of traces to keep, from 0 to 100.
	SamplingPercentage float64 `mapstructure:"sampling_percentage"`

	// prevent unkeyed literal initialization
	_ struct{}
}

var _ confmap.Validator = (*Config)(nil)

// Validate checks the processor configuration. It reports every problem found,
// not only the first one. Nested TLS settings are validated by configtls.
func (cfg *Config) Validate() error {
	var errs []error

	if cfg.DecisionWait <= 0 {
		errs = append(errs, errors.New("decision_wait must be greater than 0"))
	}
	if cfg.DecisionGrace < 0 {
		errs = append(errs, errors.New("decision_grace must not be negative"))
	}
	if cfg.NumTraces == 0 {
		errs = append(errs, errors.New("num_traces must be greater than 0"))
	}
	if cfg.DecisionCache.SampledCacheSize < 0 {
		errs = append(errs, errors.New("decision_cache.sampled_cache_size must not be negative"))
	}
	if cfg.DecisionCache.NonSampledCacheSize < 0 {
		errs = append(errs, errors.New("decision_cache.non_sampled_cache_size must not be negative"))
	}
	if cfg.KeyPrefix == "" {
		errs = append(errs, errors.New("key_prefix must not be empty"))
	} else if strings.ContainsAny(cfg.KeyPrefix, "{}") {
		// Braces would be read as a Redis Cluster hash tag and change key placement.
		errs = append(errs, fmt.Errorf("key_prefix %q must not contain '{' or '}'", cfg.KeyPrefix))
	}
	if window := cfg.DecisionWait + cfg.DecisionGrace; cfg.KeyTTL <= window {
		errs = append(errs, fmt.Errorf("key_ttl (%s) must be greater than decision_wait + decision_grace (%s)", cfg.KeyTTL, window))
	}
	if cfg.ReadBatchSize <= 0 {
		errs = append(errs, errors.New("read_batch_size must be greater than 0"))
	}
	switch cfg.RedisUnavailableBehavior {
	case KeepLocal, ProbabilisticOnly:
	default:
		errs = append(errs, fmt.Errorf("redis_unavailable_behavior %q is invalid, expected %q or %q", cfg.RedisUnavailableBehavior, KeepLocal, ProbabilisticOnly))
	}
	errs = append(errs, cfg.RateLimit.validate()...)
	errs = append(errs, cfg.Redis.validate()...)
	errs = append(errs, validatePolicies(cfg.Policies)...)

	return errors.Join(errs...)
}

func (rl *RateLimitConfig) validate() []error {
	var errs []error
	if rl.TracesPerWindow < 0 {
		errs = append(errs, errors.New("rate_limit.traces_per_window must not be negative"))
	}
	if rl.TracesPerWindow > 0 && rl.Window <= 0 {
		errs = append(errs, errors.New("rate_limit.window must be greater than 0 when rate_limit.traces_per_window is set"))
	}
	return errs
}

func (rc *RedisConfig) validate() []error {
	var errs []error
	if rc.Endpoint == "" {
		errs = append(errs, errors.New("redis.endpoint must be set"))
	}
	if rc.DB < 0 {
		errs = append(errs, errors.New("redis.db must not be negative"))
	}
	if rc.PoolSize < 0 {
		errs = append(errs, errors.New("redis.pool_size must not be negative"))
	}
	for _, t := range []struct {
		name string
		d    time.Duration
	}{
		{"redis.dial_timeout", rc.DialTimeout},
		{"redis.read_timeout", rc.ReadTimeout},
		{"redis.write_timeout", rc.WriteTimeout},
	} {
		if t.d <= 0 {
			errs = append(errs, fmt.Errorf("%s must be greater than 0", t.name))
		}
	}
	return errs
}

func validatePolicies(policies []PolicyCfg) []error {
	if len(policies) == 0 {
		return []error{errors.New("at least one policy must be configured")}
	}
	var errs []error
	seen := make(map[string]struct{}, len(policies))
	for i := range policies {
		p := &policies[i]
		if p.Name == "" {
			errs = append(errs, fmt.Errorf("policies[%d]: name must not be empty", i))
		} else if _, dup := seen[p.Name]; dup {
			errs = append(errs, fmt.Errorf("policies[%d]: duplicate policy name %q", i, p.Name))
		} else {
			seen[p.Name] = struct{}{}
		}
		if err := p.validate(); err != nil {
			errs = append(errs, fmt.Errorf("policies[%d] (%q): %w", i, p.Name, err))
		}
	}
	return errs
}

func (p *PolicyCfg) validate() error {
	switch p.Type {
	case StatusCode:
		return p.StatusCodeCfg.validate()
	case Latency:
		return p.LatencyCfg.validate()
	case Probabilistic:
		return p.ProbabilisticCfg.validate()
	default:
		return fmt.Errorf("unknown policy type %q, expected one of %q, %q or %q", p.Type, StatusCode, Latency, Probabilistic)
	}
}

func (sc *StatusCodeCfg) validate() error {
	if len(sc.StatusCodes) == 0 {
		return errors.New("status_code.status_codes must contain at least one status code")
	}
	for _, code := range sc.StatusCodes {
		switch code {
		case "OK", "ERROR", "UNSET":
		default:
			return fmt.Errorf("unknown status code %q, supported: OK, ERROR, UNSET", code)
		}
	}
	return nil
}

func (lc *LatencyCfg) validate() error {
	if lc.ThresholdMs <= 0 {
		return errors.New("latency.threshold_ms must be greater than 0")
	}
	if lc.UpperThresholdMs != 0 && lc.UpperThresholdMs <= lc.ThresholdMs {
		return errors.New("latency.upper_threshold_ms must be 0 or greater than latency.threshold_ms")
	}
	return nil
}

func (pc *ProbabilisticCfg) validate() error {
	if math.IsNaN(pc.SamplingPercentage) || pc.SamplingPercentage < 0 || pc.SamplingPercentage > 100 {
		return fmt.Errorf("probabilistic.sampling_percentage must be between 0 and 100, got %v", pc.SamplingPercentage)
	}
	return nil
}
