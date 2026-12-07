// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor"

import (
	"context"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

// newRedisClient builds the go-redis client for cfg. It does not connect:
// go-redis dials lazily, so an unreachable Redis does not prevent startup.
func newRedisClient(ctx context.Context, cfg *RedisConfig) (*redis.Client, error) {
	opts := &redis.Options{
		Addr:         cfg.Endpoint,
		Username:     cfg.Username,
		Password:     string(cfg.Password),
		DB:           cfg.DB,
		DialTimeout:  cfg.DialTimeout,
		ReadTimeout:  cfg.ReadTimeout,
		WriteTimeout: cfg.WriteTimeout,
		PoolSize:     cfg.PoolSize,
		// Honor the per-call deadlines set by the store.
		ContextTimeoutEnabled: true,
	}
	if !cfg.TLS.Insecure {
		tlsCfg, err := cfg.TLS.LoadTLSConfig(ctx)
		if err != nil {
			return nil, fmt.Errorf("load redis tls config: %w", err)
		}
		opts.TLSConfig = tlsCfg
	}
	return redis.NewClient(opts), nil
}

// callTimeout bounds one store call. A pipelined call writes its commands and
// then reads every reply, so it may use both the write and the read budget.
func callTimeout(cfg *RedisConfig) time.Duration {
	return cfg.WriteTimeout + cfg.ReadTimeout
}
