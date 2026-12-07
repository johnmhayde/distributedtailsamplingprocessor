// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor

import (
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configtls"
)

func TestNewRedisClientOptions(t *testing.T) {
	cfg := &createDefaultConfig().(*Config).Redis
	cfg.Endpoint = "redis.example.com:6380"
	cfg.Username = "collector"
	cfg.Password = "secret"
	cfg.DB = 3
	cfg.PoolSize = 7

	client, err := newRedisClient(t.Context(), cfg)
	require.NoError(t, err)
	defer client.Close()

	opts := client.Options()
	assert.Equal(t, "redis.example.com:6380", opts.Addr)
	assert.Equal(t, "collector", opts.Username)
	assert.Equal(t, "secret", opts.Password)
	assert.Equal(t, 3, opts.DB)
	assert.Equal(t, 7, opts.PoolSize)
	assert.Equal(t, time.Second, opts.DialTimeout)
	assert.Equal(t, 200*time.Millisecond, opts.ReadTimeout)
	assert.Equal(t, 200*time.Millisecond, opts.WriteTimeout)
	assert.True(t, opts.ContextTimeoutEnabled)
	assert.Nil(t, opts.TLSConfig, "insecure by default")
	assert.Equal(t, 400*time.Millisecond, callTimeout(cfg))
}

func TestNewRedisClientTLS(t *testing.T) {
	cfg := &createDefaultConfig().(*Config).Redis
	cfg.Endpoint = "redis.example.com:6380"
	cfg.TLS = configtls.ClientConfig{ServerName: "redis.internal"}

	client, err := newRedisClient(t.Context(), cfg)
	require.NoError(t, err)
	defer client.Close()
	require.NotNil(t, client.Options().TLSConfig)
	assert.Equal(t, "redis.internal", client.Options().TLSConfig.ServerName)
}

func TestNewRedisClientBadTLS(t *testing.T) {
	cfg := &createDefaultConfig().(*Config).Redis
	cfg.Endpoint = "redis.example.com:6380"
	cfg.TLS = configtls.ClientConfig{Config: configtls.Config{CAFile: "testdata/does-not-exist.pem"}}

	_, err := newRedisClient(t.Context(), cfg)
	assert.ErrorContains(t, err, "load redis tls config")
}

func TestNewRedisClientConnects(t *testing.T) {
	srv := miniredis.RunT(t)
	cfg := &createDefaultConfig().(*Config).Redis
	cfg.Endpoint = srv.Addr()

	client, err := newRedisClient(t.Context(), cfg)
	require.NoError(t, err)
	defer client.Close()
	require.NoError(t, client.Ping(t.Context()).Err())
}
