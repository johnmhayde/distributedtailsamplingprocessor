// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor"

import (
	"context"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configtls"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/processor"
	"go.opentelemetry.io/collector/processor/processorhelper"

	"github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/metadata"
)

// NewFactory returns a new factory for the distributed tail sampling processor.
func NewFactory() processor.Factory {
	return processor.NewFactory(
		metadata.Type,
		createDefaultConfig,
		processor.WithTraces(createTracesProcessor, metadata.TracesStability),
	)
}

func createDefaultConfig() component.Config {
	return &Config{
		DecisionWait:  30 * time.Second,
		DecisionGrace: 2 * time.Second,
		NumTraces:     50_000,
		DecisionCache: DecisionCacheConfig{
			SampledCacheSize:    100_000,
			NonSampledCacheSize: 100_000,
		},
		KeyPrefix:                "dts",
		KeyTTL:                   5 * time.Minute,
		ReadBatchSize:            1000,
		RedisUnavailableBehavior: KeepLocal,
		RateLimit: RateLimitConfig{
			Window: time.Second,
		},
		Redis: RedisConfig{
			TLS: configtls.ClientConfig{
				Insecure: true,
			},
			DialTimeout:  time.Second,
			ReadTimeout:  200 * time.Millisecond,
			WriteTimeout: 200 * time.Millisecond,
		},
	}
}

// createTracesProcessor builds the processor. Until the sampling logic lands it
// passes every span through unchanged.
func createTracesProcessor(ctx context.Context, set processor.Settings, cfg component.Config, next consumer.Traces) (processor.Traces, error) {
	return processorhelper.NewTraces(
		ctx,
		set,
		cfg,
		next,
		func(_ context.Context, td ptrace.Traces) (ptrace.Traces, error) { return td, nil },
		processorhelper.WithCapabilities(consumer.Capabilities{MutatesData: false}),
	)
}
