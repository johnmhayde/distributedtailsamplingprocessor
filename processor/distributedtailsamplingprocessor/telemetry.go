// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor"

import (
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Attribute values; they match the enums in metadata.yaml.
const (
	sourceRedisKeep     = "redis_keep"
	sourceLocalKeep     = "local_keep"
	sourceProbabilistic = "probabilistic"
	sourceNone          = "none"

	triggerDeadline = "deadline"
	triggerEviction = "eviction"
	triggerShutdown = "shutdown"

	opFirstSeen    = "first_seen"
	opMarkKeep     = "mark_keep"
	opGetDecisions = "get_decisions"
	opAllowRate    = "allow_rate"

	resolutionDecisionCache = "decision_cache"
	resolutionDecidedTrace  = "decided_trace"
	resolutionRedis         = "redis"

	resultWritten     = "written"
	resultRateLimited = "rate_limited"
	resultFailed      = "failed"
)

// Precomputed attribute options for the fixed combinations, so the hot paths
// do not build attribute sets.
var (
	attrSampledTrue  = metric.WithAttributeSet(attribute.NewSet(attribute.Bool("sampled", true)))
	attrSampledFalse = metric.WithAttributeSet(attribute.NewSet(attribute.Bool("sampled", false)))

	attrGlobalSampled = metric.WithAttributeSet(attribute.NewSet(
		attribute.Bool("sampled", true),
		attribute.String("decision", "sampled"),
	))
	attrGlobalNotSampled = metric.WithAttributeSet(attribute.NewSet(
		attribute.Bool("sampled", false),
		attribute.String("decision", "not_sampled"),
	))

	attrOperation = map[string]metric.MeasurementOption{
		opFirstSeen:    metric.WithAttributeSet(attribute.NewSet(attribute.String("operation", opFirstSeen))),
		opMarkKeep:     metric.WithAttributeSet(attribute.NewSet(attribute.String("operation", opMarkKeep))),
		opGetDecisions: metric.WithAttributeSet(attribute.NewSet(attribute.String("operation", opGetDecisions))),
		opAllowRate:    metric.WithAttributeSet(attribute.NewSet(attribute.String("operation", opAllowRate))),
	}

	attrKeepResult = map[string]metric.MeasurementOption{
		resultWritten:     metric.WithAttributeSet(attribute.NewSet(attribute.String("result", resultWritten))),
		resultRateLimited: metric.WithAttributeSet(attribute.NewSet(attribute.String("result", resultRateLimited))),
		resultFailed:      metric.WithAttributeSet(attribute.NewSet(attribute.String("result", resultFailed))),
	}
)

func attrSampled(sampled bool) metric.MeasurementOption {
	if sampled {
		return attrSampledTrue
	}
	return attrSampledFalse
}

func attrGlobal(sampled bool) metric.MeasurementOption {
	if sampled {
		return attrGlobalSampled
	}
	return attrGlobalNotSampled
}

func attrDecision(sampled bool, source, policyName, trigger string) metric.MeasurementOption {
	return metric.WithAttributeSet(attribute.NewSet(
		attribute.Bool("sampled", sampled),
		attribute.String("decision_source", source),
		attribute.String("policy", policyName),
		attribute.String("trigger", trigger),
	))
}

func attrLateSpans(resolution string, sampled bool) metric.MeasurementOption {
	return metric.WithAttributeSet(attribute.NewSet(
		attribute.String("resolution", resolution),
		attribute.Bool("sampled", sampled),
	))
}
