// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

//go:generate make mdatagen

// Package distributedtailsamplingprocessor implements a tail sampling processor
// that lets several collectors reach one consistent keep or drop decision per
// trace without a load-balancing exporter tier. Span data stays in each
// collector's memory; only keep decisions are shared, through Redis.
package distributedtailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor"
