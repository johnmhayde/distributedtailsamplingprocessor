// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package store holds the shared decision store used by the distributed tail
// sampling processor: the interface the processor depends on, the Redis
// implementation and an in-memory fake for tests.
package store // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor/internal/store"

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
)

// Key identifies one trace within one tenant.
type Key struct {
	Tenant  string
	TraceID pcommon.TraceID
}

// KeepRequest asks the store to record that a policy kept a trace.
type KeepRequest struct {
	Key    Key
	Policy string
}

// FirstSeenResult is the shared anchor for one trace: the earliest time any
// collector recorded seeing it.
type FirstSeenResult struct {
	Time time.Time
	Err  error
}

// Decision is the shared keep decision for one trace. Keep is false both when
// no collector kept the trace and when Err is set; callers must check Err.
type Decision struct {
	Keep   bool
	Policy string
	Err    error
}

// DecisionStore is the shared state the processor relies on. Every batch method
// returns one result per input, in input order, so that a failure affecting
// only some keys can be handled per trace.
type DecisionStore interface {
	// FirstSeen records now as the first sighting of each trace unless one is
	// already recorded, and returns the recorded anchor.
	FirstSeen(ctx context.Context, keys []Key, now time.Time) []FirstSeenResult
	// MarkKeep records that each trace is kept. Writing a trace twice is harmless.
	MarkKeep(ctx context.Context, reqs []KeepRequest) []error
	// GetDecisions reads the shared keep decision of each trace.
	GetDecisions(ctx context.Context, keys []Key) []Decision
	// AllowRate counts one kept trace against the tenant's limit for the window
	// containing now, and reports whether the trace is within the limit.
	AllowRate(ctx context.Context, tenant string, now time.Time) (bool, error)
	// Close releases the store's resources.
	Close() error
}

// defaultTenant is used when no tenant key is configured or a span lacks it.
const defaultTenant = "_"

// tenantReplacer removes characters that would change a key's structure:
// ':' separates key segments and braces delimit the Redis hash tag.
var tenantReplacer = strings.NewReplacer(":", "_", "{", "_", "}", "_")

// SanitizeTenant returns the form of a tenant value used inside Redis keys.
func SanitizeTenant(tenant string) string {
	if tenant == "" {
		return defaultTenant
	}
	return tenantReplacer.Replace(tenant)
}

// keyspace builds Redis key names. The trace ID is the only hash tag in a key,
// so all keys of one trace map to the same Redis Cluster slot if Cluster
// support is added later.
type keyspace struct {
	prefix string
}

func (ks keyspace) traceKey(k Key, suffix string) string {
	var b strings.Builder
	b.Grow(len(ks.prefix) + len(k.Tenant) + 2*len(k.TraceID) + len(suffix) + 6)
	b.WriteString(ks.prefix)
	b.WriteByte(':')
	b.WriteString(SanitizeTenant(k.Tenant))
	b.WriteString(":{")
	b.WriteString(k.TraceID.String())
	b.WriteString("}:")
	b.WriteString(suffix)
	return b.String()
}

func (ks keyspace) keepKey(k Key) string { return ks.traceKey(k, "keep") }

func (ks keyspace) firstSeenKey(k Key) string { return ks.traceKey(k, "first_seen") }

func (ks keyspace) rateKey(tenant string, window int64) string {
	return ks.prefix + ":rl:" + SanitizeTenant(tenant) + ":" + itoa(window)
}
