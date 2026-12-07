// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package distributedtailsamplingprocessor // import "github.com/open-telemetry/opentelemetry-collector-contrib/processor/distributedtailsamplingprocessor"

// The code in this file is copied verbatim from
// processor/tailsamplingprocessor/processor.go (traceBatch,
// splitResourceSpansByTrace, moveSingleTrace and singleTraceSpans), so that
// incoming spans are grouped by trace exactly as the tail_sampling processor
// groups them. See ASSUMPTIONS.md (E19).

import (
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// traceBatch contains all spans from a single batch for a single trace.
type traceBatch struct {
	id        pcommon.TraceID
	hasRoot   bool
	rss       ptrace.ResourceSpans
	spanCount int64
}

// splitResourceSpansByTrace moves rss into one exclusively owned ResourceSpans
// per trace ID, copying the resource and scopes only when traces share them.
// rss is consumed. Scopes are walked in order, so lastScope is enough to open
// dest scopes in first-seen order.
func splitResourceSpansByTrace(rss ptrace.ResourceSpans) []traceBatch {
	if batch, ok := moveSingleTrace(rss); ok {
		return []traceBatch{batch}
	}

	// Past this point rss is only consumed if it holds a span, because the
	// resource is moved when the first builder is created.
	srcScopes := rss.ScopeSpans()
	type builder struct {
		rs        ptrace.ResourceSpans
		destScope ptrace.ScopeSpans
		lastScope int // Last opened source scope for a dest (-1 until the first span)
		count     int64
		hasRoot   bool
	}
	builders := make(map[pcommon.TraceID]*builder)
	// resourceOwner is the first builder, which received the moved resource.
	var resourceOwner *builder
	builderFor := func(id pcommon.TraceID) *builder {
		b, ok := builders[id]
		if ok {
			return b
		}
		rs := ptrace.NewResourceSpans()
		if resourceOwner == nil {
			rss.Resource().MoveTo(rs.Resource())
		} else {
			resourceOwner.rs.Resource().CopyTo(rs.Resource())
		}
		rs.SetSchemaUrl(rss.SchemaUrl())
		b = &builder{rs: rs, lastScope: -1}
		builders[id] = b
		if resourceOwner == nil {
			resourceOwner = b
		}
		return b
	}

	for j := 0; j < srcScopes.Len(); j++ {
		srcScope := srcScopes.At(j)
		spans := srcScope.Spans()
		if spans.Len() == 0 {
			continue
		}

		if id, hasRoot, ok := singleTraceSpans(spans); ok {
			b := builderFor(id)
			b.count += int64(spans.Len())
			srcScope.MoveTo(b.rs.ScopeSpans().AppendEmpty())
			b.lastScope = j
			b.hasRoot = b.hasRoot || hasRoot
			continue
		}

		// scopeOwner is the first dest of this scope, which received the moved scope.
		var scopeOwner ptrace.ScopeSpans
		scopeOwned := false
		for k := 0; k < spans.Len(); k++ {
			span := spans.At(k)
			b := builderFor(span.TraceID())
			if b.lastScope != j {
				dest := b.rs.ScopeSpans().AppendEmpty()
				if scopeOwned {
					scopeOwner.Scope().CopyTo(dest.Scope())
				} else {
					srcScope.Scope().MoveTo(dest.Scope())
					scopeOwner, scopeOwned = dest, true
				}
				dest.SetSchemaUrl(srcScope.SchemaUrl())
				b.destScope = dest
				b.lastScope = j
			}
			destSpan := b.destScope.Spans().AppendEmpty()
			span.MoveTo(destSpan)
			b.count++
			if destSpan.ParentSpanID().IsEmpty() {
				b.hasRoot = true
			}
		}
	}

	batches := make([]traceBatch, 0, len(builders))
	for id, b := range builders {
		batches = append(batches, traceBatch{
			id:        id,
			hasRoot:   b.hasRoot,
			rss:       b.rs,
			spanCount: b.count,
		})
	}
	return batches
}

// moveSingleTrace moves rss into a new ResourceSpans if all its spans belong
// to one trace and no scope is empty, so that the result equals the general
// split. It reports false and leaves rss untouched otherwise.
func moveSingleTrace(rss ptrace.ResourceSpans) (traceBatch, bool) {
	scopes := rss.ScopeSpans()
	var (
		id      pcommon.TraceID
		count   int64
		hasRoot bool
	)
	for j := 0; j < scopes.Len(); j++ {
		spans := scopes.At(j).Spans()
		if spans.Len() == 0 {
			return traceBatch{}, false
		}
		scopeID, scopeHasRoot, ok := singleTraceSpans(spans)
		if !ok || (j > 0 && scopeID != id) {
			return traceBatch{}, false
		}
		id = scopeID
		hasRoot = hasRoot || scopeHasRoot
		count += int64(spans.Len())
	}
	if count == 0 {
		return traceBatch{}, false
	}
	rs := ptrace.NewResourceSpans()
	rss.MoveTo(rs)
	return traceBatch{id: id, hasRoot: hasRoot, rss: rs, spanCount: count}, true
}

// singleTraceSpans reports whether all of the (non-empty) spans belong to one
// trace, and returns that trace ID and whether one of the spans is a root.
func singleTraceSpans(spans ptrace.SpanSlice) (id pcommon.TraceID, hasRoot, ok bool) {
	id = spans.At(0).TraceID()
	for k := 0; k < spans.Len(); k++ {
		span := spans.At(k)
		if span.TraceID() != id {
			return pcommon.TraceID{}, false, false
		}
		if span.ParentSpanID().IsEmpty() {
			hasRoot = true
		}
	}
	return id, hasRoot, true
}
