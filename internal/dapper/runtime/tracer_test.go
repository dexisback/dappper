//what we do here:
//1: generate root spans  w unique trace and span IDs
//2: create child spans and w correct parent child relationships
//3: inherit trace IDs and sampling decisions
//4: set the end timestamp correctly
//5: reject nil spans and attempts to end an alr ended span

package runtime

import (
	"testing"
	"time"

	"github.com/dexisback/dappper/internal/dapper/trace"
)

func newTestTracer(t *testing.T, probability float64) *Tracer {
	t.Helper()

	sampler, err := NewSampler(probability)
	if err != nil {
		t.Fatalf("create sampler: %v", err)
	}

	tracer, err := NewTracer(sampler)
	if err != nil {
		t.Fatalf("create tracer: %v", err)
	}

	return tracer
}

func TestNewTracerRejectsNilSampler(t *testing.T) {
	if _, err := NewTracer(nil); err == nil {
		t.Fatal("expected error for nil sampler")
	}
}

// NEW: Verify that root spans receive valid IDs and start timestamps.
func TestStartRootSpan(t *testing.T) {
	tracer := newTestTracer(t, 1)

	span, ctx, err := tracer.StartRootSpan("GET /search")
	if err != nil {
		t.Fatalf("start root span: %v", err)
	}

	if span == nil {
		t.Fatal("expected a span, got nil")
	}

	if span.TraceID == 0 {
		t.Fatal("expected non-zero trace ID")
	}

	if span.SpanID == 0 {
		t.Fatal("expected non-zero span ID")
	}

	if span.ParentID != nil {
		t.Fatal("root span should not have a parent")
	}

	if span.Name != "GET /search" {
		t.Fatalf("expected span name %q, got %q", "GET /search", span.Name)
	}

	if span.StartTime.IsZero() {
		t.Fatal("expected start timestamp")
	}

	if !span.EndTime.IsZero() {
		t.Fatal("new span should not have an end timestamp")
	}

	if ctx.TraceID != span.TraceID {
		t.Fatalf("context trace ID %d does not match span trace ID %d",
			ctx.TraceID, span.TraceID)
	}

	if ctx.SpanID != span.SpanID {
		t.Fatalf("context span ID %d does not match span ID %d",
			ctx.SpanID, span.SpanID)
	}

	// Sampler probability 1 samples every root trace.
	if !ctx.Sampled {
		t.Fatal("expected root context to be sampled")
	}
}

// Verify that root spans respect a sampler that rejects traces.
func TestStartRootSpanRespectsUnsampledSampler(t *testing.T) {
	tracer := newTestTracer(t, 0)

	span, ctx, err := tracer.StartRootSpan("GET /search")
	if err != nil {
		t.Fatalf("start root span: %v", err)
	}

	if span == nil {
		t.Fatal("expected a span, got nil")
	}

	if ctx.Sampled {
		t.Fatal("expected root context not to be sampled")
	}
}

// NEW: Verify that child spans inherit their parent's trace context.
func TestStartSpan(t *testing.T) {
	tracer := newTestTracer(t, 1)

	parent := trace.Context{
		TraceID: 100,
		SpanID:  200,
		Sampled: true,
	}

	span, ctx, err := tracer.StartSpan(parent, "cache.lookup")
	if err != nil {
		t.Fatalf("start child span: %v", err)
	}

	if span.TraceID != parent.TraceID {
		t.Fatalf("expected trace ID %d, got %d",
			parent.TraceID, span.TraceID)
	}

	if span.ParentID == nil {
		t.Fatal("expected child span to have a parent ID")
	}

	if *span.ParentID != parent.SpanID {
		t.Fatalf("expected parent ID %d, got %d",
			parent.SpanID, *span.ParentID)
	}

	if span.SpanID == 0 {
		t.Fatal("expected non-zero child span ID")
	}

	if span.SpanID == parent.SpanID {
		t.Fatal("child span should have a different span ID")
	}

	if span.Name != "cache.lookup" {
		t.Fatalf("expected span name %q, got %q", "cache.lookup", span.Name)
	}

	if span.StartTime.IsZero() {
		t.Fatal("expected child span start timestamp")
	}

	if !span.EndTime.IsZero() {
		t.Fatal("new child span should not have an end timestamp")
	}

	if ctx.TraceID != parent.TraceID {
		t.Fatalf("expected inherited trace ID %d, got %d",
			parent.TraceID, ctx.TraceID)
	}

	if ctx.SpanID != span.SpanID {
		t.Fatalf("expected context span ID %d, got %d",
			span.SpanID, ctx.SpanID)
	}

	if ctx.Sampled != parent.Sampled {
		t.Fatal("child should inherit parent's sampling decision")
	}
}

// NEW: Verify that an unsampled parent produces an unsampled child.
func TestStartSpanInheritsUnsampledDecision(t *testing.T) {
	tracer := newTestTracer(t, 1)

	parent := trace.Context{
		TraceID: 100,
		SpanID:  200,
		Sampled: false,
	}

	_, ctx, err := tracer.StartSpan(parent, "catalog.search")
	if err != nil {
		t.Fatalf("start child span: %v", err)
	}

	if ctx.Sampled {
		t.Fatal("expected child to inherit unsampled decision")
	}
}

// NEW: Verify that independently created root spans get different IDs.
func TestStartRootSpanGeneratesDistinctIDs(t *testing.T) {
	tracer := newTestTracer(t, 1)

	first, _, err := tracer.StartRootSpan("request.one")
	if err != nil {
		t.Fatalf("start first root span: %v", err)
	}

	second, _, err := tracer.StartRootSpan("request.two")
	if err != nil {
		t.Fatalf("start second root span: %v", err)
	}

	if first.TraceID == second.TraceID {
		t.Fatal("expected different root trace IDs")
	}

	if first.SpanID == second.SpanID {
		t.Fatal("expected different root span IDs")
	}
}

// NEW: Verify that EndSpan records an end timestamp after the start.
func TestEndSpan(t *testing.T) {
	tracer := newTestTracer(t, 1)

	span, _, err := tracer.StartRootSpan("GET /search")
	if err != nil {
		t.Fatalf("start root span: %v", err)
	}

	startTime := span.StartTime

	// NEW: End the span.
	if err := tracer.EndSpan(span); err != nil {
		t.Fatalf("end span: %v", err)
	}

	if span.EndTime.IsZero() {
		t.Fatal("expected end timestamp")
	}

	if span.EndTime.Before(startTime) {
		t.Fatalf("end time %v is before start time %v",
			span.EndTime, startTime)
	}
}

// NEW: Verify that EndSpan rejects nil spans.
func TestEndSpanRejectsNil(t *testing.T) {
	tracer := newTestTracer(t, 1)

	if err := tracer.EndSpan(nil); err == nil {
		t.Fatal("expected error when ending nil span")
	}
}

// NEW: Verify that a span cannot be ended twice.
func TestEndSpanRejectsAlreadyEndedSpan(t *testing.T) {
	tracer := newTestTracer(t, 1)

	span, _, err := tracer.StartRootSpan("GET /search")
	if err != nil {
		t.Fatalf("start root span: %v", err)
	}

	if err := tracer.EndSpan(span); err != nil {
		t.Fatalf("first EndSpan call: %v", err)
	}

	firstEndTime := span.EndTime

	if err := tracer.EndSpan(span); err == nil {
		t.Fatal("expected error when ending an already-ended span")
	}

	if !span.EndTime.Equal(firstEndTime) {
		t.Fatal("EndSpan should not modify the original end timestamp")
	}
}

// NEW: Verify that span creation produces timestamps close to the current time.
func TestStartSpanTimestamp(t *testing.T) {
	tracer := newTestTracer(t, 1)

	before := time.Now()

	_, ctx, err := tracer.StartRootSpan("root")
	if err != nil {
		t.Fatalf("start root span: %v", err)
	}

	span, _, err := tracer.StartSpan(ctx, "child")
	if err != nil {
		t.Fatalf("start child span: %v", err)
	}

	after := time.Now()

	if span.StartTime.Before(before) || span.StartTime.After(after) {
		t.Fatalf("unexpected child start timestamp: %v", span.StartTime)
	}
}
