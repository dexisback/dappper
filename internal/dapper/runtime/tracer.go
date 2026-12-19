//we define how spans are created and completed

// we:
// 1: generate traceIDs and spanIDs
// 2: create root spans
// 3: create child spans using the root context
// 4: record when a span finishes
package runtime

import (
	"crypto/rand"
	"encoding/binary"
	"errors"
	"time"

	"github.com/dexisback/dappper/internal/dapper/trace"
)

type Tracer struct{}

func NewTracer() *Tracer {
	return &Tracer{}
}

func (t *Tracer) StartRootSpan(name string) (*trace.Span, trace.Context, error) {
	traceID, err := generateID()
	if err != nil {
		return nil, trace.Context{}, err
	}

	spanID, err := generateID()
	if err != nil {
		return nil, trace.Context{}, err
	}

	span := &trace.Span{
		TraceID:   traceID,
		SpanID:    spanID,
		Name:      name,
		StartTime: time.Now(),
	}

	ctx := trace.Context{
		TraceID: traceID,
		SpanID:  spanID,
		Sampled: true,
	}

	return span, ctx, nil
}

// creates a child span using an existing trace context/id
func (t *Tracer) StartSpan(parent trace.Context, name string) (*trace.Span, trace.Context, error) {
	spanID, err := generateID()
	if err != nil {
		return nil, trace.Context{}, err
	}

	parentID := parent.SpanID

	span := &trace.Span{
		TraceID:   parent.TraceID,
		SpanID:    spanID,
		ParentID:  &parentID,
		Name:      name,
		StartTime: time.Now(),
	}

	ctx := trace.Context{
		TraceID: parent.TraceID,
		SpanID:  spanID,
		Sampled: parent.Sampled,
	}

	return span, ctx, nil
}

// records the completion time of a span
func (t *Tracer) EndSpan(span *trace.Span) error {
	if span == nil {
		return errors.New("cannot end a nil span")
	}

	if !span.EndTime.IsZero() {
		return errors.New("span has already ended")
	}

	span.EndTime = time.Now()
	return nil
}

// and the helper obviously
func generateID() (uint64, error) {
	var buf [8]byte

	if _, err := rand.Read(buf[:]); err != nil {
		return 0, err
	}

	return binary.BigEndian.Uint64(buf[:]), nil
}
