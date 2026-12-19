// query.go is the entry point for retrieving a complete distributed trace from storage.
//
// e.g. dashboard asks for trace 12345:
// 1. receive traceID 12345
// 2. ask depot for every span with that traceID
// 3. convert each stored SpanRecord into an in-memory trace.Span
// 4. bundle spans into one trace.Trace and return to caller

package dapi

import (
	"context"
	"errors"

	"github.com/dexisback/dappper/internal/dapper/depot"
	"github.com/dexisback/dappper/internal/dapper/trace"
)

// retrieves and assembles distributed traces
type QueryService struct {
	reader depot.Reader
}

// creates a query service backed by a depot reader
func NewQueryService(reader depot.Reader) (*QueryService, error) {
	if reader == nil {
		return nil, errors.New("depot reader cannot be nil")
	}

	return &QueryService{reader: reader}, nil
}

// retrieves all spans belonging to a trace ID
func (q *QueryService) GetTrace(ctx context.Context, traceID uint64) (*trace.Trace, error) {
	records, err := q.reader.GetTrace(ctx, traceID)
	if err != nil {
		return nil, err
	}

	result := &trace.Trace{
		TraceID: traceID,
		Spans:   make([]*trace.Span, 0, len(records)),
	}

	for _, record := range records {
		result.Spans = append(result.Spans, record.ToSpan())
	}

	return result, nil
}
