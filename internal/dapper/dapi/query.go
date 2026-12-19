//retrieves and assembles distributed traces from the depot

package dapi

import (
	"context"
	"errors"

	"github.com/dexixback/dapper/internal/dapper/depot"
	"github.com/dexixback/dapper/internal/dapper/trace"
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
