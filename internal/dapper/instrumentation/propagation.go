//a common / shared wire format for carrying trace between processes.

//in process, the processes can share context using context.Context
//but across processes, context.Context is not available, so we need to serialize the tracing metadata into HTTP headers

// for now we're using 3 headers: one for traceID, one for SpanID, and one for Sampled
package instrumentation

import (
	"fmt"
	"net/http"
	"strconv"

	"github.com/dexisback/dappper/internal/dapper/trace"
)

const (
	traceIDHeader = "X-Dapper-TraceID"
	spanIDHeader  = "X-Dapper-SpanID"
	sampledHeader = "X-Dapper-Sampled"
)

// writes trace context into an outgoing http request:
func Inject(ctx trace.Context, req *http.Request) {
	if req == nil {
		return
	}

	req.Header.Set(traceIDHeader, strconv.FormatUint(ctx.TraceID, 16))
	req.Header.Set(spanIDHeader, strconv.FormatUint(ctx.SpanID, 16))
	req.Header.Set(sampledHeader, strconv.FormatBool(ctx.Sampled))
}

// extract reads trace context from an incoming http request:
func Extract(req *http.Request) (trace.Context, error) {
	if req == nil {
		return trace.Context{}, fmt.Errorf("cannot extract trace context from nil request")
	}

	traceID, err := parseID(req.Header.Get(traceIDHeader))
	if err != nil {
		return trace.Context{}, fmt.Errorf("invalid trace ID: %w", err)
	}

	spanID, err := parseID(req.Header.Get(spanIDHeader))
	if err != nil {
		return trace.Context{}, fmt.Errorf("invalid span ID: %w", err)
	}

	sampled, err := strconv.ParseBool(req.Header.Get(sampledHeader))
	if err != nil {
		return trace.Context{}, fmt.Errorf("invalid sampled flag: %w", err)
	}

	return trace.Context{
		TraceID: traceID,
		SpanID:  spanID,
		Sampled: sampled,
	}, nil
}

// helper obv:
func parseID(value string) (uint64, error) {
	if value == "" {
		return 0, fmt.Errorf("identifier is missing")
	}

	id, err := strconv.ParseUint(value, 16, 64)
	if err != nil {
		return 0, err
	}

	return id, nil
}
