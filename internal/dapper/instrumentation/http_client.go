//instruments outgoing http calls using go's http.RoundTripper interface:

//read current trace context from the request contex t
//create a child span representing the rpc
//record client send
//inject the new span's context into http headers
//execute the http request -> record Client recv and end the span
//pass the `recv` to an ongoing recorder

package instrumentation

import (
	"context"
	"fmt"
	"net/http"
	"time"

	dapperruntime "github.com/dexisback/dappper/internal/dapper/runtime"
	trace "github.com/dexisback/dappper/internal/dapper/trace"
)

type traceContextKey struct{}

// attach tracing metadata to a go context
func WithTraceContext(ctx context.Context, traceCtx trace.Context) context.Context {
	return context.WithValue(ctx, traceContextKey{}, traceCtx)
}

// retreive tracing metadata from a go context
func TraceContextFromContext(ctx context.Context) (trace.Context, bool) {
	traceCtx, ok := ctx.Value(traceContextKey{}).(trace.Context)
	return traceCtx, ok
}

// instrument all outgoign http requests:
type TracingTransport struct {
	Base   http.RoundTripper
	Tracer *dapperruntime.Tracer

	OnSpan func(*trace.Span) //OnSpan receives completed spans that should be recorded
}

// create an http transport with tracing enabled:
func NewTracingTransport(
	base http.RoundTripper,
	tracer *dapperruntime.Tracer,
	onSpan func(*trace.Span),
) *TracingTransport {
	if base == nil {
		base = http.DefaultTransport
	}

	return &TracingTransport{
		Base:   base,
		Tracer: tracer,
		OnSpan: onSpan,
	}
}

// instruments one outgoing http request:
func (t *TracingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	parentCtx, ok := TraceContextFromContext(req.Context())
	if !ok {
		return t.Base.RoundTrip(req)
	}

	span, childCtx, err := t.Tracer.StartSpan(parentCtx, req.Method+" "+req.URL.Host)
	if err != nil {
		return nil, fmt.Errorf("start client span: %w", err)
	}

	span.Annotations = append(span.Annotations, trace.Annotation{
		Timestamp: time.Now(),
		Message:   "Client Send",
		Fields: map[string]string{
			"method": req.Method,
			"url":    req.URL.String(),
		},
	})

	// Clone the request so instrumentation doesn't mutate
	// the caller's original request.
	outgoingReq := req.Clone(req.Context())
	Inject(childCtx, outgoingReq)

	resp, roundTripErr := t.Base.RoundTrip(outgoingReq)

	recv := trace.Annotation{
		Timestamp: time.Now(),
		Message:   "Client Recv",
		Fields:    make(map[string]string),
	}

	if roundTripErr != nil {
		recv.Fields["error"] = roundTripErr.Error()
	}

	if resp != nil {
		recv.Fields["status"] = resp.Status
		recv.Fields["status_code"] = fmt.Sprint(resp.StatusCode)
	}

	span.Annotations = append(span.Annotations, recv)

	if err := t.Tracer.EndSpan(span); err != nil {
		return resp, fmt.Errorf("end client span: %w", err)
	}

	if childCtx.Sampled && t.OnSpan != nil {
		t.OnSpan(span)
	}

	return resp, roundTripErr
}

//the rpc span is created on the client and its context is propagated to the server. this lets both sides eventually contri info to the same logical rpc span

//NOTE: TODO 🥰🥰🥰: OnSpan is temperory, until we actually implement the "recording pipelien"
