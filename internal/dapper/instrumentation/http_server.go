package instrumentation

import (
	"net/http"
	"time"

	"github.com/dexisback/dappper/internal/dapper/trace"
)

//this adds server-side http instrumentation

//when search receives a request from the gateway, the middleware will:

//1: extract the incoming trace context from http headers
//2: attach it to the request's go context
//3: record Server Recv
//4: run the actual handler
//5: record Server Send and the response status
//6: send the server-side span data to the recording callback

//the server must use the same RPC span ID created by the client. It must not create an unrelated child span for the incoming RPC. Since these are separate processes, each side records its own span data; we'll need to merge those records later using their shared trace and span IDs.

// instrument incoming http requests
type TracingMiddleware struct {
	OnSpan func(*trace.Span)
}

// middleware wraps an http handler with server side tracing :
func (m *TracingMiddleware) Middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		traceCtx, err := Extract(req)
		if err != nil {
			// Tracing metadata is optional. An untraced request
			// should still reach the application handler.
			next.ServeHTTP(w, req)
			return
		}

		start := time.Now()

		span := &trace.Span{
			TraceID:   traceCtx.TraceID,
			SpanID:    traceCtx.SpanID,
			Name:      req.Method + " " + req.URL.Path,
			StartTime: start,
			Annotations: []trace.Annotation{
				{
					Timestamp: start,
					Message:   "Server Recv",
					Fields: map[string]string{
						"method": req.Method,
						"path":   req.URL.Path,
					},
				},
			},
		}

		// Make the incoming trace context available to downstream
		// handlers and any outgoing RPC calls they initiate.
		ctx := WithTraceContext(req.Context(), traceCtx)
		req = req.WithContext(ctx)

		recorder := &responseRecorder{
			ResponseWriter: w,
			statusCode:     http.StatusOK,
		}

		next.ServeHTTP(recorder, req)

		end := time.Now()

		span.Annotations = append(span.Annotations, trace.Annotation{
			Timestamp: end,
			Message:   "Server Send",
			Fields: map[string]string{
				"status_code": http.StatusText(recorder.statusCode),
			},
		})

		span.EndTime = end

		if traceCtx.Sampled && m.OnSpan != nil {
			m.OnSpan(span)
		}
	})
}

// responseRecorder captures the HTTP response status code.
type responseRecorder struct {
	http.ResponseWriter
	statusCode  int
	wroteHeader bool
}

// writeHeader captures the first response status code:
func (r *responseRecorder) WriteHeader(statusCode int) {
	if r.wroteHeader {
		return
	}

	r.statusCode = statusCode
	r.wroteHeader = true
	r.ResponseWriter.WriteHeader(statusCode)
}

// write ensures the implicit 200 status is recorded
func (r *responseRecorder) Write(data []byte) (int, error) {
	if !r.wroteHeader {
		r.WriteHeader(http.StatusOK)
	}
	//else:
	return r.ResponseWriter.Write(data)

}

func (r *responseRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}
