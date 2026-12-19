//defines a trace as a tree of spans
// every span has a spanID, every non root span has a parentID , All spans belonging to the same trace have a traceID
// we store traces in a flat slice -> usw their IDs to reconstruct the tree later

// span.go: defines the individual spans contained in a trace.
// runtime/tracer.go: creates and manages traces.
// depot/: eventually stores and retrieves traces.
// dapi/: eventually reconstructs and exposes their tree structure
package trace

type Trace struct {
	TraceID uint64
	Spans   []*Span
}
