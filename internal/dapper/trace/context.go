//propagating context across process boundaries
// for example  -- suppose gateway calls Search, and Search calls Catalog. How does Catalog know that its work belongs to the original Gateway request? thru context

package trace

type Context struct {
	TraceID uint64
	SpanID  uint64
	Sampled bool //creates the samping decision so downstream processes can decide on top of it
}
