// Gateway receives request
//     └── Search.Search
//           ├── Cache.Get
//           ├── Catalog.SearchProducts
//           └── Inventory.GetStock

//for example, above, each span is stated as a trace

package trace

import "time"

type Span struct {
	TraceID  uint64
	SpanID   uint64
	ParentID *uint64
	Name     string

	StartTime time.Time //start and endtime of this particular span
	EndTime   time.Time

	Annotations []Annotation
}
