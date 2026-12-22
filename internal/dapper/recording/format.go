//defines the on-disk representation of a span

//ToRecord converts an in memory span into its serialised representation
//ToSpan reconstructs an in memory span from a record

package recording

import (
	"time"

	"github.com/dexisback/dappper/internal/dapper/trace"
)

// format written to local trace logs (and also consumed by dapper daemon)
type SpanRecord struct {
	TraceID     uint64             `json:"trace_id"`
	SpanID      uint64             `json:"span_id"`
	ParentID    *uint64            `json:"parent_id,omitempty"`
	Name        string             `json:"name"`
	StartTime   time.Time          `json:"start_time"`
	EndTime     time.Time          `json:"end_time"`
	Annotations []trace.Annotation `json:"annotations,omitempty"`
}

// converter -- converts an in memory span into a serialisable record
func ToRecord(span *trace.Span) SpanRecord {
	if span == nil {
		return SpanRecord{}
	}
	//deep copy the parentID :
	var parentID *uint64
	if span.ParentID != nil {
		id := *span.ParentID
		parentID = &id
	}
	//deep copy annotations and their fields;
	annotations := make([]trace.Annotation, len(span.Annotations))

	for i, annotation := range span.Annotations {
		fields := make(map[string]string, len(annotation.Fields))

		for key, value := range annotation.Fields {
			fields[key] = value
		}

		annotations[i] = trace.Annotation{
			Timestamp: annotation.Timestamp,
			Message:   annotation.Message,
			Fields:    fields,
		}
	}
	return SpanRecord{
		TraceID:     span.TraceID,
		SpanID:      span.SpanID,
		ParentID:    parentID,
		Name:        span.Name,
		StartTime:   span.StartTime,
		EndTime:     span.EndTime,
		Annotations: span.Annotations,
	}
}

//to-span reconstructs an in memory span from its serialised record

func (r SpanRecord) ToSpan() *trace.Span {
	return &trace.Span{
		TraceID:     r.TraceID,
		SpanID:      r.SpanID,
		ParentID:    r.ParentID,
		Name:        r.Name,
		StartTime:   r.StartTime,
		EndTime:     r.EndTime,
		Annotations: r.Annotations,
	}
}
