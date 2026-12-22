package depot

import (
	"context"

	"github.com/dexisback/dappper/internal/dapper/recording"
	_ "github.com/mattn/go-sqlite3"
)

type Depot interface {
	Store(ctx context.Context, records []recording.SpanRecord) error
}

// read interface for retrieving stored spans of a trace
type Reader interface {
	GetTrace(ctx context.Context, traceID uint64) ([]recording.SpanRecord, error)
}

//note: interface because the collector shouldnt care whether traces are stored in SQLite,BigTable, etc. it only needs to know that accepted records can be persisted
