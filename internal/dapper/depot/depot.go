package depot

import (
	"context"

	"github.com/dexisback/dappper/internal/dapper/recording"
)

type Depot interface {
	Store(ctx context.Context, records []recording.SpanRecord) error
}

//note: interface because the collector shouldnt care whether traces are stored in SQLite,BigTable, etc. it only needs to know that accepted records can be persisted
