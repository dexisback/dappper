//receives stuff from the daemon

package collector

import (
	"context"
	"errors"
	"fmt"

	"github.com/dexisback/dappper/internal/dapper/recording"
)

type CollectionSampler interface {
	ShouldCollect(traceID uint64) bool
}

// depot defines where accepted spans are stored:
type Depot interface {
	Store(ctx context.Context, records []recording.SpanRecord) error
}

type Collector struct {
	sampler CollectionSampler
	depot   Depot
}

func NewCollector(sampler CollectionSampler, depot Depot) (*Collector, error) {
	if sampler == nil {
		return nil, errors.New("collection sampler cannot be nil")
	}

	if depot == nil {
		return nil, errors.New("depot cannot be nil")
	}

	return &Collector{
		sampler: sampler,
		depot:   depot,
	}, nil
}

func (c *Collector) Collect(
	ctx context.Context,
	records []recording.SpanRecord,
) error {
	if len(records) == 0 {
		return nil
	}

	decisions := make(map[uint64]bool) //cache decisions for each trace

	accepted := make([]recording.SpanRecord, 0, len(records))

	for _, record := range records {
		keep, decided := decisions[record.TraceID]

		if !decided {
			keep = c.sampler.ShouldCollect(record.TraceID)
			decisions[record.TraceID] = keep
		}

		if keep {
			accepted = append(accepted, record)
		}
	}

	if len(accepted) == 0 {
		return nil
	}

	if err := c.depot.Store(ctx, accepted); err != nil {
		return fmt.Errorf("store collected records: %w", err)
	}

	return nil
}
