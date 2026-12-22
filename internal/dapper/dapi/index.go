// implements trace discovery
// unlike query.go which requires a trace id, index.go discovers traces by time range

package dapi

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/dexisback/dappper/internal/dapper/recording"
)

// storage capability needed for trace discovery; returns spans for up to limit matching traces
type SpanFinder interface {
	FindSpans(
		ctx context.Context,
		start time.Time,
		end time.Time,
		limit int,
	) ([]recording.SpanRecord, error)
}

// lightweight trace metadata for ui listing
type TraceSummary struct {
	TraceID   uint64
	StartTime time.Time
	EndTime   time.Time
	SpanCount int
}

// discovers traces using searchable metadata
type IndexService struct {
	finder SpanFinder
}

// creates an index service
func NewIndexService(finder SpanFinder) (*IndexService, error) {
	if finder == nil {
		return nil, errors.New("span finder cannot be nil")
	}

	return &IndexService{finder: finder}, nil
}

// discovers traces within the time range, ordered newest to oldest
func (s *IndexService) FindTraces(
	ctx context.Context,
	start time.Time,
	end time.Time,
	limit int,
) ([]TraceSummary, error) {
	if start.IsZero() || end.IsZero() {
		return nil, errors.New("start and end times are required")
	}

	if !start.Before(end) {
		return nil, errors.New("start time must be before end time")
	}

	if limit <= 0 {
		return nil, errors.New("limit must be greater than zero")
	}

	records, err := s.finder.FindSpans(ctx, start, end, limit)
	if err != nil {
		return nil, err
	}

	summaries := make(map[uint64]*TraceSummary)

	for _, record := range records {
		summary, exists := summaries[record.TraceID]

		if !exists {
			summary = &TraceSummary{
				TraceID:   record.TraceID,
				StartTime: record.StartTime,
				EndTime:   record.EndTime,
			}
			summaries[record.TraceID] = summary
		}

		if summary.StartTime.IsZero() || (!record.StartTime.IsZero() && record.StartTime.Before(summary.StartTime)) {
			summary.StartTime = record.StartTime
		}

		if summary.EndTime.IsZero() || (!record.EndTime.IsZero() && record.EndTime.After(summary.EndTime)) {
			summary.EndTime = record.EndTime
		}

		summary.SpanCount++
	}

	result := make([]TraceSummary, 0, len(summaries))

	for _, summary := range summaries {
		result = append(result, *summary)
	}

	sort.Slice(result, func(i, j int) bool {
		if result[i].StartTime.Equal(result[j].StartTime) {
			return result[i].TraceID > result[j].TraceID
		}
		return result[i].StartTime.After(result[j].StartTime)
	})

	if len(result) > limit {
		result = result[:limit]
	}

	return result, nil
}
