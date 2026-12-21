//implementing the depot interface thru sqlite

package depot

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/dexisback/dappper/internal/dapper/dapi"
	"github.com/dexisback/dappper/internal/dapper/recording"
)

type SQLiteDepot struct {
	db *sql.DB
}

func NewSQLiteDepot(db *sql.DB) (*SQLiteDepot, error) {
	if db == nil {
		return nil, errors.New("database cannot be nil")
	}

	const schema = `
		CREATE TABLE IF NOT EXISTS spans (
			trace_id TEXT NOT NULL,
			span_id TEXT NOT NULL,
			payload BLOB NOT NULL,
			PRIMARY KEY (trace_id, span_id)
		);
	`

	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("initialize depot schema: %w", err)
	}

	return &SQLiteDepot{db: db}, nil
}

func (d *SQLiteDepot) Store(ctx context.Context, records []recording.SpanRecord) error {
	if len(records) == 0 {
		return nil
	}

	tx, err := d.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin depot transaction: %w", err)
	}
	defer tx.Rollback()

	for _, incoming := range records {
		traceID := strconv.FormatUint(incoming.TraceID, 10)
		spanID := strconv.FormatUint(incoming.SpanID, 10)

		var payload []byte

		//check whether this span has alr been recorded
		err := tx.QueryRowContext(ctx,
			`SELECT payload FROM spans WHERE trace_id = ? AND span_id = ?`,
			traceID,
			spanID,
		).Scan(&payload)

		switch {
		case err == sql.ErrNoRows:
			// First record for this span. Nothing to merge.

		case err != nil:
			return fmt.Errorf("read existing span: %w", err)

		default:
			var existing recording.SpanRecord

			if err := json.Unmarshal(payload, &existing); err != nil {
				return fmt.Errorf("decode existing span: %w", err)
			}

			incoming = mergeRecords(existing, incoming)
		}

		encoded, err := json.Marshal(incoming)
		if err != nil {
			return fmt.Errorf("encode span record: %w", err)
		}

		//insert new spans or replace the payload of an existing span
		_, err = tx.ExecContext(ctx, `
			INSERT INTO spans (trace_id, span_id, payload)
			VALUES (?, ?, ?)
			ON CONFLICT(trace_id, span_id)
			DO UPDATE SET payload = excluded.payload
		`, traceID, spanID, encoded)

		if err != nil {
			return fmt.Errorf("persist span: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit depot transaction: %w", err)
	}

	return nil
}

// read side of the depot -- retrieves every stored span belonging to a trace
func (d *SQLiteDepot) GetTrace(
	ctx context.Context,
	traceID uint64,
) ([]recording.SpanRecord, error) {
	rows, err := d.db.QueryContext(
		ctx,
		`SELECT payload FROM spans WHERE trace_id = ?`,
		strconv.FormatUint(traceID, 10),
	)
	if err != nil {
		return nil, fmt.Errorf("query trace spans: %w", err)
	}
	defer rows.Close()

	records := make([]recording.SpanRecord, 0)

	for rows.Next() {
		var payload []byte

		if err := rows.Scan(&payload); err != nil {
			return nil, fmt.Errorf("scan span record: %w", err)
		}

		var record recording.SpanRecord
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, fmt.Errorf("decode span record: %w", err)
		}

		records = append(records, record)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate span records: %w", err)
	}

	return records, nil
}

func mergeRecords(existing, incoming recording.SpanRecord) recording.SpanRecord {

	if existing.StartTime.IsZero() ||
		(!incoming.StartTime.IsZero() && incoming.StartTime.Before(existing.StartTime)) {
		existing.StartTime = incoming.StartTime
	}

	if incoming.EndTime.After(existing.EndTime) {
		existing.EndTime = incoming.EndTime
	}

	if existing.Name == "" {
		existing.Name = incoming.Name
	}

	if existing.ParentID == nil {
		existing.ParentID = incoming.ParentID
	}

	seen := make(map[string]struct{}, len(existing.Annotations)) //append annotations without duplicating events

	for _, annotation := range existing.Annotations {
		encoded, _ := json.Marshal(annotation)
		seen[string(encoded)] = struct{}{}
	}

	for _, annotation := range incoming.Annotations {
		encoded, _ := json.Marshal(annotation)
		key := string(encoded)

		if _, exists := seen[key]; exists {
			continue
		}

		existing.Annotations = append(existing.Annotations, annotation)
		seen[key] = struct{}{}
	}

	return existing
}

var _ Depot = (*SQLiteDepot)(nil)  //compile time check that SQLiteDepot implements depot interface
var _ Reader = (*SQLiteDepot)(nil) //compile time check that SQLiteDepot implements read interface

var _ time.Time

//Why IDs are stored as TEXT: Go's uint64 can exceed SQLite's signed 64-bit integer range. Converting IDs to decimal strings avoids overflow.

//Why merge partial records: An RPC's client and server sides can independently record annotations for the same logical span. The depot combines them using their shared IDs.

//retrieval path:
//ui/api requests trace id
//queryservice.gettrace() calls depot.gettrace()
//sqlitedepot.gettrace() fetches matching rows
//json payloads become spanrecords
//query.go converts to trace.span
//caller receives trace.trace

func (d *SQLiteDepot) FindSpans(
	ctx context.Context,
	start time.Time,
	end time.Time,
	limit int,
) ([]recording.SpanRecord, error) {
	if !start.Before(end) {
		return nil, errors.New("start time must be before end time")
	}

	if limit <= 0 {
		return nil, errors.New("limit must be greater than zero")
	}

	rows, err := d.db.QueryContext(ctx, `
		SELECT payload
		FROM spans
		WHERE json_extract(payload, '$.start_time') <= ?
		  AND json_extract(payload, '$.end_time') >= ?
		ORDER BY json_extract(payload, '$.start_time') DESC
		LIMIT ?
	`,
		end.Format(time.RFC3339Nano),
		start.Format(time.RFC3339Nano),
		limit,
	)
	if err != nil {
		return nil, fmt.Errorf("query spans by time range: %w", err)
	}
	defer rows.Close()

	records := make([]recording.SpanRecord, 0)

	for rows.Next() {
		var payload []byte

		if err := rows.Scan(&payload); err != nil {
			return nil, fmt.Errorf("scan span payload: %w", err)
		}

		var record recording.SpanRecord
		if err := json.Unmarshal(payload, &record); err != nil {
			return nil, fmt.Errorf("decode span record: %w", err)
		}

		records = append(records, record)
	}

	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate span records: %w", err)
	}

	return records, nil
}

var _ dapi.SpanFinder = (*SQLiteDepot)(nil)
