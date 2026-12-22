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

	"github.com/dexisback/dappper/internal/dapper/recording"
)

const utcNanoLayout = "2006-01-02T15:04:05.000000000Z"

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
			start_utc TEXT,
			end_utc TEXT,
			payload BLOB NOT NULL,
			PRIMARY KEY (trace_id, span_id)
		);
	`

	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("initialize depot schema: %w", err)
	}

	if err := ensureTimeColumns(db); err != nil {
		return nil, err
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
			INSERT INTO spans (trace_id, span_id, start_utc, end_utc, payload)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(trace_id, span_id)
			DO UPDATE SET
				start_utc = excluded.start_utc,
				end_utc = excluded.end_utc,
				payload = excluded.payload
		`, traceID, spanID, formatTimeUTC(incoming.StartTime), formatTimeUTC(incoming.EndTime), encoded)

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
	if start.IsZero() || end.IsZero() {
		return nil, errors.New("start and end times are required")
	}

	if !start.Before(end) {
		return nil, errors.New("start time must be before end time")
	}

	if limit <= 0 {
		return nil, errors.New("limit must be greater than zero")
	}

	rows, err := d.db.QueryContext(ctx, `
		SELECT payload
		FROM spans
		WHERE trace_id IN (
			SELECT trace_id
			FROM spans
			GROUP BY trace_id
			HAVING MAX(
				CASE
					WHEN COALESCE(start_utc, end_utc) <= ?
					 AND COALESCE(end_utc, start_utc) >= ?
					THEN 1
					ELSE 0
				END
			) = 1
			ORDER BY COALESCE(MIN(start_utc), MIN(end_utc)) DESC, LENGTH(trace_id) DESC, trace_id DESC
			LIMIT ?
		)
	`,
		end.UTC().Format(utcNanoLayout),
		start.UTC().Format(utcNanoLayout),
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

func formatTimeUTC(t time.Time) sql.NullString {
	if t.IsZero() {
		return sql.NullString{}
	}

	return sql.NullString{
		String: t.UTC().Format(utcNanoLayout),
		Valid:  true,
	}
}

func ensureTimeColumns(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(spans)`)
	if err != nil {
		return fmt.Errorf("inspect depot schema: %w", err)
	}
	defer rows.Close()

	hasStartUTC := false
	hasEndUTC := false

	for rows.Next() {
		var (
			cid        int
			name       string
			colType    string
			notNull    int
			defaultVal sql.NullString
			pk         int
		)

		if err := rows.Scan(&cid, &name, &colType, &notNull, &defaultVal, &pk); err != nil {
			return fmt.Errorf("scan depot schema: %w", err)
		}

		switch name {
		case "start_utc":
			hasStartUTC = true
		case "end_utc":
			hasEndUTC = true
		}
	}

	if err := rows.Err(); err != nil {
		return fmt.Errorf("iterate depot schema: %w", err)
	}

	if !hasStartUTC {
		if _, err := db.Exec(`ALTER TABLE spans ADD COLUMN start_utc TEXT`); err != nil {
			return fmt.Errorf("add start_utc column: %w", err)
		}
	}

	if !hasEndUTC {
		if _, err := db.Exec(`ALTER TABLE spans ADD COLUMN end_utc TEXT`); err != nil {
			return fmt.Errorf("add end_utc column: %w", err)
		}
	}

	if !hasStartUTC || !hasEndUTC {
		if err := backfillTimeColumns(db); err != nil {
			return err
		}
	}

	return nil
}

func backfillTimeColumns(db *sql.DB) error {
	rows, err := db.Query(`SELECT trace_id, span_id, payload FROM spans WHERE start_utc IS NULL OR end_utc IS NULL`)
	if err != nil {
		return fmt.Errorf("query spans for time backfill: %w", err)
	}

	type rowData struct {
		traceID  string
		spanID   string
		startUTC sql.NullString
		endUTC   sql.NullString
	}

	var updates []rowData

	for rows.Next() {
		var traceID, spanID string
		var payload []byte

		if err := rows.Scan(&traceID, &spanID, &payload); err != nil {
			rows.Close()
			return fmt.Errorf("scan span for time backfill: %w", err)
		}

		var record recording.SpanRecord
		if err := json.Unmarshal(payload, &record); err != nil {
			rows.Close()
			return fmt.Errorf("decode span for time backfill: %w", err)
		}

		updates = append(updates, rowData{
			traceID:  traceID,
			spanID:   spanID,
			startUTC: formatTimeUTC(record.StartTime),
			endUTC:   formatTimeUTC(record.EndTime),
		})
	}

	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate spans for time backfill: %w", err)
	}
	rows.Close()

	for _, u := range updates {
		if _, err := db.Exec(
			`UPDATE spans SET start_utc = ?, end_utc = ? WHERE trace_id = ? AND span_id = ?`,
			u.startUTC,
			u.endUTC,
			u.traceID,
			u.spanID,
		); err != nil {
			return fmt.Errorf("backfill span times: %w", err)
		}
	}

	return nil
}
