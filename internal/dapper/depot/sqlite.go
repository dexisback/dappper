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

// Use fixed-width UTC timestamps so SQLite TEXT comparisons stay chronological.
const utcNanoLayout = "2006-01-02T15:04:05.000000000Z"

type SQLiteDepot struct {
	db *sql.DB
}

// Initialize the base table, migrate timestamp columns,
// and only then create the timestamp index.
func NewSQLiteDepot(db *sql.DB) (*SQLiteDepot, error) {
	if db == nil {
		return nil, errors.New("database cannot be nil")
	}

	const schema = `
	CREATE TABLE IF NOT EXISTS spans (
		trace_id TEXT NOT NULL,
		span_id TEXT NOT NULL,
		start_time TEXT NOT NULL DEFAULT '',
		end_time TEXT NOT NULL DEFAULT '',
		payload BLOB NOT NULL,
		PRIMARY KEY (trace_id, span_id)
	);`

	if _, err := db.Exec(schema); err != nil {
		return nil, fmt.Errorf("initialize depot schema: %w", err)
	}

	if err := ensureTimeColumns(db); err != nil {
		return nil, err
	}

	const index = `
	CREATE INDEX IF NOT EXISTS idx_spans_time
	ON spans(start_time, end_time);`

	if _, err := db.Exec(index); err != nil {
		return nil, fmt.Errorf("initialize timestamp index: %w", err)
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

		_, err = tx.ExecContext(ctx, `
			INSERT INTO spans (
				trace_id,
				span_id,
				start_time,
				end_time,
				payload
			)
			VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(trace_id, span_id)
			DO UPDATE SET
				start_time = excluded.start_time,
				end_time = excluded.end_time,
				payload = excluded.payload
		`,
			traceID,
			spanID,
			formatTimeUTC(incoming.StartTime),
			formatTimeUTC(incoming.EndTime),
			encoded,
		)

		if err != nil {
			return fmt.Errorf("persist span: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit depot transaction: %w", err)
	}

	return nil
}

// GetTrace retrieves every stored span belonging to a trace.
func (d *SQLiteDepot) GetTrace(
	ctx context.Context,
	traceID uint64,
) ([]recording.SpanRecord, error) {
	rows, err := d.db.QueryContext(
		ctx,
		`SELECT payload
		FROM spans
		WHERE trace_id = ?
		ORDER BY COALESCE(NULLIF(start_time, ''), end_time) ASC, LENGTH(span_id) ASC, span_id ASC`,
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

// mergeRecords combines partial records belonging to the same logical span.
func mergeRecords(
	existing, incoming recording.SpanRecord,
) recording.SpanRecord {
	// Preserve the earliest start time.
	if existing.StartTime.IsZero() ||
		(!incoming.StartTime.IsZero() &&
			incoming.StartTime.Before(existing.StartTime)) {
		existing.StartTime = incoming.StartTime
	}

	// Preserve the latest end time.
	if incoming.EndTime.After(existing.EndTime) {
		existing.EndTime = incoming.EndTime
	}

	if existing.Name == "" {
		existing.Name = incoming.Name
	}

	if existing.ParentID == nil {
		existing.ParentID = incoming.ParentID
	}

	// Deduplicate annotations.
	seen := make(map[string]struct{}, len(existing.Annotations))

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

// Empty strings represent zero timestamps so TEXT range filters stay simple.
func formatTimeUTC(t time.Time) string {
	if t.IsZero() {
		return ""
	}

	return t.UTC().Format(utcNanoLayout)
}

// Add timestamp columns to older databases and backfill existing rows once.
func ensureTimeColumns(db *sql.DB) error {
	rows, err := db.Query(`PRAGMA table_info(spans)`)
	if err != nil {
		return fmt.Errorf("inspect depot schema: %w", err)
	}

	hasStartTime := false
	hasEndTime := false

	for rows.Next() {
		var (
			cid        int
			name       string
			colType    string
			notNull    int
			defaultVal sql.NullString
			pk         int
		)

		if err := rows.Scan(
			&cid,
			&name,
			&colType,
			&notNull,
			&defaultVal,
			&pk,
		); err != nil {
			rows.Close()
			return fmt.Errorf("scan depot schema: %w", err)
		}

		switch name {
		case "start_time":
			hasStartTime = true
		case "end_time":
			hasEndTime = true
		}
	}

	if err := rows.Err(); err != nil {
		rows.Close()
		return fmt.Errorf("iterate depot schema: %w", err)
	}

	if err := rows.Close(); err != nil {
		return fmt.Errorf("close depot schema rows: %w", err)
	}

	if !hasStartTime {
		if _, err := db.Exec(
			`ALTER TABLE spans ADD COLUMN start_time TEXT NOT NULL DEFAULT ''`,
		); err != nil {
			return fmt.Errorf("add start_time column: %w", err)
		}
	}

	if !hasEndTime {
		if _, err := db.Exec(
			`ALTER TABLE spans ADD COLUMN end_time TEXT NOT NULL DEFAULT ''`,
		); err != nil {
			return fmt.Errorf("add end_time column: %w", err)
		}
	}

	// Only backfill when upgrading a pre-migration schema; partial spans legitimately keep empty columns.
	if !hasStartTime || !hasEndTime {
		if err := backfillTimeColumns(db); err != nil {
			return err
		}
	}

	return nil
}

func backfillTimeColumns(db *sql.DB) error {
	rows, err := db.Query(`
		SELECT trace_id, span_id, payload
		FROM spans
		WHERE start_time = '' OR end_time = ''
	`)
	if err != nil {
		return fmt.Errorf("query spans for time backfill: %w", err)
	}

	type rowData struct {
		traceID  string
		spanID   string
		startUTC string
		endUTC   string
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

	if err := rows.Close(); err != nil {
		return fmt.Errorf("close time backfill rows: %w", err)
	}

	if len(updates) == 0 {
		return nil
	}

	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("begin time backfill transaction: %w", err)
	}
	defer tx.Rollback()

	for _, update := range updates {
		_, err := tx.Exec(`
			UPDATE spans
			SET start_time = ?, end_time = ?
			WHERE trace_id = ? AND span_id = ?
		`,
			update.startUTC,
			update.endUTC,
			update.traceID,
			update.spanID,
		)

		if err != nil {
			return fmt.Errorf("backfill span times: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit time backfill: %w", err)
	}

	return nil
}

// FindSpans discovers traces by time range using indexed timestamp columns.
// The limit applies to traces, not individual spans; all spans belonging to
// the selected traces are returned.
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

	startUTC := start.UTC().Format(utcNanoLayout)
	endUTC := end.UTC().Format(utcNanoLayout)

	rows, err := d.db.QueryContext(ctx, `
		WITH matching_traces AS (
			SELECT DISTINCT trace_id
			FROM spans
			WHERE (start_time > '' AND start_time <= ? AND end_time >= ?)
			   OR (start_time >= ? AND start_time <= ? AND end_time = '')
			   OR (start_time = '' AND end_time >= ? AND end_time <= ?)
		)
		SELECT payload
		FROM spans
		WHERE trace_id IN (
			SELECT s.trace_id
			FROM spans s
			JOIN matching_traces m ON s.trace_id = m.trace_id
			GROUP BY s.trace_id
			ORDER BY
				COALESCE(MIN(NULLIF(s.start_time, '')), MIN(NULLIF(s.end_time, ''))) DESC,
				LENGTH(s.trace_id) DESC,
				s.trace_id DESC
			LIMIT ?
		)
		ORDER BY
			LENGTH(trace_id),
			trace_id,
			COALESCE(NULLIF(start_time, ''), end_time),
			LENGTH(span_id),
			span_id
	`,
		endUTC,
		startUTC,
		startUTC,
		endUTC,
		startUTC,
		endUTC,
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

// Compile-time interface checks.
var _ Depot = (*SQLiteDepot)(nil)
var _ Reader = (*SQLiteDepot)(nil)
