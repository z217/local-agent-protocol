package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/pressly/goose/v3"
	"github.com/uptrace/bun"
	"github.com/uptrace/bun/dialect/sqlitedialect"
	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/spec"
)

const (
	// CurrentReaderSchemaVersion is the latest Goose migration version supported for read-write indexing.
	CurrentReaderSchemaVersion int64 = 8
	// MinReadOnlyCompatSchemaVersion is the oldest Goose migration version allowed for read-only FTS queries
	// without running migrations.
	MinReadOnlyCompatSchemaVersion int64 = 4
)

// ReaderDBMode describes how OpenForReader opened the shared native state.db.
type ReaderDBMode string

const (
	ReaderDBModeRWIndexed    ReaderDBMode = "rw_indexed"
	ReaderDBModeROCompat     ReaderDBMode = "ro_compat"
	ReaderDBModeDiskFallback ReaderDBMode = "disk_fallback"
)

var (
	// ErrDBIncompatible indicates the existing state.db has an unsupported schema version or is corrupted.
	ErrDBIncompatible = errors.New("state.db schema version is unsupported or database is unreadable")
	// ErrDBLockTimeout indicates acquiring the migration lock or SQLite lock timed out.
	ErrDBLockTimeout = errors.New("state.db lock acquisition timed out")
)

// OpenForReaderOpts configures version-gated opening of a shared native state.db.
type OpenForReaderOpts struct {
	// MigrationLockTimeout caps how long OpenForReader waits on <dbPath>-migrate.lock (default 1s).
	MigrationLockTimeout time.Duration
	// BusyTimeoutMs sets SQLite busy_timeout pragma (default 1500ms).
	BusyTimeoutMs int
}

// OpenForReader opens state.db safely without unintentionally migrating an older user database:
//   - If dbPath does not exist: creates parent dir (0700), initializes the latest schema, returns rw_indexed.
//   - If dbPath exists at CurrentReaderSchemaVersion: opens read-write without running migrations, returns rw_indexed.
//   - If dbPath exists at [MinReadOnlyCompatSchemaVersion..CurrentReaderSchemaVersion): opens strictly read-only
//     (mode=ro + query_only=ON) without running migrations, returns ro_compat.
//   - Otherwise (older/newer/corrupt): returns ErrDBIncompatible so callers can fall back to disk scan.
func OpenForReader(ctx context.Context, dbPath string, opts OpenForReaderOpts) (*Store, ReaderDBMode, error) {
	lockTimeout := opts.MigrationLockTimeout
	if lockTimeout <= 0 {
		lockTimeout = time.Second
	}
	busyMs := opts.BusyTimeoutMs
	if busyMs <= 0 {
		busyMs = 1500
	}

	lockCtx, cancel := context.WithTimeout(ctx, lockTimeout)
	defer cancel()

	var (
		opened *Store
		mode   ReaderDBMode
	)
	lockErr := withMigrationLock(lockCtx, dbPath, func() error {
		info, statErr := os.Stat(dbPath)
		if statErr != nil {
			if os.IsNotExist(statErr) {
				st, err := openFreshNoLock(ctx, dbPath, busyMs)
				if err != nil {
					return err
				}
				opened = st
				mode = ReaderDBModeRWIndexed
				return nil
			}
			return statErr
		}
		if info.IsDir() {
			return fmt.Errorf("%w: db path is a directory", ErrDBIncompatible)
		}

		// Probe existing database strictly read-only first (never triggers migration or schema writes).
		roStore, version, probeErr := openReadOnlyAndInspect(ctx, dbPath, busyMs)
		if probeErr != nil {
			return probeErr
		}

		switch {
		case version == CurrentReaderSchemaVersion:
			_ = roStore.Close()
			rwStore, err := openExistingRWNoMigrate(ctx, dbPath, busyMs)
			if err != nil {
				return err
			}
			opened = rwStore
			mode = ReaderDBModeRWIndexed
			return nil

		case version >= MinReadOnlyCompatSchemaVersion && version < CurrentReaderSchemaVersion:
			opened = roStore
			mode = ReaderDBModeROCompat
			return nil

		default:
			_ = roStore.Close()
			return fmt.Errorf("%w: schema version %d", ErrDBIncompatible, version)
		}
	})
	if lockErr != nil {
		if errors.Is(lockErr, context.DeadlineExceeded) || isSQLiteBusyErr(lockErr) {
			return nil, ReaderDBModeDiskFallback, fmt.Errorf("%w: %v", ErrDBLockTimeout, lockErr)
		}
		if errors.Is(lockErr, ErrDBIncompatible) {
			return nil, ReaderDBModeDiskFallback, lockErr
		}
		return nil, ReaderDBModeDiskFallback, lockErr
	}
	return opened, mode, nil
}

func openFreshNoLock(ctx context.Context, dbPath string, busyMs int) (*Store, error) {
	if err := os.MkdirAll(filepath.Dir(dbPath), 0o700); err != nil {
		return nil, fmt.Errorf("create lap home dir: %w", err)
	}
	dsn := fmt.Sprintf(
		"file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=wal_autocheckpoint(1000)&_pragma=journal_size_limit(16777216)&_pragma=busy_timeout(%d)&_pragma=foreign_keys(ON)&_txlock=immediate",
		dbPath, busyMs,
	)
	sqldb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite: %w", err)
	}
	sqldb.SetMaxOpenConns(1)

	migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
	if err != nil {
		_ = sqldb.Close()
		return nil, fmt.Errorf("load embedded migrations: %w", err)
	}
	provider, err := goose.NewProvider(goose.DialectSQLite3, sqldb, migFS)
	if err != nil {
		_ = sqldb.Close()
		return nil, fmt.Errorf("init goose provider: %w", err)
	}
	if _, err := provider.Up(ctx); err != nil {
		_ = sqldb.Close()
		return nil, fmt.Errorf("apply migrations: %w", err)
	}
	return &Store{dbPath: dbPath, sqldb: sqldb, db: bun.NewDB(sqldb, sqlitedialect.New())}, nil
}

func openExistingRWNoMigrate(ctx context.Context, dbPath string, busyMs int) (*Store, error) {
	dsn := fmt.Sprintf(
		"file:%s?_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=wal_autocheckpoint(1000)&_pragma=journal_size_limit(16777216)&_pragma=busy_timeout(%d)&_pragma=foreign_keys(ON)&_txlock=immediate",
		dbPath, busyMs,
	)
	sqldb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open sqlite rw: %w", err)
	}
	sqldb.SetMaxOpenConns(1)
	if err := sqldb.PingContext(ctx); err != nil {
		_ = sqldb.Close()
		return nil, err
	}
	return &Store{dbPath: dbPath, sqldb: sqldb, db: bun.NewDB(sqldb, sqlitedialect.New())}, nil
}

func openReadOnlyAndInspect(ctx context.Context, dbPath string, busyMs int) (*Store, int64, error) {
	dsn := fmt.Sprintf(
		"file:%s?mode=ro&_pragma=query_only(ON)&_pragma=busy_timeout(%d)",
		dbPath, busyMs,
	)
	sqldb, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, 0, fmt.Errorf("%w: %v", ErrDBIncompatible, err)
	}
	sqldb.SetMaxOpenConns(1)

	var version int64
	if err := sqldb.QueryRowContext(
		ctx,
		`SELECT COALESCE(MAX(version_id), 0) FROM goose_db_version WHERE is_applied = 1`,
	).Scan(&version); err != nil {
		_ = sqldb.Close()
		if isSQLiteBusyErr(err) {
			return nil, 0, fmt.Errorf("%w: %v", ErrDBLockTimeout, err)
		}
		return nil, 0, fmt.Errorf("%w: read goose_db_version: %v", ErrDBIncompatible, err)
	}

	// Verify the core transcript tables exist and are readable without modifying the DB.
	var tableCount int
	if err := sqldb.QueryRowContext(
		ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name IN ('sessions', 'transcript_events', 'transcript_sources', 'transcript_fts')`,
	).Scan(&tableCount); err != nil || tableCount < 4 {
		_ = sqldb.Close()
		if err != nil && isSQLiteBusyErr(err) {
			return nil, 0, fmt.Errorf("%w: %v", ErrDBLockTimeout, err)
		}
		return nil, 0, fmt.Errorf("%w: missing required transcript tables (%d/4)", ErrDBIncompatible, tableCount)
	}

	var probe int
	if err := sqldb.QueryRowContext(ctx, `SELECT COALESCE(MAX(id), 0) FROM transcript_events`).Scan(&probe); err != nil {
		_ = sqldb.Close()
		if isSQLiteBusyErr(err) {
			return nil, 0, fmt.Errorf("%w: %v", ErrDBLockTimeout, err)
		}
		return nil, 0, fmt.Errorf("%w: probe transcript_events: %v", ErrDBIncompatible, err)
	}

	return &Store{dbPath: dbPath, sqldb: sqldb, db: bun.NewDB(sqldb, sqlitedialect.New())}, version, nil
}

func isSQLiteBusyErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "sqlite_busy") || strings.Contains(msg, "database is locked")
}

// GetSessionExact fetches a session strictly by exact session_uri without prefix or alias fallback.
func (s *Store) GetSessionExact(ctx context.Context, sessionURI string) (*Session, error) {
	var sess Session
	err := s.db.NewSelect().
		Model(&sess).
		Where("session_uri = ?", strings.TrimSpace(sessionURI)).
		Scan(ctx)
	if err != nil {
		return nil, err
	}
	return &sess, nil
}

// ListTranscriptEventsPage reads a single seq-ordered page of transcript events without loading
// the entire session into memory. Returns (events, hasMore, maxSeq, err).
func (s *Store) ListTranscriptEventsPage(ctx context.Context, sessionURI string, fromSeq, limit int) ([]TranscriptEvent, bool, int, error) {
	if fromSeq < 1 {
		fromSeq = 1
	}
	if limit < 1 {
		limit = 10
	}

	var events []TranscriptEvent
	err := s.db.NewSelect().
		Model(&events).
		Where("session_uri = ? AND seq >= ?", sessionURI, fromSeq).
		Order("seq ASC", "id ASC").
		Limit(int64(limit + 1)).
		Scan(ctx)
	if err != nil {
		return nil, false, 0, err
	}

	hasMore := false
	if len(events) > limit {
		hasMore = true
		events = events[:limit]
	}
	if events == nil {
		events = []TranscriptEvent{}
	}

	var maxSeq sql.NullInt64
	if err := s.db.NewRaw(`SELECT MAX(seq) FROM transcript_events WHERE session_uri = ?`, sessionURI).Scan(ctx, &maxSeq); err != nil {
		return nil, false, 0, err
	}
	totalMax := 0
	if maxSeq.Valid {
		totalMax = int(maxSeq.Int64)
	}
	return events, hasMore, totalMax, nil
}

// RawLineSiblingKey uniquely identifies one raw JSONL line inside a session.
type RawLineSiblingKey struct {
	RawFile   string
	RawOffset int64
}

// TranscriptLineSibling is the minimal ordered metadata for an indexed event
// sharing a raw JSONL line, used to map intra-line multi-event rows (e.g.
// PLANNER_RESPONSE + multiple tool_calls) without changing the SQLite schema.
type TranscriptLineSibling struct {
	ID        int64
	Seq       int
	Role      string
	Kind      string
	ToolName  string
	RawFile   string
	RawOffset int64
	RawLen    int64
}

// ListTranscriptLineSiblings returns, for one sessionURI and a set of raw byte
// offsets, all indexed sibling events ordered by (seq ASC, id ASC). It reuses
// idx_transcript_events_session(session_uri, seq) without schema changes.
func (s *Store) ListTranscriptLineSiblings(ctx context.Context, sessionURI string, offsets []int64) (map[RawLineSiblingKey][]TranscriptLineSibling, error) {
	out := make(map[RawLineSiblingKey][]TranscriptLineSibling)
	if len(offsets) == 0 {
		return out, nil
	}

	seen := make(map[int64]struct{}, len(offsets))
	args := make([]any, 0, len(offsets)+1)
	args = append(args, strings.TrimSpace(sessionURI))
	placeholders := make([]string, 0, len(offsets))
	for _, off := range offsets {
		if off < 0 {
			continue
		}
		if _, dup := seen[off]; dup {
			continue
		}
		seen[off] = struct{}{}
		placeholders = append(placeholders, "?")
		args = append(args, off)
	}
	if len(placeholders) == 0 {
		return out, nil
	}

	q := `SELECT id, seq, role, kind, COALESCE(tool_name, ''), raw_file, raw_offset, raw_len
		FROM transcript_events
		WHERE session_uri = ? AND raw_offset IN (` + strings.Join(placeholders, ",") + `)
		ORDER BY seq ASC, id ASC`

	rows, err := s.sqldb.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var sib TranscriptLineSibling
		if err := rows.Scan(&sib.ID, &sib.Seq, &sib.Role, &sib.Kind, &sib.ToolName, &sib.RawFile, &sib.RawOffset, &sib.RawLen); err != nil {
			return nil, err
		}
		key := RawLineSiblingKey{RawFile: strings.TrimSpace(sib.RawFile), RawOffset: sib.RawOffset}
		out[key] = append(out[key], sib)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// LiteralSearchOpts configures bounded read-only substring fallback search over indexed snippets/files.
type LiteralSearchOpts struct {
	Needle            string
	Drivers           []string
	Limit             int
	MaxHitsPerSession int
	MaxScanRows       int
}

// LiteralSearchHit pairs a matched SearchHit with whether the match came from files_touched.
type LiteralSearchHit struct {
	SearchHit
	MatchedInFiles bool
}

// SearchTranscriptSnippetsLiteral performs a bounded case-insensitive literal substring scan
// over recent indexed transcript_events (text_snippet and files_touched). Used as a read-only
// supplement when FTS5 misses continuous CJK phrases or filenames.
func (s *Store) SearchTranscriptSnippetsLiteral(ctx context.Context, opts LiteralSearchOpts) ([]LiteralSearchHit, error) {
	needle := strings.ToLower(strings.TrimSpace(opts.Needle))
	if needle == "" {
		return nil, nil
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = 5
	}
	maxPerSession := opts.MaxHitsPerSession
	if maxPerSession <= 0 {
		maxPerSession = 1
	}
	maxScan := opts.MaxScanRows
	if maxScan <= 0 {
		maxScan = 5000
	}

	var b strings.Builder
	args := []any{}
	b.WriteString(`
		WITH recent AS (
			SELECT
				te.id, te.session_uri, te.turn_id, te.seq, te.role, te.kind,
				te.tool_name, te.files_touched, te.text_snippet, te.raw_file,
				te.raw_offset, te.raw_len, te.created_at,
				COALESCE(s.driver, '') AS s_driver,
				COALESCE(s.cwd, '') AS s_cwd,
				COALESCE(s.capabilities_json, '{}') AS s_caps
			FROM transcript_events te
			LEFT JOIN sessions s ON s.session_uri = te.session_uri`)
	if len(opts.Drivers) > 0 {
		placeholders := make([]string, len(opts.Drivers))
		for i, d := range opts.Drivers {
			placeholders[i] = "?"
			args = append(args, d)
		}
		b.WriteString(` WHERE LOWER(COALESCE(s.driver, '')) IN (`)
		b.WriteString(strings.Join(placeholders, ","))
		b.WriteByte(')')
	}
	b.WriteString(`
			ORDER BY te.id DESC
			LIMIT ?
		)
		SELECT
			id, session_uri, turn_id, seq, role, kind,
			tool_name, files_touched, text_snippet, raw_file,
			raw_offset, raw_len, created_at,
			s_driver, s_cwd, s_caps
		FROM recent
		WHERE INSTR(LOWER(COALESCE(text_snippet, '')), ?) > 0
		   OR INSTR(LOWER(COALESCE(files_touched, '')), ?) > 0
		ORDER BY created_at DESC, id DESC
		LIMIT ?`)
	fetchLimit := limit * 6
	if fetchLimit < 40 {
		fetchLimit = 40
	}
	args = append(args, maxScan, needle, needle, fetchLimit)

	rows, err := s.sqldb.QueryContext(ctx, b.String(), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []LiteralSearchHit
	perSession := map[string]int{}
	for rows.Next() {
		var h SearchHit
		var capsJSON string
		if err := rows.Scan(
			&h.ID, &h.SessionURI, &h.TurnID, &h.Seq, &h.Role, &h.Kind,
			&h.ToolName, &h.FilesTouched, &h.TextSnippet, &h.RawFile,
			&h.RawOffset, &h.RawLen, &h.CreatedAt,
			&h.Driver, &h.Cwd, &capsJSON,
		); err != nil {
			return nil, err
		}
		if perSession[h.SessionURI] >= maxPerSession {
			continue
		}
		perSession[h.SessionURI]++
		if capsJSON != "" && capsJSON != "{}" {
			var caps map[string]any
			if json.Unmarshal([]byte(capsJSON), &caps) == nil {
				h.Title = singleLineTruncate(capString(caps, "title"), 100)
			}
		}
		inSnippet := strings.Contains(strings.ToLower(h.TextSnippet), needle)
		inFiles := strings.Contains(strings.ToLower(h.FilesTouched), needle)
		out = append(out, LiteralSearchHit{
			SearchHit:      h,
			MatchedInFiles: inFiles && !inSnippet,
		})
		if len(out) >= limit {
			break
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
