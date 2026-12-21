package reader_test

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/pressly/goose/v3"
	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/pkg/reader"
	"github.com/OffloopHQ/local-agent-protocol/spec"
)

func setupIsolatedEnv(t *testing.T) (homeDir, lapHome string) {
	t.Helper()
	tmp := t.TempDir()
	homeDir = filepath.Join(tmp, "home")
	lapHome = filepath.Join(tmp, "lap")
	if err := os.MkdirAll(homeDir, 0o700); err != nil {
		t.Fatalf("mkdir home: %v", err)
	}
	t.Setenv("HOME", homeDir)
	t.Setenv("LAP_HOME", lapHome)
	t.Setenv("LAP_DISABLE_LIVE_CLI_PROBE", "1")
	t.Setenv("CODEX_HOME", filepath.Join(homeDir, ".codex"))
	t.Setenv("LAP_CLAUDE_HOME", filepath.Join(homeDir, ".claude"))
	t.Setenv("LAP_CLAUDE_APPSUPPORT", filepath.Join(homeDir, "empty-claude-appsupport"))
	return homeDir, lapHome
}

func writeJSONLLines(t *testing.T, path string, records []map[string]any) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	var b strings.Builder
	for _, rec := range records {
		raw, err := json.Marshal(rec)
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		b.Write(raw)
		b.WriteByte('\n')
	}
	if err := os.WriteFile(path, []byte(b.String()), 0o600); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func sha256File(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func TestReaderColdStartIncrementalPaginationCJKAndSourceMutations(t *testing.T) {
	ctx := context.Background()
	homeDir, lapHome := setupIsolatedEnv(t)

	codexID := "11111111-2222-3333-4444-555555555555"
	codexPath := filepath.Join(homeDir, ".codex", "sessions", "2026", "12", "21", "rollout-2026-12-21T10-00-00-"+codexID+".jsonl")
	writeJSONLLines(t, codexPath, []map[string]any{
		{"timestamp": "2026-12-21T10:00:00Z", "type": "session_meta", "payload": map[string]any{"id": codexID, "cwd": "/tmp/demo-repo", "originator": "codex_cli_rs"}},
		{"timestamp": "2026-12-21T10:00:01Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "修复登录态刷新后重复跳转问题 in auth/refreshToken.ts"}}}},
		{"timestamp": "2026-12-21T10:00:02Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": "Merged concurrent refreshToken requests using single-flight promise."}}}},
		{"timestamp": "2026-12-21T10:00:03Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "Add expiry retry unit tests."}}}},
	})

	claudeID := "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	claudePath := filepath.Join(homeDir, ".claude", "projects", "-tmp-demo-repo", claudeID+".jsonl")
	writeJSONLLines(t, claudePath, []map[string]any{
		{"type": "user", "uuid": "u-1", "sessionId": claudeID, "cwd": "/tmp/demo-repo", "timestamp": "2026-12-21T11:00:01Z", "message": map[string]any{"role": "user", "content": "Review refreshToken cleanup on logout"}},
		{"type": "assistant", "uuid": "a-1", "sessionId": claudeID, "cwd": "/tmp/demo-repo", "timestamp": "2026-12-21T11:00:02Z", "message": map[string]any{"role": "assistant", "content": []any{map[string]any{"type": "text", "text": "Cleared stale refreshToken timer safely."}}}},
	})

	rdr := reader.New(reader.Config{DBPath: filepath.Join(lapHome, "state.db")})

	// 1. Cold start initializes state.db (v8) and finds both Codex and Claude Code.
	resp, err := rdr.Search(ctx, reader.SearchRequest{
		V:         reader.ProtocolVersion,
		Query:     "refreshToken",
		Providers: []string{"codex", "claude-code"},
		Limit:     5,
	})
	if err != nil {
		t.Fatalf("cold search failed: %v", err)
	}
	if resp.DBMode != string(store.ReaderDBModeRWIndexed) {
		t.Fatalf("expected rw_indexed, got %q", resp.DBMode)
	}
	if len(resp.Hits) != 2 {
		t.Fatalf("expected 2 deduplicated hits, got %d: %+v", len(resp.Hits), resp.Hits)
	}

	// 2. Continuous Chinese query hits via CJK literal substring supplement.
	cjkResp, err := rdr.Search(ctx, reader.SearchRequest{
		V:         reader.ProtocolVersion,
		Query:     "登录态刷新",
		Providers: []string{"codex"},
		Limit:     5,
	})
	if err != nil {
		t.Fatalf("cjk search failed: %v", err)
	}
	if len(cjkResp.Hits) != 1 || cjkResp.Hits[0].SessionURI != "lap://codex/"+codexID {
		t.Fatalf("expected codex CJK hit, got %+v", cjkResp.Hits)
	}

	// 3. Incremental append is picked up on subsequent search.
	f, err := os.OpenFile(codexPath, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open append: %v", err)
	}
	appendLine, _ := json.Marshal(map[string]any{
		"timestamp": "2026-12-21T10:00:05Z",
		"type":      "response_item",
		"payload":   map[string]any{"type": "message", "role": "assistant", "content": []any{map[string]any{"type": "output_text", "text": "Confirmed uniqueAppendMarker987 passes all checks."}}},
	})
	_, _ = f.Write(append(appendLine, '\n'))
	_ = f.Close()

	incResp, err := rdr.Search(ctx, reader.SearchRequest{
		V:     reader.ProtocolVersion,
		Query: "uniqueAppendMarker987",
		Limit: 5,
	})
	if err != nil || len(incResp.Hits) != 1 {
		t.Fatalf("expected incremental hit, err=%v resp=%+v", err, incResp)
	}

	// 4. Paginated Read across Codex session (4 events -> 2 pages of 2 -> next_seq nil).
	page1, err := rdr.Read(ctx, reader.ReadRequest{
		V:          reader.ProtocolVersion,
		SessionURI: "lap://codex/" + codexID,
		FromSeq:    1,
		Limit:      2,
	})
	if err != nil {
		t.Fatalf("read page1: %v", err)
	}
	if len(page1.Events) != 2 || page1.NextSeq == nil || *page1.NextSeq != 3 {
		t.Fatalf("unexpected page1: %+v", page1)
	}
	page2, err := rdr.Read(ctx, reader.ReadRequest{
		V:          reader.ProtocolVersion,
		SessionURI: "lap://codex/" + codexID,
		FromSeq:    *page1.NextSeq,
		Limit:      2,
	})
	if err != nil {
		t.Fatalf("read page2: %v", err)
	}
	if len(page2.Events) != 2 || page2.NextSeq != nil {
		t.Fatalf("unexpected page2: %+v", page2)
	}

	// 5. Same-length in-place overwrite on Claude file must NOT replay old cached text!
	origBytes, err := os.ReadFile(claudePath)
	if err != nil {
		t.Fatalf("read claude file: %v", err)
	}
	replaced := strings.ReplaceAll(string(origBytes), "refreshToken", "xxxxxxxxxxxx")
	if len(replaced) != len(origBytes) {
		t.Fatalf("same-length overwrite setup mismatch")
	}
	if err := os.WriteFile(claudePath, []byte(replaced), 0o600); err != nil {
		t.Fatalf("write overwrite: %v", err)
	}

	afterOverwriteSearch, err := rdr.Search(ctx, reader.SearchRequest{
		V:         reader.ProtocolVersion,
		Query:     "refreshToken",
		Providers: []string{"claude-code"},
		Limit:     5,
	})
	if err != nil {
		t.Fatalf("search after same-length overwrite: %v", err)
	}
	if len(afterOverwriteSearch.Hits) != 0 {
		t.Fatalf("same-length overwritten file must NOT return stale hit: %+v", afterOverwriteSearch.Hits)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{
		V:          reader.ProtocolVersion,
		SessionURI: "lap://claude-code/" + claudeID,
		FromSeq:    1,
		Limit:      5,
	})
	var rErr *reader.Error
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected source_changed after same-length overwrite, got %v", err)
	}

	// 6. Unreadable file (chmod 000) returns source_unavailable and recovers after chmod 600.
	if err := os.Chmod(codexPath, 0o000); err != nil {
		t.Fatalf("chmod 000: %v", err)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{
		V:          reader.ProtocolVersion,
		SessionURI: "lap://codex/" + codexID,
		FromSeq:    1,
		Limit:      2,
	})
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceUnavailable {
		_ = os.Chmod(codexPath, 0o600)
		t.Fatalf("expected source_unavailable on chmod 000, got %v", err)
	}
	if err := os.Chmod(codexPath, 0o600); err != nil {
		t.Fatalf("restore chmod 600: %v", err)
	}
	recovered, err := rdr.Read(ctx, reader.ReadRequest{
		V:          reader.ProtocolVersion,
		SessionURI: "lap://codex/" + codexID,
		FromSeq:    1,
		Limit:      2,
	})
	if err != nil || len(recovered.Events) != 2 {
		t.Fatalf("expected clean recovery after restoring permissions, err=%v resp=%+v", err, recovered)
	}

	// 7. Deleted source file must NOT replay cached text and Read must return source_changed.
	if err := os.Remove(codexPath); err != nil {
		t.Fatalf("remove codex file: %v", err)
	}
	afterDeleteSearch, err := rdr.Search(ctx, reader.SearchRequest{
		V:         reader.ProtocolVersion,
		Query:     "refreshToken",
		Providers: []string{"codex"},
		Limit:     5,
	})
	if err != nil {
		t.Fatalf("search after delete: %v", err)
	}
	if len(afterDeleteSearch.Hits) != 0 {
		t.Fatalf("deleted source must NOT return stale hit: %+v", afterDeleteSearch.Hits)
	}
	_, err = rdr.Read(ctx, reader.ReadRequest{
		V:          reader.ProtocolVersion,
		SessionURI: "lap://codex/" + codexID,
		FromSeq:    1,
		Limit:      2,
	})
	if !errors.As(err, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected source_changed after file deletion, got %v", err)
	}
}

func TestReaderPreservesUserMessagesTasksAndDoesNotMigrateLegacyV4ToV7DBs(t *testing.T) {
	for _, targetVer := range []int64{4, 5, 6, 7} {
		t.Run("v"+string(rune('0'+targetVer)), func(t *testing.T) {
			ctx := context.Background()
			homeDir, lapHome := setupIsolatedEnv(t)
			dbPath := filepath.Join(lapHome, "state.db")

			// Create a real Claude JSONL file and build a schema v4..v7 state.db directly via Goose UpTo(targetVer).
			claudeID := "44444444-5555-6666-7777-888888888888"
			claudePath := filepath.Join(homeDir, ".claude", "projects", "-tmp-legacy", claudeID+".jsonl")
			writeJSONLLines(t, claudePath, []map[string]any{
				{"type": "user", "uuid": "u-1", "sessionId": claudeID, "cwd": "/tmp/legacy", "timestamp": "2026-12-21T12:00:01Z", "message": map[string]any{"role": "user", "content": "Legacy refreshToken audit notes"}},
			})
			rawBytes, _ := os.ReadFile(claudePath)
			rawLen := int64(len(strings.TrimSpace(string(rawBytes))))

			if err := os.MkdirAll(lapHome, 0o700); err != nil {
				t.Fatalf("mkdir lapHome: %v", err)
			}
			sqldb, err := sql.Open("sqlite", "file:"+dbPath)
			if err != nil {
				t.Fatalf("open legacy sqlite: %v", err)
			}
			migFS, err := fs.Sub(spec.MigrationsFS, "v0.1/migrations")
			if err != nil {
				t.Fatalf("sub migrations: %v", err)
			}
			prov, err := goose.NewProvider(goose.DialectSQLite3, sqldb, migFS)
			if err != nil {
				t.Fatalf("goose provider: %v", err)
			}
			if _, err := prov.UpTo(ctx, targetVer); err != nil {
				t.Fatalf("goose up to v%d: %v", targetVer, err)
			}

			// Seed a session, transcript_event, user message, and task in the legacy DB.
			uri := "lap://claude-code/" + claudeID
			if _, err := sqldb.ExecContext(ctx,
				`INSERT INTO sessions(session_uri, driver, ownership, cwd, status, capabilities_json, updated_at) VALUES (?, 'claude-code', 'observed', '/tmp/legacy', 'idle', '{}', 1766300000000)`,
				uri); err != nil {
				t.Fatalf("insert session: %v", err)
			}
			if _, err := sqldb.ExecContext(ctx,
				`INSERT INTO transcript_events(session_uri, turn_id, seq, role, kind, text_snippet, raw_file, raw_offset, raw_len, created_at) VALUES (?, 'u-1', 1, 'user', 'message', 'Legacy refreshToken audit notes', ?, 0, ?, 1766300000000)`,
				uri, claudePath, rawLen); err != nil {
				t.Fatalf("insert event: %v", err)
			}
			if _, err := sqldb.ExecContext(ctx,
				`INSERT INTO messages(id, from_uri, to_uri, body, created_at) VALUES ('msg-preserve-1', 'lap://codex/a', 'lap://claude-code/b', 'keep user message intact', 1766300000000)`); err != nil {
				t.Fatalf("insert message: %v", err)
			}
			if _, err := sqldb.ExecContext(ctx,
				`INSERT INTO tasks(id, team_id, subject, description, status, blocked_by_json, updated_at) VALUES ('task-preserve-1', 'team-1', 'keep task', 'must remain untouched', 'open', '[]', 1766300000000)`); err != nil {
				t.Fatalf("insert task: %v", err)
			}
			_ = sqldb.Close()

			beforeSHA := sha256File(t, dbPath)

			rdr := reader.New(reader.Config{DBPath: dbPath})
			sResp, err := rdr.Search(ctx, reader.SearchRequest{
				V:     reader.ProtocolVersion,
				Query: "refreshToken",
				Limit: 5,
			})
			if err != nil {
				t.Fatalf("search on v%d db: %v", targetVer, err)
			}
			if sResp.DBMode != string(store.ReaderDBModeROCompat) || !sResp.Partial {
				t.Fatalf("expected ro_compat + partial=true on v%d, got mode=%q partial=%v reasons=%v", targetVer, sResp.DBMode, sResp.Partial, sResp.PartialReasons)
			}
			if len(sResp.Hits) != 1 || sResp.Hits[0].SessionURI != uri {
				t.Fatalf("expected v%d hit, got %+v", targetVer, sResp.Hits)
			}

			rResp, err := rdr.Read(ctx, reader.ReadRequest{
				V:          reader.ProtocolVersion,
				SessionURI: uri,
				FromSeq:    1,
				Limit:      5,
			})
			if err != nil {
				t.Fatalf("read on v%d db: %v", targetVer, err)
			}
			if len(rResp.Events) != 1 || !strings.Contains(rResp.Events[0].Text, "Legacy refreshToken") {
				t.Fatalf("unexpected v%d read response: %+v", targetVer, rResp)
			}

			afterSHA := sha256File(t, dbPath)
			if beforeSHA != afterSHA {
				t.Fatalf("v%d state.db was modified! before=%s after=%s", targetVer, beforeSHA, afterSHA)
			}

			verifyDB, err := sql.Open("sqlite", "file:"+dbPath+"?mode=ro")
			if err != nil {
				t.Fatalf("reopen v%d: %v", targetVer, err)
			}
			defer verifyDB.Close()
			var ver int64
			var msgCnt, taskCnt int
			_ = verifyDB.QueryRow(`SELECT MAX(version_id) FROM goose_db_version WHERE is_applied = 1`).Scan(&ver)
			_ = verifyDB.QueryRow(`SELECT COUNT(*) FROM messages WHERE id = 'msg-preserve-1'`).Scan(&msgCnt)
			_ = verifyDB.QueryRow(`SELECT COUNT(*) FROM tasks WHERE id = 'task-preserve-1'`).Scan(&taskCnt)
			if ver != targetVer || msgCnt != 1 || taskCnt != 1 {
				t.Fatalf("v%d integrity violated: ver=%d msgCnt=%d taskCnt=%d", targetVer, ver, msgCnt, taskCnt)
			}
		})
	}
}

func TestReaderHandlesSyncLockBusyAndUnsupportedSchemaVersion(t *testing.T) {
	ctx := context.Background()
	homeDir, lapHome := setupIsolatedEnv(t)
	dbPath := filepath.Join(lapHome, "state.db")

	codexID := "99999999-aaaa-bbbb-cccc-dddddddddddd"
	codexPath := filepath.Join(homeDir, ".codex", "sessions", "2026", "12", "21", "rollout-2026-12-21T10-00-00-"+codexID+".jsonl")
	writeJSONLLines(t, codexPath, []map[string]any{
		{"timestamp": "2026-12-21T10:00:00Z", "type": "session_meta", "payload": map[string]any{"id": codexID, "cwd": "/tmp/lock-repo"}},
		{"timestamp": "2026-12-21T10:00:01Z", "type": "response_item", "payload": map[string]any{"type": "message", "role": "user", "content": []any{map[string]any{"type": "input_text", "text": "Check concurrentLockToken555 handling"}}}},
	})

	// 1. Seed a normal v8 DB, hold sync.lock, and confirm Search does not block and reports sync_lock_busy.
	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	_ = st.Close()

	lock, ok := indexer.TryAcquireSyncLock(lapHome)
	if !ok {
		t.Fatalf("failed to acquire sync.lock")
	}
	defer lock.Release()

	rdr := reader.New(reader.Config{DBPath: dbPath})
	busyResp, err := rdr.Search(ctx, reader.SearchRequest{
		V:     reader.ProtocolVersion,
		Query: "concurrentLockToken555",
		Limit: 5,
	})
	if err != nil {
		t.Fatalf("search while sync.lock held failed: %v", err)
	}
	if !busyResp.Partial {
		t.Fatalf("expected partial=true while sync.lock held")
	}
	foundBusy := false
	for _, r := range busyResp.PartialReasons {
		if r == "sync_lock_busy" {
			foundBusy = true
		}
	}
	if !foundBusy {
		t.Fatalf("expected sync_lock_busy in %v", busyResp.PartialReasons)
	}

	// 2. Corrupt/unknown schema DB falls back cleanly to disk_fallback without modifying the DB file.
	badDB := filepath.Join(t.TempDir(), "future.db")
	if err := os.WriteFile(badDB, []byte("not a valid sqlite database"), 0o600); err != nil {
		t.Fatalf("write bad db: %v", err)
	}
	badBefore := sha256File(t, badDB)
	badRdr := reader.New(reader.Config{DBPath: badDB})
	fbResp, err := badRdr.Search(ctx, reader.SearchRequest{
		V:     reader.ProtocolVersion,
		Query: "concurrentLockToken555",
		Limit: 5,
	})
	if err != nil {
		t.Fatalf("fallback search failed: %v", err)
	}
	if fbResp.DBMode != string(store.ReaderDBModeDiskFallback) || !fbResp.Partial || len(fbResp.Hits) != 1 {
		t.Fatalf("unexpected fallback response: %+v", fbResp)
	}
	if sha256File(t, badDB) != badBefore {
		t.Fatalf("incompatible db file must not be modified")
	}
}
