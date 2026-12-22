package reader_test

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
	"github.com/OffloopHQ/local-agent-protocol/core-go/pkg/reader"
)

func setupIsolatedEnvWithAntigravity(t *testing.T) (homeDir, lapHome, agyRoot string) {
	t.Helper()
	homeDir, lapHome = setupIsolatedEnv(t)
	agyRoot = filepath.Join(homeDir, ".gemini")
	t.Setenv("LAP_ANTIGRAVITY_HOME", agyRoot)
	t.Setenv("LAP_GEMINI_HOME", filepath.Join(homeDir, "empty-gemini"))
	t.Setenv("LAP_OPENCODE_DATA_DIR", filepath.Join(homeDir, "empty-opencode"))
	return homeDir, lapHome, agyRoot
}

func TestReaderSourceVerifyEliminatesCacheSelfValidationAndDistinguishesTamperRange(t *testing.T) {
	ctx := context.Background()
	_, lapHome, agyRoot := setupIsolatedEnvWithAntigravity(t)
	dbPath := filepath.Join(lapHome, "state.db")

	convID := "agy-tamper-verify-001"
	uri := "lap://antigravity/" + convID
	agyPath := filepath.Join(agyRoot, "antigravity-cli", "brain", convID, ".system_generated", "logs", "transcript.jsonl")

	pad := func(n int, tag string) string {
		unit := "stable diagnostic prefix for " + tag + " check. "
		var b strings.Builder
		for b.Len() < n {
			b.WriteString(unit)
		}
		return b.String()[:n]
	}

	nowISO := time.Now().UTC().Format(time.RFC3339)
	body10 := "HEAD_MARKER_10 " + pad(120, "h10")
	body80 := pad(75, "h80") + " MID_MARKER_80 " + pad(120, "t80")
	body200 := pad(195, "h200") + " MID_MARKER_200 " + pad(200, "t200")
	body1500 := pad(1495, "h1500") + " DEEP_MARKER_1500 " + pad(300, "t1500")
	body6000 := pad(4200, "h6000") + " BEYOND_4K_MARKER_5000 " + pad(1600, "t6000")

	writeJSONLLines(t, agyPath, []map[string]any{
		{"type": "GENERIC", "step_index": 1, "status": "OK", "created_at": nowISO, "content": body10},
		{"type": "GENERIC", "step_index": 2, "status": "OK", "created_at": nowISO, "content": body80},
		{"type": "GENERIC", "step_index": 3, "status": "OK", "created_at": nowISO, "content": body200},
		{"type": "GENERIC", "step_index": 4, "status": "OK", "created_at": nowISO, "content": body1500},
		{"type": "GENERIC", "step_index": 5, "status": "OK", "created_at": nowISO, "content": body6000},
	})
	origBytes, err := os.ReadFile(agyPath)
	if err != nil {
		t.Fatalf("read orig: %v", err)
	}

	rdr := reader.New(reader.Config{DBPath: dbPath})
	initResp, err := rdr.Search(ctx, reader.SearchRequest{
		V:         reader.ProtocolVersion,
		Query:     "MID_MARKER_80",
		Providers: []string{"antigravity"},
		Limit:     5,
	})
	if err != nil || len(initResp.Hits) != 1 {
		t.Fatalf("initial search failed: err=%v resp=%+v", err, initResp)
	}

	// Same-length overwrite inside saved 4096B snippet (byte 10, 80, 200, 1500) MUST return source_changed
	// and MUST NOT return stale hits on Search.
	for _, tc := range []struct {
		name   string
		seq    int
		oldTok string
		newTok string
	}{
		{"byte10_head", 1, "HEAD_MARKER_10", "XXXX_MARKER_10"},
		{"byte80_past_32_runes", 2, "MID_MARKER_80", "XXX_MARKER_80"},
		{"byte200_mid", 3, "MID_MARKER_200", "XXX_MARKER_200"},
		{"byte1500_deep_within_4k", 4, "DEEP_MARKER_1500", "XXXX_MARKER_1500"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutated := strings.Replace(string(origBytes), tc.oldTok, tc.newTok, 1)
			if len(mutated) != len(origBytes) {
				t.Fatalf("same-length setup broken for %s", tc.name)
			}
			if err := os.WriteFile(agyPath, []byte(mutated), 0o600); err != nil {
				t.Fatalf("write mutated: %v", err)
			}
			defer func() { _ = os.WriteFile(agyPath, origBytes, 0o600) }()

			_, readErr := rdr.Read(ctx, reader.ReadRequest{
				V:          reader.ProtocolVersion,
				SessionURI: uri,
				FromSeq:    tc.seq,
				Limit:      1,
				MaxChars:   65536,
			})
			var rErr *reader.Error
			if !errors.As(readErr, &rErr) || rErr.Code != reader.ErrSourceChanged {
				t.Fatalf("%s: expected source_changed, got %v", tc.name, readErr)
			}

			sResp, sErr := rdr.Search(ctx, reader.SearchRequest{
				V:         reader.ProtocolVersion,
				Query:     tc.oldTok,
				Providers: []string{"antigravity"},
				Limit:     5,
			})
			if sErr != nil {
				t.Fatalf("%s: search error: %v", tc.name, sErr)
			}
			if len(sResp.Hits) != 0 {
				t.Fatalf("%s: expected 0 hits for overwritten token, got %+v", tc.name, sResp.Hits)
			}
		})
	}

	// Same-length overwrite strictly OUTSIDE saved 4096B prefix (byte ~5000 of 6000B event):
	// saved prefix remains valid and Read MUST return live disk content (newTok), never stale cached text.
	t.Run("beyond_4096_returns_live_disk_not_stale_cache", func(t *testing.T) {
		mutated := strings.Replace(string(origBytes), "BEYOND_4K_MARKER_5000", "LIVE_DISK_MARKER_5000", 1)
		if err := os.WriteFile(agyPath, []byte(mutated), 0o600); err != nil {
			t.Fatalf("write mutated 6k: %v", err)
		}
		defer func() { _ = os.WriteFile(agyPath, origBytes, 0o600) }()

		readResp, readErr := rdr.Read(ctx, reader.ReadRequest{
			V:          reader.ProtocolVersion,
			SessionURI: uri,
			FromSeq:    5,
			Limit:      1,
			MaxChars:   65536,
		})
		if readErr != nil || len(readResp.Events) != 1 {
			t.Fatalf("expected beyond-4k read to return live disk content, err=%v resp=%+v", readErr, readResp)
		}
		if !strings.Contains(readResp.Events[0].Text, "LIVE_DISK_MARKER_5000") || strings.Contains(readResp.Events[0].Text, "BEYOND_4K_MARKER_5000") {
			t.Fatalf("expected live disk text, got prefix=%q", readResp.Events[0].Text[:200])
		}
	})

	// Empty text_snippet, missing raw_file/raw_len, or TurnID mismatch in DB MUST fail closed with source_changed.
	t.Run("unverifiable_db_rows_fail_closed", func(t *testing.T) {
		sqldb, err := sql.Open("sqlite", "file:"+dbPath)
		if err != nil {
			t.Fatalf("open sqlite: %v", err)
		}
		if _, err := sqldb.Exec(`UPDATE transcript_events SET text_snippet = '' WHERE session_uri = ? AND seq = 1`, uri); err != nil {
			t.Fatalf("clear snippet: %v", err)
		}
		if _, err := sqldb.Exec(`UPDATE transcript_events SET raw_len = 0 WHERE session_uri = ? AND seq = 2`, uri); err != nil {
			t.Fatalf("zero raw_len: %v", err)
		}
		if _, err := sqldb.Exec(`UPDATE transcript_events SET turn_id = 'step-999' WHERE session_uri = ? AND seq = 3`, uri); err != nil {
			t.Fatalf("tamper turn_id: %v", err)
		}
		_ = sqldb.Close()

		for _, seq := range []int{1, 2, 3} {
			_, readErr := rdr.Read(ctx, reader.ReadRequest{
				V:          reader.ProtocolVersion,
				SessionURI: uri,
				FromSeq:    seq,
				Limit:      1,
			})
			var rErr *reader.Error
			if !errors.As(readErr, &rErr) || rErr.Code != reader.ErrSourceChanged {
				t.Fatalf("seq %d: expected source_changed, got %v", seq, readErr)
			}
		}
	})
}

func TestReaderMultiToolCallIntraLineDisambiguationAcrossPageBoundary(t *testing.T) {
	ctx := context.Background()
	homeDir, lapHome, agyRoot := setupIsolatedEnvWithAntigravity(t)
	dbPath := filepath.Join(lapHome, "state.db")

	// Shared prefix > 4200 bytes so even 4096B truncated text_snippets of both edit_file calls are IDENTICAL!
	hugeSharedPrefix := strings.Repeat("/* identical boilerplate header shared by consecutive edits */\n", 70) // ~4410 bytes
	nowISO := time.Now().UTC().Format(time.RFC3339)

	// 1. Antigravity PLANNER_RESPONSE with step_index + prose + 2 edit_file calls sharing >4200B prefix.
	agyID := "agy-multi-edit-4200"
	agyURI := "lap://antigravity/" + agyID
	agyPath := filepath.Join(agyRoot, "antigravity-cli", "brain", agyID, ".system_generated", "logs", "transcript.jsonl")
	writeJSONLLines(t, agyPath, []map[string]any{
		{
			"type": "PLANNER_RESPONSE", "step_index": 3, "created_at": nowISO,
			"content": "Applying two consecutive edits to the same file.",
			"tool_calls": []any{
				map[string]any{"name": "edit_file", "args": map[string]any{
					"Path":        "/repo/auth/refresh.go",
					"Replacement": hugeSharedPrefix + "const EditOneAlpha4200 = 1",
				}},
				map[string]any{"name": "edit_file", "args": map[string]any{
					"Path":        "/repo/auth/refresh.go",
					"Replacement": hugeSharedPrefix + "const EditTwoBeta4200 = 2",
				}},
			},
		},
	})

	// 2. Claude Code assistant line with turn_id/uuid + text + 2 tool_use calls sharing >4200B prefix.
	claudeID := "cccccccc-1111-2222-3333-444444444444"
	claudeURI := "lap://claude-code/" + claudeID
	claudePath := filepath.Join(homeDir, ".claude", "projects", "-tmp-multi", claudeID+".jsonl")
	writeJSONLLines(t, claudePath, []map[string]any{
		{
			"type": "user", "turn_id": "t1", "sessionId": claudeID, "cwd": "/tmp/multi", "timestamp": nowISO,
			"message": map[string]any{"role": "user", "content": "Update refresh.go twice."},
		},
		{
			"type": "assistant", "uuid": "a-multi", "sessionId": claudeID, "cwd": "/tmp/multi", "timestamp": nowISO,
			"message": map[string]any{
				"role": "assistant",
				"content": []any{
					map[string]any{"type": "text", "text": "Running two Claude tool edits."},
					map[string]any{"type": "tool_use", "name": "Edit", "input": map[string]any{"file_path": "/repo/auth/refresh.go", "new_string": hugeSharedPrefix + "ClaudeEditOne4200"}},
					map[string]any{"type": "tool_use", "name": "Edit", "input": map[string]any{"file_path": "/repo/auth/refresh.go", "new_string": hugeSharedPrefix + "ClaudeEditTwo4200"}},
				},
			},
		},
	})

	// 3. Codex rollout with function_call + function_call_output + event_msg.
	codexID := "dddddddd-1111-2222-3333-444444444444"
	codexURI := "lap://codex/" + codexID
	codexPath := filepath.Join(homeDir, ".codex", "sessions", "2026", "12", "22", "rollout-2026-12-22T10-00-00-"+codexID+".jsonl")
	writeJSONLLines(t, codexPath, []map[string]any{
		{"timestamp": nowISO, "type": "session_meta", "payload": map[string]any{"id": codexID, "cwd": "/tmp/multi"}},
		{"timestamp": nowISO, "type": "response_item", "payload": map[string]any{"call_id": "call-1", "type": "function_call", "name": "exec_command", "arguments": `{"cmd":"cat refresh.go"}`}},
		{"timestamp": nowISO, "type": "response_item", "payload": map[string]any{"call_id": "call-1", "type": "function_call_output", "output": "codex output ok"}},
		{"timestamp": nowISO, "type": "event_msg", "payload": map[string]any{"turn_id": "evt-1", "type": "agent_message", "text": "Codex finished refresh.go"}},
	})

	rdr := reader.New(reader.Config{DBPath: dbPath})
	if _, err := rdr.Search(ctx, reader.SearchRequest{V: reader.ProtocolVersion, Query: "refresh.go", Limit: 5}); err != nil {
		t.Fatalf("seed search: %v", err)
	}

	// Paginate right across the middle of Antigravity PLANNER_RESPONSE (page 1: seq 1..2, page 2: seq 3).
	p1, err := rdr.Read(ctx, reader.ReadRequest{V: reader.ProtocolVersion, SessionURI: agyURI, FromSeq: 1, Limit: 2, MaxChars: 65536})
	if err != nil || len(p1.Events) != 2 || p1.NextSeq == nil || *p1.NextSeq != 3 {
		t.Fatalf("agy page 1 mismatch: err=%v resp=%+v", err, p1)
	}
	if p1.Events[0].TurnID != "step-3" || !strings.Contains(p1.Events[1].Text, "EditOneAlpha4200") || strings.Contains(p1.Events[1].Text, "EditTwoBeta4200") {
		t.Fatalf("agy page 1 wrong event: %+v", p1.Events[0].TurnID)
	}

	p2, err := rdr.Read(ctx, reader.ReadRequest{V: reader.ProtocolVersion, SessionURI: agyURI, FromSeq: 3, Limit: 2, MaxChars: 65536})
	if err != nil || len(p2.Events) != 1 || p2.NextSeq != nil {
		t.Fatalf("agy page 2 mismatch: err=%v resp=%+v", err, p2)
	}
	if !strings.Contains(p2.Events[0].Text, "EditTwoBeta4200") || strings.Contains(p2.Events[0].Text, "EditOneAlpha4200") {
		t.Fatalf("agy seq 3 MUST be EditTwoBeta4200 (not mis-replayed EditOne)")
	}

	// Paginate across Claude multi-block assistant line (seq 1=user, seq 2=text, seq 3=Edit1, seq 4=Edit2).
	cp1, err := rdr.Read(ctx, reader.ReadRequest{V: reader.ProtocolVersion, SessionURI: claudeURI, FromSeq: 1, Limit: 3, MaxChars: 65536})
	if err != nil || len(cp1.Events) != 3 || cp1.Events[0].TurnID != "t1" || !strings.Contains(cp1.Events[2].Text, "ClaudeEditOne4200") {
		t.Fatalf("claude page 1 mismatch: err=%v resp=%+v", err, cp1)
	}
	cp2, err := rdr.Read(ctx, reader.ReadRequest{V: reader.ProtocolVersion, SessionURI: claudeURI, FromSeq: 4, Limit: 2, MaxChars: 65536})
	if err != nil || len(cp2.Events) != 1 || !strings.Contains(cp2.Events[0].Text, "ClaudeEditTwo4200") {
		t.Fatalf("claude page 2 mismatch: err=%v resp=%+v", err, cp2)
	}

	// Verify Codex function_call / function_call_output / event_msg all pass strict verification.
	cxResp, err := rdr.Read(ctx, reader.ReadRequest{V: reader.ProtocolVersion, SessionURI: codexURI, FromSeq: 1, Limit: 10, MaxChars: 65536})
	if err != nil || len(cxResp.Events) != 3 || cxResp.Events[2].Text != "Codex finished refresh.go" {
		t.Fatalf("codex read mismatch: err=%v resp=%+v", err, cxResp)
	}

	// Corrupted sibling count in DB (delete one sibling row) MUST fail closed with source_changed instead of guessing.
	sqldb, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := sqldb.Exec(`DELETE FROM transcript_events WHERE session_uri = ? AND seq = 2`, agyURI); err != nil {
		t.Fatalf("delete sibling: %v", err)
	}
	_ = sqldb.Close()

	_, readErr := rdr.Read(ctx, reader.ReadRequest{V: reader.ProtocolVersion, SessionURI: agyURI, FromSeq: 3, Limit: 1, MaxChars: 65536})
	var rErr *reader.Error
	if !errors.As(readErr, &rErr) || rErr.Code != reader.ErrSourceChanged {
		t.Fatalf("expected source_changed when sibling row count mismatches disk line, got %v", readErr)
	}
}

func TestReaderPropagatesSyncFailedAsStructuredPartialReasonWithoutPathLeak(t *testing.T) {
	ctx := context.Background()
	_, lapHome, agyRoot := setupIsolatedEnvWithAntigravity(t)
	dbPath := filepath.Join(lapHome, "state.db")

	st, err := store.Open(ctx, dbPath)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	_ = st.Close()

	agyID := "agy-sync-fail-001"
	agyPath := filepath.Join(agyRoot, "antigravity-cli", "brain", agyID, ".system_generated", "logs", "transcript.jsonl")
	writeJSONLLines(t, agyPath, []map[string]any{
		{"type": "USER_INPUT", "created_at": time.Now().UTC().Format(time.RFC3339), "content": "SyncFailProbeToken"},
	})

	sqldb, err := sql.Open("sqlite", "file:"+dbPath)
	if err != nil {
		t.Fatalf("open sqlite: %v", err)
	}
	if _, err := sqldb.Exec(`CREATE TRIGGER abort_search_sync BEFORE INSERT ON transcript_events BEGIN SELECT RAISE(ABORT, 'disk_full_sim'); END;`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}
	_ = sqldb.Close()

	rdr := reader.New(reader.Config{DBPath: dbPath})
	resp, err := rdr.Search(ctx, reader.SearchRequest{
		V:         reader.ProtocolVersion,
		Query:     "SyncFailProbeToken",
		Providers: []string{"antigravity"},
		Limit:     5,
	})
	if err != nil {
		t.Fatalf("search should degrade gracefully with partial_reasons, got err=%v", err)
	}
	if !resp.Partial {
		t.Fatalf("expected partial=true on sync write failure, got %+v", resp)
	}
	hasSyncFailed := false
	for _, r := range resp.PartialReasons {
		if r == "sync_failed" {
			hasSyncFailed = true
		}
		if strings.Contains(r, "/") || strings.Contains(r, agyID) {
			t.Fatalf("partial_reasons leaked raw path or session ID: %q", r)
		}
	}
	if !hasSyncFailed {
		t.Fatalf("expected sync_failed in partial_reasons, got %v", resp.PartialReasons)
	}
}
