package reader

import (
	"bufio"
	"encoding/json"
	"errors"
	"io"
	"os"
	"strings"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

type sourceVerifyStatus int

const (
	sourceOK sourceVerifyStatus = iota
	sourceChanged
	sourceUnavailable
)

const maxRawEventReadBytes = 256 * 1024

// verifyEventSource checks that an indexed transcript event's underlying disk file still
// exists, is a regular file, matches the recorded byte range and session identity, and has
// not been overwritten in-place (including same-length overwrite).
// Returns (status, normalizedText, upstreamTruncated).
func verifyEventSource(ev store.TranscriptEvent) (sourceVerifyStatus, string, bool) {
	rawFile := strings.TrimSpace(ev.RawFile)
	if rawFile == "" {
		return sourceOK, ev.TextSnippet, false
	}

	fi, err := os.Stat(rawFile)
	if err != nil {
		if os.IsNotExist(err) {
			return sourceChanged, "", false
		}
		if errors.Is(err, os.ErrPermission) {
			return sourceUnavailable, "", false
		}
		return sourceUnavailable, "", false
	}
	if !fi.Mode().IsRegular() {
		return sourceChanged, "", false
	}

	if ev.RawLen <= 0 {
		return sourceOK, ev.TextSnippet, false
	}
	if ev.RawOffset < 0 || fi.Size() < ev.RawOffset+ev.RawLen {
		return sourceChanged, "", false
	}

	f, err := os.Open(rawFile)
	if err != nil {
		if os.IsNotExist(err) {
			return sourceChanged, "", false
		}
		return sourceUnavailable, "", false
	}
	defer f.Close()

	toRead := ev.RawLen
	rawClipped := false
	if toRead > maxRawEventReadBytes {
		toRead = maxRawEventReadBytes
		rawClipped = true
	}

	buf := make([]byte, toRead)
	n, readErr := f.ReadAt(buf, ev.RawOffset)
	if readErr != nil && !errors.Is(readErr, io.EOF) && n == 0 {
		return sourceUnavailable, "", false
	}
	if int64(n) < toRead {
		return sourceChanged, "", false
	}

	rawLine := strings.TrimSpace(string(buf[:n]))
	if rawLine == "" {
		return sourceChanged, "", false
	}

	// Verify session identity does not contradict the requested session_uri.
	provider, expectedID, ok := parseExactSessionURI(ev.SessionURI)
	if ok && !rawClipped {
		if !verifyRecordOrHeaderSessionID(f, rawLine, provider, expectedID) {
			return sourceChanged, "", false
		}
	}

	normalized := normalizeRawRecordText(rawLine, ev.TextSnippet)
	if !snippetMatchesNormalized(ev.TextSnippet, normalized, rawClipped) {
		return sourceChanged, "", false
	}

	return sourceOK, normalized, rawClipped
}

// verifyRecordOrHeaderSessionID ensures that if session identity metadata is present in the
// JSONL line (Claude) or file header (Codex), it matches expectedID.
func verifyRecordOrHeaderSessionID(f *os.File, rawLine, provider, expectedID string) bool {
	var obj map[string]any
	if err := json.Unmarshal([]byte(rawLine), &obj); err != nil {
		// Record is no longer valid JSON at the indexed offset -> file was rewritten/replaced.
		return false
	}

	switch provider {
	case "claude-code", "claude", "claude-cowork":
		if sid := firstStringField(obj, "sessionId", "session_id"); sid != "" && sid != expectedID {
			return false
		}
	case "codex":
		if headerID := readCodexHeaderSessionID(f); headerID != "" && headerID != expectedID {
			return false
		}
	}
	return true
}

func readCodexHeaderSessionID(f *os.File) string {
	// Read only the first 16 KiB to inspect the Codex session_meta header without scanning the file.
	var hdr [16 * 1024]byte
	n, _ := f.ReadAt(hdr[:], 0)
	if n == 0 {
		return ""
	}
	sc := bufio.NewScanner(strings.NewReader(string(hdr[:n])))
	for i := 0; i < 5 && sc.Scan(); i++ {
		var obj map[string]any
		if json.Unmarshal(sc.Bytes(), &obj) != nil {
			continue
		}
		if t, _ := obj["type"].(string); t != "session_meta" {
			continue
		}
		if payload, ok := obj["payload"].(map[string]any); ok {
			if id := firstStringField(payload, "id", "session_id", "sessionId"); id != "" {
				return id
			}
		}
		if id := firstStringField(obj, "id", "session_id", "sessionId"); id != "" {
			return id
		}
	}
	return ""
}

func firstStringField(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok {
			if s := strings.TrimSpace(v); s != "" {
				return s
			}
		}
	}
	return ""
}

// normalizeRawRecordText extracts readable text from Codex/Claude JSONL records.
func normalizeRawRecordText(rawLine, fallbackSnippet string) string {
	trimmed := strings.TrimSpace(rawLine)
	if !strings.HasPrefix(trimmed, "{") {
		return trimmed
	}
	var obj map[string]any
	if err := json.Unmarshal([]byte(trimmed), &obj); err != nil {
		return trimmed
	}

	// Codex response_item / message content array: payload.content[].text
	if payload, ok := obj["payload"].(map[string]any); ok {
		if parts, ok := payload["content"].([]any); ok {
			if joined := joinTextParts(parts); joined != "" {
				return joined
			}
		}
		if msg, ok := payload["message"].(string); ok && strings.TrimSpace(msg) != "" {
			return strings.TrimSpace(msg)
		}
		if out, ok := payload["output"].(string); ok && strings.TrimSpace(out) != "" {
			return strings.TrimSpace(out)
		}
	}

	// Claude Code message.content (string or array of content blocks)
	if msg, ok := obj["message"].(map[string]any); ok {
		switch content := msg["content"].(type) {
		case string:
			if s := strings.TrimSpace(content); s != "" {
				return s
			}
		case []any:
			if joined := joinTextParts(content); joined != "" {
				return joined
			}
		}
	}

	// Antigravity USER_INPUT / PLANNER_RESPONSE / GENERIC: top-level string content
	if content, ok := obj["content"].(string); ok && strings.TrimSpace(content) != "" {
		// If fallbackSnippet is a PLANNER_RESPONSE tool_call snippet (not a prefix of content),
		// let the tool_calls branch below verify it instead of returning the prose content.
		trimmedContent := strings.TrimSpace(content)
		if fallbackSnippet == "" || snippetMatchesNormalized(fallbackSnippet, trimmedContent, false) {
			return trimmedContent
		}
	}

	// Antigravity PLANNER_RESPONSE tool_calls[].name + args
	if tcs, ok := obj["tool_calls"].([]any); ok && fallbackSnippet != "" {
		for _, item := range tcs {
			tc, ok := item.(map[string]any)
			if !ok {
				continue
			}
			toolName := firstStringField(tc, "name", "tool_name")
			var argText string
			switch a := tc["args"].(type) {
			case map[string]any:
				if b, err := json.Marshal(a); err == nil {
					argText = string(b)
				}
			case string:
				argText = a
			}
			candidate := strings.TrimSpace(toolName + " " + argText)
			if candidate != "" && snippetMatchesNormalized(fallbackSnippet, candidate, false) {
				return candidate
			}
		}
	}

	if t, ok := obj["text"].(string); ok && strings.TrimSpace(t) != "" {
		return strings.TrimSpace(t)
	}
	if fallbackSnippet != "" {
		// Tool-call or structured record whose indexed text_snippet is derived from tool args/name:
		// confirm the snippet's non-empty anchor still appears in either the raw JSON or decoded values.
		anchor := firstAnchorToken(fallbackSnippet)
		if anchor != "" && (strings.Contains(trimmed, anchor) || jsonContainsAnchor(obj, anchor)) {
			return fallbackSnippet
		}
	}
	return trimmed
}

func jsonContainsAnchor(v any, anchor string) bool {
	switch x := v.(type) {
	case string:
		return strings.Contains(x, anchor)
	case []any:
		for _, item := range x {
			if jsonContainsAnchor(item, anchor) {
				return true
			}
		}
	case map[string]any:
		for _, val := range x {
			if jsonContainsAnchor(val, anchor) {
				return true
			}
		}
	}
	return false
}

func joinTextParts(parts []any) string {
	var out []string
	for _, item := range parts {
		m, ok := item.(map[string]any)
		if !ok {
			continue
		}
		if t, ok := m["text"].(string); ok {
			if s := strings.TrimSpace(t); s != "" {
				out = append(out, s)
			}
		}
	}
	return strings.Join(out, "\n")
}

func firstAnchorToken(s string) string {
	s = strings.TrimSpace(s)
	// Stop before the first newline so JSON-escaped multi-line strings match cleanly.
	if nl := strings.IndexAny(s, "\r\n"); nl > 0 {
		s = strings.TrimSpace(s[:nl])
	}
	// Truncate by rune count (never slice mid-UTF-8 rune).
	runes := []rune(s)
	if len(runes) > 32 {
		return string(runes[:32])
	}
	return s
}

func snippetMatchesNormalized(indexedSnippet, diskNormalized string, rawClipped bool) bool {
	idx := strings.TrimSpace(indexedSnippet)
	if idx == "" {
		return true
	}
	disk := strings.TrimSpace(diskNormalized)
	if disk == "" {
		return false
	}
	if idx == disk {
		return true
	}
	// LAP caps text_snippet at 4096 bytes during indexing, so diskNormalized may be longer.
	if strings.HasPrefix(disk, idx) {
		return true
	}
	if rawClipped && strings.HasPrefix(idx, disk) {
		return true
	}
	// Handle minor truncation ellipsis or whitespace differences while catching content replacement.
	trimmedIdx := strings.TrimSuffix(idx, "...")
	if len(trimmedIdx) >= 16 && strings.Contains(disk, trimmedIdx) {
		return true
	}
	return false
}
