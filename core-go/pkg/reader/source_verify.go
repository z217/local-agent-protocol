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

// maxRawEventReadBytes bounds a single JSONL record read during verification.
// Records larger than this ceiling cannot be parsed intact and fail closed
// instead of silently trusting cached snippets.
const maxRawEventReadBytes = 1024 * 1024

// minPrefixVerifyBytes is the minimum indexed snippet byte length allowed to
// validate as a truncation prefix of a strictly longer disk event.
const minPrefixVerifyBytes = 64

// verifyEventSource checks that an indexed transcript event's underlying disk file still
// exists, is a regular file, matches the recorded byte range, session identity, exact
// intra-line ordinal (for multi-event JSONL lines), event role/kind/tool/turnID, and
// indexed snippet prefix. It NEVER falls back to returning ev.TextSnippet as verified
// disk content.
func verifyEventSource(ev store.TranscriptEvent, siblings []store.TranscriptLineSibling) (sourceVerifyStatus, string, bool) {
	provider, expectedID, ok := parseExactSessionURI(ev.SessionURI)
	if !ok {
		return sourceChanged, "", false
	}

	rawFile := strings.TrimSpace(ev.RawFile)
	if rawFile == "" || ev.RawOffset < 0 || ev.RawLen <= 0 {
		return sourceChanged, "", false
	}

	fi, err := os.Stat(rawFile)
	if err != nil {
		if os.IsNotExist(err) {
			return sourceChanged, "", false
		}
		return sourceUnavailable, "", false
	}
	if !fi.Mode().IsRegular() {
		return sourceChanged, "", false
	}
	if fi.Size() < ev.RawOffset+ev.RawLen {
		return sourceChanged, "", false
	}
	if ev.RawLen > maxRawEventReadBytes {
		return sourceUnavailable, "", false
	}

	f, err := os.Open(rawFile)
	if err != nil {
		if os.IsNotExist(err) {
			return sourceChanged, "", false
		}
		return sourceUnavailable, "", false
	}
	defer f.Close()

	buf := make([]byte, ev.RawLen)
	n, readErr := f.ReadAt(buf, ev.RawOffset)
	if readErr != nil && !errors.Is(readErr, io.EOF) && n == 0 {
		return sourceUnavailable, "", false
	}
	if int64(n) < ev.RawLen {
		return sourceChanged, "", false
	}

	rawLine := strings.TrimSpace(string(buf[:n]))
	if rawLine == "" {
		return sourceChanged, "", false
	}

	// Verify session identity does not contradict the requested session_uri.
	if !verifyRecordOrHeaderSessionID(f, rawLine, provider, expectedID) {
		return sourceChanged, "", false
	}

	// Re-parse the raw JSONL line using exact provider extraction rules.
	diskEvents, parseErr := parseDiskLineEvents(provider, []byte(rawLine))
	if parseErr != nil || len(diskEvents) == 0 {
		return sourceChanged, "", false
	}

	var matched parsedDiskLineEvent
	if len(siblings) > 0 {
		if len(siblings) != len(diskEvents) {
			return sourceChanged, "", false
		}
		pos := findSiblingOrdinal(ev, siblings)
		if pos < 0 || pos >= len(diskEvents) {
			return sourceChanged, "", false
		}
		matched = diskEvents[pos]
	} else {
		// Without sibling ordering metadata, only a 1:1 single-event line can be
		// mapped unambiguously. Refuse multi-event lines rather than guessing.
		if len(diskEvents) != 1 {
			return sourceChanged, "", false
		}
		matched = diskEvents[0]
	}

	if ev.Role != "" && matched.Role != "" && ev.Role != matched.Role {
		return sourceChanged, "", false
	}
	if ev.Kind != "" && matched.Kind != "" && ev.Kind != matched.Kind {
		return sourceChanged, "", false
	}
	if ev.ToolName != "" && ev.ToolName != matched.ToolName {
		return sourceChanged, "", false
	}
	if ev.TurnID != "" && matched.TurnID != "" && ev.TurnID != matched.TurnID {
		return sourceChanged, "", false
	}

	if !strictSnippetMatchesDisk(ev.TextSnippet, matched.Text) {
		return sourceChanged, "", false
	}

	return sourceOK, matched.Text, false
}

func findSiblingOrdinal(ev store.TranscriptEvent, siblings []store.TranscriptLineSibling) int {
	for i, sib := range siblings {
		if ev.ID > 0 && sib.ID > 0 {
			if sib.ID == ev.ID && sib.Seq == ev.Seq {
				return i
			}
			continue
		}
		if sib.Seq == ev.Seq {
			return i
		}
	}
	return -1
}

// strictSnippetMatchesDisk compares the indexed snippet strictly against the
// freshly extracted disk event text:
//   - An empty indexed snippet only matches an empty disk event (never bypasses
//     non-empty disk content).
//   - An exact match always passes.
//   - A truncated prefix passes only when it matches the indexer's UTF-8 safe
//     truncation prefix of a strictly longer disk event (either full 4096B cap
//     or an explicit prefix of length >= minPrefixVerifyBytes).
func strictSnippetMatchesDisk(indexedSnippet, diskFullText string) bool {
	idx := strings.TrimSpace(indexedSnippet)
	disk := strings.TrimSpace(diskFullText)

	if idx == "" {
		return disk == ""
	}
	if disk == "" {
		return false
	}
	if idx == disk {
		return true
	}
	if len(disk) > len(idx) {
		if idx == truncateSnippetUTF8(disk, 4096) {
			return true
		}
		if len(idx) >= minPrefixVerifyBytes && idx == truncateSnippetUTF8(disk, len(idx)) {
			return true
		}
	}
	return false
}

// verifyRecordOrHeaderSessionID ensures that if session identity metadata is present in the
// JSONL line (Claude) or file header (Codex), it matches expectedID.
func verifyRecordOrHeaderSessionID(f *os.File, rawLine, provider, expectedID string) bool {
	var obj map[string]any
	if err := json.Unmarshal([]byte(rawLine), &obj); err != nil {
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
