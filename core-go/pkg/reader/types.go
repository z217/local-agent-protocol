package reader

import (
	"fmt"
	"time"
)

const (
	// ProtocolVersion is the versioned JSON contract identifier shared with Offloop.
	ProtocolVersion = 1

	// ScopeNoticeAllLocal explicitly warns callers that minimal/Stage-2 results do not
	// exclude Relay-managed local sessions.
	ScopeNoticeAllLocal = "includes_all_local_sessions_including_relay_managed"

	BackendBundledRelayTools = "bundled_relay_tools"
)

type ErrorCode string

const (
	ErrInvalidRequest        ErrorCode = "invalid_request"
	ErrUnsupportedVersion    ErrorCode = "unsupported_version"
	ErrSessionNotFound       ErrorCode = "session_not_found"
	ErrSourceChanged         ErrorCode = "source_changed"
	ErrSourceUnavailable     ErrorCode = "source_unavailable"
	ErrAllSourcesUnavailable ErrorCode = "all_sources_unavailable"
	ErrDBBusy                ErrorCode = "db_busy"
	ErrTimeout               ErrorCode = "timeout"
	ErrInternalError         ErrorCode = "internal_error"
)

// Error is a typed, machine-readable domain error returned by Reader operations.
type Error struct {
	Code      ErrorCode `json:"code"`
	Message   string    `json:"message"`
	Retryable bool      `json:"retryable"`
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

func newError(code ErrorCode, msg string, retryable bool) *Error {
	return &Error{Code: code, Message: msg, Retryable: retryable}
}

// Config configures a Reader instance. Paths are never accepted from untrusted requests.
type Config struct {
	// DBPath overrides the default LAP state.db path (~/.agents/lap/state.db or $LAP_HOME/state.db).
	DBPath string
	// DefaultTimeout is applied when a request omits deadline_ms (default 8s).
	DefaultTimeout time.Duration
	// MigrationLockTimeout caps waiting for state.db-migrate.lock (default 1s).
	MigrationLockTimeout time.Duration
	// BusyTimeoutMs caps SQLite busy_timeout pragma (default 1500ms).
	BusyTimeoutMs int
}

type SearchRequest struct {
	V                 int      `json:"v"`
	Query             string   `json:"query"`
	Providers         []string `json:"providers,omitempty"`
	Limit             int      `json:"limit,omitempty"`
	MaxHitsPerSession int      `json:"max_hits_per_session,omitempty"`
	DeadlineMs        int      `json:"deadline_ms,omitempty"`
}

type SearchHit struct {
	SessionURI     string   `json:"session_uri"`
	Provider       string   `json:"provider"`
	Title          string   `json:"title,omitempty"`
	Cwd            string   `json:"cwd,omitempty"`
	UpdatedAtMs    int64    `json:"updated_at_ms,omitempty"`
	Seq            int      `json:"seq"`
	Role           string   `json:"role"`
	Snippet        string   `json:"snippet"`
	MatchedVia     string   `json:"matched_via"`
	FilesMentioned []string `json:"files_mentioned,omitempty"`
	FilesModified  []string `json:"files_modified,omitempty"`
}

type SearchResponse struct {
	V              int         `json:"v"`
	Ok             bool        `json:"ok"`
	Partial        bool        `json:"partial"`
	PartialReasons []string    `json:"partial_reasons"`
	ScopeNotice    string      `json:"scope_notice"`
	Backend        string      `json:"backend"`
	DBMode         string      `json:"db_mode"`
	Hits           []SearchHit `json:"hits"`
}

type ReadRequest struct {
	V          int    `json:"v"`
	SessionURI string `json:"session_uri"`
	FromSeq    int    `json:"from_seq,omitempty"`
	Limit      int    `json:"limit,omitempty"`
	MaxChars   int    `json:"max_chars,omitempty"`
	DeadlineMs int    `json:"deadline_ms,omitempty"`
}

type ReadEvent struct {
	Seq         int    `json:"seq"`
	TurnID      string `json:"turn_id,omitempty"`
	Role        string `json:"role"`
	Kind        string `json:"kind"`
	ToolName    string `json:"tool_name,omitempty"`
	Text        string `json:"text"`
	Truncated   bool   `json:"truncated"`
	CreatedAtMs int64  `json:"created_at_ms,omitempty"`
}

type ReadResponse struct {
	V              int         `json:"v"`
	Ok             bool        `json:"ok"`
	Partial        bool        `json:"partial"`
	PartialReasons []string    `json:"partial_reasons"`
	SessionURI     string      `json:"session_uri"`
	Provider       string      `json:"provider"`
	Backend        string      `json:"backend"`
	DBMode         string      `json:"db_mode"`
	Events         []ReadEvent `json:"events"`
	NextSeq        *int        `json:"next_seq"`
}
