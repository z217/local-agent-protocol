package reader

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/indexer"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/paths"
	"github.com/OffloopHQ/local-agent-protocol/core-go/internal/store"
)

const (
	maxQueryBytes            = 256
	defaultSearchLimit       = 5
	maxSearchLimit           = 20
	defaultMaxHitsPerSession = 1
	maxHitsPerSessionCap     = 3

	defaultReadFromSeq  = 1
	defaultReadLimit    = 10
	maxReadLimit        = 50
	defaultReadMaxChars = 16_000
	minReadMaxChars     = 512
	maxReadMaxChars     = 65_536

	defaultTimeoutMs = 8_000
	minTimeoutMs     = 100
	maxTimeoutMs     = 30_000

	syncSubBudgetThreshold = 1500 * time.Millisecond
)

// Reader provides a narrow, bounded Search/Read interface over LAP's native state.db
// and local provider transcripts without modifying LAP's existing CLI, MCP, or sync behavior.
type Reader struct {
	cfg Config
}

// New constructs a Reader with safe default resource bounds.
func New(cfg Config) *Reader {
	if cfg.DefaultTimeout <= 0 {
		cfg.DefaultTimeout = defaultTimeoutMs * time.Millisecond
	}
	if cfg.MigrationLockTimeout <= 0 {
		cfg.MigrationLockTimeout = time.Second
	}
	if cfg.BusyTimeoutMs <= 0 {
		cfg.BusyTimeoutMs = 1500
	}
	return &Reader{cfg: cfg}
}

func (r *Reader) resolveDBPath() (string, error) {
	if p := strings.TrimSpace(r.cfg.DBPath); p != "" {
		return filepath.Clean(p), nil
	}
	return paths.StateDBPath()
}

func (r *Reader) requestContext(ctx context.Context, deadlineMs int) (context.Context, context.CancelFunc) {
	defaultMs := int(r.cfg.DefaultTimeout.Milliseconds())
	if defaultMs < minTimeoutMs {
		defaultMs = minTimeoutMs
	}
	if defaultMs > maxTimeoutMs {
		defaultMs = maxTimeoutMs
	}
	ms := defaultMs
	if deadlineMs > 0 {
		ms = deadlineMs
	}
	if ms < minTimeoutMs {
		ms = minTimeoutMs
	}
	if ms > maxTimeoutMs {
		ms = maxTimeoutMs
	}
	return context.WithTimeout(ctx, time.Duration(ms)*time.Millisecond)
}

// Search discovers/updates local transcripts on demand (when state.db is compatible and unlocked)
// and returns verified keyword hits deduplicated per session.
func (r *Reader) Search(ctx context.Context, req SearchRequest) (*SearchResponse, error) {
	if req.V != ProtocolVersion {
		return nil, newError(ErrUnsupportedVersion, "unsupported protocol version", false)
	}
	query := strings.TrimSpace(req.Query)
	if query == "" || len(query) > maxQueryBytes || strings.ContainsRune(query, '\x00') {
		return nil, newError(ErrInvalidRequest, "query must be non-empty, <= 256 bytes, and contain no NUL bytes", false)
	}

	providers, err := normalizeProviders(req.Providers)
	if err != nil {
		return nil, err
	}
	limit := clampInt(req.Limit, defaultSearchLimit, 1, maxSearchLimit)
	maxPerSession := clampInt(req.MaxHitsPerSession, defaultMaxHitsPerSession, 1, maxHitsPerSessionCap)

	reqCtx, cancel := r.requestContext(ctx, req.DeadlineMs)
	defer cancel()

	dbPath, pathErr := r.resolveDBPath()
	if pathErr != nil {
		return nil, newError(ErrAllSourcesUnavailable, "failed to resolve LAP state.db path", false)
	}

	var partialReasons []string
	st, dbMode, openErr := store.OpenForReader(reqCtx, dbPath, store.OpenForReaderOpts{
		MigrationLockTimeout: r.cfg.MigrationLockTimeout,
		BusyTimeoutMs:        r.cfg.BusyTimeoutMs,
	})
	if openErr != nil {
		dbMode = store.ReaderDBModeDiskFallback
		if errors.Is(openErr, store.ErrDBLockTimeout) {
			pushUnique(&partialReasons, "db_busy_fallback")
		} else {
			pushUnique(&partialReasons, "db_version_unsupported")
		}
	} else {
		defer st.Close()
	}

	switch dbMode {
	case store.ReaderDBModeRWIndexed:
		r.tryBoundedSync(reqCtx, st, dbPath, &partialReasons)
	case store.ReaderDBModeROCompat:
		pushUnique(&partialReasons, "db_readonly_compat")
	}

	hits := make([]SearchHit, 0, limit)
	perSession := map[string]int{}
	seenKey := map[string]bool{}
	anySourceAccessible := st != nil

	addHit := func(h SearchHit) bool {
		if len(hits) >= limit {
			return false
		}
		if len(providers) > 0 && !containsStr(providers, h.Provider) {
			return false
		}
		if perSession[h.SessionURI] >= maxPerSession {
			return false
		}
		key := hitDedupKey(h.SessionURI, h.Seq)
		if seenKey[key] {
			return false
		}
		seenKey[key] = true
		perSession[h.SessionURI]++
		hits = append(hits, h)
		return true
	}

	if st != nil {
		// 1. Primary FTS5 search
		driverFilter := ""
		if len(providers) == 1 {
			driverFilter = providers[0]
		}
		fetchLimit := limit * 6
		if fetchLimit < 40 {
			fetchLimit = 40
		}
		if len(providers) > 1 {
			fetchLimit = limit * 10
			if fetchLimit < 60 {
				fetchLimit = 60
			}
		}

		ftsHits, ftsErr := st.SearchTranscriptsRich(reqCtx, store.SearchOpts{
			Query:             query,
			Driver:            driverFilter,
			Limit:             fetchLimit,
			MaxHitsPerSession: maxPerSession * 2,
		})
		if ftsErr != nil && reqCtx.Err() != nil {
			return nil, newError(ErrTimeout, "search timed out", true)
		}
		ftsEvents := make([]store.TranscriptEvent, len(ftsHits))
		for i, h := range ftsHits {
			ftsEvents[i] = h.TranscriptEvent
		}
		ftsSiblings := loadSiblingsMap(reqCtx, st, ftsEvents)
		for _, h := range ftsHits {
			if len(hits) >= limit {
				break
			}
			sibs := lookupEventSiblings(ftsSiblings, h.TranscriptEvent)
			status, verifiedText, _ := verifyEventSource(h.TranscriptEvent, sibs)
			switch status {
			case sourceChanged:
				continue
			case sourceUnavailable:
				pushUnique(&partialReasons, "source_unreadable")
				continue
			}
			addHit(buildSearchHit(h, verifiedText, "fts"))
		}

		// 2. Bounded literal substring supplement for CJK / filename / symbol queries when FTS5 under-recalls.
		if len(hits) < limit && reqCtx.Err() == nil && (containsNonASCII(query) || len(hits) == 0) {
			litHits, litErr := st.SearchTranscriptSnippetsLiteral(reqCtx, store.LiteralSearchOpts{
				Needle:            query,
				Drivers:           providers,
				Limit:             limit * 4,
				MaxHitsPerSession: maxPerSession * 2,
				MaxScanRows:       5000,
			})
			if litErr == nil {
				litEvents := make([]store.TranscriptEvent, len(litHits))
				for i, lh := range litHits {
					litEvents[i] = lh.TranscriptEvent
				}
				litSiblings := loadSiblingsMap(reqCtx, st, litEvents)
				for _, lh := range litHits {
					if len(hits) >= limit {
						break
					}
					sibs := lookupEventSiblings(litSiblings, lh.TranscriptEvent)
					status, verifiedText, _ := verifyEventSource(lh.TranscriptEvent, sibs)
					switch status {
					case sourceChanged:
						continue
					case sourceUnavailable:
						pushUnique(&partialReasons, "source_unreadable")
						continue
					}
					via := "snippet_substr"
					if lh.MatchedInFiles {
						via = "file_substr"
					}
					addHit(buildSearchHit(lh.SearchHit, verifiedText, via))
				}
			}
		}
	}

	// 3. Disk fallback when DB is unavailable/incompatible, or read-only compat DB missed recent disk changes.
	if (st == nil || (dbMode == store.ReaderDBModeROCompat && len(hits) < limit)) && reqCtx.Err() == nil {
		if hasAnyReadableProviderDir(providers) {
			anySourceAccessible = true
			fbDriver := ""
			if len(providers) == 1 {
				fbDriver = providers[0]
			}
			fbHits, _, fbErr := indexer.FallbackSearchTranscripts(reqCtx, store.SearchOpts{
				Query:             query,
				Driver:            fbDriver,
				Limit:             limit * 4,
				MaxHitsPerSession: maxPerSession,
			})
			if fbErr == nil {
				for _, h := range fbHits {
					if len(hits) >= limit {
						break
					}
					addHit(buildSearchHit(h, strings.TrimSpace(h.TextSnippet), "disk_fallback"))
				}
			}
		}
	}

	if reqCtx.Err() != nil && len(hits) == 0 {
		return nil, newError(ErrTimeout, "search exceeded deadline", true)
	}
	if !anySourceAccessible && len(hits) == 0 {
		return nil, newError(ErrAllSourcesUnavailable, "neither state.db nor native provider directories are accessible", true)
	}
	if partialReasons == nil {
		partialReasons = []string{}
	}

	return &SearchResponse{
		V:              ProtocolVersion,
		Ok:             true,
		Partial:        len(partialReasons) > 0,
		PartialReasons: partialReasons,
		ScopeNotice:    ScopeNoticeAllLocal,
		Backend:        BackendBundledRelayTools,
		DBMode:         string(dbMode),
		Hits:           hits,
	}, nil
}

// Read fetches a seq-ordered, char-bounded page for an exact session URI after verifying
// that the underlying transcript file has not been removed or modified in place.
func (r *Reader) Read(ctx context.Context, req ReadRequest) (*ReadResponse, error) {
	if req.V != ProtocolVersion {
		return nil, newError(ErrUnsupportedVersion, "unsupported protocol version", false)
	}
	provider, sessionID, ok := parseExactSessionURI(req.SessionURI)
	if !ok {
		return nil, newError(ErrInvalidRequest, "session_uri must be an exact lap://<provider>/<id> URI", false)
	}
	canonicalURI := "lap://" + provider + "/" + sessionID

	fromSeq := req.FromSeq
	if fromSeq == 0 {
		fromSeq = defaultReadFromSeq
	}
	if fromSeq < 0 {
		return nil, newError(ErrInvalidRequest, "from_seq must be >= 1", false)
	}
	limit := clampInt(req.Limit, defaultReadLimit, 1, maxReadLimit)
	maxChars := clampInt(req.MaxChars, defaultReadMaxChars, minReadMaxChars, maxReadMaxChars)

	reqCtx, cancel := r.requestContext(ctx, req.DeadlineMs)
	defer cancel()

	dbPath, pathErr := r.resolveDBPath()
	if pathErr != nil {
		return nil, newError(ErrAllSourcesUnavailable, "failed to resolve LAP state.db path", false)
	}

	var partialReasons []string
	st, dbMode, openErr := store.OpenForReader(reqCtx, dbPath, store.OpenForReaderOpts{
		MigrationLockTimeout: r.cfg.MigrationLockTimeout,
		BusyTimeoutMs:        r.cfg.BusyTimeoutMs,
	})
	if openErr != nil {
		dbMode = store.ReaderDBModeDiskFallback
		if errors.Is(openErr, store.ErrDBLockTimeout) {
			pushUnique(&partialReasons, "db_busy_fallback")
		} else {
			pushUnique(&partialReasons, "db_version_unsupported")
		}
	} else {
		defer st.Close()
	}

	if dbMode == store.ReaderDBModeROCompat {
		pushUnique(&partialReasons, "db_readonly_compat")
	}

	var (
		rawEvents []store.TranscriptEvent
		hasMore   bool
		maxSeq    int
	)

	loadedFromDB := false
	if st != nil {
		sess, gErr := st.GetSessionExact(reqCtx, canonicalURI)
		if gErr == nil && sess != nil {
			evs, more, totalMax, lErr := st.ListTranscriptEventsPage(reqCtx, canonicalURI, fromSeq, limit)
			if lErr != nil {
				if reqCtx.Err() != nil {
					return nil, newError(ErrTimeout, "read timed out", true)
				}
				return nil, newError(ErrInternalError, "failed reading transcript events", false)
			}
			if len(evs) > 0 || totalMax > 0 {
				rawEvents = evs
				hasMore = more
				maxSeq = totalMax
				loadedFromDB = true
			}
		} else if gErr != nil && !errors.Is(gErr, sql.ErrNoRows) {
			if reqCtx.Err() != nil {
				return nil, newError(ErrTimeout, "read timed out", true)
			}
		}
	}

	var pageSiblings map[sessionLineKey][]store.TranscriptLineSibling
	if loadedFromDB {
		pageSiblings = loadSiblingsMap(reqCtx, st, rawEvents)
	} else {
		diskEvs, diskErr := loadExactSessionFromDisk(reqCtx, provider, canonicalURI, sessionID)
		if diskErr != nil {
			return nil, diskErr
		}
		if len(diskEvs) == 0 {
			return nil, newError(ErrSessionNotFound, "requested session was not found", false)
		}
		pageSiblings = buildInMemorySiblingsMap(diskEvs)
		maxSeq = diskEvs[len(diskEvs)-1].Seq
		for _, ev := range diskEvs {
			if ev.Seq < fromSeq {
				continue
			}
			if len(rawEvents) >= limit {
				hasMore = true
				break
			}
			rawEvents = append(rawEvents, ev)
		}
	}

	events := make([]ReadEvent, 0, len(rawEvents))
	remainingChars := maxChars
	stoppedBeforeRemaining := false

	for idx, rawEv := range rawEvents {
		sibs := lookupEventSiblings(pageSiblings, rawEv)
		status, verifiedText, rawClipped := verifyEventSource(rawEv, sibs)
		switch status {
		case sourceChanged:
			return nil, newError(ErrSourceChanged, "underlying transcript file was removed or modified; please search again", false)
		case sourceUnavailable:
			return nil, newError(ErrSourceUnavailable, "underlying transcript file is temporarily unreadable", true)
		}

		runeCount := utf8.RuneCountInString(verifiedText)
		truncated := rawClipped
		text := verifiedText

		if runeCount > remainingChars {
			pushUnique(&partialReasons, "output_truncated")
			if len(events) == 0 {
				text = clipRunes(verifiedText, remainingChars)
				truncated = true
			} else {
				stoppedBeforeRemaining = true
				break
			}
		} else {
			remainingChars -= runeCount
			if rawClipped {
				pushUnique(&partialReasons, "output_truncated")
			}
		}

		role := rawEv.Role
		if role == "" {
			role = "message"
		}
		kind := rawEv.Kind
		if kind == "" {
			kind = "message"
		}

		events = append(events, ReadEvent{
			Seq:         rawEv.Seq,
			TurnID:      rawEv.TurnID,
			Role:        role,
			Kind:        kind,
			ToolName:    rawEv.ToolName,
			Text:        text,
			Truncated:   truncated,
			CreatedAtMs: rawEv.CreatedAt,
		})

		if truncated || len(events) >= limit {
			if idx+1 < len(rawEvents) {
				stoppedBeforeRemaining = true
			}
			break
		}
	}

	var nextSeq *int
	if len(events) > 0 {
		lastSeq := events[len(events)-1].Seq
		if hasMore || stoppedBeforeRemaining || (maxSeq > 0 && lastSeq < maxSeq) {
			next := lastSeq + 1
			nextSeq = &next
		}
	}

	if partialReasons == nil {
		partialReasons = []string{}
	}

	return &ReadResponse{
		V:              ProtocolVersion,
		Ok:             true,
		Partial:        len(partialReasons) > 0,
		PartialReasons: partialReasons,
		SessionURI:     canonicalURI,
		Provider:       provider,
		Backend:        BackendBundledRelayTools,
		DBMode:         string(dbMode),
		Events:         events,
		NextSeq:        nextSeq,
	}, nil
}

func (r *Reader) tryBoundedSync(ctx context.Context, st *store.Store, dbPath string, partialReasons *[]string) {
	lock, acquired := indexer.TryAcquireSyncLock(filepath.Dir(dbPath))
	if !acquired {
		pushUnique(partialReasons, "sync_lock_busy")
		return
	}
	defer lock.Release()

	syncCtx := ctx
	var syncCancel context.CancelFunc
	if dl, ok := ctx.Deadline(); ok {
		remaining := time.Until(dl)
		if remaining > syncSubBudgetThreshold {
			syncCtx, syncCancel = context.WithTimeout(ctx, time.Duration(float64(remaining)*0.6))
			defer syncCancel()
		}
	}

	syncRep, syncErr := indexer.SyncAll(syncCtx, st, indexer.SyncOptions{
		IncludeCloud: false,
	})
	if syncErr != nil && errors.Is(syncErr, context.DeadlineExceeded) && ctx.Err() == nil {
		pushUnique(partialReasons, "sync_budget_exceeded")
	} else if syncErr != nil || (syncRep != nil && len(syncRep.Warnings) > 0) {
		pushUnique(partialReasons, "sync_failed")
	}
}

type sessionLineKey struct {
	sessionURI string
	rawFile    string
	rawOffset  int64
}

func loadSiblingsMap(ctx context.Context, st *store.Store, events []store.TranscriptEvent) map[sessionLineKey][]store.TranscriptLineSibling {
	out := make(map[sessionLineKey][]store.TranscriptLineSibling)
	if st == nil || len(events) == 0 {
		return out
	}
	bySession := make(map[string][]int64)
	for _, ev := range events {
		if strings.TrimSpace(ev.RawFile) == "" || ev.RawOffset < 0 || ev.RawLen <= 0 {
			continue
		}
		bySession[ev.SessionURI] = append(bySession[ev.SessionURI], ev.RawOffset)
	}
	for uri, offsets := range bySession {
		sibMap, err := st.ListTranscriptLineSiblings(ctx, uri, offsets)
		if err != nil {
			continue
		}
		for k, v := range sibMap {
			out[sessionLineKey{sessionURI: uri, rawFile: k.RawFile, rawOffset: k.RawOffset}] = v
		}
	}
	return out
}

func buildInMemorySiblingsMap(events []store.TranscriptEvent) map[sessionLineKey][]store.TranscriptLineSibling {
	out := make(map[sessionLineKey][]store.TranscriptLineSibling)
	for _, ev := range events {
		rf := strings.TrimSpace(ev.RawFile)
		if rf == "" || ev.RawOffset < 0 || ev.RawLen <= 0 {
			continue
		}
		key := sessionLineKey{sessionURI: ev.SessionURI, rawFile: rf, rawOffset: ev.RawOffset}
		out[key] = append(out[key], store.TranscriptLineSibling{
			ID:        ev.ID,
			Seq:       ev.Seq,
			Role:      ev.Role,
			Kind:      ev.Kind,
			ToolName:  ev.ToolName,
			RawFile:   rf,
			RawOffset: ev.RawOffset,
			RawLen:    ev.RawLen,
		})
	}
	return out
}

func lookupEventSiblings(m map[sessionLineKey][]store.TranscriptLineSibling, ev store.TranscriptEvent) []store.TranscriptLineSibling {
	if len(m) == 0 {
		return nil
	}
	return m[sessionLineKey{
		sessionURI: ev.SessionURI,
		rawFile:    strings.TrimSpace(ev.RawFile),
		rawOffset:  ev.RawOffset,
	}]
}

func loadExactSessionFromDisk(ctx context.Context, provider, canonicalURI, sessionID string) ([]store.TranscriptEvent, error) {
	var filePath string
	switch provider {
	case "codex":
		filePath = indexer.ResolveCodexRolloutPath(canonicalURI)
	case "claude-code", "claude", "claude-cowork":
		drv := provider
		if drv == "claude" {
			drv = "claude-code"
		}
		filePath = indexer.ResolveClaudeTranscriptPath(drv, canonicalURI)
	default:
		return nil, newError(ErrSessionNotFound, "requested session was not found", false)
	}
	if filePath == "" {
		return nil, newError(ErrSessionNotFound, "requested session was not found", false)
	}
	fi, err := os.Stat(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, newError(ErrSessionNotFound, "requested session was not found", false)
		}
		return nil, newError(ErrSourceUnavailable, "underlying transcript file is temporarily unreadable", true)
	}
	if !fi.Mode().IsRegular() {
		return nil, newError(ErrSourceChanged, "underlying transcript path is not a regular file", false)
	}

	sess := &store.Session{
		SessionURI: canonicalURI,
		Driver:     provider,
	}
	evs, loadErr := indexer.LoadTranscriptEventsFromDisk(ctx, nil, sess)
	if loadErr != nil {
		if errors.Is(loadErr, os.ErrPermission) {
			return nil, newError(ErrSourceUnavailable, "underlying transcript file is temporarily unreadable", true)
		}
		return nil, newError(ErrInternalError, "failed to load transcript from disk", false)
	}
	return evs, nil
}

func buildSearchHit(h store.SearchHit, verifiedText, matchedVia string) SearchHit {
	provider := strings.ToLower(strings.TrimSpace(h.Driver))
	if provider == "" {
		if p, _, ok := parseExactSessionURI(h.SessionURI); ok {
			provider = p
		} else {
			provider = "unknown"
		}
	}
	role := h.Role
	if role == "" {
		role = "message"
	}
	snippet := verifiedText
	if len(snippet) > 512 {
		snippet = clipRunes(snippet, 512)
	}
	mentioned, modified := classifyFiles(h.ToolName, h.Kind, h.FilesTouched)
	return SearchHit{
		SessionURI:     h.SessionURI,
		Provider:       provider,
		Title:          h.Title,
		Cwd:            h.Cwd,
		UpdatedAtMs:    h.CreatedAt,
		Seq:            h.Seq,
		Role:           role,
		Snippet:        snippet,
		MatchedVia:     matchedVia,
		FilesMentioned: mentioned,
		FilesModified:  modified,
	}
}

func normalizeProviders(raw []string) ([]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		p := strings.ToLower(strings.TrimSpace(item))
		if p == "" || len(p) > 32 || !isValidProviderName(p) {
			return nil, newError(ErrInvalidRequest, "invalid provider filter", false)
		}
		if !containsStr(out, p) {
			out = append(out, p)
		}
	}
	return out, nil
}

func isValidProviderName(s string) bool {
	for i := 0; i < len(s); i++ {
		b := s[i]
		if !((b >= 'a' && b <= 'z') || (b >= '0' && b <= '9') || b == '-' || b == '_') {
			return false
		}
	}
	return true
}

func parseExactSessionURI(uri string) (provider, id string, ok bool) {
	u := strings.TrimSpace(uri)
	if !strings.HasPrefix(u, "lap://") {
		return "", "", false
	}
	rest := strings.TrimPrefix(u, "lap://")
	p, sessionID, found := strings.Cut(rest, "/")
	if !found || p == "" || len(p) > 32 || !isValidProviderName(p) {
		return "", "", false
	}
	if sessionID == "" || len(sessionID) > 256 || strings.ContainsAny(sessionID, "/\\ \t\r\n") || strings.Contains(sessionID, "..") {
		return "", "", false
	}
	for i := 0; i < len(sessionID); i++ {
		if sessionID[i] < 0x20 || sessionID[i] == 0x7f {
			return "", "", false
		}
	}
	return p, sessionID, true
}

func hasAnyReadableProviderDir(providers []string) bool {
	check := func(dir string) bool {
		if dir == "" {
			return false
		}
		fi, err := os.Stat(dir)
		return err == nil && fi.IsDir()
	}
	wants := func(name string) bool {
		return len(providers) == 0 || containsStr(providers, name)
	}
	if wants("codex") && check(filepath.Join(indexer.CodexHome(), "sessions")) {
		return true
	}
	if wants("claude-code") && check(filepath.Join(indexer.ClaudeHome(), "projects")) {
		return true
	}
	return false
}

func clipRunes(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	n := 0
	for i := range s {
		if n == maxRunes {
			return s[:i]
		}
		n++
	}
	return s
}

func clampInt(val, def, minVal, maxVal int) int {
	if val <= 0 {
		val = def
	}
	if val < minVal {
		return minVal
	}
	if val > maxVal {
		return maxVal
	}
	return val
}

func containsStr(list []string, target string) bool {
	for _, s := range list {
		if s == target {
			return true
		}
	}
	return false
}

func pushUnique(list *[]string, item string) {
	if !containsStr(*list, item) {
		*list = append(*list, item)
	}
}

func hitDedupKey(uri string, seq int) string {
	return uri + "#" + strconv.Itoa(seq)
}
