package minimax

import (
	"cmp"
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/tidwall/gjson"

	"go.kenn.io/agentsview/internal/money"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/stringutil"
	"go.kenn.io/agentsview/internal/usagefacts"
)

// The producer's own tables. The store carries no format marker, so the
// provider identifies a MiniMax store by this table and column shape and
// rejects any store that does not match it.
const (
	miniMaxSessionsTable = "local_runtime_sessions"
	miniMaxMessagesTable = "local_runtime_message_rows"
	miniMaxUsageTable    = "local_runtime_token_usage"
)

// miniMaxStoreSchema is the one definition of the producer columns the parser
// reads. Store verification checks these names, and the SELECT statements use
// these expressions in the same order their scanners read them.
type miniMaxColumn struct {
	name string
	expr string
}

type miniMaxTableSchema struct {
	name    string
	columns []miniMaxColumn
}

var miniMaxStoreSchema = []miniMaxTableSchema{
	{
		name: miniMaxSessionsTable,
		columns: []miniMaxColumn{
			{"session_id", "session_id"},
			{"title", "COALESCE(title, '')"},
			{"session_type", "COALESCE(session_type, '')"},
			{"workspace_dir", "COALESCE(workspace_dir, '')"},
			{"is_default_workspace", "COALESCE(is_default_workspace, 0)"},
			{"parent_session_id", "COALESCE(parent_session_id, '')"},
			{"created_at_ms", "COALESCE(created_at_ms, 0)"},
			{"updated_at_ms", "COALESCE(updated_at_ms, 0)"},
			{"visibility", "COALESCE(visibility, '')"},
			{"archived", "COALESCE(archived, 0)"},
			{"extra_data_json", "COALESCE(extra_data_json, '{}')"},
		},
	},
	{
		name: miniMaxMessagesTable,
		columns: []miniMaxColumn{
			{"id", "id"},
			{"session_id", "session_id"},
			{"msg_id", "COALESCE(msg_id, '')"},
			{"role", "COALESCE(role, '')"},
			{"turn_id", "COALESCE(turn_id, '')"},
			{"created_at_ms", "COALESCE(created_at_ms, 0)"},
			{"data_json", "COALESCE(data_json, '')"},
			{"source", "COALESCE(source, '')"},
		},
	},
	{
		name: miniMaxUsageTable,
		columns: []miniMaxColumn{
			{"id", "id"},
			{"session_id", "session_id"},
			{"turn_id", "COALESCE(turn_id, '')"},
			{"model", "COALESCE(model, '')"},
			{"ts", "COALESCE(ts, 0)"},
			{"input_tokens", "COALESCE(input_tokens, 0)"},
			{"output_tokens", "COALESCE(output_tokens, 0)"},
			{"reasoning_tokens", "COALESCE(reasoning_tokens, 0)"},
			{"cache_read_tokens", "COALESCE(cache_read_tokens, 0)"},
			{"cache_write_tokens", "COALESCE(cache_write_tokens, 0)"},
			{"cost_usd", "cost_usd"},
		},
	},
}

func miniMaxSelectSQL(table miniMaxTableSchema) string {
	exprs := make([]string, len(table.columns))
	for i, column := range table.columns {
		exprs[i] = column.expr
	}
	return "SELECT " + strings.Join(exprs, ",\n\t") + "\n\tFROM " + table.name
}

var (
	miniMaxSessionSelect = miniMaxSelectSQL(miniMaxStoreSchema[0])
	miniMaxMessageSelect = miniMaxSelectSQL(miniMaxStoreSchema[1])
	miniMaxUsageSelect   = miniMaxSelectSQL(miniMaxStoreSchema[2])
)

// tool_call_status values the producer writes for every tool call.
const (
	miniMaxToolCallPending   = 1
	miniMaxToolCallCompleted = 2
	miniMaxToolCallFailed    = 3
)

// miniMaxInternalSources lists the producer's row channels that carry
// internal lifecycle events instead of transcript turns. The producer
// writes them without a role, and the parser drops them by source so the
// source column decides, not only the role.
var miniMaxInternalSources = map[string]bool{
	"subagent-lifecycle": true,
}

type miniMaxSessionRow struct {
	sessionID        string
	title            string
	sessionType      string
	workspaceDir     string
	defaultWorkspace bool
	parentSessionID  string
	createdAtMs      int64
	updatedAtMs      int64
	visibility       string
	archived         bool
	extraJSON        string
}

type miniMaxMessageRow struct {
	id          int64
	sessionID   string
	msgID       string
	role        string
	turnID      string
	createdAtMs int64
	dataJSON    string
	source      string
}

type miniMaxUsageRow struct {
	id              int64
	sessionID       string
	turnID          string
	model           string
	ts              int64
	inputTokens     int64
	outputTokens    int64
	reasoningTokens int64
	cacheRead       int64
	cacheWrite      int64
	costUSD         sql.NullFloat64
}

func scanMiniMaxSessionRow(scanner interface{ Scan(...any) error }) (miniMaxSessionRow, error) {
	var row miniMaxSessionRow
	var archived int
	err := scanner.Scan(
		&row.sessionID, &row.title, &row.sessionType, &row.workspaceDir,
		&row.defaultWorkspace, &row.parentSessionID, &row.createdAtMs,
		&row.updatedAtMs, &row.visibility, &archived, &row.extraJSON,
	)
	row.archived = archived != 0
	return row, err
}

// miniMaxTimestamp decodes the producer's epoch-millisecond timestamps. The
// store writes milliseconds, so a seconds-based decode would land in 1970.
func miniMaxTimestamp(ms int64) time.Time {
	if ms <= 0 {
		return time.Time{}
	}
	return time.UnixMilli(ms).UTC()
}

// parseMiniMaxSession parses one session on a single read transaction
// snapshot. It returns sql.ErrNoRows when the store or session is gone.
func parseMiniMaxSession(
	ctx context.Context, dbPath, sessionID, machine string, stableSnapshot bool,
) (*parser.ParseResult, error) {
	if !parser.IsRegularFile(dbPath) {
		return nil, sql.ErrNoRows
	}
	db, err := miniMaxOpenStore(ctx, dbPath, stableSnapshot)
	if err != nil {
		return nil, err
	}
	defer db.Close()
	schemaVersion, err := miniMaxSchemaVersion(ctx, db)
	if err != nil {
		return nil, err
	}
	// One read transaction keeps the parsed transcript and the rows the
	// fingerprint hashes on the same snapshot while the producer keeps
	// writing to its WAL.
	tx, row, found, err := miniMaxSessionTx(ctx, db, sessionID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, sql.ErrNoRows
	}
	defer func() { _ = tx.Rollback() }()
	result, err := buildMiniMaxParseResult(ctx, dbPath, machine, row, tx, schemaVersion)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("committing minimax read transaction: %w", err)
	}
	return &result, nil
}

func buildMiniMaxParseResult(
	ctx context.Context, dbPath, machine string, row miniMaxSessionRow, db *sql.Tx,
	schemaVersion int,
) (parser.ParseResult, error) {
	messageRows, err := loadMiniMaxMessageRows(ctx, db, row.sessionID)
	if err != nil {
		return parser.ParseResult{}, err
	}
	usageRows, err := loadMiniMaxUsageRows(ctx, db, row.sessionID)
	if err != nil {
		return parser.ParseResult{}, err
	}
	models := newMiniMaxModelResolver(row, messageRows, usageRows)
	messages := buildMiniMaxMessages(ctx, messageRows, models)

	startedAt := miniMaxTimestamp(row.createdAtMs)
	endedAt := miniMaxTimestamp(row.updatedAtMs)
	for _, message := range messages {
		if message.Timestamp.After(endedAt) {
			endedAt = message.Timestamp
		}
	}
	if startedAt.IsZero() {
		startedAt = endedAt
	}
	if endedAt.IsZero() {
		endedAt = startedAt
	}

	usageEvents := buildMiniMaxUsageEvents(usageRows, row, models, startedAt, endedAt)
	if latest := miniMaxLatestMs(usageRows); latest > 0 {
		if occurred := miniMaxTimestamp(latest); occurred.After(endedAt) {
			endedAt = occurred
		}
	}

	sessionName := strings.TrimSpace(row.title)
	firstMessage := miniMaxFirstMessage(messages)
	if firstMessage == "" {
		firstMessage = miniMaxTruncate(strings.ReplaceAll(sessionName, "\n", " "), 300)
	}
	if sessionName == "" {
		sessionName = miniMaxTruncate(strings.ReplaceAll(firstMessage, "\n", " "), 300)
	}
	project := "unknown"
	if !row.defaultWorkspace {
		project = parser.ExtractProjectFromCwdWithBranchContext(ctx, row.workspaceDir, "")
		if project == "" {
			project = "unknown"
		}
	}
	userMessages := 0
	for _, message := range messages {
		if message.Role == parser.RoleUser {
			userMessages++
		}
	}
	session := parser.ParsedSession{
		ID:                  "minimax:" + row.sessionID,
		Project:             project,
		Machine:             machine,
		Agent:               parser.AgentMiniMax,
		Cwd:                 row.workspaceDir,
		SourceSessionID:     row.sessionID,
		SourceVersion:       fmt.Sprintf("minimax-sqlite-v%d", schemaVersion),
		FirstMessage:        firstMessage,
		SessionName:         sessionName,
		StartedAt:           startedAt,
		EndedAt:             endedAt,
		MessageCount:        len(messages),
		UserMessageCount:    userMessages,
		CountsAuthoritative: true,
		File: parser.FileInfo{
			Path:  parser.VirtualSourcePath(dbPath, row.sessionID),
			Mtime: miniMaxSessionMtime(row),
			// Hash the rows on the same snapshot the transcript was built
			// from, so a producer change between fingerprinting and parsing
			// cannot bind this content to an older fingerprint.
			Hash: miniMaxSessionContentHash(row, messageRows, usageRows),
		},
	}
	if parentID := strings.TrimSpace(row.parentSessionID); parentID != "" {
		session.ParentSessionID = "minimax:" + parentID
		session.RelationshipType = parser.RelSubagent
	}
	parser.ApplyUsageEventTokenTotals(&session, usageEvents)
	return parser.ParseResult{
		Session:     session,
		Messages:    messages,
		UsageEvents: usageEvents,
	}, nil
}

func miniMaxFirstMessage(messages []parser.ParsedMessage) string {
	for _, message := range messages {
		if message.Role != parser.RoleUser {
			continue
		}
		text := strings.TrimSpace(message.Content)
		if text == "" {
			continue
		}
		return miniMaxTruncate(strings.ReplaceAll(text, "\n", " "), 300)
	}
	return ""
}

// queryMiniMaxRows runs one session-scoped query and scans every returned
// row with scan. Query and scan errors name the row kind for diagnosis.
func queryMiniMaxRows[T any](
	ctx context.Context, db *sql.Tx, query, sessionID, label string,
	scan func(*sql.Rows) (T, error),
) ([]T, error) {
	rows, err := db.QueryContext(ctx, query, sessionID)
	if err != nil {
		return nil, fmt.Errorf("listing minimax %s for %s: %w", label, sessionID, err)
	}
	defer rows.Close()
	var parsed []T
	for rows.Next() {
		row, err := scan(rows)
		if err != nil {
			return nil, fmt.Errorf("scanning minimax %s row: %w", label, err)
		}
		parsed = append(parsed, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return parsed, nil
}

func loadMiniMaxMessageRows(
	ctx context.Context, db *sql.Tx, sessionID string,
) ([]miniMaxMessageRow, error) {
	return queryMiniMaxRows(
		ctx, db,
		miniMaxMessageSelect+"\n\t WHERE session_id = ?\n\t ORDER BY created_at_ms, id",
		sessionID, "messages",
		func(rows *sql.Rows) (miniMaxMessageRow, error) {
			return scanMiniMaxMessageRow(rows)
		},
	)
}

func scanMiniMaxMessageRow(scanner interface{ Scan(...any) error }) (miniMaxMessageRow, error) {
	var row miniMaxMessageRow
	err := scanner.Scan(
		&row.id, &row.sessionID, &row.msgID, &row.role, &row.turnID,
		&row.createdAtMs, &row.dataJSON, &row.source,
	)
	return row, err
}

type miniMaxTimed interface {
	miniMaxMs() int64
}

func (r miniMaxMessageRow) miniMaxMs() int64 { return r.createdAtMs }
func (r miniMaxUsageRow) miniMaxMs() int64   { return r.ts }

// miniMaxLatestMs returns the newest timestamp in rows, or zero.
func miniMaxLatestMs[T miniMaxTimed](rows []T) int64 {
	var latest int64
	for _, row := range rows {
		latest = max(latest, row.miniMaxMs())
	}
	return latest
}

func buildMiniMaxMessages(
	ctx context.Context, rows []miniMaxMessageRow, models *miniMaxModelResolver,
) []parser.ParsedMessage {
	messages := make([]parser.ParsedMessage, 0, len(rows))
	for _, row := range rows {
		message, ok := buildMiniMaxMessage(ctx, row, len(messages), models)
		if ok {
			message.SourceUUID = row.msgID
			messages = append(messages, message)
		}
	}
	return messages
}

// buildMiniMaxMessage maps one producer row to one transcript message. The
// role column decides user versus assistant; msg_type does not, because the
// producer writes msg_type 1 for both.
func buildMiniMaxMessage(
	ctx context.Context, row miniMaxMessageRow, ordinal int, models *miniMaxModelResolver,
) (parser.ParsedMessage, bool) {
	if miniMaxInternalSources[row.source] {
		// The producer writes its internal lifecycle events on their own
		// channel. The role check below drops them too, but the source
		// column is what identifies them.
		return parser.ParsedMessage{}, false
	}
	data := gjson.Parse(row.dataJSON)
	if !data.IsObject() {
		return parser.ParsedMessage{}, false
	}
	timestamp := miniMaxTimestamp(row.createdAtMs)
	// The producer marks a compaction with a kind of its own and drops
	// msg_type on that row.
	if data.Get("kind").Str == "compaction" {
		boundary := parser.CompactBoundary("", timestamp)
		boundary.Ordinal = ordinal
		return boundary, true
	}
	role, ok := miniMaxRole(row.role)
	if !ok {
		// A row without a role is an internal lifecycle event, such as a
		// todo update or a subagent lifecycle record.
		return parser.ParsedMessage{}, false
	}
	message := parser.ParsedMessage{
		Ordinal:   ordinal,
		Role:      role,
		Timestamp: timestamp,
	}
	content := strings.TrimSpace(data.Get("msg_content").Str)
	if thinking := strings.TrimSpace(data.Get("thinking_content").Str); thinking != "" {
		message.HasThinking = true
		message.ThinkingText = thinking
	}
	if role == parser.RoleAssistant {
		message.Model = models.modelForTurn(row.turnID)
	}
	calls := data.Get("tool_calls")
	if calls.IsArray() {
		calls.ForEach(func(_, call gjson.Result) bool {
			parsed, ok := miniMaxToolCall(ctx, call, timestamp)
			if ok {
				message.ToolCalls = append(message.ToolCalls, parsed)
				message.HasToolUse = true
			}
			return true
		})
	}
	message.Content = content
	message.ContentLength = len(content)
	if content == "" && len(message.ToolCalls) == 0 && !message.HasThinking {
		return parser.ParsedMessage{}, false
	}
	return message, true
}

func miniMaxRole(role string) (parser.RoleType, bool) {
	switch strings.ToLower(strings.TrimSpace(role)) {
	case "user":
		return parser.RoleUser, true
	case "assistant":
		return parser.RoleAssistant, true
	default:
		return "", false
	}
}

// miniMaxToolCall reads one call and the result the producer stores beside
// it. The producer writes the result inside the same call record, so the
// pairing is by the call's own identifier.
func miniMaxToolCall(
	ctx context.Context, call gjson.Result, timestamp time.Time,
) (parser.ParsedToolCall, bool) {
	name := strings.TrimSpace(call.Get("tool_name").Str)
	if name == "" {
		return parser.ParsedToolCall{}, false
	}
	toolUseID := strings.TrimSpace(call.Get("tool_call_id").Str)
	if toolUseID == "" {
		return parser.ParsedToolCall{}, false
	}
	inputJSON := strings.TrimSpace(call.Get("tool_call_args").Str)
	if inputJSON == "" || !gjson.Valid(inputJSON) {
		inputJSON = "{}"
	}
	args := gjson.Parse(inputJSON)
	parsed := parser.ParsedToolCall{
		ToolUseID: toolUseID,
		ToolName:  name,
		Category:  miniMaxToolCategory(name),
		InputJSON: inputJSON,
	}
	if strings.EqualFold(name, "skill") {
		parsed.SkillName = cmp.Or(args.Get("skill").Str, args.Get("name").Str)
	}
	if parsed.SkillName == "" {
		parsed.SkillName = parser.InferToolSkillName(ctx, name, inputJSON)
	}
	event, ok := miniMaxToolResultEvent(call, toolUseID, timestamp)
	if ok {
		if event.SubagentSessionID != "" {
			parsed.SubagentSessionID = event.SubagentSessionID
		}
		parsed.ResultEvents = append(parsed.ResultEvents, event)
	}
	return parsed, true
}

// miniMaxToolResultEvent reads the result the producer stores beside the
// call. A call with no result data is still pending.
func miniMaxToolResultEvent(
	call gjson.Result, toolUseID string, timestamp time.Time,
) (parser.ParsedToolResultEvent, bool) {
	raw := strings.TrimSpace(call.Get("tool_call_result_data").Str)
	if raw == "" || !gjson.Valid(raw) {
		return parser.ParsedToolResultEvent{}, false
	}
	result := gjson.Parse(raw)
	details := result.Get("details")
	event := parser.ParsedToolResultEvent{
		ToolUseID: toolUseID,
		Source:    "minimax-tool-call",
		Status:    miniMaxResultStatus(call.Get("tool_call_status").Int(), details),
		Content:   parser.DecodeContent(result.Get("content").Raw),
		Timestamp: timestamp,
	}
	if child := strings.TrimSpace(details.Get("sub_session_id").Str); child != "" {
		event.SubagentSessionID = "minimax:" + child
	}
	return event, true
}

// miniMaxResultStatus maps the producer's call status and result details to
// a transcript status. The producer records a failure either in the call
// status or in the result details. A status the producer does not define
// stays unset instead of being reported as completed.
func miniMaxResultStatus(status int64, details gjson.Result) string {
	if status == miniMaxToolCallFailed {
		return "errored"
	}
	switch strings.TrimSpace(details.Get("status").Str) {
	case "failed", "write_guard_rejected":
		return "errored"
	case "running", "started":
		return "running"
	}
	if details.Get("is_error").Int() == 1 {
		return "errored"
	}
	switch status {
	case miniMaxToolCallPending:
		return "running"
	case miniMaxToolCallCompleted:
		return "completed"
	default:
		return ""
	}
}

func loadMiniMaxUsageRows(
	ctx context.Context, db *sql.Tx, sessionID string,
) ([]miniMaxUsageRow, error) {
	return queryMiniMaxRows(
		ctx, db,
		miniMaxUsageSelect+"\n\t WHERE session_id = ?\n\t ORDER BY ts, id",
		sessionID, "usage",
		func(rows *sql.Rows) (miniMaxUsageRow, error) {
			return scanMiniMaxUsageRow(rows)
		},
	)
}

func scanMiniMaxUsageRow(scanner interface{ Scan(...any) error }) (miniMaxUsageRow, error) {
	var row miniMaxUsageRow
	err := scanner.Scan(
		&row.id, &row.sessionID, &row.turnID, &row.model, &row.ts,
		&row.inputTokens, &row.outputTokens, &row.reasoningTokens,
		&row.cacheRead, &row.cacheWrite, &row.costUSD,
	)
	return row, err
}

// buildMiniMaxUsageEvents emits one event per ledger row. The ledger is the
// only usage source: the message rows carry context occupancy, which is never
// a billing input.
func buildMiniMaxUsageEvents(
	rows []miniMaxUsageRow,
	row miniMaxSessionRow,
	models *miniMaxModelResolver,
	startedAt, endedAt time.Time,
) []parser.ParsedUsageEvent {
	events := make([]parser.ParsedUsageEvent, 0, len(rows))
	for _, usage := range rows {
		// Prefer the model the ledger row itself names. The resolver only
		// fills a row whose own model is absent.
		model := strings.TrimSpace(usage.model)
		if model == "" {
			model = models.modelForTurn(usage.turnID)
		}
		events = append(events, miniMaxUsageEvent(
			usage, row.sessionID, model, startedAt, endedAt,
		))
	}
	return events
}

func miniMaxUsageEvent(
	row miniMaxUsageRow, sessionID, model string, startedAt, endedAt time.Time,
) parser.ParsedUsageEvent {
	event := parser.ParsedUsageEvent{
		SessionID:                "minimax:" + sessionID,
		Source:                   "minimax-ledger",
		Model:                    model,
		InputTokens:              miniMaxToken(row.inputTokens),
		OutputTokens:             miniMaxToken(row.outputTokens),
		ReasoningTokens:          miniMaxToken(row.reasoningTokens),
		CacheCreationInputTokens: miniMaxToken(row.cacheWrite),
		CacheReadInputTokens:     miniMaxToken(row.cacheRead),
		OccurredAt:               miniMaxTimeString(miniMaxTimestamp(row.ts), miniMaxLatestTime(endedAt, startedAt)),
		DedupKey:                 miniMaxUsageDedupKey(row),
	}
	// The producer writes a zero cost for every row it has, so a zero is
	// "not reported" and the catalog prices the row instead.
	if row.costUSD.Valid && row.costUSD.Float64 > 0 {
		if parsed, err := money.FromFloatDollars(row.costUSD.Float64); err == nil {
			event.Cost = &parsed
			event.CostStatus = usagefacts.CostStatusRecorded
			event.CostSource = "minimax-ledger"
		}
	}
	return event
}

func miniMaxUsageDedupKey(row miniMaxUsageRow) string {
	return strings.Join([]string{
		"session:minimax:" + row.sessionID,
		"ledger_id=" + strconv.FormatInt(row.id, 10),
		"turn_id=" + row.turnID,
		"ts=" + strconv.FormatInt(row.ts, 10),
		"model=" + row.model,
		"input_tokens=" + strconv.FormatInt(row.inputTokens, 10),
		"output_tokens=" + strconv.FormatInt(row.outputTokens, 10),
		"reasoning_tokens=" + strconv.FormatInt(row.reasoningTokens, 10),
		"cache_read_tokens=" + strconv.FormatInt(row.cacheRead, 10),
		"cache_write_tokens=" + strconv.FormatInt(row.cacheWrite, 10),
	}, "|")
}

// miniMaxToken clamps a producer counter to a non-negative value that fits
// an int.
func miniMaxToken(value int64) int {
	if value <= 0 {
		return 0
	}
	maxInt := int64(^uint(0) >> 1)
	if value > maxInt {
		return int(maxInt)
	}
	return int(value)
}

// miniMaxModelResolver resolves the model a turn ran on. The ledger names the
// model with its provider prefix while the message telemetry names it without
// one, so the two are compared after canonicalization.
type miniMaxModelResolver struct {
	ledgerByTurn         map[string]string
	telemetryByTurn      map[string]string
	telemetryAmbiguous   map[string]bool
	qualifiedByCanonical map[string]string
	observedModels       map[string]string
	effectiveModel       string
}

func newMiniMaxModelResolver(
	row miniMaxSessionRow, messageRows []miniMaxMessageRow, usageRows []miniMaxUsageRow,
) *miniMaxModelResolver {
	resolver := &miniMaxModelResolver{
		ledgerByTurn:         make(map[string]string),
		telemetryByTurn:      make(map[string]string),
		telemetryAmbiguous:   make(map[string]bool),
		qualifiedByCanonical: make(map[string]string),
		observedModels:       make(map[string]string),
		effectiveModel:       strings.TrimSpace(gjson.Get(row.extraJSON, "effectiveModel").Str),
	}
	for _, usage := range usageRows {
		model := strings.TrimSpace(usage.model)
		if model == "" {
			continue
		}
		// Rows without a turn ID share no turn; never key the resolver on the
		// empty string or two unrelated rows would borrow each other's model.
		if turnID := strings.TrimSpace(usage.turnID); turnID != "" {
			if _, ok := resolver.ledgerByTurn[turnID]; !ok {
				resolver.ledgerByTurn[turnID] = model
			}
		}
		canonical := miniMaxCanonicalModel(model)
		if canonical == "" {
			continue
		}
		if _, ok := resolver.qualifiedByCanonical[canonical]; !ok {
			resolver.qualifiedByCanonical[canonical] = model
		}
		if _, ok := resolver.observedModels[canonical]; !ok {
			resolver.observedModels[canonical] = model
		}
	}
	for _, message := range messageRows {
		telemetry := gjson.Get(message.dataJSON, "context_usage_telemetry")
		if !telemetry.IsObject() {
			continue
		}
		model := strings.TrimSpace(telemetry.Get("model").Str)
		if model == "" {
			continue
		}
		canonical := miniMaxCanonicalModel(model)
		if canonical != "" {
			if _, ok := resolver.observedModels[canonical]; !ok {
				resolver.observedModels[canonical] = model
			}
		}
		turnID := strings.TrimSpace(telemetry.Get("turnId").Str)
		if turnID == "" {
			turnID = strings.TrimSpace(message.turnID)
		}
		if turnID == "" {
			continue
		}
		existing, ok := resolver.telemetryByTurn[turnID]
		if !ok {
			resolver.telemetryByTurn[turnID] = model
			continue
		}
		if miniMaxCanonicalModel(existing) != canonical {
			resolver.telemetryAmbiguous[turnID] = true
		}
	}
	return resolver
}

// modelForTurn resolves the model of one turn: the ledger model first, then
// an unambiguous same-turn telemetry model, then the session's own model when
// the session shows no mid-session change.
func (r *miniMaxModelResolver) modelForTurn(turnID string) string {
	turnID = strings.TrimSpace(turnID)
	if turnID == "" {
		return r.sessionFallback()
	}
	if model := r.ledgerByTurn[turnID]; model != "" {
		return model
	}
	if r.telemetryAmbiguous[turnID] {
		return ""
	}
	if model := r.telemetryByTurn[turnID]; model != "" {
		if qualified, ok := r.qualifiedByCanonical[miniMaxCanonicalModel(model)]; ok {
			return qualified
		}
		return model
	}
	return r.sessionFallback()
}

func (r *miniMaxModelResolver) sessionFallback() string {
	switch len(r.observedModels) {
	case 0:
		return r.effectiveModel
	case 1:
		for canonical := range r.observedModels {
			if qualified, ok := r.qualifiedByCanonical[canonical]; ok {
				return qualified
			}
			return r.observedModels[canonical]
		}
	}
	return ""
}

// miniMaxCanonicalModel strips the provider prefix and lowercases the model
// name the way the pricing catalog does, so a ledger model and a telemetry
// model that name the same product compare equal.
func miniMaxCanonicalModel(model string) string {
	model = strings.TrimSpace(model)
	if model == "" {
		return ""
	}
	if idx := strings.LastIndex(model, "/"); idx != -1 {
		model = model[idx+1:]
	}
	var sb strings.Builder
	for _, r := range strings.ToLower(model) {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			sb.WriteRune(r)
		}
	}
	return sb.String()
}

func miniMaxLatestTime(values ...time.Time) time.Time {
	var latest time.Time
	for _, value := range values {
		if value.After(latest) {
			latest = value
		}
	}
	return latest
}

// miniMaxTruncate trims text to a rune limit with an ellipsis suffix.
func miniMaxTruncate(text string, maxLen int) string {
	return stringutil.TruncateRunes(strings.TrimSpace(text), maxLen, "...")
}

// miniMaxTimeString formats the first time that is set.
func miniMaxTimeString(primary, fallback time.Time) string {
	if !primary.IsZero() {
		return primary.Format(time.RFC3339Nano)
	}
	if !fallback.IsZero() {
		return fallback.Format(time.RFC3339Nano)
	}
	return ""
}

// miniMaxToolCategory classifies a MiniMax Code tool name.
//
// The shared table in internal/parser owns the names the other agents
// emit, so MiniMax's own names are classified here. ExitPlanMode and
// tool_search are also Claude Code and Codex tools: mapping them in the
// shared table would change those agents' categories, so MiniMax keeps
// its own copy of the mapping instead.
func miniMaxToolCategory(name string) string {
	if category, ok := miniMaxOwnToolCategory(name); ok {
		return category
	}
	return parser.NormalizeToolCategory(name)
}

// miniMaxOwnToolCategory maps the tool names the MiniMax Code producer
// writes to their categories. A name the shared table already owns (read,
// bash, edit, write, grep, glob, task, skill) is not listed here.
func miniMaxOwnToolCategory(name string) (string, bool) {
	switch name {
	case "run_code":
		return "Bash", true
	case "task_output":
		return "Read", true
	case "assignment_create", "assignment_send":
		return "Task", true
	case "todowrite", "mcp_invoke", "working_state", "task_query",
		"tool_search", "search_plugins", "assignment_summary",
		"ExitPlanMode", "task_stop", "bunny_task_space_create",
		"bunny_task_space_get", "bunny_task_space_context_read",
		"bunny_task_space_context_write":
		return "Tool", true
	}
	// MCP tool calls carry the mcp__<server>__<tool> name form. The server
	// names belong to the user's own setup and are not fixed, so classify
	// the form instead of listing any server.
	if strings.HasPrefix(name, "mcp__") {
		return "Tool", true
	}
	return "", false
}
