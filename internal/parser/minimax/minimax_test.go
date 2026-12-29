package minimax

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"go.kenn.io/agentsview/internal/money"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/parsertest/minimaxfixture"
	"go.kenn.io/agentsview/internal/usagefacts"
)

func newMiniMaxProvider(tb testing.TB, cfg parser.ProviderConfig) (parser.Provider, bool) {
	tb.Helper()
	def, ok := parser.AgentByType(parser.AgentMiniMax)
	require.True(tb, ok)
	return NewProviderFactory(def).NewProvider(cfg), true
}

// miniMaxParse runs the provider over the store and returns the parsed
// session with the given producer session ID.
func miniMaxParse(t *testing.T, dbPath, sessionID string) parser.ParseResult {
	t.Helper()
	def, ok := parser.AgentByType(parser.AgentMiniMax)
	require.True(t, ok)
	provider := NewProviderFactory(def).NewProvider(parser.ProviderConfig{
		Roots:   []string{minimaxfixture.DataRoot(dbPath)},
		Machine: "testbox",
	})
	ctx := t.Context()
	sources, err := provider.Discover(ctx)
	require.NoError(t, err)
	require.NotEmpty(t, sources, "the store must yield a source")
	for _, source := range sources {
		fingerprint, err := provider.Fingerprint(ctx, source)
		require.NoError(t, err)
		outcome, err := provider.Parse(ctx, parser.ParseRequest{
			Source:      source,
			Fingerprint: fingerprint,
			Machine:     "testbox",
		})
		require.NoError(t, err)
		for _, result := range outcome.Results {
			if result.Result.Session.SourceSessionID == sessionID {
				return result.Result
			}
		}
	}
	require.Failf(t, "no parsed session", "session %s", sessionID)
	return parser.ParseResult{}
}

// miniMaxSingleSource discovers the one source a single-session store holds.
func miniMaxSingleSource(t *testing.T, dbPath string) (parser.Provider, []parser.SourceRef) {
	t.Helper()
	provider, ok := newMiniMaxProvider(t, parser.ProviderConfig{
		Roots: []string{minimaxfixture.DataRoot(dbPath)},
	})
	require.True(t, ok)
	sources, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, sources, 1)
	return provider, sources
}

func TestMiniMaxProviderParsesSessionTranscriptAndUsage(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession(
		"sess-001", "Review the auth flow", "/home/user/code/app", false, "",
		1_700_000_000_000, 1_700_000_060_000,
		`{"effectiveModel":"minimax/MiniMax-M3.1-Flash"}`,
	)
	fixture.InsertMessage(1, "sess-001", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    1,
			"msg_content": "Review the auth flow.",
		}), "api")
	fixture.InsertMessage(2, "sess-001", "assistant", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":         1,
			"msg_content":      "Checking the auth package.",
			"thinking_content": "The auth package lives in internal/auth.",
		}), "api")
	fixture.InsertUsage(1, "sess-001", "turn-1", "minimax/MiniMax-M3.1-Flash",
		1_700_000_002_000, 1200, 340, 9000)
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-001")
	session := result.Session
	assert.Equal(t, "minimax:sess-001", session.ID)
	assert.Equal(t, parser.AgentMiniMax, session.Agent)
	assert.Equal(t, "Review the auth flow", session.SessionName)
	assert.Equal(t, "Review the auth flow.", session.FirstMessage)
	assert.Equal(t, "app", session.Project)
	assert.Equal(t, "/home/user/code/app", session.Cwd)
	assert.Equal(t, 2, session.MessageCount)
	assert.Equal(t, 1, session.UserMessageCount)
	assert.Equal(t, time.UnixMilli(1_700_000_000_000).UTC(), session.StartedAt)
	assert.Equal(t, time.UnixMilli(1_700_000_060_000).UTC(), session.EndedAt,
		"the producer's own last update ends the session")
	assert.True(t, session.CountsAuthoritative)

	require.Len(t, result.Messages, 2)
	assert.Equal(t, parser.RoleUser, result.Messages[0].Role)
	assert.Equal(t, "Review the auth flow.", result.Messages[0].Content)
	assert.Equal(t, parser.RoleAssistant, result.Messages[1].Role)
	assert.True(t, result.Messages[1].HasThinking)
	assert.Equal(t, "The auth package lives in internal/auth.", result.Messages[1].ThinkingText)
	assert.Equal(t, "minimax/MiniMax-M3.1-Flash", result.Messages[1].Model)

	require.Len(t, result.UsageEvents, 1)
	event := result.UsageEvents[0]
	assert.Equal(t, "minimax:sess-001", event.SessionID)
	assert.Equal(t, "minimax/MiniMax-M3.1-Flash", event.Model)
	assert.Equal(t, 1200, event.InputTokens)
	assert.Equal(t, 340, event.OutputTokens)
	assert.Equal(t, 9000, event.CacheReadInputTokens)
	assert.Nil(t, event.Cost, "a zero producer cost is unreported, not a price")
}

func TestMiniMaxResultStatus(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name    string
		status  int64
		details string
		want    string
	}{
		{"pending is running", miniMaxToolCallPending, `{}`, "running"},
		{"completed is completed", miniMaxToolCallCompleted, `{"status":"succeeded"}`, "completed"},
		{"failed is errored", miniMaxToolCallFailed, `{}`, "errored"},
		{"started details are running", miniMaxToolCallPending, `{"status":"started"}`, "running"},
		{"write guard rejection is errored", miniMaxToolCallCompleted, `{"status":"write_guard_rejected"}`, "errored"},
		{"is_error is errored", miniMaxToolCallCompleted, `{"is_error":1}`, "errored"},
		{"unknown status stays unset", 99, `{}`, ""},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			assert.Equal(t, tt.want, miniMaxResultStatus(tt.status, gjson.Parse(tt.details)))
		})
	}
}

func TestMiniMaxProviderIgnoresUnreadColumns(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-016", "Unread columns", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-016", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Still works."}), "api")
	for _, stmt := range []string{
		"ALTER TABLE local_runtime_sessions DROP COLUMN history_relative_dir",
		"ALTER TABLE local_runtime_token_usage DROP COLUMN agent_name",
		"ALTER TABLE local_runtime_token_usage DROP COLUMN framework_type",
		"ALTER TABLE local_runtime_token_usage DROP COLUMN raw",
	} {
		_, err := fixture.DB.ExecContext(t.Context(), stmt)
		require.NoError(t, err)
	}
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-016")
	assert.Equal(t, "sess-016", result.Session.SourceSessionID)
	require.Len(t, result.Messages, 1)
	assert.Equal(t, "Still works.", result.Messages[0].Content)
}

func TestMiniMaxProviderSkipsRoleLessLifecycleRows(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-002", "", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-002", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Start the task."}), "api")
	fixture.InsertMessage(2, "sess-002", "", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    3,
			"msg_content": `{"eventType":"todo_updated","todos":[]}`,
		}), "api")
	fixture.InsertMessage(3, "sess-002", "", "turn-1", 1_700_000_003_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    3,
			"msg_content": `{"eventType":"subagent.execution"}`,
		}), "subagent-lifecycle")
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-002")
	require.Len(t, result.Messages, 1, "role-less lifecycle rows are not transcript rows")
	assert.Equal(t, "Start the task.", result.Messages[0].Content)
	assert.Equal(t, 1, result.Session.UserMessageCount)
	assert.Equal(t, "unknown", result.Session.Project,
		"the generated default workspace is not a user project")
}

func TestMiniMaxProviderRoleDecidesUserVersusAssistant(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-003", "Greeting", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-003", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Hello."}), "api")
	fixture.InsertMessage(2, "sess-003", "assistant", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":         1,
			"msg_content":      "Hi, I'm here to help.",
			"thinking_content": "The user said hello.",
		}), "greeting")
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-003")
	require.Len(t, result.Messages, 2)
	assert.Equal(t, parser.RoleUser, result.Messages[0].Role)
	assert.Equal(t, parser.RoleAssistant, result.Messages[1].Role,
		"msg_type 1 covers assistant rows too, so the role column decides")
	assert.Equal(t, 1, result.Session.UserMessageCount,
		"an assistant row with msg_type 1 must not count as a user message")
	assert.Equal(t, "Hi, I'm here to help.", result.Messages[1].Content)
}

func TestMiniMaxProviderEmitsCompactBoundary(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-004", "Long run", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-004", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Work on it."}), "api")
	fixture.InsertMessage(2, "sess-004", "assistant", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"kind":     "compaction",
			"metadata": `{"phase":"iteration","method":"llm_checkpoint"}`,
		}), "api")
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-004")
	require.Len(t, result.Messages, 2)
	boundary := result.Messages[1]
	assert.True(t, boundary.IsCompactBoundary)
	assert.True(t, boundary.IsSystem)
	assert.Equal(t, "compact_boundary", boundary.SourceSubtype)
	assert.Equal(t, time.UnixMilli(1_700_000_002_000).UTC(), boundary.Timestamp)
}

func TestMiniMaxProviderReadsToolCallResults(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-005", "Tools", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-005", "assistant", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type": 2,
			"tool_calls": []any{
				map[string]any{
					"tool_name":        "bash",
					"tool_call_id":     "call-1",
					"tool_call_status": 2,
					"tool_call_args":   `{"command":"go test ./..."}`,
					"tool_call_result_data": `{"content":[{"type":"text","text":"ok"}],` +
						`"details":{"status":"succeeded"}}`,
				},
				map[string]any{
					"tool_name":        "read",
					"tool_call_id":     "call-2",
					"tool_call_status": 2,
					"tool_call_args":   `{"path":"main.go"}`,
					"tool_call_result_data": `{"content":[],` +
						`"details":{"status":"completed"}}`,
				},
				map[string]any{
					"tool_name":        "edit",
					"tool_call_id":     "call-3",
					"tool_call_status": 1,
					"tool_call_args":   `{"path":"main.go"}`,
				},
				map[string]any{
					"tool_name":        "grep",
					"tool_call_id":     "call-4",
					"tool_call_status": 3,
					"tool_call_args":   `{"pattern":"func"}`,
					"tool_call_result_data": `{"content":[{"type":"text","text":"boom"}],` +
						`"details":{"status":"failed","is_error":1}}`,
				},
			},
		}), "api")
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-005")
	require.Len(t, result.Messages, 1)
	calls := result.Messages[0].ToolCalls
	require.Len(t, calls, 4)

	assert.Equal(t, "call-1", calls[0].ToolUseID)
	assert.Equal(t, "bash", calls[0].ToolName)
	assert.Equal(t, "Bash", calls[0].Category)
	assert.Equal(t, `{"command":"go test ./..."}`, calls[0].InputJSON)
	require.Len(t, calls[0].ResultEvents, 1)
	assert.Equal(t, "completed", calls[0].ResultEvents[0].Status)
	assert.Equal(t, "ok", calls[0].ResultEvents[0].Content)
	assert.Equal(t, "call-1", calls[0].ResultEvents[0].ToolUseID)

	require.Len(t, calls[1].ResultEvents, 1, "an empty result is still a result")
	assert.Equal(t, "completed", calls[1].ResultEvents[0].Status)
	assert.Empty(t, calls[1].ResultEvents[0].Content)

	assert.Empty(t, calls[2].ResultEvents, "a pending call stays pending")

	require.Len(t, calls[3].ResultEvents, 1)
	assert.Equal(t, "errored", calls[3].ResultEvents[0].Status)
	assert.Equal(t, "boom", calls[3].ResultEvents[0].Content)
}

func TestMiniMaxProviderLinksChildSession(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-parent", "Parent", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertSession("sess-child", "Child", "", true, "sess-parent", 1_700_000_001_000, 1_700_000_011_000, "{}")
	fixture.InsertMessage(1, "sess-parent", "assistant", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type": 2,
			"tool_calls": []any{
				map[string]any{
					"tool_name":        "task",
					"tool_call_id":     "call-1",
					"tool_call_status": 2,
					"tool_call_args":   `{"prompt":"Do the work."}`,
					"tool_call_result_data": `{"content":[{"type":"text","text":"done"}],` +
						`"details":{"status":"succeeded","sub_session_id":"sess-child"}}`,
				},
			},
		}), "api")
	fixture.Close()

	parent := miniMaxParse(t, dbPath, "sess-parent")
	require.Len(t, parent.Messages, 1)
	require.Len(t, parent.Messages[0].ToolCalls, 1)
	assert.Equal(t, "minimax:sess-child", parent.Messages[0].ToolCalls[0].SubagentSessionID)

	child := miniMaxParse(t, dbPath, "sess-child")
	assert.Equal(t, "minimax:sess-parent", child.Session.ParentSessionID)
	assert.Equal(t, parser.RelSubagent, child.Session.RelationshipType)
}

func TestMiniMaxProviderResolvesTurnModel(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-006", "Models", "", true, "", 1_700_000_000_000, 1_700_000_010_000,
		`{"effectiveModel":"minimax/MiniMax-M3.1-Flash"}`)
	// The ledger names the model with its provider prefix.
	fixture.InsertUsage(1, "sess-006", "turn-1", "minimax/MiniMax-M3.1-Flash",
		1_700_000_002_000, 100, 20, 500)
	// The telemetry names the same model without a prefix, and the ledger
	// row for this turn carries no model at all.
	fixture.InsertUsage(2, "sess-006", "turn-2", "", 1_700_000_004_000, 100, 20, 500)
	fixture.InsertMessage(1, "sess-006", "assistant", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    1,
			"msg_content": "First turn.",
			"context_usage_telemetry": map[string]any{
				"turnId": "turn-1", "model": "MiniMax-M3.1-Flash",
			},
		}), "api")
	fixture.InsertMessage(2, "sess-006", "assistant", "turn-2", 1_700_000_004_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    1,
			"msg_content": "Second turn.",
			"context_usage_telemetry": map[string]any{
				"turnId": "turn-2", "model": "MiniMax-M3.1-Flash",
			},
		}), "api")
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-006")
	require.Len(t, result.UsageEvents, 2)
	assert.Equal(t, "minimax/MiniMax-M3.1-Flash", result.UsageEvents[0].Model,
		"the ledger model wins")
	assert.Equal(t, "minimax/MiniMax-M3.1-Flash", result.UsageEvents[1].Model,
		"the telemetry model is compared after canonicalization, so the qualified form is kept")
}

func TestMiniMaxProviderUsageRowsKeepRecordedModelWithEmptyTurnID(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-013", "Models", "", true, "", 1_700_000_000_000, 1_700_000_010_000,
		`{"effectiveModel":"minimax/MiniMax-M3.1-Flash"}`)
	fixture.InsertUsage(1, "sess-013", "", "MiniMax-M3.1-Flash",
		1_700_000_002_000, 100, 10, 0)
	fixture.InsertUsage(2, "sess-013", "", "MiniMax-M2",
		1_700_000_004_000, 200, 20, 0)
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-013")
	require.Len(t, result.UsageEvents, 2)
	assert.Equal(t, "MiniMax-M3.1-Flash", result.UsageEvents[0].Model)
	assert.Equal(t, "MiniMax-M2", result.UsageEvents[1].Model,
		"rows without a turn ID must keep their own recorded model")
}

func TestMiniMaxProviderKeepsUnknownModelRows(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-007", "Preview", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertUsage(1, "sess-007", "turn-1", "", 1_700_000_002_000, 100, 20, 500)
	fixture.InsertMessage(1, "sess-007", "assistant", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    1,
			"msg_content": "Preview turn.",
			"context_usage_telemetry": map[string]any{
				"turnId": "turn-1", "model": "MiniMax-M3.1-Flash-Preview",
			},
		}), "api")
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-007")
	require.Len(t, result.UsageEvents, 1)
	assert.Equal(t, "MiniMax-M3.1-Flash-Preview", result.UsageEvents[0].Model,
		"an unpriced preview model keeps its tokens and its verbatim name")
	assert.Equal(t, 100, result.UsageEvents[0].InputTokens)
	assert.Nil(t, result.UsageEvents[0].Cost)
}

func TestMiniMaxProviderEmitsUsageOnlyFromLedger(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-008", "Usage", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-008", "assistant", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    1,
			"msg_content": "Worked.",
			"context_usage_telemetry": map[string]any{
				"turnId": "turn-1", "model": "MiniMax-M3.1-Flash",
				"localTokens": 100, "providerTokens": 90,
			},
		}), "api")
	fixture.InsertUsage(1, "sess-008", "turn-1", "minimax/MiniMax-M3.1-Flash",
		1_700_000_002_000, 100, 20, 500)
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-008")
	require.Len(t, result.UsageEvents, 1, "the ledger is the only usage source")
	assert.Equal(t, 20, result.Session.TotalOutputTokens,
		"the session total comes from the ledger event alone")
	assert.Equal(t, 20, result.UsageEvents[0].OutputTokens)
	for _, message := range result.Messages {
		assert.Zero(t, message.ContextTokens,
			"context occupancy is never a billing input")
		assert.Zero(t, message.OutputTokens)
	}
}

func TestMiniMaxTimestampDecodesEpochMilliseconds(t *testing.T) {
	t.Parallel()
	decoded := miniMaxTimestamp(1_788_800_474_759)
	assert.Equal(t, 2026, decoded.Year())
	assert.True(t, decoded.After(time.Unix(0, 0)))
	assert.Equal(t, time.UnixMilli(1_788_800_474_759).UTC(), decoded)
	assert.True(t, miniMaxTimestamp(0).IsZero())
}

func TestNormalizeMiniMaxRootResolvesStoreShapes(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.Close()
	dataRoot := minimaxfixture.DataRoot(dbPath)
	sqliteDir := filepath.Dir(dbPath)

	assert.Equal(t, sqliteDir, normalizeMiniMaxRoot(dataRoot))
	assert.Equal(t, sqliteDir, normalizeMiniMaxRoot(sqliteDir))
	assert.Equal(t, sqliteDir, normalizeMiniMaxRoot(dbPath))
	assert.Equal(t, filepath.Join("/nowhere", "v2", "sqlite"),
		normalizeMiniMaxRoot("/nowhere"))
	assert.Empty(t, normalizeMiniMaxRoot(""))
}

func TestMiniMaxProviderRejectsForeignStore(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	dbPath := filepath.Join(root, parser.MiniMaxDBName)
	require.NoError(t, os.MkdirAll(filepath.Dir(dbPath), 0o755))
	db, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	_, err = db.ExecContext(t.Context(), `CREATE TABLE unrelated (id INTEGER PRIMARY KEY)`)
	require.NoError(t, err)
	require.NoError(t, db.Close())

	provider, ok := newMiniMaxProvider(t, parser.ProviderConfig{Roots: []string{root}})
	require.True(t, ok)
	_, err = provider.Discover(t.Context())
	require.Error(t, err, "a store that is not a MiniMax store is a diagnosable error")
	assert.Contains(t, err.Error(), "unsupported minimax store")
}

func TestMiniMaxFingerprintChangesWhenMessageRowChanges(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-009", "Fingerprint", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-009", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "First."}), "api")
	fixture.Close()

	provider, sources := miniMaxSingleSource(t, dbPath)
	ctx := t.Context()
	before, err := provider.Fingerprint(ctx, sources[0])
	require.NoError(t, err)
	require.NotEmpty(t, before.Hash)

	updated, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	_, err = updated.ExecContext(ctx,
		`UPDATE local_runtime_message_rows SET data_json = ? WHERE id = 1`,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Second."}))
	require.NoError(t, err)
	require.NoError(t, updated.Close())

	after, err := provider.Fingerprint(ctx, sources[0])
	require.NoError(t, err)
	assert.NotEqual(t, before.Hash, after.Hash,
		"a message update must invalidate the fingerprint")
}

func TestMiniMaxProviderLeavesAmbiguousTurnModelUnset(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-010", "Ambiguous", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	// Two telemetry rows in the same turn name different models, so the turn
	// has no single model to attribute.
	fixture.InsertMessage(1, "sess-010", "assistant", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    1,
			"msg_content": "First half.",
			"context_usage_telemetry": map[string]any{
				"turnId": "turn-1", "model": "MiniMax-M3.1-Flash",
			},
		}), "api")
	fixture.InsertMessage(2, "sess-010", "assistant", "turn-1", 1_700_000_003_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    1,
			"msg_content": "Second half.",
			"context_usage_telemetry": map[string]any{
				"turnId": "turn-1", "model": "MiniMax-M3",
			},
		}), "api")
	fixture.InsertUsage(1, "sess-010", "turn-1", "", 1_700_000_003_000, 100, 20, 500)
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-010")
	require.Len(t, result.Messages, 2)
	assert.Empty(t, result.Messages[0].Model,
		"a turn whose telemetry names two models has no single model")
	require.Len(t, result.UsageEvents, 1)
	assert.Empty(t, result.UsageEvents[0].Model,
		"an ambiguous turn leaves the usage model unset")
}

func TestMiniMaxProviderParseHashMatchesParsedSnapshot(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-017", "Hash", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-017", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "First."}), "api")
	fixture.Close()

	provider, sources := miniMaxSingleSource(t, dbPath)
	ctx := t.Context()
	before, err := provider.Fingerprint(ctx, sources[0])
	require.NoError(t, err)
	require.NotEmpty(t, before.Hash)

	// The producer writes new content after the fingerprint was read, and the
	// parse sees that newer content with the stale request fingerprint.
	updated, err := sql.Open("sqlite3", dbPath)
	require.NoError(t, err)
	_, err = updated.ExecContext(ctx,
		`UPDATE local_runtime_message_rows SET data_json = ? WHERE id = 1`,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Second."}))
	require.NoError(t, err)
	require.NoError(t, updated.Close())

	outcome, err := provider.Parse(ctx, parser.ParseRequest{
		Source: sources[0], Fingerprint: before, Machine: "testbox",
	})
	require.NoError(t, err)
	require.Len(t, outcome.Results, 1)
	parsed := outcome.Results[0].Result
	require.Len(t, parsed.Messages, 1)
	assert.Equal(t, "Second.", parsed.Messages[0].Content)

	after, err := provider.Fingerprint(ctx, sources[0])
	require.NoError(t, err)
	assert.Equal(t, after.Hash, parsed.Session.File.Hash,
		"the parse result carries the hash of the rows it parsed")
	assert.NotEqual(t, before.Hash, parsed.Session.File.Hash,
		"the earlier request fingerprint must not replace the parsed hash")
}

func TestMiniMaxProviderFingerprintChangesOnLedgerOnlyUpdate(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-011", "Usage", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-011", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Work."}), "api")
	fixture.InsertUsage(1, "sess-011", "turn-1", "minimax/MiniMax-M3.1-Flash",
		1_700_000_002_000, 100, 20, 500)

	provider, sources := miniMaxSingleSource(t, dbPath)
	ctx := t.Context()
	before, err := provider.Fingerprint(ctx, sources[0])
	require.NoError(t, err)

	fixture.InsertUsage(2, "sess-011", "turn-2", "minimax/MiniMax-M3.1-Flash",
		1_700_000_004_000, 40, 8, 12)

	after, err := provider.Fingerprint(ctx, sources[0])
	require.NoError(t, err)
	assert.NotEqual(t, before.Hash, after.Hash,
		"a new ledger row must invalidate the fingerprint")
}

// TestMiniMaxProviderSkipsInternalSourceRows proves that the producer's
// internal lifecycle channel is dropped by its source, not only by a
// missing role.
func TestMiniMaxProviderSkipsInternalSourceRows(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-012", "", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-012", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Start the task."}), "api")
	fixture.InsertMessage(2, "sess-012", "user", "turn-1", 1_700_000_002_000,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type":    1,
			"msg_content": "Internal lifecycle event.",
		}), "subagent-lifecycle")
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-012")
	require.Len(t, result.Messages, 1,
		"an internal lifecycle row is not a transcript row even with a role")
	assert.Equal(t, "Start the task.", result.Messages[0].Content)
}

// TestMiniMaxSessionMetaFollowsItsOwnRow proves that one session's mtime
// follows that session's row and not the newest row in the store. Message
// and ledger timestamps stay inside the content hash instead.
func TestMiniMaxSessionMetaFollowsItsOwnRow(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-014", "Older", "", true, "", 1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertSession("sess-015", "Newer", "", true, "", 1_700_000_100_000, 1_700_000_110_000, "{}")
	fixture.InsertMessage(1, "sess-014", "user", "turn-1", 1_700_000_050_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Older work."}), "api")
	fixture.InsertMessage(2, "sess-015", "user", "turn-1", 1_700_000_101_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Newer work."}), "api")
	fixture.Close()

	provider, ok := newMiniMaxProvider(t, parser.ProviderConfig{
		Roots: []string{minimaxfixture.DataRoot(dbPath)},
	})
	require.True(t, ok)
	ctx := t.Context()
	sources, err := provider.Discover(ctx)
	require.NoError(t, err)
	require.Len(t, sources, 2)
	for _, source := range sources {
		_, sessionID, ok := parser.ParseVirtualSourcePath(source.Key)
		require.True(t, ok)
		fingerprint, err := provider.Fingerprint(ctx, source)
		require.NoError(t, err)
		switch sessionID {
		case "sess-014":
			assert.Equal(t, time.UnixMilli(1_700_000_010_000).UnixNano(),
				fingerprint.MTimeNS,
				"the older session keeps its own mtime")
		case "sess-015":
			assert.Equal(t, time.UnixMilli(1_700_000_110_000).UnixNano(),
				fingerprint.MTimeNS,
				"the newer session keeps its own mtime")
		default:
			require.Failf(t, "unexpected source", "%s", source.Key)
		}
	}
}

// TestMiniMaxToolCategories pins the category of every tool name the
// MiniMax Code producer writes. The names the shared table owns keep the
// shared table's answer; the rest are the provider's own.
func TestMiniMaxToolCategories(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct {
		name string
		want string
	}{
		// The provider's own names.
		{"run_code", "Bash"},
		{"task_output", "Read"},
		{"assignment_create", "Task"},
		{"assignment_send", "Task"},
		{"todowrite", "Tool"},
		{"mcp_invoke", "Tool"},
		{"working_state", "Tool"},
		{"task_query", "Tool"},
		{"tool_search", "Tool"},
		{"search_plugins", "Tool"},
		{"assignment_summary", "Tool"},
		{"ExitPlanMode", "Tool"},
		{"task_stop", "Tool"},
		{"bunny_task_space_create", "Tool"},
		{"bunny_task_space_get", "Tool"},
		{"bunny_task_space_context_read", "Tool"},
		{"bunny_task_space_context_write", "Tool"},
		{"mcp__notes__create", "Tool"},
		{"mcp__design__measure", "Tool"},

		// The names the shared table owns.
		{"read", "Read"},
		{"write", "Write"},
		{"edit", "Edit"},
		{"bash", "Bash"},
		{"grep", "Grep"},
		{"glob", "Glob"},
		{"task", "Task"},
		{"skill", "Tool"},
		{"ask_user", "Tool"},
		{"web_fetch", "Tool"},
		{"web_search", "Tool"},
	} {
		assert.Equal(t, tt.want, miniMaxToolCategory(tt.name),
			"miniMaxToolCategory(%q)", tt.name)
	}
}

// TestMiniMaxToolCategoriesLeaveOtherAgentsAlone proves that the names
// MiniMax Code shares with Claude Code and Codex keep the shared table's
// answer. Mapping them in the shared table would reclassify another
// agent's tool, which this provider must not do.
func TestMiniMaxToolCategoriesLeaveOtherAgentsAlone(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"ExitPlanMode", "tool_search"} {
		assert.Equal(t, "Other", parser.NormalizeToolCategory(name),
			"the shared table must not claim %q", name)
	}
}

func TestMiniMaxProviderRecordsPositiveCost(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-cost", "Cost", "", true, "",
		1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-cost", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Costed work."}), "api")
	fixture.InsertUsageCost(1, "sess-cost", "turn-1", "minimax/MiniMax-M3.1-Flash",
		1_700_000_002_000, 100, 20, 30, 0.0125)
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-cost")
	require.Len(t, result.UsageEvents, 1)
	event := result.UsageEvents[0]
	expected, err := money.FromFloatDollars(0.0125)
	require.NoError(t, err)
	require.NotNil(t, event.Cost)
	assert.Equal(t, expected, *event.Cost)
	assert.Equal(t, usagefacts.CostStatusRecorded, event.CostStatus)
	assert.Equal(t, "minimax-ledger", event.CostSource)
}

func TestMiniMaxProviderImportsHiddenAndArchivedSessions(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	for i, sessionID := range []string{"sess-visible", "sess-hidden", "sess-archived"} {
		created := int64(1_700_000_000_000) + int64(i)*10_000
		fixture.InsertSession(sessionID, sessionID, "", true, "", created, created+5_000, "{}")
		fixture.InsertMessage(int64(i+1), sessionID, "user", "turn-1", created+1_000,
			minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": sessionID}), "api")
	}
	for _, stmt := range []string{
		"UPDATE local_runtime_sessions SET visibility = 'hidden' WHERE session_id = 'sess-hidden'",
		"UPDATE local_runtime_sessions SET archived = 1 WHERE session_id = 'sess-archived'",
	} {
		_, err := fixture.DB.ExecContext(t.Context(), stmt)
		require.NoError(t, err)
	}
	fixture.Close()

	provider, ok := newMiniMaxProvider(t, parser.ProviderConfig{
		Roots: []string{minimaxfixture.DataRoot(dbPath)},
	})
	require.True(t, ok)
	sources, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, sources, 3, "visibility and archived are display state, not filters")
	for _, sessionID := range []string{"sess-visible", "sess-hidden", "sess-archived"} {
		result := miniMaxParse(t, dbPath, sessionID)
		require.Len(t, result.Messages, 1)
		assert.Equal(t, sessionID, result.Messages[0].Content)
	}
}

func TestMiniMaxProviderIgnoresJSONLTreeBesideStore(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-001", "Stored", "", true, "",
		1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-001", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Stored transcript."}), "api")
	fixture.Close()

	dataRoot := minimaxfixture.DataRoot(dbPath)
	writeJSONLTree := func(root string) {
		t.Helper()
		dir := filepath.Join(root, "v2", "sessions", "2026", "01", "01", "1700000000000-session_jsonl")
		require.NoError(t, os.MkdirAll(dir, 0o755))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "manifest.json"),
			[]byte(`{"sessionId":"jsonl-only"}`), 0o600))
		require.NoError(t, os.WriteFile(filepath.Join(dir, "messages.jsonl"),
			[]byte("{\"role\":\"user\",\"content\":\"JSONL only transcript.\"}\n"), 0o600))
	}
	writeJSONLTree(dataRoot)

	provider, ok := newMiniMaxProvider(t, parser.ProviderConfig{Roots: []string{dataRoot}})
	require.True(t, ok)
	sources, err := provider.Discover(t.Context())
	require.NoError(t, err)
	require.Len(t, sources, 1, "only SQLite sessions are discovered")
	_, sessionID, ok := parser.ParseVirtualSourcePath(sources[0].Key)
	require.True(t, ok)
	assert.Equal(t, "sess-001", sessionID)

	// A data root with only the JSONL tree and no store yields no session.
	jsonlRoot := t.TempDir()
	writeJSONLTree(jsonlRoot)
	jsonlProvider, ok := newMiniMaxProvider(t, parser.ProviderConfig{Roots: []string{jsonlRoot}})
	require.True(t, ok)
	sources, err = jsonlProvider.Discover(t.Context())
	require.NoError(t, err)
	assert.Empty(t, sources)
}

func TestMiniMaxProviderDoesNotGuessTerminationFromSessionStatus(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-error", "Error", "", true, "",
		1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-error", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Work."}), "api")
	_, err := fixture.DB.ExecContext(t.Context(),
		`UPDATE local_runtime_sessions
		 SET status = 'error', error_code = 7, error_message = 'synthetic failure'
		 WHERE session_id = 'sess-error'`)
	require.NoError(t, err)
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-error")
	assert.Empty(t, result.Session.TerminationStatus,
		"the recorded producer inspection shows no terminal status mapping, so none is guessed")
}

func TestMiniMaxProviderRejectsStoreMissingRequiredColumn(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	_, err := fixture.DB.ExecContext(t.Context(),
		"ALTER TABLE local_runtime_message_rows DROP COLUMN source")
	require.NoError(t, err)
	fixture.Close()

	provider, ok := newMiniMaxProvider(t, parser.ProviderConfig{
		Roots: []string{minimaxfixture.DataRoot(dbPath)},
	})
	require.True(t, ok)
	_, err = provider.Discover(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing local_runtime_message_rows.source")
}

func TestMiniMaxProviderRejectsViewWithProducerTableName(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	_, err := fixture.DB.ExecContext(t.Context(), `
		ALTER TABLE local_runtime_sessions RENAME TO sessions_backing;
		CREATE VIEW local_runtime_sessions AS SELECT * FROM sessions_backing;
	`)
	require.NoError(t, err)
	fixture.Close()

	provider, ok := newMiniMaxProvider(t, parser.ProviderConfig{
		Roots: []string{minimaxfixture.DataRoot(dbPath)},
	})
	require.True(t, ok)
	_, err = provider.Discover(t.Context())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "missing local_runtime_sessions table")
}

func TestMiniMaxProviderAcceptsNewerProducerSchemaVersion(t *testing.T) {
	t.Parallel()
	dbPath, fixture := minimaxfixture.New(t, t.TempDir())
	fixture.InsertSession("sess-001", "Versioned", "", true, "",
		1_700_000_000_000, 1_700_000_010_000, "{}")
	fixture.InsertMessage(1, "sess-001", "user", "turn-1", 1_700_000_001_000,
		minimaxfixture.MessageJSON(map[string]any{"msg_type": 1, "msg_content": "Work."}), "api")
	_, err := fixture.DB.ExecContext(t.Context(), `
		CREATE TABLE local_runtime_v2_schema_migrations (version INTEGER NOT NULL);
		INSERT INTO local_runtime_v2_schema_migrations (version) VALUES (99);
	`)
	require.NoError(t, err)
	fixture.Close()

	result := miniMaxParse(t, dbPath, "sess-001")
	assert.Equal(t, "minimax-sqlite-v99", result.Session.SourceVersion,
		"a newer producer version stays readable and is reported as its own version")
}

func newMiniMaxBenchmarkProvider(b *testing.B) (parser.Provider, []parser.SourceRef) {
	b.Helper()
	dbPath, fixture := minimaxfixture.New(b, b.TempDir())
	for i := range 40 {
		sessionID := fmt.Sprintf("sess-%03d", i)
		ts := int64(1_700_000_000_000) + int64(i)*1_000
		fixture.InsertSession(sessionID, "Benchmark", "/work/acme-app", false, "",
			ts, ts+500, `{"effectiveModel":"minimax/MiniMax-M3.1-Flash"}`)
		for j := range 4 {
			fixture.InsertMessage(int64(i*10+j+1), sessionID, "user", "turn-1", ts+int64(j)+1,
				minimaxfixture.MessageJSON(map[string]any{
					"msg_type": 1, "msg_content": "Synthetic benchmark turn.",
				}), "api")
		}
		fixture.InsertUsage(int64(i+1), sessionID, "turn-1", "minimax/MiniMax-M3.1-Flash",
			ts+10, 100, 20, 30)
	}
	fixture.Close()

	provider, ok := newMiniMaxProvider(b, parser.ProviderConfig{
		Roots: []string{minimaxfixture.DataRoot(dbPath)},
	})
	require.True(b, ok, "minimax provider unavailable")
	sources, err := provider.Discover(b.Context())
	require.NoError(b, err)
	require.Len(b, sources, 40)
	return provider, sources
}

func BenchmarkMiniMaxProviderDiscovery(b *testing.B) {
	b.ReportAllocs()
	provider, _ := newMiniMaxBenchmarkProvider(b)
	b.ResetTimer()
	for range b.N {
		sources, err := provider.Discover(b.Context())
		require.NoError(b, err)
		require.Len(b, sources, 40)
	}
}

func BenchmarkMiniMaxProviderFingerprint(b *testing.B) {
	b.ReportAllocs()
	provider, sources := newMiniMaxBenchmarkProvider(b)
	b.ResetTimer()
	for i := range b.N {
		_, err := provider.Fingerprint(b.Context(), sources[i%len(sources)])
		require.NoError(b, err)
	}
}
