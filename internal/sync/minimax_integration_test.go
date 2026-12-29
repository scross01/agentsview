package sync

import (
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"go.kenn.io/agentsview/internal/archivedb"
	"go.kenn.io/agentsview/internal/db/usagedb"
	"go.kenn.io/agentsview/internal/money"
	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/parsertest/minimaxfixture"
	"go.kenn.io/agentsview/internal/sync/syncfixture"
	"go.kenn.io/agentsview/internal/usagefacts"
)

// writeSyncMiniMaxDB creates a store at the producer's layout,
// <data root>/v2/sqlite/runtime-state.sqlite, in the WAL mode the producer
// uses.
func writeSyncMiniMaxDB(t *testing.T) (string, string, *minimaxfixture.Store) {
	t.Helper()

	dataRoot := t.TempDir()
	dbPath, store := minimaxfixture.New(t, dataRoot)
	var mode string
	require.NoError(t, store.DB.QueryRowContext(
		t.Context(), "PRAGMA journal_mode=WAL",
	).Scan(&mode))
	require.Equal(t, "wal", strings.ToLower(mode),
		"the producer keeps the runtime store in WAL mode")

	store.InsertSession("sess-001", "Auth review", "/work/acme-app", false, "",
		1_700_000_000_000, 1_700_000_060_000, `{"effectiveModel":"minimax/MiniMax-M3.1-Flash"}`)
	store.InsertMessage(1, "sess-001", "user", "turn-1",
		1_700_000_010_000, `{"msg_type":1,"msg_content":"Inspect the auth flow."}`, "api")
	store.InsertMessage(2, "sess-001", "assistant", "turn-1",
		1_700_000_020_000, `{"msg_type":2,"tool_calls":[{"tool_name":"read",`+
			`"tool_call_id":"call-read","tool_call_status":2,`+
			`"tool_call_args":"{\"path\":\"auth.go\"}",`+
			`"tool_call_result_data":"{\"content\":[{\"type\":\"text\",`+
			`\"text\":\"package auth\"}],\"details\":{\"status\":\"succeeded\"}}"}]}`, "api")
	store.InsertUsage(1, "sess-001", "turn-1",
		"minimax/MiniMax-M3.1-Flash", 1_700_000_020_000, 100, 20, 30)
	return dataRoot, dbPath, store
}

func newMiniMaxSyncEngine(
	t *testing.T, database *archivedb.DB, dataRoot string,
) *Engine {
	t.Helper()
	engine := NewEngine(t.Context(), database, EngineConfig{
		AgentDirs: map[parser.AgentType][]string{
			parser.AgentMiniMax: {dataRoot},
		},
		Machine: "devbox",
	})
	t.Cleanup(engine.Close)
	return engine
}

func planMiniMaxChangedPath(
	t *testing.T, engine *Engine, dbPath string,
) ChangedPathPlan {
	t.Helper()
	plan, err := engine.PlanChangedPathsContext(t.Context(), []string{dbPath})
	require.NoError(t, err)
	return plan
}

func syncMiniMaxPlan(
	t *testing.T, engine *Engine, plan ChangedPathPlan,
) {
	t.Helper()
	_, err := engine.SyncChangedPathPlanContext(t.Context(), plan, nil)
	require.NoError(t, err)
}

func TestSyncMiniMaxTranscriptAndUsage(t *testing.T) {
	t.Parallel()
	dataRoot, dbPath, _ := writeSyncMiniMaxDB(t)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)

	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	session, err := database.GetSession(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.NotNil(t, session)
	assert.Equal(t, 2, session.MessageCount)
	assert.Equal(t, 1, session.UserMessageCount)
	assert.Equal(t, "acme_app", session.Project)
	assert.Equal(t, "/work/acme-app", session.Cwd)
	assert.Equal(t,
		dbPath+"#sess-001",
		database.GetSessionFilePath(t.Context(), "minimax:sess-001"),
	)

	messages, err := database.GetMessages(t.Context(), "minimax:sess-001", 0, 100, true)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	assert.Equal(t, "Inspect the auth flow.", messages[0].Content)
	assert.Equal(t, "user", messages[0].Role)
	require.Len(t, messages[1].ToolCalls, 1)
	assert.Equal(t, "read", messages[1].ToolCalls[0].ToolName)
	assert.Equal(t, "Read", messages[1].ToolCalls[0].Category)
	assert.Equal(t, "package auth", messages[1].ToolCalls[0].ResultContent)

	usage, err := database.GetUsageEvents(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.Len(t, usage, 1)
	assert.Equal(t, "minimax-ledger", usage[0].Source)
	assert.Equal(t, "minimax/MiniMax-M3.1-Flash", usage[0].Model)
	assert.Equal(t, 100, usage[0].InputTokens)
	assert.Equal(t, 20, usage[0].OutputTokens)
	assert.Equal(t, 30, usage[0].CacheReadInputTokens)
	assert.Nil(t, usage[0].Cost,
		"a zero producer cost is unreported, not a price")

	daily, err := database.GetDailyUsage(t.Context(), usagedb.UsageFilter{
		From: "2023-11-14", To: "2023-11-14", Agent: "minimax", Timezone: "UTC",
	})
	require.NoError(t, err)
	assert.Equal(t, 100, daily.Totals.InputTokens)
	assert.Equal(t, 20, daily.Totals.OutputTokens)
	assert.Equal(t, 30, daily.Totals.CacheReadTokens)
}

func TestSyncMiniMaxRepeatedSyncKeepsCountsStable(t *testing.T) {
	t.Parallel()
	dataRoot, _, _ := writeSyncMiniMaxDB(t)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)

	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})
	runSyncAndAssert(t, engine, SyncStats{})

	messages, err := database.GetMessages(t.Context(), "minimax:sess-001", 0, 100, true)
	require.NoError(t, err)
	assert.Len(t, messages, 2, "a repeated sync must not duplicate messages")
	usage, err := database.GetUsageEvents(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	assert.Len(t, usage, 1, "a repeated sync must not duplicate usage events")
}

func TestSyncMiniMaxMetadataOnlyUpdateRewritesTheSession(t *testing.T) {
	t.Parallel()
	dataRoot, _, sourceDB := writeSyncMiniMaxDB(t)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)

	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	// The producer rewrites the title without touching the row timestamps, so
	// only the content fingerprint can notice the change.
	_, err := sourceDB.DB.ExecContext(t.Context(),
		`UPDATE local_runtime_sessions SET title = 'Renamed review' WHERE session_id = 'sess-001'`)
	require.NoError(t, err)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	storedName, found, err := database.GetSessionName(
		t.Context(), "minimax:sess-001",
	)
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "Renamed review", storedName)
}

func TestSyncMiniMaxUsageOnlyUpdateAddsOneEvent(t *testing.T) {
	t.Parallel()
	dataRoot, _, sourceDB := writeSyncMiniMaxDB(t)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)

	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	sourceDB.InsertUsage(2, "sess-001", "turn-2",
		"minimax/MiniMax-M3.1-Flash", 1_700_000_040_000, 40, 8, 12)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	usage, err := database.GetUsageEvents(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.Len(t, usage, 2, "a new ledger row adds exactly one usage event")
	assert.Equal(t, 140, usage[0].InputTokens+usage[1].InputTokens)
	assert.Equal(t, 28, usage[0].OutputTokens+usage[1].OutputTokens)
}

func TestProcessFileMiniMaxChangedStoreUsesOneVirtualSource(t *testing.T) {
	t.Parallel()
	dataRoot, dbPath, sourceDB := writeSyncMiniMaxDB(t)
	// A second, never-changed session proves the classification is bounded to
	// the changed rows instead of fanning out to every stored session.
	sourceDB.InsertSession("sess-002", "Untouched", "/work/acme-app", false, "",
		1_700_000_000_000, 1_700_000_060_000, `{"effectiveModel":"minimax/MiniMax-M3.1-Flash"}`)
	sourceDB.InsertMessage(3, "sess-002", "user", "turn-9",
		1_700_000_030_000, `{"msg_type":1,"msg_content":"Untouched."}`, "api")
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 2, Synced: 2})

	sourceDB.InsertMessage(4, "sess-001", "assistant", "turn-1",
		1_700_000_050_000, `{"msg_type":1,"msg_content":"Changed."}`, "api")
	plan := planMiniMaxChangedPath(t, engine, dbPath)
	require.Len(t, plan.Files, 1,
		"only the session with new rows may be classified for parsing")
	assert.Equal(t, parser.AgentMiniMax, plan.Files[0].Agent)
	assert.Equal(t, dbPath+"#sess-001", plan.Files[0].Path)
	assert.False(t, plan.Files[0].ForceParse,
		"minimax relies on the fingerprint hash gate instead of forced parses")

	syncMiniMaxPlan(t, engine, plan)
	messages, err := database.GetMessages(t.Context(), "minimax:sess-001", 0, 100, true)
	require.NoError(t, err)
	require.Len(t, messages, 3)
	assert.Equal(t, "Changed.", messages[2].Content)
}

// seedMiniMaxUntouchedSession adds a second session that the in-place edit
// tests leave alone, so classification can prove it reports only the edit.
func seedMiniMaxUntouchedSession(t *testing.T, sourceDB *minimaxfixture.Store) {
	t.Helper()
	sourceDB.InsertSession("sess-002", "Untouched", "/work/acme-app", false, "",
		1_700_000_000_000, 1_700_000_060_000, `{"effectiveModel":"minimax/MiniMax-M3.1-Flash"}`)
	sourceDB.InsertMessage(3, "sess-002", "user", "turn-9",
		1_700_000_030_000, `{"msg_type":1,"msg_content":"Untouched."}`, "api")
}

func TestSyncMiniMaxInPlaceEditIsReconciledByFullSync(t *testing.T) {
	t.Parallel()
	dataRoot, dbPath, sourceDB := writeSyncMiniMaxDB(t)
	seedMiniMaxUntouchedSession(t, sourceDB)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 2, Synced: 2})

	// A completed tool call rewrites the message row in place. No row ID
	// changes and no row is added, so the bounded watcher cursor sees nothing
	// and the edit waits for the periodic full sync.
	_, err := sourceDB.DB.ExecContext(t.Context(),
		`UPDATE local_runtime_message_rows SET data_json = ? WHERE id = 2`,
		minimaxfixture.MessageJSON(map[string]any{
			"msg_type": 2,
			"tool_calls": []any{map[string]any{
				"tool_name":        "read",
				"tool_call_id":     "call-read",
				"tool_call_status": 2,
				"tool_call_args":   `{"path":"auth.go"}`,
				"tool_call_result_data": `{"content":[{"type":"text","text":"package auth updated"}],` +
					`"details":{"status":"succeeded"}}`,
			}},
		}))
	require.NoError(t, err)

	require.NoError(t, engine.SyncPathsContext(t.Context(), []string{dbPath}))
	messages, err := database.GetMessages(t.Context(), "minimax:sess-001", 0, 100, true)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	require.Len(t, messages[1].ToolCalls, 1)
	assert.Equal(t, "package auth", messages[1].ToolCalls[0].ResultContent,
		"the bounded changed-path pass defers an edit it cannot see")

	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})
	messages, err = database.GetMessages(t.Context(), "minimax:sess-001", 0, 100, true)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	require.Len(t, messages[1].ToolCalls, 1)
	assert.Equal(t, "package auth updated", messages[1].ToolCalls[0].ResultContent,
		"the periodic full sync reconciles edits the watcher deferred")
}

func TestProcessFileMiniMaxInsertClassifiesOnlyInsertedSession(t *testing.T) {
	t.Parallel()
	dataRoot, dbPath, sourceDB := writeSyncMiniMaxDB(t)
	seedMiniMaxUntouchedSession(t, sourceDB)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 2, Synced: 2})

	// One watcher event carries a new row in sess-002 and an in-place title
	// edit in sess-001. The bounded cursor classifies only the session with
	// the new row; the in-place edit waits for the periodic full sync.
	sourceDB.InsertMessage(4, "sess-002", "assistant", "turn-9",
		1_700_000_070_000, `{"msg_type":1,"msg_content":"New reply."}`, "api")
	_, err := sourceDB.DB.ExecContext(t.Context(),
		`UPDATE local_runtime_sessions SET title = 'Renamed review' WHERE session_id = 'sess-001'`)
	require.NoError(t, err)

	plan := planMiniMaxChangedPath(t, engine, dbPath)
	require.Len(t, plan.Files, 1, "only the session with the new row is classified")
	assert.Equal(t, dbPath+"#sess-002", plan.Files[0].Path)
	syncMiniMaxPlan(t, engine, plan)

	messages, err := database.GetMessages(t.Context(), "minimax:sess-002", 0, 100, true)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	assert.Equal(t, "New reply.", messages[1].Content)
	storedName, found, err := database.GetSessionName(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "Auth review", storedName,
		"the in-place edit stays deferred until the full sync")

	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})
	storedName, found, err = database.GetSessionName(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "Renamed review", storedName)
}

func TestSyncMiniMaxTitleEditIsReconciledByFullSync(t *testing.T) {
	t.Parallel()
	dataRoot, dbPath, sourceDB := writeSyncMiniMaxDB(t)
	seedMiniMaxUntouchedSession(t, sourceDB)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 2, Synced: 2})

	_, err := sourceDB.DB.ExecContext(t.Context(),
		`UPDATE local_runtime_sessions SET title = 'Renamed review' WHERE session_id = 'sess-001'`)
	require.NoError(t, err)
	require.NoError(t, engine.SyncPathsContext(t.Context(), []string{dbPath}))
	storedName, found, err := database.GetSessionName(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "Auth review", storedName,
		"the bounded watcher pass defers a title edit")

	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})
	storedName, found, err = database.GetSessionName(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.True(t, found)
	assert.Equal(t, "Renamed review", storedName,
		"the periodic full sync reconciles the deferred title edit")
}

func TestSyncMiniMaxCostEditIsReconciledByFullSync(t *testing.T) {
	t.Parallel()
	dataRoot, dbPath, sourceDB := writeSyncMiniMaxDB(t)
	seedMiniMaxUntouchedSession(t, sourceDB)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 2, Synced: 2})

	_, err := sourceDB.DB.ExecContext(t.Context(),
		`UPDATE local_runtime_token_usage SET cost_usd = 0.25 WHERE id = 1`)
	require.NoError(t, err)
	require.NoError(t, engine.SyncPathsContext(t.Context(), []string{dbPath}))
	usage, err := database.GetUsageEvents(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.Len(t, usage, 1)
	assert.Nil(t, usage[0].Cost, "the bounded watcher pass defers a cost edit")

	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})
	usage, err = database.GetUsageEvents(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.Len(t, usage, 1)
	expected, err := money.FromFloatDollars(0.25)
	require.NoError(t, err)
	require.NotNil(t, usage[0].Cost)
	assert.Equal(t, expected, *usage[0].Cost)
	assert.Equal(t, usagefacts.CostStatusRecorded, usage[0].CostStatus)
}

func TestSyncMiniMaxRecordedCostIsStored(t *testing.T) {
	t.Parallel()
	dataRoot, _, sourceDB := writeSyncMiniMaxDB(t)
	_, err := sourceDB.DB.ExecContext(t.Context(),
		`UPDATE local_runtime_token_usage SET cost_usd = 0.0125 WHERE id = 1`)
	require.NoError(t, err)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	usage, err := database.GetUsageEvents(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.Len(t, usage, 1)
	expected, err := money.FromFloatDollars(0.0125)
	require.NoError(t, err)
	require.NotNil(t, usage[0].Cost)
	assert.Equal(t, expected, *usage[0].Cost)
	assert.Equal(t, usagefacts.CostStatusRecorded, usage[0].CostStatus)
}

func TestSyncMiniMaxRemovedSessionIsArchivedNotDeleted(t *testing.T) {
	t.Parallel()
	dataRoot, _, sourceDB := writeSyncMiniMaxDB(t)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	_, err := sourceDB.DB.ExecContext(t.Context(), `
		DELETE FROM local_runtime_token_usage WHERE session_id = 'sess-001';
		DELETE FROM local_runtime_message_rows WHERE session_id = 'sess-001';
		DELETE FROM local_runtime_sessions WHERE session_id = 'sess-001';
	`)
	require.NoError(t, err)
	require.NoError(t, engine.ReconcileProviderRoots(
		t.Context(), parser.AgentMiniMax, []string{dataRoot},
	))

	active, err := database.GetSession(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.NotNil(t, active)
	archived, err := database.GetSessionFull(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	syncfixture.AssertSourceMissingState(t, archived)
	messages, err := database.GetMessages(t.Context(), "minimax:sess-001", 0, 100, true)
	require.NoError(t, err)
	assert.Len(t, messages, 2,
		"a session removed from the producer keeps its archived transcript")
}

func TestSyncAllMiniMaxMissingStorePreservesArchive(t *testing.T) {
	t.Parallel()
	dataRoot, dbPath, sourceDB := writeSyncMiniMaxDB(t)
	database := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, database, dataRoot)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	require.NoError(t, sourceDB.DB.Close())
	require.NoError(t, os.Remove(dbPath))
	runSyncAndAssert(t, engine, SyncStats{})
	require.NoError(t, engine.ReconcileProviderRoots(
		t.Context(), parser.AgentMiniMax, []string{dataRoot},
	))

	session, err := database.GetSession(t.Context(), "minimax:sess-001")
	require.NoError(t, err)
	require.NotNil(t, session,
		"a vanished runtime store must not tombstone archived MiniMax sessions")
	messages, err := database.GetMessages(t.Context(), "minimax:sess-001", 0, 100, true)
	require.NoError(t, err)
	require.Len(t, messages, 2)
	assert.Equal(t, "Inspect the auth flow.", messages[0].Content)
}

func TestSyncMiniMaxPreservesCompactedMessages(t *testing.T) {
	t.Parallel()
	root, _, store := writeSyncMiniMaxDB(t)
	archive := openTestDB(t)
	engine := newMiniMaxSyncEngine(t, archive, root)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	_, err := store.DB.ExecContext(t.Context(), "DELETE FROM local_runtime_message_rows WHERE id = 2")
	require.NoError(t, err)
	store.InsertMessage(3, "sess-001", "assistant", "turn-1", 1_700_000_030_000, `{"kind":"compaction"}`, "api")
	store.InsertMessage(4, "sess-001", "user", "turn-2", 1_700_000_040_000, `{"msg_content":"Continue."}`, "api")
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})

	// Force another parse of the same boundary with a changed tail.
	_, err = store.DB.ExecContext(t.Context(), `UPDATE local_runtime_message_rows SET data_json='{"msg_content":"Continue now."}' WHERE id=4`)
	require.NoError(t, err)
	runSyncAndAssert(t, engine, SyncStats{TotalSessions: 1, Synced: 1})
	runSyncAndAssert(t, engine, SyncStats{})

	const id = "minimax:sess-001"
	messages, err := archive.GetMessages(t.Context(), id, 0, 100, true)
	require.NoError(t, err)
	require.Len(t, messages, 4)
	assert.Equal(t, "Inspect the auth flow.", messages[0].Content)
	require.Len(t, messages[1].ToolCalls, 1)
	assert.Equal(t, "package auth", messages[1].ToolCalls[0].ResultContent)
	assert.True(t, messages[2].IsCompactBoundary)
	assert.Equal(t, "Continue now.", messages[3].Content)
	session, err := archive.GetSession(t.Context(), id)
	require.NoError(t, err)
	require.NotNil(t, session)
	assert.Equal(t, 4, session.MessageCount)
	assert.Equal(t, 2, session.UserMessageCount)
	events, err := archive.GetUsageEvents(t.Context(), id)
	require.NoError(t, err)
	require.Len(t, events, 1)
	assert.Equal(t, 100, events[0].InputTokens)
	assert.Equal(t, 20, events[0].OutputTokens)
}
