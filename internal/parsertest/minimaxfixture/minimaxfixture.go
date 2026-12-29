// Package minimaxfixture provides a synthetic MiniMax Code runtime-state
// store for provider tests. The store lives in its own package so parser,
// sync, and config tests can build the same fixture.
package minimaxfixture

import (
	"database/sql"
	"encoding/json/v2"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"testing"

	_ "github.com/mattn/go-sqlite3"
	"github.com/stretchr/testify/require"
)

// DBName is the SQLite filename inside MiniMax Code's v2/sqlite directory.
const DBName = "runtime-state.sqlite"

// Schema mirrors the producer's own table shape. The store has no format
// marker, so the provider identifies it by these tables and columns.
const Schema = `
CREATE TABLE local_runtime_sessions (
	session_id TEXT PRIMARY KEY,
	record_json TEXT,
	updated_at_ms INTEGER NOT NULL,
	columnar_version INTEGER NOT NULL DEFAULT 0,
	agent_name TEXT,
	runtime TEXT,
	session_type TEXT,
	status TEXT,
	archived INTEGER NOT NULL DEFAULT 0,
	visibility TEXT NOT NULL DEFAULT 'visible',
	session_kind TEXT NOT NULL DEFAULT 'unknown',
	purpose TEXT,
	purpose_kind TEXT NOT NULL DEFAULT '',
	origin_cron_id TEXT,
	parent_session_id TEXT,
	workspace_dir TEXT,
	project_workspace_dir TEXT,
	is_default_workspace INTEGER NOT NULL DEFAULT 0,
	title TEXT,
	created_at_ms INTEGER,
	error_message TEXT,
	error_code INTEGER,
	extra_data_json TEXT NOT NULL DEFAULT '{}',
	project_id INTEGER,
	history_relative_dir TEXT
);
CREATE TABLE local_runtime_message_rows (
	id INTEGER PRIMARY KEY,
	session_id TEXT NOT NULL,
	msg_id TEXT NOT NULL,
	role TEXT,
	turn_id TEXT,
	created_at_ms INTEGER NOT NULL,
	data_json TEXT NOT NULL,
	source TEXT,
	source_context_json TEXT
);
CREATE INDEX idx_local_runtime_message_rows_session_id
	ON local_runtime_message_rows(session_id, id);
CREATE TABLE local_runtime_token_usage (
	id INTEGER PRIMARY KEY,
	session_id TEXT NOT NULL,
	agent_name TEXT NOT NULL,
	framework_type TEXT NOT NULL,
	turn_id TEXT,
	model TEXT,
	ts INTEGER NOT NULL,
	input_tokens INTEGER NOT NULL,
	output_tokens INTEGER NOT NULL,
	reasoning_tokens INTEGER NOT NULL,
	cache_read_tokens INTEGER NOT NULL,
	cache_write_tokens INTEGER NOT NULL,
	cost_usd REAL,
	raw TEXT
);
CREATE INDEX idx_local_runtime_token_usage_session_ts
	ON local_runtime_token_usage(session_id, ts, id);
`

// Store writes synthetic rows into a store shaped like the producer's.
// Every value is synthetic: no live transcript text, title, or path is
// copied from a real store.
type Store struct {
	t         testing.TB
	DB        *sql.DB
	closeOnce sync.Once
	closeErr  error
}

// New creates a store at <root>/v2/sqlite/runtime-state.sqlite, the layout
// the producer uses, and returns its path with the open store.
func New(tb testing.TB, root string) (string, *Store) {
	tb.Helper()
	dbPath := filepath.Join(root, "v2", "sqlite", DBName)
	require.NoError(tb, os.MkdirAll(filepath.Dir(dbPath), 0o755))
	db, err := sql.Open("sqlite3", dbPath)
	require.NoError(tb, err)
	store := &Store{t: tb, DB: db}
	tb.Cleanup(store.Close)
	_, err = db.ExecContext(tb.Context(), Schema)
	require.NoError(tb, err)
	return dbPath, store
}

// Close releases the store so a provider can open it read-only. It is safe
// to call more than once: New registers it as a test cleanup.
func (s *Store) Close() {
	s.t.Helper()
	s.closeOnce.Do(func() { s.closeErr = s.DB.Close() })
	require.NoError(s.t, s.closeErr)
}

// DataRoot returns the data root that holds the v2/sqlite directory.
func DataRoot(dbPath string) string {
	return filepath.Dir(filepath.Dir(filepath.Dir(dbPath)))
}

// InsertSession writes one session row.
func (s *Store) InsertSession(
	sessionID, title, workspace string,
	defaultWorkspace bool,
	parent string,
	createdAt, updatedAt int64,
	extra string,
) {
	s.t.Helper()
	_, err := s.DB.ExecContext(s.t.Context(), `
		INSERT INTO local_runtime_sessions
		(session_id, updated_at_ms, session_type, status, archived, visibility,
		 session_kind, workspace_dir, project_workspace_dir, is_default_workspace,
		 title, created_at_ms, extra_data_json, history_relative_dir,
		 parent_session_id)
		VALUES (?, ?, 'root', 'idle', 0, 'visible', 'conversation', ?, ?, ?, ?, ?, ?, ?, ?)
	`, sessionID, updatedAt, workspace, workspace, boolToInt(defaultWorkspace),
		title, createdAt, extra, "sessions/"+sessionID, parent)
	require.NoError(s.t, err)
}

// InsertMessage writes one message row.
func (s *Store) InsertMessage(
	id int64,
	sessionID, role, turnID string,
	createdAt int64,
	dataJSON, source string,
) {
	s.t.Helper()
	_, err := s.DB.ExecContext(s.t.Context(), `
		INSERT INTO local_runtime_message_rows
		(id, session_id, msg_id, role, turn_id, created_at_ms, data_json, source)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?)
	`, id, sessionID, "msg-"+sessionID+"-"+strconv.FormatInt(id, 10),
		role, turnID, createdAt, dataJSON, source)
	require.NoError(s.t, err)
}

// InsertUsage writes one token-usage row with the producer's unreported
// zero cost.
func (s *Store) InsertUsage(
	id int64,
	sessionID, turnID, model string,
	ts, input, output, cacheRead int64,
) {
	s.t.Helper()
	s.InsertUsageCost(id, sessionID, turnID, model, ts, input, output, cacheRead, 0)
}

// InsertUsageCost writes one token-usage row with an explicit cost_usd.
func (s *Store) InsertUsageCost(
	id int64,
	sessionID, turnID, model string,
	ts, input, output, cacheRead int64,
	costUSD float64,
) {
	s.t.Helper()
	_, err := s.DB.ExecContext(s.t.Context(), `
		INSERT INTO local_runtime_token_usage
		(id, session_id, agent_name, framework_type, turn_id, model, ts,
		 input_tokens, output_tokens, reasoning_tokens, cache_read_tokens,
		 cache_write_tokens, cost_usd, raw)
		VALUES (?, ?, 'mavis', 'pi-agent', ?, ?, ?, ?, ?, 0, ?, 0, ?, '{}')
	`, id, sessionID, turnID, model, ts, input, output, cacheRead, costUSD)
	require.NoError(s.t, err)
}

// MessageJSON builds a producer data_json document.
func MessageJSON(fields map[string]any) string {
	encoded, err := json.Marshal(fields)
	if err != nil {
		panic(err)
	}
	return string(encoded)
}

func boolToInt(value bool) int {
	if value {
		return 1
	}
	return 0
}
