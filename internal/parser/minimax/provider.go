package minimax

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"path/filepath"
	"strconv"
	"strings"

	"go.kenn.io/agentsview/internal/parser"
	"go.kenn.io/agentsview/internal/parser/sourceset"
)

func NewProviderFactory(def parser.AgentDef) parser.ProviderFactory {
	tracker := &sourceset.SqliteChangeTracker{
		Agent: parser.AgentMiniMax,
		Open: func(ctx context.Context, dbPath string, stableSnapshot bool) (*sql.DB, error) {
			return openMiniMaxDB(dbPath, stableSnapshot)
		},
		Schema: minimaxCursorSchema,
	}
	return miniMaxProviderFactory{
		inner: sourceset.DBBackedProviderFactory{
			Def: def,
			Spec: func(stableSnapshot bool) sourceset.DBBackedProviderSpec {
				return minimaxProviderSpec(stableSnapshot)
			},
			NormalizeRoots: normalizeMiniMaxRoots,
			Tracker:        tracker,
		},
	}
}

type miniMaxProviderFactory struct {
	inner sourceset.DBBackedProviderFactory
}

func (f miniMaxProviderFactory) Definition() parser.AgentDef {
	return f.inner.Definition()
}

func (f miniMaxProviderFactory) Capabilities() parser.Capabilities {
	return f.inner.Capabilities()
}

func (f miniMaxProviderFactory) NewProvider(cfg parser.ProviderConfig) parser.Provider {
	return &miniMaxProvider{
		DBBackedProvider: f.inner.NewProvider(cfg).(*sourceset.DBBackedProvider),
	}
}

// miniMaxProvider keeps the content hash computed from the rows Parse read.
type miniMaxProvider struct {
	*sourceset.DBBackedProvider
}

func (p *miniMaxProvider) Parse(
	ctx context.Context, req parser.ParseRequest,
) (parser.ParseOutcome, error) {
	// MiniMax hashes the exact rows on the parse snapshot into the parsed
	// session. Clearing the request hash stops the shared provider from
	// replacing it with an earlier snapshot's fingerprint.
	req.Fingerprint.Hash = ""
	return p.DBBackedProvider.Parse(ctx, req)
}

func minimaxProviderSpec(
	stableSnapshot bool,
) sourceset.DBBackedProviderSpec {
	return sourceset.DBBackedProviderSpec{
		Agent:  parser.AgentMiniMax,
		DBName: parser.MiniMaxDBName,
		FindDB: miniMaxDBPath,
		StreamMeta: func(
			ctx context.Context,
			dbPath string,
			yield func(sourceset.DBBackedSessionMeta) error,
		) error {
			return forEachMiniMaxSessionMeta(ctx, dbPath, stableSnapshot, yield)
		},
		MetaForID: func(
			ctx context.Context, dbPath, sessionID string,
		) (sourceset.DBBackedSessionMeta, bool, error) {
			return miniMaxSessionMeta(ctx, dbPath, sessionID, stableSnapshot)
		},
		Parse: func(
			ctx context.Context, dbPath, sessionID, machine string,
		) ([]parser.ParseResult, error) {
			result, err := parseMiniMaxSession(ctx, dbPath, sessionID, machine, stableSnapshot)
			if err != nil || result == nil {
				return nil, err
			}
			return []parser.ParseResult{*result}, nil
		},
		FingerprintHash: func(
			ctx context.Context, dbPath, sessionID string,
		) (string, bool, error) {
			return miniMaxFingerprintHash(ctx, dbPath, sessionID, stableSnapshot)
		},
		Caps: miniMaxCapabilities(),
	}
}

func miniMaxCapabilities() parser.Capabilities {
	source := sourceset.DBBackedSourceCapabilities(parser.CapabilityNotApplicable)
	source.StoredSourceHints = parser.CapabilityUnsupported
	return parser.Capabilities{
		Source: source,
		Content: parser.ContentCapabilities{
			FirstMessage:         parser.CapabilitySupported,
			SessionName:          parser.CapabilitySupported,
			Cwd:                  parser.CapabilitySupported,
			Relationships:        parser.CapabilitySupported,
			Subagents:            parser.CapabilitySupported,
			Thinking:             parser.CapabilitySupported,
			ToolCalls:            parser.CapabilitySupported,
			ToolResults:          parser.CapabilitySupported,
			ToolResultEvents:     parser.CapabilitySupported,
			AggregateUsageEvents: parser.CapabilitySupported,
			Model:                parser.CapabilitySupported,
		},
		Sync: parser.ProviderSyncSemantics{
			FingerprintHashInCacheKey:           true,
			FingerprintHashRequiredForFreshness: true,
		},
	}
}

// normalizeMiniMaxRoots resolves every accepted root shape to the directory
// that holds the runtime store.
func normalizeMiniMaxRoots(roots []string) []string {
	out := make([]string, 0, len(roots))
	seen := make(map[string]struct{}, len(roots))
	for _, root := range roots {
		normalized := normalizeMiniMaxRoot(root)
		if normalized == "" {
			continue
		}
		if _, ok := seen[normalized]; ok {
			continue
		}
		seen[normalized] = struct{}{}
		out = append(out, normalized)
	}
	return out
}

// normalizeMiniMaxRoot maps a configured root to the directory that holds
// runtime-state.sqlite. The producer owns the "v2/sqlite" suffix, so a data
// root, the v2/sqlite directory, and the database file itself all resolve to
// the same canonical directory.
func normalizeMiniMaxRoot(root string) string {
	root = filepath.Clean(root)
	if root == "" || root == "." {
		return ""
	}
	if filepath.Base(root) == parser.MiniMaxDBName {
		root = filepath.Dir(root)
	}
	for _, candidate := range []string{
		root,
		filepath.Join(root, "v2", "sqlite"),
	} {
		if parser.IsRegularFile(filepath.Join(candidate, parser.MiniMaxDBName)) {
			return candidate
		}
	}
	// A root that already names the producer's sqlite directory keeps it.
	if filepath.Base(root) == "sqlite" && filepath.Base(filepath.Dir(root)) == "v2" {
		return root
	}
	return filepath.Join(root, "v2", "sqlite")
}

func miniMaxDBPath(dir string) string {
	if dir == "" {
		return ""
	}
	path := filepath.Join(dir, parser.MiniMaxDBName)
	if !parser.IsRegularFile(path) {
		return ""
	}
	return path
}

func openMiniMaxDB(dbPath string, stableSnapshot bool) (*sql.DB, error) {
	immutable := "0"
	if stableSnapshot {
		immutable = "1"
	}
	dsn := "file:" + parser.SqliteURIPath(dbPath) + "?mode=ro&immutable=" + immutable + "&_busy_timeout=3000"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		return nil, fmt.Errorf("opening minimax runtime store %s: %w", dbPath, err)
	}
	return db, nil
}

// miniMaxOpenStore opens the runtime store read-only and verifies its shape
// in one query. The caller closes the returned handle.
func miniMaxOpenStore(
	ctx context.Context, dbPath string, stableSnapshot bool,
) (*sql.DB, error) {
	db, err := openMiniMaxDB(dbPath, stableSnapshot)
	if err != nil {
		return nil, err
	}
	if err := miniMaxVerifyStore(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return db, nil
}

func minimaxCursorSchema(
	ctx context.Context, db *sql.DB,
) (int, []sourceset.SqliteCursorTable, error) {
	// The cursor queries name the producer's own tables, so a store that
	// does not carry them must be rejected before they run.
	if err := miniMaxVerifyStore(ctx, db); err != nil {
		return 0, nil, err
	}
	version, err := miniMaxSchemaVersion(ctx, db)
	if err != nil {
		return 0, nil, err
	}
	tables := []sourceset.SqliteCursorTable{
		{
			Name: miniMaxSessionsTable, RowID: "rowid", SessionID: "session_id",
			Identity: "CAST(session_id AS TEXT)",
		},
		{
			Name: miniMaxMessagesTable, RowID: "id", SessionID: "session_id",
			Identity: "session_id || char(31) || COALESCE(msg_id, '') || char(31) || created_at_ms",
		},
		{
			Name: miniMaxUsageTable, RowID: "id", SessionID: "session_id",
			Identity: "session_id || char(31) || COALESCE(turn_id, '') || char(31) || ts",
		},
	}
	return version, tables, nil
}

// miniMaxSchemaVersion reads the producer's own migration bookkeeping. It
// labels the store version; it never identifies the store.
func miniMaxSchemaVersion(ctx context.Context, db *sql.DB) (int, error) {
	for _, table := range []string{"local_runtime_v2_schema_migrations", "local_runtime_schema_migrations"} {
		exists, err := miniMaxTableExists(ctx, db, table)
		if err != nil {
			return 0, err
		}
		if !exists {
			continue
		}
		var version int
		if err := db.QueryRowContext(
			ctx, "SELECT COALESCE(MAX(version), 0) FROM "+table,
		).Scan(&version); err != nil {
			return 0, fmt.Errorf("reading minimax schema version: %w", err)
		}
		return version, nil
	}
	return 0, nil
}

func miniMaxTableExists(ctx context.Context, db *sql.DB, table string) (bool, error) {
	var count int
	err := db.QueryRowContext(ctx, `
		SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?
	`, table).Scan(&count)
	if err != nil {
		return false, fmt.Errorf("checking minimax table %s: %w", table, err)
	}
	return count > 0, nil
}

// miniMaxVerifyStore rejects a store that does not carry the producer's own
// shape. The migration bookkeeping tables are deliberately not part of that
// check: they are bookkeeping, not format markers. One query reads every
// table's columns so an open costs one verification round trip.
func miniMaxVerifyStore(ctx context.Context, db *sql.DB) error {
	// Only the columns the parser reads are required, so a store that
	// drops or renames a column the provider never reads still verifies.
	var query strings.Builder
	for i, table := range miniMaxStoreSchema {
		if i > 0 {
			query.WriteString("\n\t\tUNION ALL ")
		}
		fmt.Fprintf(&query,
			"SELECT %d, name FROM pragma_table_info('%s')\n\t\t WHERE EXISTS (SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = '%s')",
			i, table.name, table.name,
		)
	}
	rows, err := db.QueryContext(ctx, query.String())
	if err != nil {
		return fmt.Errorf("listing minimax store columns: %w", err)
	}
	defer rows.Close()
	present := make([]map[string]bool, len(miniMaxStoreSchema))
	for rows.Next() {
		var index int
		var name string
		if err := rows.Scan(&index, &name); err != nil {
			return fmt.Errorf("scanning minimax store columns: %w", err)
		}
		if present[index] == nil {
			present[index] = make(map[string]bool)
		}
		present[index][name] = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for i, table := range miniMaxStoreSchema {
		if len(present[i]) == 0 {
			return fmt.Errorf("unsupported minimax store: missing %s table", table.name)
		}
		for _, column := range table.columns {
			if !present[i][column.name] {
				return fmt.Errorf("unsupported minimax store: missing %s.%s", table.name, column.name)
			}
		}
	}
	return nil
}

// forEachMiniMaxSessionMeta streams one meta record per session in the store.
// Every session the producer keeps is streamed, including the ones it hides
// or archives: both flags are producer display state, and the transcript rows
// behind them are real work.
func forEachMiniMaxSessionMeta(
	ctx context.Context,
	dbPath string,
	stableSnapshot bool,
	yield func(sourceset.DBBackedSessionMeta) error,
) error {
	if !parser.IsRegularFile(dbPath) {
		return nil
	}
	db, err := miniMaxOpenStore(ctx, dbPath, stableSnapshot)
	if err != nil {
		return err
	}
	defer db.Close()
	parser.ObserveSharedContainerScan(ctx)
	rows, err := db.QueryContext(ctx, miniMaxSessionSelect+" ORDER BY session_id")
	if err != nil {
		return fmt.Errorf("listing minimax sessions: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		row, err := scanMiniMaxSessionRow(rows)
		if err != nil {
			return fmt.Errorf("scanning minimax session: %w", err)
		}
		parser.ObserveStreamingDiscoveryBuffer(ctx, 1)
		if err := yield(sourceset.DBBackedSessionMeta{
			SessionID:   row.sessionID,
			VirtualPath: parser.VirtualSourcePath(dbPath, row.sessionID),
			FileMtime:   miniMaxSessionMtime(row),
		}); err != nil {
			return err
		}
	}
	return rows.Err()
}

func miniMaxSessionMeta(
	ctx context.Context, dbPath, sessionID string, stableSnapshot bool,
) (sourceset.DBBackedSessionMeta, bool, error) {
	if !parser.IsRegularFile(dbPath) {
		return sourceset.DBBackedSessionMeta{}, false, nil
	}
	db, err := miniMaxOpenStore(ctx, dbPath, stableSnapshot)
	if err != nil {
		return sourceset.DBBackedSessionMeta{}, false, err
	}
	defer db.Close()
	row, found, err := loadMiniMaxSessionRow(
		db.QueryRowContext(ctx, miniMaxSessionSelect+" WHERE session_id = ?", sessionID),
		sessionID,
	)
	if err != nil || !found {
		return sourceset.DBBackedSessionMeta{}, found, err
	}
	return sourceset.DBBackedSessionMeta{
		SessionID:   row.sessionID,
		VirtualPath: parser.VirtualSourcePath(dbPath, row.sessionID),
		FileMtime:   miniMaxSessionMtime(row),
	}, true, nil
}

// loadMiniMaxSessionRow scans one producer session row. The caller runs
// the query so the read can use a database handle or the snapshot
// transaction that the parse and the fingerprint share.
func loadMiniMaxSessionRow(
	row *sql.Row, sessionID string,
) (miniMaxSessionRow, bool, error) {
	result, err := scanMiniMaxSessionRow(row)
	if errors.Is(err, sql.ErrNoRows) {
		return miniMaxSessionRow{}, false, nil
	}
	if err != nil {
		return miniMaxSessionRow{}, false, fmt.Errorf(
			"loading minimax session %s: %w", sessionID, err,
		)
	}
	return result, true, nil
}

// miniMaxSessionMtime uses the session row's own timestamps. Discovery,
// metadata, parse, and fingerprint all report this same ordering value; the
// content hash still covers every message and ledger row.
func miniMaxSessionMtime(row miniMaxSessionRow) int64 {
	latest := max(row.updatedAtMs, row.createdAtMs)
	if latest <= 0 {
		return 0
	}
	return miniMaxTimestamp(latest).UnixNano()
}

// miniMaxSessionTx begins a read transaction and loads one session row on
// that snapshot. The caller rolls back or commits the returned transaction.
func miniMaxSessionTx(
	ctx context.Context, db *sql.DB, sessionID string,
) (*sql.Tx, miniMaxSessionRow, bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, miniMaxSessionRow{}, false, fmt.Errorf(
			"beginning minimax read transaction: %w", err,
		)
	}
	row, found, err := loadMiniMaxSessionRow(
		tx.QueryRowContext(ctx, miniMaxSessionSelect+" WHERE session_id = ?", sessionID),
		sessionID,
	)
	if err != nil || !found {
		_ = tx.Rollback()
		return nil, miniMaxSessionRow{}, found, err
	}
	return tx, row, true, nil
}

// miniMaxFingerprintHash hashes the session metadata and the ordered
// message and ledger rows the parser reads in one store transaction. A
// result, metadata, or ledger update therefore invalidates the hash even
// when the mtime and the row counts stay equal, and one call opens and
// verifies the store once.
func miniMaxFingerprintHash(
	ctx context.Context,
	dbPath, sessionID string,
	stableSnapshot bool,
) (string, bool, error) {
	if !parser.IsRegularFile(dbPath) {
		return "", false, nil
	}
	db, err := miniMaxOpenStore(ctx, dbPath, stableSnapshot)
	if err != nil {
		return "", false, err
	}
	defer db.Close()
	tx, row, found, err := miniMaxSessionTx(ctx, db, sessionID)
	if err != nil {
		return "", false, err
	}
	if !found {
		return "", false, nil
	}
	defer func() { _ = tx.Rollback() }()
	messageRows, err := loadMiniMaxMessageRows(ctx, tx, sessionID)
	if err != nil {
		return "", false, err
	}
	usageRows, err := loadMiniMaxUsageRows(ctx, tx, sessionID)
	if err != nil {
		return "", false, err
	}
	contentHash := miniMaxSessionContentHash(row, messageRows, usageRows)
	if err := tx.Commit(); err != nil {
		return "", false, fmt.Errorf("committing minimax read transaction: %w", err)
	}
	return contentHash, true, nil
}

func miniMaxSessionContentHash(
	row miniMaxSessionRow, messageRows []miniMaxMessageRow, usageRows []miniMaxUsageRow,
) string {
	hasher := sha256.New()
	for _, value := range []string{
		row.sessionID,
		row.title,
		row.sessionType,
		row.workspaceDir,
		strconv.FormatBool(row.defaultWorkspace),
		row.parentSessionID,
		strconv.FormatInt(row.createdAtMs, 10),
		strconv.FormatInt(row.updatedAtMs, 10),
		row.visibility,
		strconv.FormatBool(row.archived),
		row.extraJSON,
	} {
		miniMaxWriteFingerprintField(hasher, value)
	}
	for _, message := range messageRows {
		for _, value := range []string{
			strconv.FormatInt(message.id, 10),
			message.sessionID,
			message.msgID,
			message.role,
			message.turnID,
			strconv.FormatInt(message.createdAtMs, 10),
			message.dataJSON,
			message.source,
		} {
			miniMaxWriteFingerprintField(hasher, value)
		}
	}
	for _, usage := range usageRows {
		for _, value := range []string{
			strconv.FormatInt(usage.id, 10),
			usage.sessionID,
			usage.turnID,
			usage.model,
			strconv.FormatInt(usage.ts, 10),
			strconv.FormatInt(usage.inputTokens, 10),
			strconv.FormatInt(usage.outputTokens, 10),
			strconv.FormatInt(usage.reasoningTokens, 10),
			strconv.FormatInt(usage.cacheRead, 10),
			strconv.FormatInt(usage.cacheWrite, 10),
			miniMaxCostString(usage.costUSD),
		} {
			miniMaxWriteFingerprintField(hasher, value)
		}
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func miniMaxWriteFingerprintField(hasher hash.Hash, value string) {
	_, _ = hasher.Write([]byte(strconv.Itoa(len(value))))
	_, _ = hasher.Write([]byte{':'})
	_, _ = hasher.Write([]byte(value))
}

// miniMaxCostString encodes a nullable cost so a recorded cost change
// invalidates the fingerprint and a missing one stays distinct from zero.
func miniMaxCostString(cost sql.NullFloat64) string {
	if !cost.Valid {
		return ""
	}
	return strconv.FormatFloat(cost.Float64, 'g', -1, 64)
}
