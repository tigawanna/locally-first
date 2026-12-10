package eventsourced

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"sort"
	"sync"
	"time"
)

// Engine is an event-sourced database. Create one with Open and close it with
// Close. The host app owns the underlying *sql.DB.
type Engine struct {
	db       DB
	cfg      Config
	now      func() time.Time
	newID    func() string
	log      *slog.Logger
	schema   Schema
	stores   map[string]RowStore
	compiled map[string]*compiledTable
	order    []string

	mu              sync.Mutex
	clientID        string
	syncEnabled     bool
	closed          bool
	syncing         bool
	reserved        map[string]bool
	changeListeners map[uint64]func(Change)
	statusListeners map[uint64]func(SyncStatus)
	listenerSeq     uint64
	syncGate        chan struct{}
	pendingNotify   chan struct{}
	pushLimits      PushLimits
}

// Open validates the schema, resolves the durable client identity and sync
// preference, and returns a ready engine.
func Open(ctx context.Context, db DB, cfg Config, stores ...RowStore) (*Engine, error) {
	if db == nil {
		return nil, fmt.Errorf("es: Open requires a DB")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	cfg = resolveConfig(cfg)
	if !validSchemaPrefix(cfg.SchemaPrefix) {
		return nil, fmt.Errorf("es: invalid schema prefix %q", cfg.SchemaPrefix)
	}

	engine := &Engine{
		db:              db,
		cfg:             cfg,
		now:             cfg.Now,
		newID:           cfg.NewID,
		log:             cfg.Logger,
		schema:          Schema{Prefix: cfg.SchemaPrefix},
		stores:          make(map[string]RowStore, len(stores)),
		compiled:        make(map[string]*compiledTable, len(stores)),
		reserved:        make(map[string]bool),
		changeListeners: make(map[uint64]func(Change)),
		statusListeners: make(map[uint64]func(SyncStatus)),
		syncGate:        make(chan struct{}, 1),
		pendingNotify:   make(chan struct{}, 1),
		pushLimits:      PushLimits{BatchSize: cfg.PushBatchSize, MaxBytes: cfg.MaxPushBytes},
	}

	var descriptors []*Table
	var jsonTables []*JSONTable
	for _, store := range stores {
		if store == nil {
			return nil, fmt.Errorf("es: nil RowStore")
		}
		id := store.CollectionID()
		if id == "" {
			return nil, fmt.Errorf("es: RowStore has an empty collection id")
		}
		if reservedCollectionIDs[id] {
			return nil, fmt.Errorf("%w: %s", ErrReservedCollection, id)
		}
		if _, exists := engine.stores[id]; exists {
			return nil, fmt.Errorf("es: duplicate collection id %q", id)
		}
		engine.stores[id] = store
		if table, ok := store.(*Table); ok {
			compiled, err := compileTable(table)
			if err != nil {
				return nil, err
			}
			engine.compiled[id] = compiled
			descriptors = append(descriptors, table)
		}
		if table, ok := store.(*JSONTable); ok {
			jsonTables = append(jsonTables, table)
		}
		engine.order = append(engine.order, id)
	}
	sort.Strings(engine.order)

	if err := verifySchema(ctx, db, cfg.SchemaPrefix, descriptors); err != nil {
		return nil, err
	}
	if err := verifyJSONTables(ctx, db, jsonTables); err != nil {
		return nil, err
	}
	if err := engine.loadSyncMeta(ctx); err != nil {
		return nil, err
	}
	// Replay rows left unresolved by a previous session before handing the
	// engine to the app, so seeders and readers see the same state as the server.
	if _, err := engine.drainInbox(ctx); err != nil {
		return nil, err
	}
	cursor, err := engine.readPullCursor(ctx)
	if err != nil {
		return nil, err
	}
	engine.emitHook("onReady", func() {
		if cfg.Hooks.OnReady != nil {
			cfg.Hooks.OnReady(ctx, engine.clientID, cursor)
		}
	})
	return engine, nil
}

func resolveConfig(config Config) Config {
	if config.PullOverlap < 0 {
		config.PullOverlap = 0
	}
	if config.MaxPullPages <= 0 {
		config.MaxPullPages = 1000
	}
	if config.EventSchemaVersion <= 0 {
		config.EventSchemaVersion = 1
	}
	if config.PushBatchSize <= 0 {
		config.PushBatchSize = 20
	}
	if config.PushBatchSize > 100 {
		config.PushBatchSize = 100
	}
	if config.Retry.MaxAttempts <= 0 {
		config.Retry.MaxAttempts = 8
	}
	if config.Retry.BaseDelay < 0 {
		config.Retry.BaseDelay = time.Second
	}
	if config.Retry.MaxDelay < 0 {
		config.Retry.MaxDelay = 5 * time.Minute
	}
	if config.SchemaPrefix == "" {
		config.SchemaPrefix = DefaultSchemaPrefix
	}
	if config.UnknownEventHandling == "" {
		config.UnknownEventHandling = "skip"
	}
	if config.BackendMismatch == "" {
		config.BackendMismatch = "resetCursor"
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.NewID == nil {
		config.NewID = NewEventID
	}
	if config.Logger == nil {
		config.Logger = slog.New(slog.NewTextHandler(io.Discard, nil))
	}
	return config
}

func (e *Engine) loadSyncMeta(ctx context.Context) error {
	table := quoteIdent(e.schema.SyncMeta())
	return e.db.Write(ctx, func(tx Executor) error {
		initialClientID := e.cfg.ClientID
		if initialClientID == "" {
			initialClientID = e.newID()
		}
		statement := "INSERT INTO " + table + " (id, client_id, backend_id, pull_cursor, is_sync_enabled, last_sync_at, last_error) " +
			"VALUES (1, ?, NULL, 0, 1, NULL, NULL) ON CONFLICT(id) DO NOTHING"
		if _, err := tx.ExecContext(ctx, statement, initialClientID); err != nil {
			return fmt.Errorf("es: seed sync meta: %w", err)
		}
		row, err := scanRow(ctx, tx, "SELECT * FROM "+table+" WHERE id = 1")
		if err != nil {
			return err
		}
		if row == nil {
			return fmt.Errorf("es: sync meta row is missing")
		}
		stored := syncMetaFromRow(row)

		clientID := stored.ClientID
		if e.cfg.ClientID != "" {
			clientID = e.cfg.ClientID
		}
		if clientID == "" {
			clientID = e.newID()
		}
		syncEnabled := stored.SyncEnabled
		patch := make(map[string]any)
		if clientID != stored.ClientID {
			patch["client_id"] = clientID
		}
		if e.cfg.SyncEnabled != nil {
			syncEnabled = *e.cfg.SyncEnabled
			patch["is_sync_enabled"] = boolToInt(syncEnabled)
		}
		if len(patch) > 0 {
			if err := execPatch(ctx, tx, e.schema.SyncMeta(), "id", int64(1), patch); err != nil {
				return err
			}
		}
		e.clientID = clientID
		e.syncEnabled = syncEnabled
		return nil
	})
}

// Close stops new work. It never closes the host app's *sql.DB.
func (e *Engine) Close() error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.closed = true
	return nil
}

func (e *Engine) isClosed() bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.closed
}

func (e *Engine) store(id string) (RowStore, error) {
	store, ok := e.stores[id]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownCollection, id)
	}
	return store, nil
}

func (e *Engine) keyColumn(id string) string {
	if compiled, ok := e.compiled[id]; ok {
		return compiled.table.Key
	}
	if store, ok := e.stores[id]; ok {
		return store.KeyColumn()
	}
	return ""
}

// storeKeys lists every key a collection holds.
func (e *Engine) storeKeys(ctx context.Context, tx Executor, id string) ([]Key, error) {
	store := e.stores[id]
	if lister, ok := store.(KeyLister); ok {
		return lister.Keys(ctx, tx)
	}
	rows, err := scanRows(ctx, tx,
		"SELECT "+quoteIdent(store.KeyColumn())+" AS key FROM "+quoteIdent(e.sqlTableName(id)))
	if err != nil {
		return nil, err
	}
	keys := make([]Key, 0, len(rows))
	for _, row := range rows {
		if key, err := NormalizeKey(row["key"]); err == nil {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

func (e *Engine) sqlTableName(id string) string {
	if compiled, ok := e.compiled[id]; ok {
		return compiled.table.Name
	}
	return id
}

func boolToInt(value bool) int64 {
	if value {
		return 1
	}
	return 0
}

// SubscribeChanges registers a listener for materialised row changes and
// returns an unsubscribe function. Listeners run after the commit, outside all
// locks, so they may call back into the engine.
func (e *Engine) SubscribeChanges(listener func(Change)) func() {
	if listener == nil {
		return func() {}
	}
	e.mu.Lock()
	e.listenerSeq++
	id := e.listenerSeq
	e.changeListeners[id] = listener
	e.mu.Unlock()
	return func() {
		e.mu.Lock()
		delete(e.changeListeners, id)
		e.mu.Unlock()
	}
}

// SubscribeSyncStatus emits the current status immediately and after every
// change to it.
func (e *Engine) SubscribeSyncStatus(listener func(SyncStatus)) func() {
	if listener == nil {
		return func() {}
	}
	e.mu.Lock()
	e.listenerSeq++
	id := e.listenerSeq
	e.statusListeners[id] = listener
	e.mu.Unlock()

	status, err := e.SyncStatus(context.Background())
	if err == nil {
		e.emitHook("status", func() { listener(status) })
	}
	return func() {
		e.mu.Lock()
		delete(e.statusListeners, id)
		e.mu.Unlock()
	}
}

func (e *Engine) notifyChange(change Change) {
	e.mu.Lock()
	listeners := make([]func(Change), 0, len(e.changeListeners))
	for _, listener := range e.changeListeners {
		listeners = append(listeners, listener)
	}
	e.mu.Unlock()
	for _, listener := range listeners {
		e.emitHook("change", func() { listener(change) })
	}
}

func (e *Engine) notifyStatus(ctx context.Context) {
	status, err := e.SyncStatus(ctx)
	if err != nil {
		return
	}
	e.mu.Lock()
	listeners := make([]func(SyncStatus), 0, len(e.statusListeners))
	for _, listener := range e.statusListeners {
		listeners = append(listeners, listener)
	}
	e.mu.Unlock()
	for _, listener := range listeners {
		e.emitHook("status", func() { listener(status) })
	}
}

func (e *Engine) nudgePending() {
	select {
	case e.pendingNotify <- struct{}{}:
	default:
	}
}

func (e *Engine) acquireSyncGate(ctx context.Context) error {
	select {
	case e.syncGate <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (e *Engine) releaseSyncGate() { <-e.syncGate }

// SyncEnabled returns the in-memory preference; SetSyncEnabled persists it.
func (e *Engine) SyncEnabled(ctx context.Context) (bool, error) {
	if e.isClosed() {
		return false, ErrClosed
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.syncEnabled, nil
}

// SetSyncEnabled updates the in-memory gate immediately and persists it.
func (e *Engine) SetSyncEnabled(ctx context.Context, enabled bool) error {
	if e.isClosed() {
		return ErrClosed
	}
	err := e.db.Write(ctx, func(tx Executor) error {
		return execPatch(ctx, tx, e.schema.SyncMeta(), "id", int64(1),
			map[string]any{"is_sync_enabled": boolToInt(enabled)})
	})
	if err != nil {
		return err
	}
	e.mu.Lock()
	e.syncEnabled = enabled
	e.mu.Unlock()
	e.notifyStatus(ctx)
	return nil
}

// SyncStatus reads counts and durable sync state.
func (e *Engine) SyncStatus(ctx context.Context) (SyncStatus, error) {
	var status SyncStatus
	if ctx == nil {
		ctx = context.Background()
	}
	row, err := scanRow(ctx, e.db,
		"SELECT COUNT(*) AS pending, COALESCE(SUM(CASE WHEN sync_status = 'failed' THEN 1 ELSE 0 END), 0) AS failed FROM "+
			quoteIdent(e.schema.Outbox())+" WHERE is_synced = 0")
	if err != nil {
		return status, err
	}
	status.PendingCount = int(intValue(row, "pending"))
	status.FailedCount = int(intValue(row, "failed"))
	status.IsSynced = status.PendingCount == 0

	row, err = scanRow(ctx, e.db, "SELECT COUNT(*) AS total FROM "+quoteIdent(e.schema.DeadLetter()))
	if err != nil {
		return status, err
	}
	status.DeadLetterCount = int(intValue(row, "total"))

	row, err = scanRow(ctx, e.db, "SELECT * FROM "+quoteIdent(e.schema.SyncMeta())+" WHERE id = 1")
	if err != nil {
		return status, err
	}
	if row != nil {
		meta := syncMetaFromRow(row)
		status.PullCursor = meta.PullCursor
		status.BackendID = meta.BackendID
		status.LastSyncAt = meta.LastSyncAt
		status.LastError = meta.LastError
	}

	e.mu.Lock()
	status.IsSyncing = e.syncing
	e.mu.Unlock()
	return status, nil
}

// SyncResultWithErrors joins phase errors for callers that only check error.
func SyncResultWithErrors(result SyncResult) error {
	return errors.Join(result.Errors...)
}
