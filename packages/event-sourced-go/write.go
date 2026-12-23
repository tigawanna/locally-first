package eventsourced

import (
	"context"
	"errors"
	"fmt"
)

// Writer is a write session. Every domain write happens immediately inside
// one transaction; the outbox events for those rows are authored when the
// session ends, from each row's net before/after state.
type Writer struct {
	engine   *Engine
	tx       Executor
	txID     string
	touched  map[string]*touchedRow
	order    []*touchedRow
	authored []OutboxEntry
}

type touchedRow struct {
	collection string
	key        Key
	before     Payload
}

func touchKey(collection string, key Key) string {
	return collection + "\x00" + KeyString(key)
}

// Write runs fn in one transaction. If fn fails, no domain row, outbox event
// or row version is kept. All events from the session share one txId.
func (e *Engine) Write(ctx context.Context, fn func(w *Writer) error) error {
	if fn == nil {
		return fmt.Errorf("es: Write requires a function")
	}
	if e.isClosed() {
		return ErrClosed
	}
	if ctx == nil {
		ctx = context.Background()
	}

	writer := &Writer{
		engine:  e,
		txID:    e.newID(),
		touched: make(map[string]*touchedRow),
	}
	err := e.db.Write(ctx, func(tx Executor) error {
		writer.tx = tx
		if err := fn(writer); err != nil {
			return err
		}
		return e.authorEvents(ctx, writer)
	})
	if err != nil {
		return err
	}

	for _, entry := range writer.authored {
		emitEntry := entry
		e.emitHook("onMutation", func() {
			if e.cfg.Hooks.OnMutation != nil {
				e.cfg.Hooks.OnMutation(ctx, emitEntry)
			}
		})
		e.notifyChange(Change{
			Collection: entry.CollectionID,
			Type:       string(entry.Type),
			Key:        entry.Key,
			Origin:     "local",
			EventID:    entry.EventID,
		})
	}
	if len(writer.authored) > 0 {
		e.nudgePending()
		e.notifyStatus(ctx)
	}
	return nil
}

// Transact runs your own SQL in one immediate transaction without authoring
// events. Use it for local-only tables or writes that must join a synced write.
func (e *Engine) Transact(ctx context.Context, fn func(tx Executor) error) error {
	if e.isClosed() {
		return ErrClosed
	}
	return e.db.Write(ctx, fn)
}

// Insert writes a new row. The key is read from the table's key column.
func (e *Engine) Insert(ctx context.Context, collection string, row any) error {
	return e.Write(ctx, func(w *Writer) error { return w.Insert(ctx, collection, row) })
}

// Update applies a patch to an existing row and records the full row after it.
func (e *Engine) Update(ctx context.Context, collection string, key any, patch map[string]any) error {
	return e.Write(ctx, func(w *Writer) error { return w.Update(ctx, collection, key, patch) })
}

// Delete removes a row and records the full deleted object. A missing row is
// a no-op, which keeps replay idempotent.
func (e *Engine) Delete(ctx context.Context, collection string, key any) error {
	return e.Write(ctx, func(w *Writer) error { return w.Delete(ctx, collection, key) })
}

func (w *Writer) touch(ctx context.Context, store RowStore, collection string, key Key) (*touchedRow, error) {
	id := touchKey(collection, key)
	if row, ok := w.touched[id]; ok {
		return row, nil
	}
	before, err := store.Get(ctx, w.tx, key)
	if err != nil {
		return nil, err
	}
	row := &touchedRow{collection: collection, key: key, before: before}
	w.touched[id] = row
	w.order = append(w.order, row)
	return row, nil
}

func (w *Writer) resolveKey(collection string, row Payload) (Key, error) {
	store, err := w.engine.store(collection)
	if err != nil {
		return nil, err
	}
	column := store.KeyColumn()
	if column == "" {
		return nil, fmt.Errorf("es: %s has no key column", collection)
	}
	value, ok := row[column]
	if !ok {
		return nil, fmt.Errorf("es: %s insert is missing key column %q", collection, column)
	}
	return NormalizeKey(value)
}

func (w *Writer) Insert(ctx context.Context, collection string, value any) error {
	store, err := w.engine.store(collection)
	if err != nil {
		return err
	}
	payload, err := NormalizePayload(value)
	if err != nil {
		return err
	}
	key, err := w.resolveKey(collection, payload)
	if err != nil {
		return err
	}
	if _, err := w.touch(ctx, store, collection, key); err != nil {
		return err
	}
	return store.Put(ctx, w.tx, payload, PutInsert)
}

func (w *Writer) Update(ctx context.Context, collection string, keyValue any, patch any) error {
	store, err := w.engine.store(collection)
	if err != nil {
		return err
	}
	key, err := NormalizeKey(keyValue)
	if err != nil {
		return err
	}
	row, err := w.touch(ctx, store, collection, key)
	if err != nil {
		return err
	}
	if row.before == nil {
		return fmt.Errorf("%w: %s/%v", ErrNotFound, collection, key)
	}

	changes, err := NormalizePayload(patch)
	if err != nil {
		return err
	}
	keyColumn := store.KeyColumn()
	if value, ok := changes[keyColumn]; ok {
		changedKey, err := NormalizeKey(value)
		if err != nil || KeyString(changedKey) != KeyString(key) {
			return fmt.Errorf("es: update cannot change the key column %q", keyColumn)
		}
		delete(changes, keyColumn)
	}

	next := make(Payload, len(row.before)+len(changes))
	for column, value := range row.before {
		next[column] = value
	}
	for column, value := range changes {
		next[column] = value
	}
	return store.Put(ctx, w.tx, next, PutUpdate)
}

func (w *Writer) Delete(ctx context.Context, collection string, keyValue any) error {
	store, err := w.engine.store(collection)
	if err != nil {
		return err
	}
	key, err := NormalizeKey(keyValue)
	if err != nil {
		return err
	}
	row, err := w.touch(ctx, store, collection, key)
	if err != nil {
		return err
	}
	if row.before == nil {
		return nil
	}
	_, err = store.Delete(ctx, w.tx, key)
	return err
}

type netChange struct {
	row   *touchedRow
	after Payload
	typ   MutationType
}

func (e *Engine) authorEvents(ctx context.Context, writer *Writer) error {
	changes := make([]netChange, 0, len(writer.order))
	for _, row := range writer.order {
		store, err := e.store(row.collection)
		if err != nil {
			return err
		}
		if store.IsLocalOnly() {
			continue
		}
		after, err := store.Get(ctx, writer.tx, row.key)
		if err != nil {
			return err
		}
		if PayloadsEqual(row.before, after) {
			continue
		}
		eventType := MutationUpdate
		if row.before == nil {
			eventType = MutationInsert
		}
		if after == nil {
			eventType = MutationDelete
		}
		changes = append(changes, netChange{row: row, after: after, typ: eventType})
	}
	if len(changes) == 0 {
		return nil
	}

	preservePlace := len(changes) == 1
	now := e.now().UnixMilli()
	for _, change := range changes {
		entry, err := e.buildEvent(ctx, writer, change, now, preservePlace)
		if err != nil {
			return err
		}
		if err := e.insertOutbox(ctx, writer.tx, entry); err != nil {
			return err
		}
		if err := e.setRowVersion(ctx, writer.tx, entry.CollectionID, entry.Key, entry.EventID, nil); err != nil {
			return err
		}
		writer.authored = append(writer.authored, entry)
	}
	return nil
}

func (e *Engine) buildEvent(ctx context.Context, writer *Writer, change netChange, now int64, preservePlace bool) (OutboxEntry, error) {
	entry := OutboxEntry{
		EventID:       e.newID(),
		CollectionID:  change.row.collection,
		Type:          change.typ,
		Key:           change.row.key,
		Payload:       change.after,
		Previous:      change.row.before,
		TxID:          writer.txID,
		ClientID:      e.clientID,
		SchemaVersion: e.cfg.EventSchemaVersion,
		Timestamp:     now,
		LocalSeq:      -1,
		SyncStatus:    "pending",
	}
	if entry.Type == MutationInsert {
		entry.Previous = nil
	}
	if entry.Type == MutationDelete {
		// Delete events carry the whole deleted object, not just its key.
		entry.Payload = change.row.before
		entry.Previous = change.row.before
	}
	baseVersion, err := e.readRowVersion(ctx, writer.tx, entry.CollectionID, entry.Key)
	if err != nil {
		return entry, err
	}
	entry.BaseVersion = baseVersion

	if entry.Type == MutationUpdate && e.cfg.CompactOnWrite {
		chain, err := e.readChain(ctx, writer.tx, entry.CollectionID, entry.Key)
		if err != nil {
			return entry, err
		}
		tail := foldableTail(eventsAfterLastDelete(chain), func(event OutboxEntry) bool {
			// If the server took an event whose answer was lost, a fold based on
			// the version before it would be refused as stale.
			return e.isReserved(event.EventID) || (e.cfg.ConflictDetection && mayBeOnServer(event))
		})
		if len(tail) > 0 && allInsertOrUpdate(tail) {
			anchor := anchorEvent(tail, chain)
			eventType, payload, previous, foldedBase := foldedBody(tail, entry.Payload, now)
			entry.Type = eventType
			entry.Payload = payload
			entry.Previous = previous
			entry.BaseVersion = foldedBase
			entry.IsCompaction = true
			entry.CompactedAt = &now
			// A new payload always gets a new event id: an earlier push may
			// have sent the old payload under the anchor's id.
			if preservePlace {
				entry.TxID = anchor.TxID
				entry.Timestamp = anchor.Timestamp
				entry.LocalSeq = anchor.LocalSeq
			}
			for _, old := range tail {
				if err := e.deleteOutbox(ctx, writer.tx, old.EventID); err != nil {
					return entry, err
				}
			}
		}
	}

	if entry.LocalSeq < 0 {
		entry.LocalSeq, err = e.nextLocalSeq(ctx, writer.tx)
		if err != nil {
			return entry, err
		}
	}
	return entry, nil
}

func (e *Engine) isReserved(eventID string) bool {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.reserved[eventID]
}

func (e *Engine) insertOutbox(ctx context.Context, tx Executor, entry OutboxEntry) error {
	statement := "INSERT INTO " + quoteIdent(e.schema.Outbox()) + " (" +
		"event_id, collection_id, type, key, payload, previous, tx_id, client_id, " +
		"schema_version, base_version, timestamp, local_seq, global_seq, is_synced, " +
		"sync_status, attempt_count, last_attempt_at, next_attempt_at, last_error, " +
		"last_error_code, retryable, is_compaction, compacted_at" +
		") VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
	payload, err := entry.Payload.JSON()
	if err != nil {
		return err
	}
	var previous any
	if len(entry.Previous) > 0 {
		previous, err = entry.Previous.JSON()
		if err != nil {
			return err
		}
	}
	_, err = tx.ExecContext(ctx, statement,
		entry.EventID, entry.CollectionID, string(entry.Type), KeyString(entry.Key),
		payload, previous, entry.TxID, entry.ClientID, entry.SchemaVersion,
		entry.BaseVersion, entry.Timestamp, entry.LocalSeq, entry.GlobalSeq,
		boolToInt(entry.IsSynced), entry.SyncStatus, entry.AttemptCount,
		entry.LastAttemptAt, entry.NextAttemptAt, entry.LastError, entry.LastErrorCode,
		entry.Retryable, boolToInt(entry.IsCompaction), entry.CompactedAt,
	)
	if err != nil {
		return fmt.Errorf("es: append outbox event: %w", err)
	}
	return nil
}

func (e *Engine) deleteOutbox(ctx context.Context, tx Executor, eventID string) error {
	_, err := tx.ExecContext(ctx, "DELETE FROM "+quoteIdent(e.schema.Outbox())+" WHERE event_id = ?", eventID)
	return err
}

func (e *Engine) readChain(ctx context.Context, tx Executor, collection string, key Key) ([]OutboxEntry, error) {
	rows, err := scanRows(ctx, tx,
		"SELECT * FROM "+quoteIdent(e.schema.Outbox())+
			" WHERE collection_id = ? AND key = ? AND is_synced = 0 ORDER BY local_seq",
		collection, KeyString(key))
	if err != nil {
		return nil, err
	}
	chain := make([]OutboxEntry, 0, len(rows))
	keyColumn := e.keyColumn(collection)
	for _, row := range rows {
		chain = append(chain, outboxFromRow(row, keyColumn))
	}
	return chain, nil
}

func (e *Engine) nextLocalSeq(ctx context.Context, tx Executor) (int64, error) {
	maxSequence := int64(-1)
	for _, table := range []string{e.schema.Outbox(), e.schema.DeadLetter()} {
		row, err := scanRow(ctx, tx,
			"SELECT COALESCE(MAX(local_seq), -1) AS seq FROM "+quoteIdent(table))
		if err != nil {
			return 0, err
		}
		if value := intValue(row, "seq"); value > maxSequence {
			maxSequence = value
		}
	}
	return maxSequence + 1, nil
}

func (e *Engine) readRowVersion(ctx context.Context, tx Executor, collection string, key Key) (*string, error) {
	row, err := scanRow(ctx, tx,
		"SELECT * FROM "+quoteIdent(e.schema.RowVersions())+" WHERE collection_id = ? AND key = ?",
		collection, KeyString(key))
	if err != nil || row == nil {
		return nil, err
	}
	version := rowVersionFromRow(row).Version
	return &version, nil
}

// setRowVersion records the event a row shows. global_seq is the highest server
// sequence the row contains, so a local edit (nil globalSeq) keeps the stored
// one: the edit is a full row built on that state.
func (e *Engine) setRowVersion(ctx context.Context, tx Executor, collection string, key Key, version string, globalSeq *int64) error {
	statement := "INSERT INTO " + quoteIdent(e.schema.RowVersions()) +
		" (collection_id, key, version, global_seq) VALUES (?, ?, ?, ?) " +
		"ON CONFLICT(collection_id, key) DO UPDATE SET version = excluded.version, global_seq = COALESCE(excluded.global_seq, global_seq)"
	_, err := tx.ExecContext(ctx, statement, collection, KeyString(key), version, globalSeq)
	return err
}

// showsNewerQueuedEdit is true when the row shows a local edit that is still
// queued and is not eventID. That edit contains eventID, so applying eventID
// to the row would undo it.
func (e *Engine) showsNewerQueuedEdit(ctx context.Context, tx Executor, collection string, key Key, eventID string) (bool, error) {
	row, err := scanRow(ctx, tx,
		"SELECT 1 AS found FROM "+quoteIdent(e.schema.RowVersions())+" rv"+
			" JOIN "+quoteIdent(e.schema.Outbox())+" o ON o.event_id = rv.version"+
			" WHERE rv.collection_id = ? AND rv.key = ? AND o.is_synced = 0 AND o.event_id <> ?",
		collection, KeyString(key), eventID)
	return row != nil, err
}

// markContained records that the row already contains the event at globalSeq,
// without changing the row or its version.
func (e *Engine) markContained(ctx context.Context, tx Executor, collection string, key Key, globalSeq int64) error {
	_, err := tx.ExecContext(ctx,
		"UPDATE "+quoteIdent(e.schema.RowVersions())+" SET global_seq = ?"+
			" WHERE collection_id = ? AND key = ? AND (global_seq IS NULL OR global_seq < ?)",
		globalSeq, collection, KeyString(key), globalSeq)
	return err
}

// replaceBaseVersion is called when the event from leaves the outbox and the
// server will never have it. Queued events based on it, and the row itself,
// move to the version to. A nil to means the row was never on the server.
func (e *Engine) replaceBaseVersion(ctx context.Context, tx Executor, collection string, key Key, from string, to *string) error {
	if _, err := tx.ExecContext(ctx,
		"UPDATE "+quoteIdent(e.schema.Outbox())+" SET base_version = ?"+
			" WHERE collection_id = ? AND key = ? AND is_synced = 0 AND base_version = ?",
		to, collection, KeyString(key), from); err != nil {
		return err
	}
	rowVersions := quoteIdent(e.schema.RowVersions())
	where := " WHERE collection_id = ? AND key = ? AND version = ?"
	if to == nil {
		_, err := tx.ExecContext(ctx, "DELETE FROM "+rowVersions+where, collection, KeyString(key), from)
		return err
	}
	_, err := tx.ExecContext(ctx, "UPDATE "+rowVersions+" SET version = ?"+where,
		*to, collection, KeyString(key), from)
	return err
}

func isUnknownCollection(err error) bool { return errors.Is(err, ErrUnknownCollection) }
