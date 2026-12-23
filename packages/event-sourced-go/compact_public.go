package eventsourced

import (
	"context"
)

// Compact folds each row's unsynced outbox chain into a single full-row event.
// Events the server has already accepted are left alone, and events reserved
// for an in-flight push are never rewritten. One transaction per row keeps
// progress durable without holding the write lock for a long compaction.
func (e *Engine) Compact(ctx context.Context) (CompactResult, error) {
	var result CompactResult
	if e.isClosed() {
		return result, ErrClosed
	}
	pairs, err := e.outboxPairs(ctx)
	if err != nil {
		return result, err
	}
	for _, pair := range pairs {
		counts, err := e.compactRow(ctx, pair.collection, pair.key)
		if err != nil {
			return result, err
		}
		result.Compacted += counts.Compacted
		result.Removed += counts.Removed
	}
	return result, nil
}

type outboxPair struct {
	collection string
	key        Key
}

func (e *Engine) outboxPairs(ctx context.Context) ([]outboxPair, error) {
	rows, err := scanRows(ctx, e.db,
		"SELECT DISTINCT collection_id, key FROM "+quoteIdent(e.schema.Outbox()))
	if err != nil {
		return nil, err
	}
	pairs := make([]outboxPair, 0, len(rows))
	for _, row := range rows {
		key, err := NormalizeKey(textValue(row, "key"))
		if err != nil {
			continue
		}
		pairs = append(pairs, outboxPair{collection: textValue(row, "collection_id"), key: key})
	}
	return pairs, nil
}

func (e *Engine) allEventsForRow(ctx context.Context, tx Executor, collection string, key Key) ([]OutboxEntry, error) {
	rows, err := scanRows(ctx, tx,
		"SELECT * FROM "+quoteIdent(e.schema.Outbox())+
			" WHERE collection_id = ? AND key = ? ORDER BY local_seq", collection, KeyString(key))
	if err != nil {
		return nil, err
	}
	events := make([]OutboxEntry, 0, len(rows))
	for _, row := range rows {
		events = append(events, outboxFromRow(row, e.keyColumn(collection)))
	}
	return events, nil
}

func (e *Engine) compactRow(ctx context.Context, collection string, key Key) (CompactResult, error) {
	var result CompactResult
	err := e.db.Write(ctx, func(tx Executor) error {
		events, err := e.allEventsForRow(ctx, tx, collection, key)
		if err != nil {
			return err
		}
		for _, life := range closedLives(events) {
			counts, err := e.compactClosedLife(ctx, tx, collection, key, life, events)
			if err != nil {
				return err
			}
			result.Compacted += counts.Compacted
			result.Removed += counts.Removed
		}

		open := openLife(events)
		chain := foldableTail(open, func(event OutboxEntry) bool {
			return mayBeOnServer(event) || e.isReserved(event.EventID)
		})
		if len(chain) < 2 || !allInsertOrUpdate(chain) {
			return nil
		}
		anchor := anchorEvent(chain, events)
		eventType, payload, previous, baseVersion := foldedBody(chain, chain[len(chain)-1].Payload, e.now().UnixMilli())
		replacement := OutboxEntry{
			EventID: e.newID(), CollectionID: collection, Type: eventType, Key: key,
			Payload: payload, Previous: previous, BaseVersion: baseVersion,
			TxID: anchor.TxID, ClientID: anchor.ClientID, SchemaVersion: anchor.SchemaVersion,
			Timestamp: anchor.Timestamp, LocalSeq: anchor.LocalSeq, IsCompaction: true,
			CompactedAt: timePointer(e.now().UnixMilli()), SyncStatus: "pending",
		}
		if err := e.replaceChain(ctx, tx, chain, replacement); err != nil {
			return err
		}
		replaced := chain[len(chain)-1].EventID
		if err := e.replaceBaseVersion(ctx, tx, collection, key, replaced, &replacement.EventID); err != nil {
			return err
		}
		result.Compacted++
		result.Removed += len(chain) - 1
		return nil
	})
	return result, err
}

// compactClosedLife shortens a span that ends in a delete. It drops the span
// only when it starts with its own unsent insert, because then the server never
// had the row. Otherwise one delete replaces the unsent events.
//
// Having no sent event in the outbox does not prove the server never had the
// row: PruneSyncedEvents removes them, and a row pulled from another device
// never had any here.
//
// life is part of rowEvents, so a base version moved here is also seen by the
// spans that follow.
func (e *Engine) compactClosedLife(ctx context.Context, tx Executor, collection string, key Key, life, rowEvents []OutboxEntry) (CompactResult, error) {
	var result CompactResult
	start := -1
	for index, event := range life {
		if !mayBeOnServer(event) {
			start = index
			break
		}
	}
	if start < 0 || life[len(life)-1].Type != MutationDelete {
		return result, nil
	}
	suffix := life[start:]
	for _, event := range suffix {
		if mayBeOnServer(event) || e.isReserved(event.EventID) {
			return result, nil
		}
	}
	oldest := suffix[0]
	current := suffix[len(suffix)-1]
	if start == 0 && oldest.Type == MutationInsert {
		for _, event := range suffix {
			if err := e.deleteOutbox(ctx, tx, event.EventID); err != nil {
				return result, err
			}
			result.Removed++
		}
		rebaseEvents(rowEvents, current.EventID, oldest.BaseVersion)
		return result, e.replaceBaseVersion(ctx, tx, collection, key, current.EventID, oldest.BaseVersion)
	}
	if len(suffix) == 1 {
		return result, nil
	}

	serverRow := current.Payload
	if start > 0 {
		serverRow = life[start-1].Payload
	} else if len(oldest.Previous) > 0 {
		serverRow = oldest.Previous
	}
	now := e.now().UnixMilli()
	replacement := OutboxEntry{
		EventID: e.newID(), CollectionID: collection, Type: MutationDelete, Key: key,
		Payload: serverRow, Previous: serverRow,
		BaseVersion: oldest.BaseVersion,
		TxID:        current.TxID, ClientID: current.ClientID, SchemaVersion: current.SchemaVersion,
		Timestamp: current.Timestamp, LocalSeq: current.LocalSeq, IsCompaction: true,
		CompactedAt: timePointer(now), SyncStatus: "pending",
	}
	if err := e.replaceChain(ctx, tx, suffix, replacement); err != nil {
		return result, err
	}
	rebaseEvents(rowEvents, current.EventID, &replacement.EventID)
	if err := e.replaceBaseVersion(ctx, tx, collection, key, current.EventID, &replacement.EventID); err != nil {
		return result, err
	}
	result.Compacted++
	result.Removed += len(suffix) - 1
	return result, nil
}

func (e *Engine) replaceChain(ctx context.Context, tx Executor, chain []OutboxEntry, replacement OutboxEntry) error {
	for _, event := range chain {
		if err := e.deleteOutbox(ctx, tx, event.EventID); err != nil {
			return err
		}
	}
	return e.insertOutbox(ctx, tx, replacement)
}

// closedLives returns the spans that end in a delete, as parts of events.
func closedLives(events []OutboxEntry) [][]OutboxEntry {
	lives := make([][]OutboxEntry, 0)
	start := 0
	for index, event := range events {
		if event.Type == MutationDelete {
			lives = append(lives, events[start:index+1])
			start = index + 1
		}
	}
	return lives
}

// rebaseEvents is replaceBaseVersion for events that are already in memory.
func rebaseEvents(events []OutboxEntry, from string, to *string) {
	for index := range events {
		base := events[index].BaseVersion
		if base != nil && *base == from {
			events[index].BaseVersion = to
		}
	}
}

func openLife(events []OutboxEntry) []OutboxEntry {
	for index := len(events) - 1; index >= 0; index-- {
		if events[index].Type == MutationDelete {
			return append([]OutboxEntry(nil), events[index+1:]...)
		}
	}
	return append([]OutboxEntry(nil), events...)
}

func stringPointer(value string) *string { return &value }

func timePointer(value int64) *int64 { return &value }
