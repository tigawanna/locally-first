package eventsourced

import (
	"context"
	"errors"
	"fmt"
)

type replayEventInput struct {
	EventID       string
	CollectionID  string
	Type          MutationType
	Key           Key
	Payload       Payload
	Previous      Payload
	SchemaVersion int
	GlobalSeq     int64
	ClientID      *string
	Timestamp     int64
}

// ReplayOutcome is what happened to one pulled event.
type ReplayOutcome struct {
	Status string // applied | skipped | halted | deadLettered
	Reason string
	Err    error
}

// ReplaySummary counts one drain of the inbox.
type ReplaySummary struct {
	Applied      int
	Skipped      int
	DeadLettered int
}

var errReplayFailed = errors.New("es: replay mutation failed")

func replayFromInbox(entry InboxEntry) replayEventInput {
	return replayEventInput{
		EventID:       entry.EventID,
		CollectionID:  entry.CollectionID,
		Type:          entry.Type,
		Key:           entry.Key,
		Payload:       entry.Payload,
		Previous:      entry.Previous,
		SchemaVersion: entry.SchemaVersion,
		GlobalSeq:     entry.GlobalSeq,
		ClientID:      entry.ClientID,
		Timestamp:     entry.Timestamp,
	}
}

// replayEvent applies one event inside the caller's transaction. State and the
// row watermark change together, or not at all.
func (e *Engine) replayEvent(ctx context.Context, tx Executor, event replayEventInput) ReplayOutcome {
	if reservedCollectionIDs[event.CollectionID] {
		return ReplayOutcome{Status: "skipped", Reason: "reserved collection"}
	}
	store, ok := e.stores[event.CollectionID]
	if !ok {
		return e.unresolvable(event, fmt.Sprintf("unknown collection %q", event.CollectionID))
	}
	if store.IsLocalOnly() {
		return ReplayOutcome{Status: "skipped", Reason: "local-only collection"}
	}

	migrated, outcome := e.upcast(event)
	if outcome != nil {
		return *outcome
	}
	event = migrated

	watermark, err := e.readGlobalSeq(ctx, tx, event.CollectionID, event.Key)
	if err != nil {
		return ReplayOutcome{Status: "failed", Err: err}
	}
	if watermark != nil && *watermark >= event.GlobalSeq {
		return ReplayOutcome{Status: "skipped", Reason: "event is older than the row watermark"}
	}

	var applyErr error
	switch event.Type {
	case MutationInsert, MutationUpdate:
		applyErr = store.Put(ctx, tx, e.filteredPayload(event.CollectionID, event.Payload), PutUpsert)
	case MutationDelete:
		_, applyErr = store.Delete(ctx, tx, event.Key)
	default:
		applyErr = fmt.Errorf("es: unknown mutation type %q", event.Type)
	}
	if applyErr != nil {
		e.log.Warn("replay mutation failed", "eventId", event.EventID, "error", applyErr)
		return ReplayOutcome{Status: "failed", Err: applyErr}
	}

	if err := e.setRowVersion(ctx, tx, event.CollectionID, event.Key, event.EventID, &event.GlobalSeq); err != nil {
		return ReplayOutcome{Status: "failed", Err: err}
	}
	return ReplayOutcome{Status: "applied"}
}

func (e *Engine) upcast(event replayEventInput) (replayEventInput, *ReplayOutcome) {
	version := event.SchemaVersion
	if version == e.cfg.EventSchemaVersion {
		return event, nil
	}
	upcastable := Upcastable{
		EventID: event.EventID, CollectionID: event.CollectionID, Type: event.Type,
		Key: event.Key, Payload: event.Payload, Previous: event.Previous, SchemaVersion: version,
	}
	if e.cfg.UpcastEvent != nil {
		migrated, ok := e.cfg.UpcastEvent(upcastable)
		if !ok {
			return event, &ReplayOutcome{Status: "skipped", Reason: "upcaster dropped the event"}
		}
		event.Payload = migrated.Payload
		event.Previous = migrated.Previous
		event.Type = migrated.Type
		event.Key = migrated.Key
		event.SchemaVersion = migrated.SchemaVersion
		return event, nil
	}
	if version > e.cfg.EventSchemaVersion {
		result := e.unresolvable(event,
			fmt.Sprintf("event schema version %d is newer than supported version %d", version, e.cfg.EventSchemaVersion))
		return event, &result
	}
	e.log.Warn("replaying older event schema version without an upcaster",
		"eventId", event.EventID, "version", version, "current", e.cfg.EventSchemaVersion)
	return event, nil
}

func (e *Engine) unresolvable(event replayEventInput, reason string) ReplayOutcome {
	if e.cfg.UnknownEventHandling == "fail" {
		return ReplayOutcome{Status: "halted", Reason: reason}
	}
	return ReplayOutcome{Status: "skipped", Reason: reason}
}

func (e *Engine) filteredPayload(collection string, payload Payload) Payload {
	compiled, ok := e.compiled[collection]
	if !ok {
		return payload
	}
	filtered := make(Payload, len(payload))
	for _, column := range compiled.columns {
		if value, ok := payload[column]; ok {
			filtered[column] = value
		}
	}
	return filtered
}

func (e *Engine) readGlobalSeq(ctx context.Context, tx Executor, collection string, key Key) (*int64, error) {
	row, err := scanRow(ctx, tx,
		"SELECT global_seq FROM "+quoteIdent(e.schema.RowVersions())+
			" WHERE collection_id = ? AND key = ?", collection, KeyString(key))
	if err != nil || row == nil {
		return nil, err
	}
	return nullableInt(row, "global_seq"), nil
}

// applyInboxEvent replays one inbox row. A failed apply is rolled back and its
// attempt recorded separately, then retried or parked in the dead-letter queue.
func (e *Engine) applyInboxEvent(ctx context.Context, entry InboxEntry) (ReplayOutcome, error) {
	var outcome ReplayOutcome
	err := e.db.Write(ctx, func(tx Executor) error {
		if err := e.insertInbox(ctx, tx, replayFromInbox(entry)); err != nil {
			return err
		}
		outcome = e.replayEvent(ctx, tx, replayFromInbox(entry))
		switch outcome.Status {
		case "applied":
			return e.resolveInbox(ctx, tx, entry.EventID, false, "")
		case "skipped":
			return e.resolveInbox(ctx, tx, entry.EventID, true, outcome.Reason)
		case "halted":
			return nil // leave unresolved; the cursor must not move past it
		case "failed":
			return errReplayFailed // roll back domain writes and row version
		default:
			return fmt.Errorf("es: unknown replay outcome %q", outcome.Status)
		}
	})
	if err != nil && !errors.Is(err, errReplayFailed) {
		return outcome, err
	}
	if outcome.Status != "failed" {
		e.emitReplayHooks(ctx, entry, outcome)
		return outcome, nil
	}

	attempts, err := e.recordInboxFailure(ctx, entry.EventID, outcome.Err.Error())
	if err != nil {
		return outcome, err
	}
	if attempts < e.cfg.Retry.MaxAttempts {
		e.log.Warn("replay failed; retrying on a later sync",
			"eventId", entry.EventID, "attempt", attempts, "limit", e.cfg.Retry.MaxAttempts)
		return ReplayOutcome{Status: "halted", Reason: "retry"}, nil
	}

	dead := deadLetterFromInbox(entry, "replayFailed", outcome.Err.Error(), attempts, e.now().UnixMilli())
	err = e.db.Write(ctx, func(tx Executor) error {
		if err := e.insertDeadLetter(ctx, tx, dead); err != nil {
			return err
		}
		return e.resolveInbox(ctx, tx, entry.EventID, true, "replayFailed")
	})
	if err != nil {
		return outcome, err
	}
	e.emitHook("onDeadLetter", func() {
		if e.cfg.Hooks.OnDeadLetter != nil {
			e.cfg.Hooks.OnDeadLetter(ctx, dead)
		}
	})
	return ReplayOutcome{Status: "deadLettered", Reason: "replayFailed"}, nil
}

func (e *Engine) emitReplayHooks(ctx context.Context, entry InboxEntry, outcome ReplayOutcome) {
	switch outcome.Status {
	case "applied":
		e.emitHook("onEventApplied", func() {
			if e.cfg.Hooks.OnEventApplied != nil {
				e.cfg.Hooks.OnEventApplied(ctx, entry.EventID, entry.CollectionID, entry.Type, entry.Key)
			}
		})
		e.notifyChange(Change{
			Collection: entry.CollectionID, Type: string(entry.Type), Key: entry.Key,
			Origin: "remote", EventID: entry.EventID,
		})
	case "skipped":
		e.emitHook("onEventSkipped", func() {
			if e.cfg.Hooks.OnEventSkipped != nil {
				e.cfg.Hooks.OnEventSkipped(ctx, entry.EventID, entry.CollectionID, outcome.Reason)
			}
		})
	}
}

// drainInbox applies every unresolved row in globalSeq order, stopping at the
// first event that must be retried later.
func (e *Engine) drainInbox(ctx context.Context) (ReplaySummary, error) {
	var summary ReplaySummary
	entries, err := e.unresolvedInbox(ctx, e.db)
	if err != nil {
		return summary, err
	}
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		outcome, err := e.applyInboxEvent(ctx, entry)
		if err != nil {
			return summary, err
		}
		switch outcome.Status {
		case "applied":
			summary.Applied++
		case "skipped":
			summary.Skipped++
		case "deadLettered":
			summary.DeadLettered++
		case "halted":
			return summary, nil
		}
	}
	return summary, nil
}

// readPullCursor reads the durable cursor from syncmeta. Inbox rows are never
// used as a fallback: this engine has no legacy databases to upgrade.
func (e *Engine) readPullCursor(ctx context.Context) (int64, error) {
	row, err := scanRow(ctx, e.db,
		"SELECT pull_cursor FROM "+quoteIdent(e.schema.SyncMeta())+" WHERE id = 1")
	if err != nil {
		return 0, err
	}
	return intValue(row, "pull_cursor"), nil
}
