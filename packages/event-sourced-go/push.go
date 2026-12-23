package eventsourced

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"time"
)

// PushOutcome reports one push pass.
type PushOutcome struct {
	Pushed       int
	DeadLettered int
	Errors       []error
}

type txGroup struct {
	entries []OutboxEntry
	bytes   int
}

type pushBatch struct {
	groups []txGroup
	count  int
	bytes  int
}

type postResult struct {
	confirmed []PushConfirmation
	failed    []PushFailure
	tooLarge  []OutboxEntry
	unsent    []OutboxEntry
	err       error
}

func backoffDelay(attemptCount int, config RetryConfig) time.Duration {
	exponent := attemptCount - 1
	if exponent < 0 {
		exponent = 0
	}
	if exponent > 62 {
		return config.MaxDelay
	}
	delay := time.Duration(float64(config.BaseDelay) * math.Pow(2, float64(exponent)))
	if delay > config.MaxDelay {
		return config.MaxDelay
	}
	return delay
}

func toOutboundEvent(entry OutboxEntry, sendPrevious, sendBaseVersion bool) OutboundEvent {
	event := OutboundEvent{
		EventID:       entry.EventID,
		CollectionID:  entry.CollectionID,
		Type:          entry.Type,
		Key:           entry.Key,
		Payload:       entry.Payload,
		TxID:          entry.TxID,
		ClientID:      entry.ClientID,
		SchemaVersion: entry.SchemaVersion,
		Timestamp:     entry.Timestamp,
	}
	if sendPrevious {
		event.Previous = &entry.Previous
	}
	if sendBaseVersion {
		event.BaseVersion = entry.BaseVersion
	}
	if entry.IsCompaction {
		event.Compaction = true
		event.CompactedAt = entry.CompactedAt
	}
	return event
}

func outboundJSONBytes(entry OutboxEntry, sendPrevious, sendBaseVersion bool) int {
	encoded, err := json.Marshal(toOutboundEvent(entry, sendPrevious, sendBaseVersion))
	if err != nil {
		return 0
	}
	return len(encoded) + 1 // comma or array bracket
}

func groupByTx(events []OutboxEntry) []txGroup {
	groups := make([]txGroup, 0)
	for index := 0; index < len(events); {
		txID := events[index].TxID
		group := txGroup{}
		for index < len(events) && events[index].TxID == txID {
			group.entries = append(group.entries, events[index])
			index++
		}
		groups = append(groups, group)
	}
	return groups
}

func packBatches(groups []txGroup, size int, maxBytes int64, sendPrevious, sendBaseVersion bool) ([]pushBatch, []OutboxEntry) {
	batches := make([]pushBatch, 0)
	oversized := make([]OutboxEntry, 0)
	current := pushBatch{bytes: 1}
	closeBatch := func() {
		if current.count > 0 {
			batches = append(batches, current)
		}
		current = pushBatch{bytes: 1}
	}

	for _, group := range groups {
		group.bytes = 0
		for _, entry := range group.entries {
			group.bytes += outboundJSONBytes(entry, sendPrevious, sendBaseVersion)
		}
		if maxBytes > 0 && int64(group.bytes+1) > maxBytes {
			oversized = append(oversized, group.entries...)
			continue
		}

		currentRows := make(map[string]bool)
		for _, existing := range current.groups {
			for _, entry := range existing.entries {
				currentRows[entry.CollectionID+"\x00"+KeyString(entry.Key)] = true
			}
		}
		overlapsRow := false
		for _, entry := range group.entries {
			if currentRows[entry.CollectionID+"\x00"+KeyString(entry.Key)] {
				overlapsRow = true
				break
			}
		}
		overCount := current.count+len(group.entries) > size
		overBytes := maxBytes > 0 && int64(current.bytes+group.bytes) > maxBytes
		if current.count > 0 && (overCount || overBytes || overlapsRow) {
			closeBatch()
		}
		current.groups = append(current.groups, group)
		current.count += len(group.entries)
		current.bytes += group.bytes
		if current.count >= size {
			closeBatch()
		}
	}
	closeBatch()
	return batches, oversized
}

// pushOutbox performs one push pass. The network calls never hold a write
// transaction, and each batch's result is persisted before the next request.
func (e *Engine) pushOutbox(ctx context.Context, transport Transport) (PushOutcome, error) {
	var outcome PushOutcome
	if transport == nil {
		return outcome, nil
	}
	if err := ctx.Err(); err != nil {
		return outcome, err
	}

	now := e.now().UnixMilli()
	var reservedIDs []string
	var batches []pushBatch
	var oversized []OutboxEntry

	err := e.db.Write(ctx, func(tx Executor) error {
		due, err := e.dueOutbox(ctx, tx, now)
		if err != nil {
			return err
		}
		filtered := due[:0]
		for _, entry := range due {
			store, registered := e.stores[entry.CollectionID]
			if !registered || store.IsLocalOnly() || e.isReserved(entry.EventID) {
				continue
			}
			filtered = append(filtered, entry)
		}
		due = filtered
		if len(due) == 0 {
			return nil
		}
		for _, entry := range due {
			e.reserve(entry.EventID)
			reservedIDs = append(reservedIDs, entry.EventID)
		}
		sendPrevious := e.cfg.SendPrevious
		sendBaseVersion := e.cfg.ConflictDetection
		grouped := groupByTx(due)
		limits := e.PushLimits()
		batches, oversized = packBatches(grouped, limits.BatchSize, limits.MaxBytes,
			e.cfg.SendPrevious, e.cfg.ConflictDetection)

		for _, batch := range batches {
			for index, group := range batch.groups {
				for position, entry := range group.entries {
					attemptCount := entry.AttemptCount + 1
					patch := map[string]any{
						"sync_status":     "pending",
						"attempt_count":   attemptCount,
						"last_attempt_at": now,
						"next_attempt_at": nil,
						"last_error":      nil,
						"last_error_code": nil,
						"retryable":       nil,
					}
					if err := execPatch(ctx, tx, e.schema.Outbox(), "event_id", entry.EventID, patch); err != nil {
						return err
					}
					batch.groups[index].entries[position].AttemptCount = attemptCount
				}
			}
		}
		for index := range batches {
			batches[index].bytes = 0
			for _, group := range batches[index].groups {
				for _, entry := range group.entries {
					batches[index].bytes += outboundJSONBytes(entry, sendPrevious, sendBaseVersion)
				}
			}
		}
		return nil
	})
	if err != nil {
		e.releaseReserved(reservedIDs)
		return outcome, err
	}
	if len(batches) == 0 && len(oversized) == 0 {
		e.releaseReserved(reservedIDs)
		return outcome, nil
	}

	defer e.releaseReserved(reservedIDs)

	if len(oversized) > 0 {
		count, err := e.deadLetterBatch(ctx, oversized, "rejected",
			"Transaction is larger than maxPushBytes", codePayloadTooLarge)
		if err != nil {
			outcome.Errors = append(outcome.Errors, err)
			return outcome, err
		}
		outcome.DeadLettered += count
	}

	for _, batch := range batches {
		if err := ctx.Err(); err != nil {
			outcome.Errors = append(outcome.Errors, err)
			return outcome, err
		}
		if e.cfg.ConflictDetection && outcome.DeadLettered > 0 {
			// An event rejected earlier in this push may have been the base of these.
			if err := e.reloadBaseVersions(ctx, batch.groups); err != nil {
				outcome.Errors = append(outcome.Errors, err)
				return outcome, err
			}
		}
		entries := make([]OutboxEntry, 0, batch.count)
		for _, group := range batch.groups {
			entries = append(entries, group.entries...)
		}
		result := e.postGroups(ctx, transport, batch.groups)
		stop := false
		applyErr := e.db.Write(ctx, func(tx Executor) error {
			byID := make(map[string]OutboxEntry, len(entries))
			for _, entry := range entries {
				byID[entry.EventID] = entry
			}
			for _, confirmation := range result.confirmed {
				entry, ok := byID[confirmation.EventID]
				if !ok {
					continue
				}
				if err := e.markOutboxSynced(ctx, tx, entry.EventID, confirmation.GlobalSeq); err != nil {
					return err
				}
				hasNewerEdit, err := e.showsNewerQueuedEdit(ctx, tx, entry.CollectionID, entry.Key, entry.EventID)
				if err != nil {
					return err
				}
				if hasNewerEdit {
					// The event comes back in a pull; without this it would undo the edit.
					if err := e.markContained(ctx, tx, entry.CollectionID, entry.Key, confirmation.GlobalSeq); err != nil {
						return err
					}
				} else {
					applied := e.replayEvent(ctx, tx, replayEventInput{
						EventID: entry.EventID, CollectionID: entry.CollectionID,
						Type: entry.Type, Key: entry.Key, Payload: entry.Payload,
						Previous: entry.Previous, SchemaVersion: entry.SchemaVersion,
						GlobalSeq: confirmation.GlobalSeq, Timestamp: entry.Timestamp,
					})
					if applied.Status == "failed" {
						e.log.Warn("confirmed event could not be re-applied", "eventId", entry.EventID)
					}
				}
				outcome.Pushed++
				e.emitHook("onEventPushed", func() {
					if e.cfg.Hooks.OnEventPushed != nil {
						e.cfg.Hooks.OnEventPushed(ctx, entry.EventID, confirmation.GlobalSeq)
					}
				})
			}

			for _, failure := range result.failed {
				entry, ok := byID[failure.EventID]
				if !ok {
					continue
				}
				count, err := e.handlePushFailure(ctx, tx, entry, failure)
				if err != nil {
					return err
				}
				outcome.DeadLettered += count
			}

			if len(result.tooLarge) > 0 {
				count, err := e.deadLetterBatchInTx(ctx, tx, result.tooLarge, "rejected",
					"Server rejected the transaction as too large (HTTP 413)", codePayloadTooLarge)
				if err != nil {
					return err
				}
				outcome.DeadLettered += count
			}

			if result.err != nil {
				count, err := e.backoffUnsent(ctx, tx, result.unsent, result.err)
				if err != nil {
					return err
				}
				outcome.DeadLettered += count
				outcome.Errors = append(outcome.Errors, result.err)
				stop = true
				return nil
			}
			for _, failure := range result.failed {
				if failure.Retryable != nil && *failure.Retryable {
					stop = true
					return nil
				}
			}
			return nil
		})
		if applyErr != nil {
			outcome.Errors = append(outcome.Errors, applyErr)
			return outcome, applyErr
		}
		if stop {
			break
		}
	}
	return outcome, errors.Join(outcome.Errors...)
}

// reloadBaseVersions reads the base versions again after a rejected event moved
// them in the outbox.
func (e *Engine) reloadBaseVersions(ctx context.Context, groups []txGroup) error {
	for _, group := range groups {
		for index := range group.entries {
			row, err := scanRow(ctx, e.db,
				"SELECT base_version FROM "+quoteIdent(e.schema.Outbox())+" WHERE event_id = ?",
				group.entries[index].EventID)
			if err != nil {
				return err
			}
			if row != nil {
				group.entries[index].BaseVersion = nullableText(row, "base_version")
			}
		}
	}
	return nil
}

const codePayloadTooLarge = "PAYLOAD_TOO_LARGE"

func (e *Engine) postGroups(ctx context.Context, transport Transport, groups []txGroup) postResult {
	entries := make([]OutboxEntry, 0)
	for _, group := range groups {
		entries = append(entries, group.entries...)
	}
	events := make([]OutboundEvent, 0, len(entries))
	for _, entry := range entries {
		events = append(events, toOutboundEvent(entry, e.cfg.SendPrevious, e.cfg.ConflictDetection))
	}

	response, err := transport.Push(ctx, events)
	if err == nil {
		return postResult{confirmed: response.Confirmed, failed: response.Failed}
	}
	status, isHTTP := httpStatus(err)
	if !isHTTP || status != 413 {
		return postResult{unsent: entries, err: err}
	}
	if len(groups) == 1 {
		e.log.Warn("push transaction too large for the server", "events", len(entries))
		return postResult{tooLarge: entries}
	}

	middle := (len(groups) + 1) / 2
	first := e.postGroups(ctx, transport, groups[:middle])
	if first.err != nil {
		for _, group := range groups[middle:] {
			first.unsent = append(first.unsent, group.entries...)
		}
		return first
	}
	second := e.postGroups(ctx, transport, groups[middle:])
	return postResult{
		confirmed: append(first.confirmed, second.confirmed...),
		failed:    append(first.failed, second.failed...),
		tooLarge:  append(first.tooLarge, second.tooLarge...),
		unsent:    second.unsent,
		err:       second.err,
	}
}

func (e *Engine) dueOutbox(ctx context.Context, tx Executor, now int64) ([]OutboxEntry, error) {
	rows, err := scanRows(ctx, tx,
		"SELECT * FROM "+quoteIdent(e.schema.Outbox())+
			" WHERE is_synced = 0 AND sync_status <> 'failed' "+
			"OR (is_synced = 0 AND sync_status = 'failed' AND retryable = 1 "+
			"AND (next_attempt_at IS NULL OR next_attempt_at <= ?)) "+
			"ORDER BY local_seq, event_id", now)
	if err != nil {
		return nil, err
	}
	entries := make([]OutboxEntry, 0, len(rows))
	for _, row := range rows {
		collection := textValue(row, "collection_id")
		entries = append(entries, outboxFromRow(row, e.keyColumn(collection)))
	}
	return entries, nil
}

func (e *Engine) reserve(eventID string) {
	e.mu.Lock()
	e.reserved[eventID] = true
	e.mu.Unlock()
}

func (e *Engine) releaseReserved(eventIDs []string) {
	e.mu.Lock()
	for _, id := range eventIDs {
		delete(e.reserved, id)
	}
	e.mu.Unlock()
}

func (e *Engine) markOutboxSynced(ctx context.Context, tx Executor, eventID string, globalSeq int64) error {
	return execPatch(ctx, tx, e.schema.Outbox(), "event_id", eventID, map[string]any{
		"is_synced": int64(1), "sync_status": "synced", "global_seq": globalSeq,
		"next_attempt_at": nil, "last_error": nil, "last_error_code": nil, "retryable": nil,
	})
}

func (e *Engine) handlePushFailure(ctx context.Context, tx Executor, entry OutboxEntry, failure PushFailure) (int, error) {
	code := ""
	if failure.Code != "" {
		code = failure.Code
	}
	if failure.Retryable == nil || !*failure.Retryable {
		reason := "rejected"
		if code == "CONFLICT" {
			reason = "conflict"
		}
		if err := e.deadLetterOutbound(ctx, tx, entry, reason, failure.Message, code); err != nil {
			return 0, err
		}
		return 1, nil
	}
	if entry.AttemptCount >= e.cfg.Retry.MaxAttempts {
		if err := e.deadLetterOutbound(ctx, tx, entry, "maxAttemptsExceeded", failure.Message, code); err != nil {
			return 0, err
		}
		return 1, nil
	}
	delay := backoffDelay(entry.AttemptCount, e.cfg.Retry)
	err := execPatch(ctx, tx, e.schema.Outbox(), "event_id", entry.EventID, map[string]any{
		"is_synced": int64(0), "sync_status": "failed", "retryable": int64(1),
		"last_error": failure.Message, "last_error_code": code,
		"next_attempt_at": e.now().Add(delay).UnixMilli(),
	})
	return 0, err
}

func (e *Engine) backoffUnsent(ctx context.Context, tx Executor, entries []OutboxEntry, cause error) (int, error) {
	message := cause.Error()
	_, isServerResponse := httpStatus(cause)
	deadLettered := 0
	for _, entry := range entries {
		if isServerResponse {
			count, err := e.handlePushFailure(ctx, tx, entry, PushFailure{
				EventID: entry.EventID, Message: message, Retryable: boolPointer(true),
			})
			if err != nil {
				return deadLettered, err
			}
			deadLettered += count
			continue
		}
		// A transport outage never reached the server: undo the optimistic
		// attempt increment so the retry budget is preserved.
		attemptCount := entry.AttemptCount - 1
		if attemptCount < 0 {
			attemptCount = 0
		}
		delay := backoffDelay(max(1, entry.AttemptCount), e.cfg.Retry)
		err := execPatch(ctx, tx, e.schema.Outbox(), "event_id", entry.EventID, map[string]any{
			"is_synced": int64(0), "sync_status": "failed", "retryable": int64(1),
			"attempt_count": attemptCount, "last_error": message, "last_error_code": nil,
			"next_attempt_at": e.now().Add(delay).UnixMilli(),
		})
		if err != nil {
			return deadLettered, err
		}
	}
	return deadLettered, nil
}

func (e *Engine) deadLetterBatch(ctx context.Context, entries []OutboxEntry, reason, message, code string) (int, error) {
	count := 0
	err := e.db.Write(ctx, func(tx Executor) error {
		var err error
		count, err = e.deadLetterBatchInTx(ctx, tx, entries, reason, message, code)
		return err
	})
	return count, err
}

func (e *Engine) deadLetterBatchInTx(ctx context.Context, tx Executor, entries []OutboxEntry, reason, message, code string) (int, error) {
	for _, entry := range entries {
		if err := e.deadLetterOutbound(ctx, tx, entry, reason, message, code); err != nil {
			return 0, err
		}
	}
	return len(entries), nil
}

func (e *Engine) deadLetterOutbound(ctx context.Context, tx Executor, entry OutboxEntry, reason, message, code string) error {
	now := e.now().UnixMilli()
	clientID := entry.ClientID
	dead := DeadLetterEntry{
		EventID: entry.EventID, Direction: "outbound", Reason: reason, Message: message,
		AttemptCount: entry.AttemptCount, FailedAt: now, CollectionID: entry.CollectionID,
		Type: entry.Type, Key: entry.Key, Payload: entry.Payload, Previous: entry.Previous,
		ClientID: &clientID, SchemaVersion: entry.SchemaVersion,
		BaseVersion: entry.BaseVersion, Timestamp: entry.Timestamp,
		LocalSeq: &entry.LocalSeq, GlobalSeq: entry.GlobalSeq,
	}
	if code != "" {
		dead.Code = &code
	}
	if entry.TxID != "" {
		dead.TxID = &entry.TxID
	}
	if err := e.insertDeadLetter(ctx, tx, dead); err != nil {
		return err
	}
	if err := e.deleteOutbox(ctx, tx, entry.EventID); err != nil {
		return err
	}
	// For any reason, not just a conflict: the server never took this event, so
	// a later edit based on it would be refused as stale.
	if err := e.replaceBaseVersion(ctx, tx, entry.CollectionID, entry.Key, entry.EventID, entry.BaseVersion); err != nil {
		return err
	}
	e.emitHook("onDeadLetter", func() {
		if e.cfg.Hooks.OnDeadLetter != nil {
			e.cfg.Hooks.OnDeadLetter(ctx, dead)
		}
	})
	return nil
}

func boolPointer(value bool) *bool { return &value }
