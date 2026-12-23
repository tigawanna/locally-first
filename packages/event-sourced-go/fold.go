package eventsourced

// eventsAfterLastDelete returns only the events after the latest delete. A
// delete ends one span of a row's history; the next insert starts another.
func eventsAfterLastDelete(events []OutboxEntry) []OutboxEntry {
	for index := len(events) - 1; index >= 0; index-- {
		if events[index].Type == MutationDelete {
			return append([]OutboxEntry(nil), events[index+1:]...)
		}
	}
	return append([]OutboxEntry(nil), events...)
}

// mayBeOnServer is true when the event was sent before. The server may have it
// although no answer arrived.
func mayBeOnServer(event OutboxEntry) bool {
	return event.IsSynced || event.LastAttemptAt != nil
}

// foldableTail is the suffix of a chain up to a synced event or one that must
// stay as it is, such as an event reserved for a running push.
func foldableTail(events []OutboxEntry, mustStay func(OutboxEntry) bool) []OutboxEntry {
	tail := make([]OutboxEntry, 0, len(events))
	for index := len(events) - 1; index >= 0; index-- {
		event := events[index]
		if event.IsSynced || mustStay(event) {
			break
		}
		tail = append(tail, event)
	}
	reverseOutboxEntries(tail)
	return tail
}

func reverseOutboxEntries(events []OutboxEntry) {
	for left, right := 0, len(events)-1; left < right; left, right = left+1, right-1 {
		events[left], events[right] = events[right], events[left]
	}
}

func allInsertOrUpdate(events []OutboxEntry) bool {
	for _, event := range events {
		if event.Type != MutationInsert && event.Type != MutationUpdate {
			return false
		}
	}
	return true
}

// foldedBody describes the single event that replaces an insert/update chain.
// The payload is the whole latest row, not a delta.
func foldedBody(chain []OutboxEntry, latest Payload, now int64) (MutationType, Payload, Payload, *string) {
	oldest := chain[0]
	containsInsert := false
	for _, event := range chain {
		if event.Type == MutationInsert {
			containsInsert = true
			break
		}
	}
	eventType := MutationUpdate
	var previous Payload
	if containsInsert {
		eventType = MutationInsert
	} else {
		previous = oldest.Previous
		if len(previous) == 0 {
			previous = oldest.Payload
		}
	}
	return eventType, latest, previous, oldest.BaseVersion
}

// anchorEvent picks whose queue position the replacement keeps. Prefer the
// newest folded event that still shares a transaction with an event outside
// the fold, so a multi-row transaction stays atomic. Otherwise keep the
// oldest event's position in localSeq order.
func anchorEvent(chain, all []OutboxEntry) OutboxEntry {
	folded := make(map[string]bool, len(chain))
	for _, event := range chain {
		folded[event.EventID] = true
	}
	siblingTxIDs := make(map[string]bool)
	for _, event := range all {
		if !folded[event.EventID] {
			siblingTxIDs[event.TxID] = true
		}
	}
	for index := len(chain) - 1; index >= 0; index-- {
		if siblingTxIDs[chain[index].TxID] {
			return chain[index]
		}
	}
	return chain[0]
}
