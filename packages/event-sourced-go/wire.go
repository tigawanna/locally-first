// Package eventsourced is an event-sourced local-first sync engine for Go.
//
// It is the wire-compatible sibling of event-sourced-collection and
// event-sourced-drizzle: local mutations append to an outbox, sync pushes the
// outbox and pulls remote events into an inbox, and pulled events are replayed
// into domain tables with per-row watermarks.
package eventsourced

// MutationType is the kind of row change an event records.
type MutationType string

const (
	MutationInsert MutationType = "insert"
	MutationUpdate MutationType = "update"
	MutationDelete MutationType = "delete"
)

func (m MutationType) Valid() bool {
	return m == MutationInsert || m == MutationUpdate || m == MutationDelete
}

// Payload is a row as a JSON object keyed by column name. It is what is stored
// in the outbox and what travels on the wire.
type Payload map[string]any

// Key is a row's primary key: a string or an int64.
type Key any

// OutboundEvent is an event this client sends to the sync server.
type OutboundEvent struct {
	EventID       string       `json:"eventId"`
	CollectionID  string       `json:"collectionId"`
	Type          MutationType `json:"type"`
	Key           Key          `json:"key"`
	Payload       Payload      `json:"payload"`
	Previous      *Payload     `json:"previous,omitempty"`
	TxID          string       `json:"txId"`
	ClientID      string       `json:"clientId"`
	SchemaVersion int          `json:"schemaVersion"`
	// BaseVersion is always present on the wire (null when conflict detection
	// is off), matching the TypeScript engine's OutboundEvent.
	BaseVersion *string `json:"baseVersion"`
	Timestamp   int64   `json:"timestamp"`
	Compaction  bool    `json:"compaction,omitempty"`
	CompactedAt *int64  `json:"compactedAt,omitempty"`
}

// ServerEvent is an event pulled from the sync server.
type ServerEvent struct {
	GlobalSeq    int64        `json:"globalSeq"`
	EventID      string       `json:"eventId"`
	CollectionID string       `json:"collectionId"`
	Type         MutationType `json:"type"`
	Key          Key          `json:"key"`
	Payload      Payload      `json:"payload"`
	Previous     *Payload     `json:"previous,omitempty"`
	TxID         *string      `json:"txId,omitempty"`
	ClientID     *string      `json:"clientId,omitempty"`
	// SchemaVersion is optional on the wire; a missing value means 1.
	SchemaVersion *int   `json:"schemaVersion,omitempty"`
	Timestamp     int64  `json:"timestamp"`
	Cursor        string `json:"cursor,omitempty"`
}

type PushConfirmation struct {
	EventID   string `json:"eventId"`
	GlobalSeq int64  `json:"globalSeq"`
}

type PushFailure struct {
	EventID   string `json:"eventId"`
	Message   string `json:"message"`
	Code      string `json:"code,omitempty"`
	Retryable *bool  `json:"retryable,omitempty"`
}

type PushResponse struct {
	Confirmed []PushConfirmation `json:"confirmed"`
	Failed    []PushFailure      `json:"failed,omitempty"`
}

type PullResponse struct {
	Events    []ServerEvent `json:"events"`
	Cursor    string        `json:"cursor"`
	HasMore   bool          `json:"hasMore"`
	BackendID *string       `json:"backendId,omitempty"`
}
