package eventsourced

// OutboxEntry is one local mutation waiting to be pushed.
type OutboxEntry struct {
	EventID       string       `json:"eventId"`
	CollectionID  string       `json:"collectionId"`
	Type          MutationType `json:"type"`
	Key           Key          `json:"key"`
	Payload       Payload      `json:"payload"`
	Previous      Payload      `json:"previous"`
	TxID          string       `json:"txId"`
	ClientID      string       `json:"clientId"`
	SchemaVersion int          `json:"schemaVersion"`
	BaseVersion   *string      `json:"baseVersion"`
	Timestamp     int64        `json:"timestamp"`
	LocalSeq      int64        `json:"localSeq"`
	GlobalSeq     *int64       `json:"globalSeq"`
	IsSynced      bool         `json:"sync"`
	SyncStatus    string       `json:"syncStatus"` // pending | synced | failed
	AttemptCount  int          `json:"attemptCount"`
	LastAttemptAt *int64       `json:"lastAttemptAt"`
	NextAttemptAt *int64       `json:"nextAttemptAt"`
	LastError     *string      `json:"lastError"`
	LastErrorCode *string      `json:"lastErrorCode"`
	Retryable     *bool        `json:"retryable"`
	IsCompaction  bool         `json:"compaction,omitempty"`
	CompactedAt   *int64       `json:"compactedAt,omitempty"`
}

// InboxEntry is one pulled event and its replay marker.
type InboxEntry struct {
	EventID       string       `json:"eventId"`
	GlobalSeq     int64        `json:"globalSeq"`
	CollectionID  string       `json:"collectionId"`
	Type          MutationType `json:"type"`
	Key           Key          `json:"key"`
	Payload       Payload      `json:"payload"`
	Previous      Payload      `json:"previous"`
	ClientID      *string      `json:"clientId"`
	SchemaVersion int          `json:"schemaVersion"`
	Timestamp     int64        `json:"timestamp"`
	IsSynced      bool         `json:"sync"`
	IsSkipped     bool         `json:"skipped"`
	SkipReason    *string      `json:"skipReason"`
	AttemptCount  int          `json:"attemptCount"`
	LastError     *string      `json:"lastError"`
}

// DeadLetterEntry is a terminal failure in either direction.
type DeadLetterEntry struct {
	EventID       string       `json:"eventId"`
	Direction     string       `json:"direction"` // outbound | inbound
	Reason        string       `json:"reason"`    // rejected | maxAttemptsExceeded | conflict | manual | replayFailed
	Message       string       `json:"message"`
	Code          *string      `json:"code"`
	AttemptCount  int          `json:"attemptCount"`
	FailedAt      int64        `json:"failedAt"`
	CollectionID  string       `json:"collectionId"`
	Type          MutationType `json:"type"`
	Key           Key          `json:"key"`
	Payload       Payload      `json:"payload"`
	Previous      Payload      `json:"previous"`
	TxID          *string      `json:"txId"`
	ClientID      *string      `json:"clientId"`
	SchemaVersion int          `json:"schemaVersion"`
	BaseVersion   *string      `json:"baseVersion"`
	Timestamp     int64        `json:"timestamp"`
	LocalSeq      *int64       `json:"localSeq"`
	GlobalSeq     *int64       `json:"globalSeq"`
}

// RowVersionEntry is the last event applied to a row and its server watermark.
type RowVersionEntry struct {
	CollectionID string
	Key          Key
	Version      string
	GlobalSeq    *int64
}

// SyncMetaEntry is the single row that holds the durable sync state.
type SyncMetaEntry struct {
	ClientID    string
	BackendID   *string
	PullCursor  int64
	SyncEnabled bool
	LastSyncAt  *int64
	LastError   *string
}
