package eventsourced

// OutboxEntry is one local mutation waiting to be pushed.
type OutboxEntry struct {
	EventID       string
	CollectionID  string
	Type          MutationType
	Key           Key
	Payload       Payload
	Previous      Payload
	TxID          string
	ClientID      string
	SchemaVersion int
	BaseVersion   *string
	Timestamp     int64
	LocalSeq      int64
	GlobalSeq     *int64
	IsSynced      bool
	SyncStatus    string // pending | synced | failed
	AttemptCount  int
	LastAttemptAt *int64
	NextAttemptAt *int64
	LastError     *string
	LastErrorCode *string
	Retryable     *bool
	IsCompaction  bool
	CompactedAt   *int64
}

// InboxEntry is one pulled event and its replay marker.
type InboxEntry struct {
	EventID       string
	GlobalSeq     int64
	CollectionID  string
	Type          MutationType
	Key           Key
	Payload       Payload
	Previous      Payload
	ClientID      *string
	SchemaVersion int
	Timestamp     int64
	IsSynced      bool
	IsSkipped     bool
	SkipReason    *string
	AttemptCount  int
	LastError     *string
}

// DeadLetterEntry is a terminal failure in either direction.
type DeadLetterEntry struct {
	EventID       string
	Direction     string // outbound | inbound
	Reason        string // rejected | maxAttemptsExceeded | conflict | manual | replayFailed
	Message       string
	Code          *string
	AttemptCount  int
	FailedAt      int64
	CollectionID  string
	Type          MutationType
	Key           Key
	Payload       Payload
	Previous      Payload
	TxID          *string
	ClientID      *string
	SchemaVersion int
	BaseVersion   *string
	Timestamp     int64
	LocalSeq      *int64
	GlobalSeq     *int64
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
