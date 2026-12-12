package eventsourced

import (
	"context"
	"log/slog"
	"time"
)

// RetryConfig bounds retryable push failures and inbound replay failures.
type RetryConfig struct {
	MaxAttempts int
	BaseDelay   time.Duration
	MaxDelay    time.Duration
}

// SyncBatchOptions holds the push until enough events are waiting or enough time
// has passed since the last successful push. Either limit is enough.
type SyncBatchOptions struct {
	Delay     time.Duration
	MinEvents int
}

// PushLimits bounds one push request.
type PushLimits struct {
	BatchSize int   // clamped to 1..100
	MaxBytes  int64 // 0 means no byte cap
}

var (
	DefaultPushLimits    = PushLimits{BatchSize: 20}
	ServerlessPushLimits = PushLimits{BatchSize: 25, MaxBytes: 4_000_000}
	VercelPushLimits     = PushLimits{BatchSize: 10, MaxBytes: 3_500_000}
)

// Upcastable is the part of an event an upcaster may rewrite.
type Upcastable struct {
	EventID       string
	CollectionID  string
	Type          MutationType
	Key           Key
	Payload       Payload
	Previous      Payload
	SchemaVersion int
}

// SyncTrigger says which entry point started a sync.
type SyncTrigger string

const (
	TriggerSync       SyncTrigger = "sync"
	TriggerManualSync SyncTrigger = "manualSync"
)

// SyncPhase says which stage of a sync failed.
type SyncPhase string

const (
	PhasePush   SyncPhase = "push"
	PhasePull   SyncPhase = "pull"
	PhaseReplay SyncPhase = "replay"
)

// Hooks are observation points. Every hook is optional. A hook that panics is
// logged and swallowed so it can never break a sync; hooks must not call back
// into the engine.
type Hooks struct {
	OnReady           func(ctx context.Context, clientID string, pullCursor int64)
	OnMutation        func(ctx context.Context, entry OutboxEntry)
	OnSyncStart       func(ctx context.Context, trigger SyncTrigger)
	OnSyncComplete    func(ctx context.Context, trigger SyncTrigger, result SyncResult)
	OnSyncError       func(ctx context.Context, phase SyncPhase, err error)
	OnEventPushed     func(ctx context.Context, eventID string, globalSeq int64)
	OnEventApplied    func(ctx context.Context, eventID, collectionID string, typ MutationType, key Key)
	OnEventSkipped    func(ctx context.Context, eventID, collectionID, reason string)
	OnDeadLetter      func(ctx context.Context, entry DeadLetterEntry)
	OnBackendMismatch func(ctx context.Context, expected *string, received, policy string)
}

// Change is one materialised row change, used to invalidate a UI cache.
type Change struct {
	Collection string `json:"collection"`
	Type       string `json:"type"` // insert | update | delete | truncate
	Key        Key    `json:"key"`
	Origin     string `json:"origin"` // local | remote
	EventID    string `json:"eventId"`
}

// SyncStatus is a snapshot of the durable sync state.
type SyncStatus struct {
	IsSyncing       bool    `json:"isSyncing"`
	IsSynced        bool    `json:"isSynced"`
	PendingCount    int     `json:"pendingCount"`
	FailedCount     int     `json:"failedCount"`
	DeadLetterCount int     `json:"deadLetterCount"`
	PullCursor      int64   `json:"pullCursor"`
	BackendID       *string `json:"backendId"`
	LastSyncAt      *int64  `json:"lastSyncAt"`
	LastError       *string `json:"lastError"`
}

// SyncResult reports progress even when a phase failed. Errors holds one error
// per failed phase.
type SyncResult struct {
	Pushed       int
	Pulled       int
	Skipped      int
	DeadLettered int
	BatchHold    *BatchHold
	Errors       []error
}

// ManualSyncResult adds the inbox rows drained outside of a pull.
type ManualSyncResult struct {
	SyncResult
	Replayed int
}

type PruneOptions struct {
	OlderThan time.Duration
	KeepLast  int
}

type PruneResult struct {
	Outbox int
	Inbox  int
}

type CompactResult struct {
	Compacted int
	Removed   int
}

type ResetOptions struct {
	DiscardPending bool
}

type ResetResult struct {
	RemovedRows      int
	DiscardedPending int
	ClientID         string
}

// AutoSyncOptions configures the scheduling goroutine.
type AutoSyncOptions struct {
	// Interval is a plain repeating sync. Ignored when Align is set.
	Interval   time.Duration
	Debounce   time.Duration
	RetryDelay time.Duration
	// Align syncs on fixed UTC wall-clock slots instead of Interval: multiples
	// of Align since the Unix epoch (15*time.Minute gives :00, :15, :30, :45 on
	// every device). Failed runs retry at the next slot instead of after
	// RetryDelay, and a server batch hold runs at the later of the hold and the
	// next slot. The first run and SyncNow stay immediate. Zero turns it off.
	Align time.Duration
	// AlignOffset shifts every slot, e.g. 2*time.Minute for :02, :17, ...
	AlignOffset time.Duration
	// AlignJitter adds a random 0..AlignJitter delay to each slot run, so many
	// devices do not hit the server in the same millisecond.
	AlignJitter time.Duration
	IsOnline    func() bool
	OnError     func(SyncResult)
}

// Config is created with DefaultConfig and edited field by field, so boolean
// options keep their true defaults without pointer gymnastics.
type Config struct {
	Transport            Transport
	ClientID             string
	SyncEnabled          *bool
	UnknownEventHandling string // "skip" (default) or "fail"
	PullOverlap          int
	MaxPullPages         int
	RecordLocalEchoes    bool
	CompactOnWrite       bool
	SendPrevious         bool
	EventSchemaVersion   int
	UpcastEvent          func(Upcastable) (Upcastable, bool)
	Retry                RetryConfig
	PushBatchSize        int
	MaxPushBytes         int64
	SyncBatch            *SyncBatchOptions
	BackendMismatch      string // "resetCursor" (default), "fail" or "ignore"
	ConflictDetection    bool
	Hooks                Hooks
	Logger               *slog.Logger
	SchemaPrefix         string

	// Now and NewID are injectable for deterministic tests.
	Now   func() time.Time
	NewID func() string
}

// DefaultConfig returns the recommended defaults, matching the TypeScript
// engine's documented defaults.
func DefaultConfig() Config {
	return Config{
		UnknownEventHandling: "skip",
		PullOverlap:          0,
		MaxPullPages:         1000,
		RecordLocalEchoes:    true,
		CompactOnWrite:       true,
		SendPrevious:         false,
		EventSchemaVersion:   1,
		Retry: RetryConfig{
			MaxAttempts: 8,
			BaseDelay:   time.Second,
			MaxDelay:    5 * time.Minute,
		},
		PushBatchSize:   20,
		BackendMismatch: "resetCursor",
		SchemaPrefix:    DefaultSchemaPrefix,
		Now:             time.Now,
		NewID:           NewEventID,
	}
}
