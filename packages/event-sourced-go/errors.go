package eventsourced

import (
	"errors"
	"strconv"
	"time"
)

var (
	// ErrClosed is returned by engine methods after Close.
	ErrClosed = errors.New("es: engine is closed")
	// ErrUnknownCollection means no RowStore was registered for that id.
	ErrUnknownCollection = errors.New("es: unknown collection")
	// ErrUnknownColumn means a local write named a column the table does not have.
	ErrUnknownColumn = errors.New("es: unknown column")
	// ErrNotFound means an update targeted a row that does not exist.
	ErrNotFound = errors.New("es: row not found")
	// ErrStructuredValue means an object or array was written to a column that
	// is not declared JSON. Declare the column JSON, or use JSONTable.
	ErrStructuredValue = errors.New("es: object or array needs a JSON column")

	// ErrDuplicateKey means an insert targeted a key that already exists.
	ErrDuplicateKey = errors.New("es: duplicate key")
	// ErrUnsyncedChanges means resetLocalReplica would discard unpushed events.
	ErrUnsyncedChanges = errors.New("es: unsynced changes")
	// ErrNoTransport means a sync operation was attempted without a transport.
	ErrNoTransport = errors.New("es: no transport configured")
	// ErrReservedCollection means a collection id collides with an internal one.
	ErrReservedCollection = errors.New("es: reserved collection id")
	// ErrSchema is unwrapped by SchemaError.
	ErrSchema = errors.New("es: invalid schema")
)

// SchemaError names the table and column that failed schema validation.
type SchemaError struct {
	Table  string
	Column string
	Reason string
}

func (e *SchemaError) Error() string {
	if e.Column == "" {
		return "es: schema for table " + e.Table + ": " + e.Reason
	}
	return "es: schema for table " + e.Table + " column " + e.Column + ": " + e.Reason
}

func (e *SchemaError) Unwrap() error { return ErrSchema }

// PullPageLimitError is reported when a server keeps returning advancing pages
// beyond MaxPullPages.
type PullPageLimitError struct{ MaxPages int }

func (e *PullPageLimitError) Error() string {
	return "es: pull exceeded the page safety limit of " + strconv.Itoa(e.MaxPages)
}

// BackendMismatchError is reported when BackendMismatch is "fail" and the
// server's backend identity no longer matches the stored one.
type BackendMismatchError struct {
	Expected string
	Received string
}

func (e *BackendMismatchError) Error() string {
	return "es: sync backend identity changed from " + e.Expected + " to " + e.Received
}

// BatchHold reports why syncBatch held the push half of a sync.
type BatchHold struct {
	PendingCount   int
	MinEvents      int
	DelayRemaining time.Duration
	Message        string
}

func (e *BatchHold) Error() string { return e.Message }
