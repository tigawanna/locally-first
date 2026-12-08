package eventsourced

import (
	"context"
	"errors"
	"strconv"
)

// Transport is the only way the engine talks to a sync server. A nil Transport
// makes the engine local-only: mutations still queue in the outbox.
type Transport interface {
	Push(ctx context.Context, events []OutboundEvent) (PushResponse, error)
	Pull(ctx context.Context, since int64) (PullResponse, error)
}

// HTTPError lets a custom transport report an HTTP status. The push path uses it
// to detect 413 (split the batch) and to tell a server response from an outage.
type HTTPError struct {
	Status int
	Body   string
}

func (e *HTTPError) Error() string {
	if e.Body == "" {
		return "es: sync server responded with HTTP " + strconv.Itoa(e.Status)
	}
	return "es: sync server responded with HTTP " + strconv.Itoa(e.Status) + ": " + e.Body
}

func httpStatus(err error) (int, bool) {
	var httpErr *HTTPError
	if errors.As(err, &httpErr) {
		return httpErr.Status, true
	}
	return 0, false
}
