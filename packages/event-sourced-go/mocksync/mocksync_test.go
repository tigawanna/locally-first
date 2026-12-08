package mocksync_test

import (
	"context"
	"testing"

	es "github.com/tigawanna/locally-first/packages/event-sourced-go"
	"github.com/tigawanna/locally-first/packages/event-sourced-go/mocksync"
)

func TestBackendDedupesPaginatesAndRejects(t *testing.T) {
	backend := mocksync.New(mocksync.WithPageSize(1), mocksync.WithBackendID("test"))
	ctx := context.Background()
	events := []es.OutboundEvent{
		{EventID: "e1", CollectionID: "todos", Type: es.MutationInsert, Key: "t1", Payload: es.Payload{"id": "t1"}},
		{EventID: "e2", CollectionID: "todos", Type: es.MutationInsert, Key: "t2", Payload: es.Payload{"id": "t2"}},
	}
	response, err := backend.Push(ctx, events)
	if err != nil || len(response.Confirmed) != 2 {
		t.Fatalf("push failed: %+v %v", response, err)
	}
	// A retry is a no-op: the server returns the original sequence numbers.
	again, err := backend.Push(ctx, events)
	if err != nil || again.Confirmed[0].GlobalSeq != 1 {
		t.Fatalf("dedup failed: %+v %v", again, err)
	}
	page, err := backend.Pull(ctx, 0)
	if err != nil || len(page.Events) != 1 || !page.HasMore || page.BackendID == nil {
		t.Fatalf("pagination failed: %+v %v", page, err)
	}
	if backend.PushCalls() != 2 || backend.PullCalls() != 1 {
		t.Fatalf("unexpected call counts: %d %d", backend.PushCalls(), backend.PullCalls())
	}
}

func TestBackendCanFailNextPushes(t *testing.T) {
	backend := mocksync.New()
	backend.FailNextPushes(1, "offline")
	if _, err := backend.Push(context.Background(), nil); err == nil {
		t.Fatal("expected an outage")
	}
	if _, err := backend.Push(context.Background(), nil); err != nil {
		t.Fatalf("outage should affect only the next push: %v", err)
	}
}
