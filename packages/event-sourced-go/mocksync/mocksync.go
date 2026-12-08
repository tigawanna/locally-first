// Package mocksync is an in-memory sync backend for tests. It assigns global
// sequence numbers, deduplicates by event id, paginates, and can inject
// rejections, outages and backend resets.
package mocksync

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"sync"

	es "github.com/tigawanna/locally-first/packages/event-sourced-go"
)

// RejectFunc decides the fate of a pushed event. Return nil to accept it.
type RejectFunc func(event es.OutboundEvent, attempt int) *es.PushFailure

// Option configures a Backend.
type Option func(*Backend)

func WithBackendID(id string) Option { return func(b *Backend) { b.backendID = &id } }

func WithPageSize(size int) Option {
	return func(b *Backend) {
		if size > 0 {
			b.pageSize = size
		}
	}
}

func WithRejectPush(reject RejectFunc) Option {
	return func(b *Backend) { b.reject = reject }
}

// Backend implements es.Transport in memory.
type Backend struct {
	mu sync.Mutex

	events      []es.ServerEvent
	seen        map[string]int
	attempts    map[string]int
	backendID   *string
	pageSize    int
	reject      RejectFunc
	failPushes  int
	failMessage string
	pushCalls   int
	pullCalls   int
	batchSizes  []int
}

func New(options ...Option) *Backend {
	backend := &Backend{
		seen:        make(map[string]int),
		attempts:    make(map[string]int),
		failMessage: "mock transport failure",
	}
	for _, option := range options {
		option(backend)
	}
	return backend
}

func (b *Backend) Push(_ context.Context, batch []es.OutboundEvent) (es.PushResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pushCalls++
	b.batchSizes = append(b.batchSizes, len(batch))
	if b.failPushes > 0 {
		b.failPushes--
		return es.PushResponse{}, errors.New(b.failMessage)
	}

	var response es.PushResponse
	for _, event := range batch {
		b.attempts[event.EventID]++
		if b.reject != nil {
			if failure := b.reject(event, b.attempts[event.EventID]); failure != nil {
				response.Failed = append(response.Failed, *failure)
				continue
			}
		}
		stored := b.append(event)
		response.Confirmed = append(response.Confirmed, es.PushConfirmation{
			EventID: stored.EventID, GlobalSeq: stored.GlobalSeq,
		})
	}
	return response, nil
}

func (b *Backend) Pull(_ context.Context, since int64) (es.PullResponse, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.pullCalls++

	newer := make([]es.ServerEvent, 0)
	for _, event := range b.events {
		if event.GlobalSeq > since {
			newer = append(newer, event)
		}
	}
	limit := b.pageSize
	if limit <= 0 || limit > len(newer) {
		limit = len(newer)
	}
	page := append([]es.ServerEvent(nil), newer[:limit]...)
	cursor := strconv.FormatInt(since, 10)
	if len(page) > 0 {
		cursor = strconv.FormatInt(page[len(page)-1].GlobalSeq, 10)
	}
	response := es.PullResponse{
		Events: page, Cursor: cursor, HasMore: len(page) < len(newer),
	}
	if b.backendID != nil {
		response.BackendID = b.backendID
	}
	return response, nil
}

// Seed injects an event as though another device had pushed it.
func (b *Backend) Seed(collection, key, title string) es.ServerEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	clientID := "mock-remote-client"
	version := 1
	event := es.OutboundEvent{
		EventID: fmt.Sprintf("mock-%d", len(b.events)+1), CollectionID: collection,
		Type: es.MutationInsert, Key: key,
		Payload:  es.Payload{"id": key, "title": title},
		ClientID: clientID, SchemaVersion: version,
	}
	return b.append(event)
}

func (b *Backend) append(event es.OutboundEvent) es.ServerEvent {
	if index, ok := b.seen[event.EventID]; ok {
		return b.events[index]
	}
	seq := int64(len(b.events) + 1)
	stored := es.ServerEvent{
		GlobalSeq: seq, EventID: event.EventID, CollectionID: event.CollectionID,
		Type: event.Type, Key: event.Key, Payload: event.Payload,
		Previous: event.Previous, ClientID: &event.ClientID,
		SchemaVersion: &event.SchemaVersion, Timestamp: event.Timestamp,
	}
	b.seen[event.EventID] = len(b.events)
	b.events = append(b.events, stored)
	return stored
}

func (b *Backend) FailNextPushes(count int, message string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.failPushes = count
	if message != "" {
		b.failMessage = message
	}
}

func (b *Backend) SetBackendID(id string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.backendID = &id
}

func (b *Backend) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.events = nil
	b.seen = make(map[string]int)
	b.attempts = make(map[string]int)
}

func (b *Backend) Events() []es.ServerEvent {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]es.ServerEvent(nil), b.events...)
}

func (b *Backend) PushBatchSizes() []int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]int(nil), b.batchSizes...)
}

func (b *Backend) PushCalls() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pushCalls
}

func (b *Backend) PullCalls() int {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.pullCalls
}

var _ es.Transport = (*Backend)(nil)
