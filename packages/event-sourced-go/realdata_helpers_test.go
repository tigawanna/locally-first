package eventsourced_test

// Helpers for tests that run the engine on testdata/cravfted-library.json: rows
// and outbox events authored by the TypeScript engine (event-sourced-collection)
// for a real app's library, including a real user's imported résumé.

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"testing"

	es "github.com/tigawanna/locally-first/packages/event-sourced-go"
)

type realFixture struct {
	Collections map[string][]es.Payload `json:"collections"`
	Outbox      []tsOutboxEntry         `json:"outbox"`
}

// tsOutboxEntry is the TypeScript engine's OutboxEntry, as written to the fixture.
type tsOutboxEntry struct {
	EventID       string          `json:"eventId"`
	CollectionID  string          `json:"collectionId"`
	Type          es.MutationType `json:"type"`
	Key           any             `json:"key"`
	Payload       es.Payload      `json:"payload"`
	Previous      *es.Payload     `json:"previous"`
	TxID          string          `json:"txId"`
	ClientID      string          `json:"clientId"`
	SchemaVersion int             `json:"schemaVersion"`
	BaseVersion   *string         `json:"baseVersion"`
	Timestamp     int64           `json:"timestamp"`
	LocalSeq      int64           `json:"localSeq"`
}

func loadRealFixture(t *testing.T) realFixture {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "cravfted-library.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture realFixture
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	// Normalize through the engine's codec so numbers compare as int64/float64.
	for name, rows := range fixture.Collections {
		for index, row := range rows {
			fixture.Collections[name][index] = normalized(t, row)
		}
	}
	return fixture
}

func normalized(t *testing.T, row es.Payload) es.Payload {
	t.Helper()
	text, err := row.JSON()
	if err != nil {
		t.Fatal(err)
	}
	payload, err := es.ParsePayload(text)
	if err != nil {
		t.Fatal(err)
	}
	return payload
}

func (f realFixture) collectionNames() []string {
	names := make([]string, 0, len(f.Collections))
	for name := range f.Collections {
		names = append(names, name)
	}
	for _, event := range f.Outbox {
		if _, ok := f.Collections[event.CollectionID]; !ok {
			names = append(names, event.CollectionID)
			f.Collections[event.CollectionID] = nil
		}
	}
	sort.Strings(names)
	return names
}

type realDevice struct {
	engine *es.Engine
	pool   *sql.DB
	tables map[string]*es.JSONTable
}

func openRealDevice(t *testing.T, names []string, configure func(*es.Config)) realDevice {
	t.Helper()
	ctx := context.Background()
	pool, err := es.OpenSQLPool(es.ConnOptions{
		Driver:       realDataDriver(),
		DSN:          filepath.Join(t.TempDir(), "device.db"),
		MaxOpenConns: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := es.EnsureSchema(ctx, pool, es.DefaultSchemaPrefix); err != nil {
		t.Fatal(err)
	}
	tables := make(map[string]*es.JSONTable, len(names))
	stores := make([]es.RowStore, 0, len(names))
	for _, name := range names {
		table := &es.JSONTable{Name: name}
		tables[name] = table
		stores = append(stores, table)
	}
	var list []*es.JSONTable
	for _, name := range names {
		list = append(list, tables[name])
	}
	if err := es.EnsureJSONTables(ctx, pool, list...); err != nil {
		t.Fatal(err)
	}
	config := es.DefaultConfig()
	if configure != nil {
		configure(&config)
	}
	engine, err := es.Open(ctx, es.NewDB(pool), config, stores...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = engine.Close()
		_ = pool.Close()
	})
	return realDevice{engine: engine, pool: pool, tables: tables}
}

// rows returns a collection keyed by id.
func (d realDevice) rows(t *testing.T, name string) map[string]es.Payload {
	t.Helper()
	list, err := d.tables[name].List(context.Background(), d.pool)
	if err != nil {
		t.Fatal(err)
	}
	out := make(map[string]es.Payload, len(list))
	for _, row := range list {
		out[es.KeyString(row["id"])] = row
	}
	return out
}

func assertCollectionsEqual(t *testing.T, want map[string][]es.Payload, device realDevice) {
	t.Helper()
	for name, rows := range want {
		got := device.rows(t, name)
		if len(got) != len(rows) {
			t.Errorf("%s: want %d rows, got %d", name, len(rows), len(got))
			continue
		}
		for _, row := range rows {
			id := es.KeyString(row["id"])
			if !es.PayloadsEqual(row, got[id]) {
				wantJSON, _ := row.JSON()
				gotJSON, _ := got[id].JSON()
				t.Errorf("%s/%s differs\nwant %s\n got %s", name, id, wantJSON, gotJSON)
			}
		}
	}
}
