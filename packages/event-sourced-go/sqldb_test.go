package eventsourced

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var recordingDriverCounter atomic.Int64

func registerRecordingDriver(t *testing.T) (*recordingDriver, string) {
	t.Helper()
	name := fmt.Sprintf("recording-%d", recordingDriverCounter.Add(1))
	recorder := &recordingDriver{}
	sql.Register(name, recorder)
	return recorder, name
}

type recordingDriver struct {
	mu         sync.Mutex
	statements []string
}

func (d *recordingDriver) Open(string) (driver.Conn, error) {
	return &recordingConn{driver: d}, nil
}

func (d *recordingDriver) record(statement string) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.statements = append(d.statements, statement)
}

func (d *recordingDriver) snapshot() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return append([]string(nil), d.statements...)
}

type recordingConn struct{ driver *recordingDriver }

func (c *recordingConn) Prepare(query string) (driver.Stmt, error) {
	c.driver.record(query)
	return &recordingStmt{query: query}, nil
}
func (c *recordingConn) Close() error { return nil }
func (c *recordingConn) Begin() (driver.Tx, error) {
	c.driver.record("BEGIN")
	return &recordingTx{conn: c}, nil
}
func (c *recordingConn) ExecContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	c.driver.record(query)
	return driver.RowsAffected(1), nil
}

type recordingStmt struct{ query string }

func (s *recordingStmt) Close() error  { return nil }
func (s *recordingStmt) NumInput() int { return -1 }
func (s *recordingStmt) Exec([]driver.Value) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}
func (s *recordingStmt) Query([]driver.Value) (driver.Rows, error) { return &emptyRows{}, nil }

type recordingTx struct{ conn *recordingConn }

func (t *recordingTx) Commit() error   { t.conn.driver.record("COMMIT"); return nil }
func (t *recordingTx) Rollback() error { t.conn.driver.record("ROLLBACK"); return nil }

type emptyRows struct{}

func (r *emptyRows) Columns() []string { return []string{"1"} }
func (r *emptyRows) Close() error      { return nil }
func (r *emptyRows) Next([]driver.Value) error {
	return io.EOF
}

func TestWriteCommitsAndRollsBack(t *testing.T) {
	recorder, name := registerRecordingDriver(t)
	pool, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := NewDB(pool)

	if err := db.Write(context.Background(), func(tx Executor) error {
		_, err := tx.ExecContext(context.Background(), "INSERT INTO es_outbox VALUES (?)", "e1")
		return err
	}); err != nil {
		t.Fatal(err)
	}

	sentinel := errors.New("domain write failed")
	err = db.Write(context.Background(), func(tx Executor) error {
		_, _ = tx.ExecContext(context.Background(), "INSERT INTO es_outbox VALUES (?)", "e2")
		return sentinel
	})
	if !errors.Is(err, sentinel) {
		t.Fatalf("expected the callback error, got %v", err)
	}

	want := []string{
		"BEGIN IMMEDIATE", "INSERT INTO es_outbox VALUES (?)", "COMMIT",
		"BEGIN IMMEDIATE", "INSERT INTO es_outbox VALUES (?)", "ROLLBACK",
	}
	assertStatements(t, recorder.snapshot(), want)
}

func TestWriteSerialisesConcurrentCallers(t *testing.T) {
	recorder, name := registerRecordingDriver(t)
	pool, err := sql.Open(name, "")
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	db := NewDB(pool)

	entered := make(chan struct{})
	release := make(chan struct{})
	firstDone := make(chan error, 1)
	secondDone := make(chan error, 1)

	go func() {
		firstDone <- db.Write(context.Background(), func(tx Executor) error {
			close(entered)
			<-release
			_, err := tx.ExecContext(context.Background(), "FIRST")
			return err
		})
	}()
	<-entered

	go func() {
		secondDone <- db.Write(context.Background(), func(tx Executor) error {
			_, err := tx.ExecContext(context.Background(), "SECOND")
			return err
		})
	}()

	// The second writer must still be waiting on the mutex.
	time.Sleep(20 * time.Millisecond)
	for _, statement := range recorder.snapshot() {
		if statement == "SECOND" {
			t.Fatal("the second writer ran before the first committed")
		}
	}
	close(release)
	if err := <-firstDone; err != nil {
		t.Fatal(err)
	}
	if err := <-secondDone; err != nil {
		t.Fatal(err)
	}

	assertStatements(t, recorder.snapshot(), []string{
		"BEGIN IMMEDIATE", "FIRST", "COMMIT",
		"BEGIN IMMEDIATE", "SECOND", "COMMIT",
	})
}

func TestOpenSQLPoolAppliesPragmasToEveryConnection(t *testing.T) {
	recorder, name := registerRecordingDriver(t)
	pool, err := OpenSQLPool(ConnOptions{
		Driver:       name,
		Pragmas:      []string{"PRAGMA foreign_keys = ON"},
		MaxOpenConns: 2,
		BusyTimeout:  time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	first, err := pool.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := pool.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	count := 0
	for _, statement := range recorder.snapshot() {
		if statement == "PRAGMA foreign_keys = ON" {
			count++
		}
		if statement == "PRAGMA busy_timeout = 1000" {
			count++
		}
	}
	if count != 4 {
		t.Fatalf("expected both pragmas on both connections, saw %d statements: %v", count, recorder.snapshot())
	}
}

func assertStatements(t *testing.T, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("statement log\ngot:  %v\nwant: %v", got, want)
	}
	for index := range want {
		if got[index] != want[index] {
			t.Fatalf("statement %d: got %q, want %q (full log %v)", index, got[index], want[index], got)
		}
	}
}
