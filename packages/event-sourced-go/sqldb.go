package eventsourced

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"sync"
	"time"
)

// Executor runs statements, either on the pool or inside an open transaction.
type Executor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// DB is everything the engine needs from storage. *sql.DB does not satisfy it
// directly: the engine needs a transaction runner it can rely on.
type DB interface {
	Executor

	// Write runs fn inside one immediate transaction and commits when fn
	// returns nil. Any error rolls everything back. fn must use the executor it
	// is handed: committing, rolling back or opening a nested transaction is not
	// supported.
	Write(ctx context.Context, fn func(tx Executor) error) error
}

type sqlDB struct {
	db      *sql.DB
	writeMu sync.Mutex
}

// NewDB adapts a *sql.DB that the host app owns. The engine never closes it.
func NewDB(db *sql.DB) DB {
	if db == nil {
		panic("es: NewDB requires a non-nil *sql.DB")
	}
	return &sqlDB{db: db}
}

func (d *sqlDB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return d.db.ExecContext(ctx, query, args...)
}

func (d *sqlDB) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return d.db.QueryContext(ctx, query, args...)
}

func (d *sqlDB) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return d.db.QueryRowContext(ctx, query, args...)
}

// Write pins one connection, takes the write lock up front with BEGIN IMMEDIATE,
// and serialises engine writes within this process. A deferred BEGIN followed by
// a read-then-write is not safe on WAL databases: another connection may commit in
// between and make the snapshot upgrade fail with SQLITE_BUSY_SNAPSHOT.
func (d *sqlDB) Write(ctx context.Context, fn func(tx Executor) error) error {
	if fn == nil {
		return fmt.Errorf("es: Write requires a function")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	d.writeMu.Lock()
	defer d.writeMu.Unlock()

	conn, err := d.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("es: acquire write connection: %w", err)
	}
	defer conn.Close()

	if _, err := conn.ExecContext(ctx, "BEGIN IMMEDIATE"); err != nil {
		return fmt.Errorf("es: begin write transaction: %w", err)
	}

	committed := false
	defer func() {
		if !committed {
			_, _ = conn.ExecContext(context.WithoutCancel(ctx), "ROLLBACK")
		}
	}()

	if err := fn(conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, "COMMIT"); err != nil {
		return fmt.Errorf("es: commit write transaction: %w", err)
	}
	committed = true
	return nil
}

// ConnOptions configures the optional pool opener.
type ConnOptions struct {
	Driver       string
	DSN          string
	BusyTimeout  time.Duration // applied as a PRAGMA on every connection; default 5s
	Pragmas      []string      // applied on every new connection
	MaxOpenConns int           // default 4
}

// OpenSQLPool opens a *sql.DB whose every connection gets opts.Pragmas. Calling
// Exec once on a pool only configures one connection; wrapping the connector is
// what makes PRAGMAs such as foreign_keys stick.
func OpenSQLPool(opts ConnOptions) (*sql.DB, error) {
	if opts.Driver == "" {
		return nil, fmt.Errorf("es: ConnOptions.Driver is required")
	}
	base, err := connectorFor(opts.Driver, opts.DSN)
	if err != nil {
		return nil, fmt.Errorf("es: open %s: %w", opts.Driver, err)
	}

	pragmas := append([]string(nil), opts.Pragmas...)
	timeout := opts.BusyTimeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	if timeout > 0 {
		pragmas = append(pragmas, fmt.Sprintf("PRAGMA busy_timeout = %d", timeout.Milliseconds()))
	}

	pool := sql.OpenDB(&pragmaConnector{base: base, pragmas: pragmas})
	maxConns := opts.MaxOpenConns
	if maxConns <= 0 {
		maxConns = 4
	}
	pool.SetMaxOpenConns(maxConns)
	pool.SetMaxIdleConns(maxConns)

	ctx := context.Background()
	if err := pool.PingContext(ctx); err != nil {
		_ = pool.Close()
		return nil, fmt.Errorf("es: open %s: %w", opts.Driver, err)
	}
	return pool, nil
}

func connectorFor(driverName, dsn string) (driver.Connector, error) {
	probe, err := sql.Open(driverName, dsn)
	if err != nil {
		return nil, err
	}
	defer probe.Close()

	drv := probe.Driver()
	if contextDriver, ok := drv.(driver.DriverContext); ok {
		return contextDriver.OpenConnector(dsn)
	}
	return &dsnConnector{driver: drv, dsn: dsn}, nil
}

type dsnConnector struct {
	driver driver.Driver
	dsn    string
}

func (c *dsnConnector) Connect(ctx context.Context) (driver.Conn, error) {
	if contextDriver, ok := c.driver.(driver.DriverContext); ok {
		inner, err := contextDriver.OpenConnector(c.dsn)
		if err != nil {
			return nil, err
		}
		return inner.Connect(ctx)
	}
	return c.driver.Open(c.dsn)
}

func (c *dsnConnector) Driver() driver.Driver { return c.driver }

type pragmaConnector struct {
	base    driver.Connector
	pragmas []string
}

func (c *pragmaConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.base.Connect(ctx)
	if err != nil {
		return nil, err
	}
	for _, statement := range c.pragmas {
		if err := execDriverStatement(ctx, conn, statement); err != nil {
			_ = conn.Close()
			return nil, fmt.Errorf("es: pragma %q: %w", statement, err)
		}
	}
	return conn, nil
}

func (c *pragmaConnector) Driver() driver.Driver { return c.base.Driver() }

func execDriverStatement(ctx context.Context, conn driver.Conn, statement string) error {
	if execer, ok := conn.(driver.ExecerContext); ok {
		_, err := execer.ExecContext(ctx, statement, nil)
		return err
	}
	prepared, err := conn.Prepare(statement)
	if err != nil {
		return err
	}
	defer prepared.Close()
	_, err = prepared.Exec(nil)
	return err
}
