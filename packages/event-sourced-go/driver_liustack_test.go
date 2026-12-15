//go:build liustack

package eventsourced

// github.com/liustack/sqlite (pure Go) registers itself as "sqlite", the same
// name as modernc.org/sqlite. database/sql panics when a name is registered
// twice, so the two drivers never share a test binary: this file builds only
// with -tags liustack, and driver_sqlite_test.go only without it.
import _ "github.com/liustack/sqlite"

func testDriverName() string { return "sqlite" }
