//go:build !turso

package eventsourced

import _ "modernc.org/sqlite"

func testDriverName() string { return "sqlite" }
