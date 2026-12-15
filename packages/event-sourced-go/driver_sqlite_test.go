//go:build !liustack

package eventsourced

import _ "modernc.org/sqlite"

func testDriverName() string { return "sqlite" }
