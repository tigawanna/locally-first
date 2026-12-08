//go:build turso

package eventsourced

import _ "turso.tech/database/tursogo"

func testDriverName() string { return "turso" }
