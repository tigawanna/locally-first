//go:build turso

package eventsourced_test

import _ "turso.tech/database/tursogo"

func realDataDriver() string { return "turso" }
