//go:build !liustack

package eventsourced_test

import _ "modernc.org/sqlite"

func realDataDriver() string { return "sqlite" }
