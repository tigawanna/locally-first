//go:build liustack

package eventsourced_test

// See driver_liustack_test.go: liustack and modernc both register "sqlite",
// so each gets its own build.
import _ "github.com/liustack/sqlite"

func realDataDriver() string { return "sqlite" }
