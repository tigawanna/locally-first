package eventsourced

import (
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"sync/atomic"
	"time"
)

var eventIDFallbackCounter atomic.Uint64

// NewEventID returns a time-ordered UUIDv7 string. It is used for event ids and,
// when the host app does not supply one, for the persisted client id.
func NewEventID() string {
	millis := uint64(time.Now().UnixMilli())

	var id [16]byte
	id[0] = byte(millis >> 40)
	id[1] = byte(millis >> 32)
	id[2] = byte(millis >> 24)
	id[3] = byte(millis >> 16)
	id[4] = byte(millis >> 8)
	id[5] = byte(millis)

	if _, err := rand.Read(id[6:]); err != nil {
		// crypto/rand is effectively infallible. Keep a deterministic fallback
		// rather than handing out an event id that could collide.
		counter := eventIDFallbackCounter.Add(1)
		for index := 6; index < len(id); index++ {
			id[index] = byte(counter >> (uint(index-6) * 8))
		}
	}

	id[6] = (id[6] & 0x0f) | 0x70 // version 7
	id[8] = (id[8] & 0x3f) | 0x80 // RFC 4122 variant

	return fmt.Sprintf(
		"%s-%s-%s-%s-%s",
		hex.EncodeToString(id[0:4]),
		hex.EncodeToString(id[4:6]),
		hex.EncodeToString(id[6:8]),
		hex.EncodeToString(id[8:10]),
		hex.EncodeToString(id[10:16]),
	)
}
