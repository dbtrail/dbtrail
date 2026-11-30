package pgcapture

import (
	"encoding/binary"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
)

// TestReceivedThroughMessage pins the bytes of the second answer to a
// keepalive: written through the keepalive's position, flushed and applied
// left at 0. A flush position there would move the slot (PostgreSQL confirms
// any flush position it is given); a write position other than the
// keepalive's leaves a stopping server waiting.
func TestReceivedThroughMessage(t *testing.T) {
	now := time.Date(2026, 11, 30, 12, 0, 0, 123456789, time.UTC)
	for _, walEnd := range []pglogrepl.LSN{0, 1, 0x152EFC8, 0xFFFFFFFF_FFFFFFFF} {
		msg := receivedThroughMessage(walEnd, now)
		if len(msg) != 34 {
			t.Fatalf("walEnd %s: message is %d bytes, want 34", walEnd, len(msg))
		}
		if msg[0] != 'r' {
			t.Errorf("walEnd %s: kind %q, want 'r'", walEnd, msg[0])
		}
		if got := pglogrepl.LSN(binary.BigEndian.Uint64(msg[1:9])); got != walEnd {
			t.Errorf("written = %s, want the keepalive's %s", got, walEnd)
		}
		if got := binary.BigEndian.Uint64(msg[9:17]); got != 0 {
			t.Errorf("walEnd %s: flushed = %X, want 0 (a flush position moves the slot)", walEnd, got)
		}
		if got := binary.BigEndian.Uint64(msg[17:25]); got != 0 {
			t.Errorf("walEnd %s: applied = %X, want 0", walEnd, got)
		}
		wantClock := now.Sub(time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)).Microseconds()
		if got := int64(binary.BigEndian.Uint64(msg[25:33])); got != wantClock {
			t.Errorf("client clock = %d, want %d microseconds since 2000-01-01", got, wantClock)
		}
		if msg[33] != 0 {
			t.Errorf("walEnd %s: asks the server for a reply", walEnd)
		}
	}
}
