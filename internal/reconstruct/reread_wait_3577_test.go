package reconstruct

import (
	"testing"
	"time"
)

// TestWaitWarnDue_3577: the wait for capture to pass a read is said at Warn
// the first time, again for another read or another table, and again once
// waitWarnEvery has gone by; an update a few minutes later says it at Info.
func TestWaitWarnDue_3577(t *testing.T) {
	ResetWaitWarnsForTest()
	t.Cleanup(ResetWaitWarnsForTest)
	read := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	now := read.Add(20 * time.Minute)
	steps := []struct {
		name   string
		key    string
		readAt time.Time
		now    time.Time
		want   bool
	}{
		{"first time", "shop.orders", read, now, true},
		{"next update, 5 minutes later", "shop.orders", read, now.Add(5 * time.Minute), false},
		{"same name in another schema", "Shop.orders", read, now.Add(5 * time.Minute), true},
		{"another table", "shop.items", read, now.Add(5 * time.Minute), true},
		{"just before the hour", "shop.orders", read, now.Add(waitWarnEvery - time.Second), false},
		{"an hour after the last Warn", "shop.orders", read, now.Add(waitWarnEvery), true},
		{"right after that", "shop.orders", read, now.Add(waitWarnEvery + 5*time.Minute), false},
		{"a newer read of the same table", "shop.orders", read.Add(2 * time.Hour), now.Add(waitWarnEvery + 10*time.Minute), true},
	}
	for _, s := range steps {
		if got := waitWarnDue(s.key, s.readAt, s.now); got != s.want {
			t.Fatalf("%s: waitWarnDue = %v, want %v", s.name, got, s.want)
		}
	}
}
