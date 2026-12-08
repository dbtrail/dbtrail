package pgstreamrun

import "testing"

// #3599: what a checkpoint acknowledges to the slot.
func TestAckPosition3599(t *testing.T) {
	for _, tc := range []struct {
		name               string
		commit, sent, want uint64
		inTxn              bool
	}{
		{"quiet publication: the sent position", 1500, 3000, 3000, false},
		{"rows of a transaction held: the commit", 1500, 3000, 1500, true},
		{"sent position behind the commit: the commit", 3000, 1500, 3000, false},
		{"sent position at the commit", 3000, 3000, 3000, false},
		{"no keepalive yet: the commit", 1500, 0, 1500, false},
	} {
		if got := ackPosition(tc.commit, tc.sent, tc.inTxn); got != tc.want {
			t.Errorf("%s: ackPosition(%d, %d, %v) = %d, want %d", tc.name, tc.commit, tc.sent, tc.inTxn, got, tc.want)
		}
	}
}
