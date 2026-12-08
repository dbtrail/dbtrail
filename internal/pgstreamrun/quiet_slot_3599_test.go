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

// A resumed run starts from the saved sent position: its first save, before
// any keepalive, must not write 0 over the position the slot may stand at.
func TestNewRunStateKeepsSavedSentThrough3599(t *testing.T) {
	st := newRunState(Config{ServerID: 9}, 1500, &pgStreamState{lsn: 1500, sentThrough: 3000}, nil, "owner")
	if !st.resumed || st.sentThrough != 3000 {
		t.Fatalf("resumed %v, sent through %d; want a resumed run from the saved 3000", st.resumed, st.sentThrough)
	}
	if st := newRunState(Config{ServerID: 9}, 0, nil, nil, "owner"); st.sentThrough != 0 {
		t.Fatalf("a first run starts with sent through %d; want 0", st.sentThrough)
	}
}
