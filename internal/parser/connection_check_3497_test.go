package parser

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-mysql-org/go-mysql/replication"
)

func makeArtificialRotate(file string) *replication.BinlogEvent {
	ev := makeRotate(file)
	ev.Header.Flags = replication.LOG_EVENT_ARTIFICIAL_F
	return ev
}

// The check is asked at the start of every connection (an artificial
// rotate), and an error from it ends Run before any event of that connection
// is emitted (#3497). A real rotate, written in the binary log when a file
// ends, is not a new connection and does not ask.
func TestStreamParser_connectionCheckStopsBeforeTheNewConnectionsEvents(t *testing.T) {
	moved := errors.New("another server")
	asked := 0
	sp := NewStreamParser(nil, Filters{}, nil)
	sp.SetConnectionCheck(func() error {
		asked++
		if asked == 2 {
			return moved
		}
		return nil
	})
	streamer := replication.NewBinlogStreamer()
	out := make(chan Event, 50)
	for _, ev := range []*replication.BinlogEvent{
		makeArtificialRotate("binlog.000005"), // first connection
		makeGTIDEvent(1), makeXIDEvent(300),
		makeRotate("binlog.000006"), // the file ended: same connection
		makeGTIDEvent(2), makeXIDEvent(500),
		makeArtificialRotate("binlog.000007"), // a reconnect
		makeGTIDEvent(3), makeXIDEvent(700),
	} {
		if err := streamer.AddEventToStreamer(ev); err != nil {
			t.Fatal(err)
		}
	}
	// Bounded: without the check, Run would wait for more events forever.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := sp.Run(ctx, streamer, out)
	if !errors.Is(err, moved) {
		t.Fatalf("Run = %v, want the check's error", err)
	}
	if asked != 2 {
		t.Errorf("asked %d times, want 2 (the two connections, not the file switch)", asked)
	}
	for _, ev := range drainAll(out) {
		if ev.BinlogFile == "binlog.000007" {
			t.Fatalf("emitted %+v from the connection the check refused", ev)
		}
	}
}

// Without a check nothing changes: every connection's events go through.
func TestStreamParser_noConnectionCheck(t *testing.T) {
	evs := runParser(t, makeArtificialRotate("binlog.000005"), makeGTIDEvent(1), makeXIDEvent(300),
		makeArtificialRotate("binlog.000007"), makeGTIDEvent(2), makeXIDEvent(500))
	seen := false
	for _, ev := range evs {
		seen = seen || ev.BinlogFile == "binlog.000007"
	}
	if !seen {
		t.Fatalf("events %v: nothing from the second connection", typesOf(evs))
	}
}
