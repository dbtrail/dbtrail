package indexha

import (
	"strings"
	"testing"
	"time"
)

const (
	addrA = "a:3306"
	addrB = "b:3306"
)

func writable(addr, uuid string, gen uint64) serverState {
	return serverState{Addr: addr, Reachable: true, UUID: uuid, HasRole: true, Generation: gen, RolePrimary: uuid, HasData: true}
}

func replica(addr, uuid, of string, gen uint64, src string) serverState {
	return serverState{Addr: addr, Reachable: true, UUID: uuid, HasRole: true, Generation: gen, RolePrimary: of, HasData: true,
		ReadOnly: true, SourceHost: src, SourcePort: 3306, IOState: "ON", ApplierOn: true, NetTimeout: replicaNetTimeout}
}

func down(addr string) serverState { return serverState{Addr: addr} }

func fresh(addr, uuid string) serverState {
	return serverState{Addr: addr, Reachable: true, UUID: uuid}
}

func TestDecide_3888(t *testing.T) {
	withData := func(s serverState) serverState { s.HasData = true; return s }
	readOnly := func(s serverState) serverState { s.ReadOnly = true; return s }
	connecting := func(s serverState) serverState { s.IOState = "CONNECTING"; return s }
	cases := []struct {
		name   string
		st     [2]serverState
		want   actionKind
		target int
		why    string
	}{
		{"neither answers", [2]serverState{down(addrA), down(addrB)}, actNone, 0, "neither"},
		{"two new servers: the first starts the pair", [2]serverState{fresh(addrA, "ua"), fresh(addrB, "ub")}, actBootstrap, 0, ""},
		{"the one with data starts the pair, whatever the order", [2]serverState{fresh(addrA, "ua"), withData(fresh(addrB, "ub"))}, actBootstrap, 1, "holds the data"},
		{"two servers with data and no pair: not the keeper's choice", [2]serverState{withData(fresh(addrA, "ua")), withData(fresh(addrB, "ub"))}, actRefuse, 0, "both servers hold data"},
		{"an empty server alone does not start a pair", [2]serverState{fresh(addrA, "ua"), down(addrB)}, actNone, 0, "does not start a pair alone"},
		{"a server with the history starts the pair alone", [2]serverState{down(addrA), withData(fresh(addrB, "ub"))}, actBootstrap, 1, "holds the data"},
		{"a new server beside the writable one becomes its replica", [2]serverState{writable(addrA, "ua", 1), fresh(addrB, "ub")}, actAttach, 1, ""},
		{"a server with foreign data is never copied over", [2]serverState{writable(addrA, "ua", 1), withData(fresh(addrB, "ub"))}, actRefuse, 0, "never this pair's"},
		{"in step", [2]serverState{writable(addrA, "ua", 1), replica(addrB, "ub", "ua", 1, "a")}, actNone, 0, "in step"},
		{"a replica that retries its connection is left alone", [2]serverState{writable(addrA, "ua", 1), connecting(replica(addrB, "ub", "ua", 1, "a"))}, actNone, 0, "in step"},
		{"a replica that follows another address is attached again", [2]serverState{writable(addrA, "ua", 1), replica(addrB, "ub", "ua", 1, "elsewhere")}, actAttach, 1, ""},
		{"a replica open for writes is attached again (and closed)", [2]serverState{writable(addrA, "ua", 1), func() serverState { s := replica(addrB, "ub", "ua", 1, "a"); s.ReadOnly = false; return s }()}, actAttach, 1, ""},
		{"a replica started again, with MySQL's long wait for a silent source, is set up again", [2]serverState{writable(addrA, "ua", 1), func() serverState { s := replica(addrB, "ub", "ua", 1, "a"); s.NetTimeout = 60; return s }()}, actAttach, 1, ""},
		{"a replica whose applier broke is attached again", [2]serverState{writable(addrA, "ua", 1), func() serverState {
			s := replica(addrB, "ub", "ua", 1, "a")
			s.ApplierOn, s.NeedsReseed = false, true
			return s
		}()}, actAttach, 1, ""},
		{"the writable server started again read-only is opened", [2]serverState{readOnly(writable(addrA, "ua", 1)), replica(addrB, "ub", "ua", 1, "a")}, actOpen, 0, ""},
		{"alone and read-only, the writable server is opened", [2]serverState{down(addrA), readOnly(writable(addrB, "ub", 4))}, actOpen, 1, ""},
		{"the writable server alone", [2]serverState{writable(addrA, "ua", 1), down(addrB)}, actNone, 0, "replica is out of reach"},
		{"both writable: the earlier generation follows the later", [2]serverState{writable(addrA, "ua", 1), writable(addrB, "ub", 2)}, actAttach, 0, "took over later"},
		{"both writable, the other way", [2]serverState{writable(addrA, "ua", 3), readOnly(writable(addrB, "ub", 2))}, actAttach, 1, "took over later"},
		{"both writable with one generation: not the keeper's choice", [2]serverState{writable(addrA, "ua", 2), writable(addrB, "ub", 2)}, actRefuse, 0, "same generation"},
		{"the survivor takes over when the writable server came back empty", [2]serverState{fresh(addrA, "new"), replica(addrB, "ub", "gone", 2, "a")}, actPromote, 1, "came back empty"},
		{"two replicas of a server that is neither", [2]serverState{replica(addrA, "ua", "gone", 2, "x"), replica(addrB, "ub", "gone", 2, "x")}, actRefuse, 0, "neither server is the writable one"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var mem memory
			got := decide(c.st, &mem, time.Now(), 20*time.Second)
			if got.kind != c.want || (c.want != actNone && c.want != actRefuse && got.target != c.target) {
				t.Fatalf("got %q on server %d (%s), want %q on server %d", got.kind, got.target, got.why, c.want, c.target)
			}
			if !strings.Contains(got.why, c.why) {
				t.Fatalf("why = %q, want it to contain %q", got.why, c.why)
			}
		})
	}
}

// The replica takes over only after the writable server has been away for
// the whole delay, and never while the replica itself still hears it.
func TestDecideTakeover_3888(t *testing.T) {
	var mem memory
	t0 := time.Date(2026, 12, 30, 4, 0, 0, 0, time.UTC)
	after := 20 * time.Second
	hears := [2]serverState{down(addrA), replica(addrB, "ub", "ua", 1, "a")}
	lost := hears
	lost[1].IOState = "CONNECTING"

	if got := decide(hears, &mem, t0, after); got.kind != actNone || !strings.Contains(got.why, "still hears") {
		t.Fatalf("at 0 s, replica connected: %q (%s)", got.kind, got.why)
	}
	// Long past the delay, and still connected: the keeper's own network.
	if got := decide(hears, &mem, t0.Add(5*time.Minute), after); got.kind != actNone {
		t.Fatalf("replica still connected after 5 min: %q", got.kind)
	}
	// The time away counts from the first look that missed it.
	if got := decide(lost, &mem, t0.Add(5*time.Minute+time.Second), after); got.kind != actPromote || got.target != 1 {
		t.Fatalf("replica lost its source after 5 min away: %q on %d (%s)", got.kind, got.target, got.why)
	}

	mem = memory{}
	if got := decide(lost, &mem, t0, after); got.kind != actNone {
		t.Fatalf("at 0 s: %q", got.kind)
	}
	if got := decide(lost, &mem, t0.Add(19*time.Second), after); got.kind != actNone {
		t.Fatalf("at 19 s: %q", got.kind)
	}
	// It came back in between: the count starts again.
	both := [2]serverState{writable(addrA, "ua", 1), replica(addrB, "ub", "ua", 1, "a")}
	if got := decide(both, &mem, t0.Add(19500*time.Millisecond), after); got.kind != actNone {
		t.Fatalf("back: %q", got.kind)
	}
	if got := decide(lost, &mem, t0.Add(21*time.Second), after); got.kind != actNone {
		t.Fatalf("away again at 21 s, 0 s into the new count: %q", got.kind)
	}
	if got := decide(lost, &mem, t0.Add(41*time.Second), after); got.kind != actPromote {
		t.Fatalf("20 s into the new count: %q", got.kind)
	}
}

func TestNew_3888(t *testing.T) {
	for _, c := range []struct {
		servers []string
		want    string
	}{
		{[]string{"a:3306"}, "exactly two"},
		{[]string{"a:3306", "b"}, "want host:port"},
		{[]string{"a:3306", "a:3306"}, "named twice"},
	} {
		_, err := New(Config{DSN: "root:secret@tcp(x:3306)/bintrail_index", Servers: c.servers})
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%v: err = %v, want %q", c.servers, err, c.want)
		}
	}
	k, err := New(Config{DSN: "root:secret@tcp(x:3306)/bintrail_index", Servers: []string{" a:3306", "b:3307 "}})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	if k.cfg.FailoverAfter != DefaultFailoverAfter || k.cfg.Interval != DefaultInterval {
		t.Fatalf("defaults not applied: %v %v", k.cfg.FailoverAfter, k.cfg.Interval)
	}
	if got := quote(`a'b\c`); got != `'a\'b\\c'` {
		t.Fatalf("quote = %s", got)
	}
}

// A watcher is told when the writable server is another than the one it
// started with, and one that starts later starts with the later server.
func TestWatch_3888(t *testing.T) {
	k, err := New(Config{DSN: "root:secret@tcp(x:3306)/bintrail_index", Servers: []string{"a:3306", "b:3306"}})
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	closed := func(c <-chan struct{}) bool {
		select {
		case <-c:
			return true
		default:
			return false
		}
	}
	early := k.Watch() // before any server was seen
	gen1 := [2]serverState{writable(addrA, "ua", 1), replica(addrB, "ub", "ua", 1, "a")}
	k.noteWritable(gen1)
	k.noteWritable(gen1)
	if closed(early) {
		t.Fatal("told of a change with the first server seen")
	}
	// Neither writable for a while: not a change.
	k.noteWritable([2]serverState{down(addrA), replica(addrB, "ub", "ua", 1, "a")})
	if closed(early) {
		t.Fatal("told of a change while no server was writable")
	}
	gen2 := [2]serverState{down(addrA), writable(addrB, "ub", 2)}
	k.noteWritable(gen2)
	if !closed(early) {
		t.Fatal("not told that another server took the writes")
	}
	late := k.Watch() // starts with generation 2
	k.noteWritable(gen2)
	if closed(late) {
		t.Fatal("a watcher that started after the change was told of it")
	}
	k.noteWritable([2]serverState{writable(addrA, "ua", 3), down(addrB)})
	if !closed(late) {
		t.Fatal("the later watcher was not told of the next change")
	}
}
