//go:build integration

package reconstruct_test

import (
	"errors"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3497: capture moves to another server and back between two reads (a
// Percona XtraDB Cluster writer that moves and returns). When it is back, it
// reads the server the snapshot's mark names again, so "is capture on the same
// server" says yes; the other server's changes sit in its own numbering
// (binlog.000009 here), above the snapshot's position, and the newest change
// is on the first server again, so the position checks see nothing either.
// The read by position then drops the other server's changes: a refresh's
// window ends at a cut in the first server's numbering, and binlog.000009 sorts
// after it. What tells it is capture's record of leaving the server.

// failback moves capture from uuidB back to uuidA at when, as capture records it.
func failback(t *testing.T, r *floorRig, when time.Time) {
	t.Helper()
	testutil.MustExec(t, r.db, `UPDATE bintrail_servers SET server_uuid = ? WHERE bintrail_id = 'b1'`, uuidA)
	testutil.MustExec(t, r.db, serverChangeSQL, "server_uuid", uuidB, uuidA, when.Unix())
}

// After a full read: its mark names the server, and the full read is not a
// snapshot a refresh made, so the whole-index server check is the only one.
func TestRefresh_awayAndBackAfterAFullReadRefuses(t *testing.T) {
	r, T := renumberRigNamingServer(t)
	seedFullRead(t, r, T.Add(30*time.Minute), "binlog.000007", 900,
		reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200, ServerUUID: uuidA}.Encode(),
		[][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
	failover(t, r, T.Add(40*time.Minute))
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 30, 100, T.Add(45*time.Minute), "2", `{"id":2,"status":"D"}`)
	failback(t, r, T.Add(50*time.Minute))
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 40, 1000, T.Add(55*time.Minute), "3", `{"id":3,"status":"E"}`)
	base, _, err := r.refreshErr(T.Add(time.Hour), false, false)
	if !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		state := ""
		if err == nil {
			state = " and published " + joinStrings(lagState(t, base, false))
		}
		t.Fatalf("refresh after capture went to another server and came back: err = %v%s; want ErrBinlogRenumbered", err, state)
	}
}

// The same round trip BEFORE the full read: the full read's own position is
// in the server it read, and nothing after it moved. No refusal.
func TestRefresh_awayAndBackBeforeAFullReadFolds(t *testing.T) {
	r, T := renumberRigNamingServer(t)
	failover(t, r, T.Add(5*time.Minute))
	failback(t, r, T.Add(10*time.Minute))
	seedFullRead(t, r, T.Add(30*time.Minute), "binlog.000007", 900,
		reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200, ServerUUID: uuidA}.Encode(),
		[][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 40, 1000, T.Add(55*time.Minute), "3", `{"id":3,"status":"E"}`)
	base, _, err := r.refreshErr(T.Add(time.Hour), false, false)
	if err != nil {
		t.Fatalf("refresh after a round trip that ended before the full read: %v", err)
	}
	if got, want := lagState(t, base, false), []string{"1=A", "2=paid", "3=E"}; !equalStrings(got, want) {
		t.Fatalf("published %v, want %v", got, want)
	}
}

// A chain of refreshes (the snapshot a refresh made): the round trip after it
// refuses too, by the record's time.
func TestRefresh_awayAndBackInAChainRefuses(t *testing.T) {
	r, T := renumberRigNamingServer(t)
	failover(t, r, T.Add(10*time.Minute))
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 30, 100, T.Add(15*time.Minute), "2", `{"id":2,"status":"D"}`)
	failback(t, r, T.Add(20*time.Minute))
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 40, 1000, T.Add(25*time.Minute), "3", `{"id":3,"status":"E"}`)
	if _, _, err := r.refreshErr(T.Add(time.Hour), false, false); !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		t.Fatalf("refresh after capture went to another server and came back: err = %v, want ErrBinlogRenumbered", err)
	}
}

// A read that stops in the past (reconstruct --at): a round trip before the
// point refuses, one after it does not touch the read.
func TestReconstructAt_awayAndBack(t *testing.T) {
	r, T := renumberRigNamingServer(t)
	failover(t, r, T.Add(10*time.Minute))
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 30, 100, T.Add(15*time.Minute), "2", `{"id":2,"status":"D"}`)
	failback(t, r, T.Add(20*time.Minute))
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 40, 1000, T.Add(25*time.Minute), "3", `{"id":3,"status":"E"}`)
	if _, err := r.explicitAt(t, T.Add(30*time.Minute), true); !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		t.Fatalf("--at after a round trip: err = %v, want ErrBinlogRenumbered", err)
	}
	dump, err := r.explicitAt(t, T.Add(5*time.Minute), true)
	if err != nil {
		t.Fatalf("--at before the round trip: %v", err)
	}
	holds(t, dump, []string{"A", "paid", "shipped"}, []string{"D", "E"})
}

// The readers' whole-index form (verify up to now, and every reader whose
// bounded form cannot run) knows where its read starts: a round trip after
// that refuses, one before it does not, and without a start nothing changes.
func TestCheckNumberingFromRead_wholeIndexSeesAwayAndBack(t *testing.T) {
	r, T := renumberRigNamingServer(t)
	failover(t, r, T.Add(30*time.Minute))
	failback(t, r, T.Add(40*time.Minute))
	mark := reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200, ServerUUID: uuidA}.Encode()
	anchor := &query.BinlogPos{File: "binlog.000007", Pos: 200}
	if _, err := reconstruct.CheckNumberingFromRead(r.ctx, r.db, anchor, mark, reconstruct.ReadWindow{Since: T}); !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		t.Fatalf("round trip after the read's start: err = %v, want ErrBinlogRenumbered", err)
	}
	if _, err := reconstruct.CheckNumberingFromRead(r.ctx, r.db, anchor, mark, reconstruct.ReadWindow{Since: T.Add(2 * time.Hour)}); err != nil {
		t.Fatalf("round trip before the read's start: %v", err)
	}
	if _, err := reconstruct.CheckNumberingFromRead(r.ctx, r.db, anchor, mark, reconstruct.ReadWindow{}); err != nil {
		t.Fatalf("no start (the refresh's own form): %v", err)
	}
}

// newestChange is the id of the newest server_uuid change the index holds.
func newestChange(t *testing.T, r *floorRig) uint64 {
	t.Helper()
	var id uint64
	if err := r.db.QueryRow(`SELECT COALESCE(MAX(id), 0) FROM bintrail_server_changes WHERE field_changed = 'server_uuid'`).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

// The false refusal seen on a real cluster at 14:20:48: the writer moved
// away and back minutes BEFORE a full read, and the full read's mark names
// the server capture was on when it was taken. Counted by time, the moves
// fell inside the 10-minute margin for clocks and the update after the full
// read was refused, and refused again after every full read. A mark that
// numbers the newest server change it saw counts only the changes after it.
func TestRefresh_aMoveRightBeforeAFullReadDoesNotRefuseTheUpdateAfterIt(t *testing.T) {
	r, T := renumberRigNamingServer(t)
	failover(t, r, T.Add(25*time.Minute))
	failback(t, r, T.Add(28*time.Minute))
	seen := newestChange(t, r)
	seedFullRead(t, r, T.Add(30*time.Minute), "binlog.000007", 900,
		reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200, ServerUUID: uuidA, ServerChange: &seen}.Encode(),
		[][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 40, 1000, T.Add(35*time.Minute), "3", `{"id":3,"status":"E"}`)
	base, _, err := r.refreshErr(T.Add(time.Hour), false, false)
	if err != nil {
		t.Fatalf("update after a full read taken right after a round trip: %v", err)
	}
	if got, want := lagState(t, base, false), []string{"1=A", "2=paid", "3=E"}; !equalStrings(got, want) {
		t.Fatalf("published %v, want %v", got, want)
	}
}

// The same mark, and capture leaves and comes back after the full read: the
// change numbered after the mark's refuses, whatever the clocks say.
func TestRefresh_aMoveAfterAFullReadRefusesByNumber(t *testing.T) {
	r, T := renumberRigNamingServer(t)
	seen := newestChange(t, r)
	seedFullRead(t, r, T.Add(30*time.Minute), "binlog.000007", 900,
		reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200, ServerUUID: uuidA, ServerChange: &seen}.Encode(),
		[][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
	// Recorded with a time BEFORE the full read (a clock behind): the number
	// still says it came after.
	failover(t, r, T.Add(20*time.Minute))
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000009", 30, 100, T.Add(45*time.Minute), "2", `{"id":2,"status":"D"}`)
	failback(t, r, T.Add(21*time.Minute))
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 40, 1000, T.Add(55*time.Minute), "3", `{"id":3,"status":"E"}`)
	if _, _, err := r.refreshErr(T.Add(time.Hour), false, false); !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		t.Fatalf("update after a round trip that followed the full read: err = %v, want ErrBinlogRenumbered", err)
	}
}

// An old mark (no number) keeps the count by time, with its margin: the
// same round trip right before the full read refuses, as it did before.
func TestRefresh_anOldMarkKeepsTheCountByTime(t *testing.T) {
	r, T := renumberRigNamingServer(t)
	failover(t, r, T.Add(25*time.Minute))
	failback(t, r, T.Add(28*time.Minute))
	seedFullRead(t, r, T.Add(30*time.Minute), "binlog.000007", 900,
		reconstruct.EventMark{ID: 10, File: "binlog.000007", End: 200, ServerUUID: uuidA}.Encode(),
		[][]string{{"1", "A"}, {"2", "paid"}, {"3", "shipped"}})
	insertEventAt(t, r.db, r.schema, "orders", "binlog.000007", 40, 1000, T.Add(35*time.Minute), "3", `{"id":3,"status":"E"}`)
	if _, _, err := r.refreshErr(T.Add(time.Hour), false, false); !errors.Is(err, reconstruct.ErrBinlogRenumbered) {
		t.Fatalf("old mark, round trip inside the margin: err = %v, want ErrBinlogRenumbered", err)
	}
}

// The mark a snapshot is stamped with numbers the newest server_uuid change
// of the index (a host change does not count), and none when there is none.
func TestReadEventMark_numbersTheNewestServerChange(t *testing.T) {
	r, T := renumberRigNamingServer(t)
	m, err := reconstruct.ReadEventMark(r.ctx, r.db)
	if err != nil || m == nil || m.ServerChange == nil || *m.ServerChange != 0 {
		t.Fatalf("no change yet: mark %+v, %v; want server change 0", m, err)
	}
	failover(t, r, T.Add(10*time.Minute))
	want := newestChange(t, r)
	testutil.MustExec(t, r.db, serverChangeSQL, "host", "db-a", "db-b", T.Add(11*time.Minute).Unix())
	m, err = reconstruct.ReadEventMark(r.ctx, r.db)
	if err != nil || m == nil || m.ServerChange == nil || *m.ServerChange != want || want == 0 {
		t.Fatalf("mark %+v, %v; want server change %d", m, err, want)
	}
	back := reconstruct.ParseEventMark(m.Encode())
	if back == nil || back.ServerChange == nil || *back.ServerChange != want {
		t.Fatalf("the number does not survive the footer: %q", m.Encode())
	}
}

func joinStrings(s []string) string {
	out := ""
	for i, v := range s {
		if i > 0 {
			out += ", "
		}
		out += v
	}
	return out
}
