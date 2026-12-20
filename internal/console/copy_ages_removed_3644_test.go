package console

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

// A server removed after the copy answered it from its snapshots alone (fast
// mode: no tail, so no tail keeper for TidyTails to retire) is forgotten by
// the next resolve, before anything is asked about it: no index lookup, no
// "could not be reached" line, no record (#3644). A server still registered
// keeps its record.
func TestResolveCopyAges_forgetsARemovedServer_3644(t *testing.T) {
	reg, err := LoadRegistry(t.TempDir() + "/console-servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(Config{Listen: "127.0.0.1:8090", Token: "t", Registry: reg, MonitorCtrl: &stubMonitorCtrl{}})
	if err != nil {
		t.Fatal(err)
	}
	kept, err := reg.Add(ServerEntry{Name: "kept", DSN: "idx:pw@tcp(127.0.0.1:3306)/idx"})
	if err != nil {
		t.Fatal(err)
	}
	gone, err := reg.Add(ServerEntry{Name: "gone", DSN: "idx:pw@tcp(127.0.0.1:3306)/idx2"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	// kept: answered from its tails a second ago, its capture read just now,
	// so a resolve has nothing to ask its index.
	srv.copyAges.note(kept.ID, copyAnswer{side: "copy", ranAt: now.Add(-time.Second), tailThrough: now.Add(-time.Second), allTailed: true})
	srv.copyAges.captureRead(kept.ID, captureSample{readAt: now}, nil, "")
	// The boot server is never in the registry: it is not a removed one.
	srv.copyAges.note(bootServerID, copyAnswer{side: "copy", ranAt: now.Add(-time.Second), tailThrough: now.Add(-time.Second), allTailed: true})
	srv.copyAges.captureRead(bootServerID, captureSample{readAt: now}, nil, "")
	// gone: answered from a snapshot only, so its instant waits on the index.
	srv.copyAges.note(gone.ID, copyAnswer{side: "copy", ok: true, ranAt: now.Add(-time.Minute), files: map[string][]string{t.TempDir() + "/2026-12-12T19-00-00Z": {"shop.orders"}}})
	if due := srv.copyAges.captureDue(now); len(due) != 1 || due[0] != gone.ID {
		t.Fatal("the removed server's record was not set up as one a resolve asks about")
	}
	if len(srv.copyAges.pendingFor()[gone.ID]) != 1 {
		t.Fatal("the removed server's answer was not left waiting on its index")
	}
	if err := reg.Delete(gone.ID); err != nil {
		t.Fatal(err)
	}
	if _, ok := srv.tails.by[gone.ID]; ok {
		t.Fatal("the removed server has a tail keeper: this case is the one without")
	}

	// From Debug up: the fault log says a server's fault at Warn once a
	// minute and at Debug in between, so the Warn alone depends on when the
	// last one was. Any line naming the removed server means it was asked
	// about, by its capture state or by its pending snapshot.
	logs := captureLogsAt(t, slog.LevelDebug)
	srv.ResolveCopyAges(t.Context())

	if strings.Contains(logs.String(), gone.ID) {
		t.Errorf("the removed server was asked about after its removal:\n%s", logs)
	}
	for _, id := range srv.copyAges.ids() {
		if id == gone.ID {
			t.Error("the removed server kept its record")
		}
	}
	if n := srv.copyAges.now(bootServerID); !n.known {
		t.Errorf("the boot server, which is never in the registry, lost its record: %+v", n)
	}
	if n := srv.copyAges.now(kept.ID); !n.known {
		t.Errorf("a server still registered lost its record: %+v", n)
	}

	// An answer still in flight at the removal brings the record back; the
	// next resolve drops it again, still without a word.
	srv.copyAges.note(gone.ID, copyAnswer{side: "copy", ok: true, ranAt: time.Now(), files: map[string][]string{t.TempDir() + "/2026-12-12T19-05-00Z": {"shop.orders"}}})
	if len(srv.copyAges.pendingFor()[gone.ID]) != 1 {
		t.Fatal("the late answer was not left waiting on the index")
	}
	logs.Reset() // only what the resolve says is read
	srv.ResolveCopyAges(t.Context())
	for _, id := range srv.copyAges.ids() {
		if id == gone.ID {
			t.Error("a late answer of the removed server kept its record past the next resolve")
		}
	}
	if strings.Contains(logs.String(), gone.ID) {
		t.Errorf("a late answer of the removed server was asked about:\n%s", logs)
	}
}

// A Server without a registry has nothing to compare against: its records stay.
func TestForgetRemovedCopyAges_withoutARegistryKeepsEverything_3644(t *testing.T) {
	var s Server
	s.copyAges.note("s1", copyAnswer{side: "copy", ranAt: t0, tailThrough: t0, allTailed: true})
	s.forgetRemovedCopyAges()
	if len(s.copyAges.ids()) != 1 {
		t.Error("a record was dropped with no registry to say the server is gone")
	}
}
