package console

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A router that reads its copies from the port feed (#3585, PR 5): SQL on
// the copy reads <root>/<id> and nothing else, the server's own snapshot
// folder included.

// newFeedOnlyFixture is the SQL fixture with its snapshot folder (f.root)
// standing for the state folder, and a copy from the feed at mirror.
func newFeedOnlyFixture(t *testing.T, runner sqlRunner, mirror string) *sqlFixture {
	t.Helper()
	f := newSQLFixture(t, runner, false)
	f.s.cm.boot.sqlFeedOnly = true
	f.s.cm.boot.sqlMirrorDir = mirror
	return f
}

func TestPortFeedCopy_statementReadsTheCopyNotTheStateFolder(t *testing.T) {
	mirror := t.TempDir()
	writeSQLBaselineFixture(t, mirror)
	runner := &fakeSQLRunner{}
	f := newFeedOnlyFixture(t, runner, mirror)
	w := postSQL(t, f.s, `{"sql":"SELECT * FROM shop.orders"}`)
	if w.Code != http.StatusOK || runner.calls() != 1 {
		t.Fatalf("code=%d body=%s jobs=%d, want 200 from the copy", w.Code, w.Body.String(), runner.calls())
	}
	for _, d := range runner.jobs[0].CopyDirs {
		if !strings.HasPrefix(d, mirror+string(filepath.Separator)) || strings.HasPrefix(d, f.root) {
			t.Errorf("copy directory %q is not below the feed's copy %q", d, mirror)
		}
	}
	// Every read path of the port builds its views the same way.
	in, err := f.s.buildViewsInput(t.Context(), f.s.cm.boot, viewsRequest{PinSnapshot: true, OmitEvents: true, StateOnly: true, ForStatement: true, LocalCopy: true})
	if err != nil || in.BaselineSource != mirror || in.BaselineSnapshot != sqlSnapshotAt {
		t.Fatalf("views input: source %q at %v, err %v; want the copy at %v", in.BaselineSource, in.BaselineSnapshot, err, sqlSnapshotAt)
	}
}

func TestPortFeedCopy_noCopyYetIsRefusedAndNeverReadsTheStateFolder(t *testing.T) {
	for name, mirror := range map[string]func(t *testing.T) string{
		"folder not made yet":    func(t *testing.T) string { return filepath.Join(t.TempDir(), "nope") },
		"empty folder":           func(t *testing.T) string { return t.TempDir() },
		"id that is not a name":  func(t *testing.T) string { return "" },
		"only a download so far": func(t *testing.T) string { d := t.TempDir(); os.MkdirAll(filepath.Join(d, "."+sqlSnapshotDirName+".downloading", "shop"), 0o700); return d },
	} {
		t.Run(name, func(t *testing.T) {
			runner := &fakeSQLRunner{busy: true} // a slot taken first would answer 429
			f := newFeedOnlyFixture(t, runner, mirror(t))
			w := postSQL(t, f.s, `{"sql":"SELECT * FROM shop.orders"}`)
			if w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "not on this machine yet") {
				t.Fatalf("code=%d body=%s, want 409 saying the copy is not here yet", w.Code, w.Body.String())
			}
			if strings.Contains(w.Body.String(), f.root) {
				t.Errorf("the refusal names a path: %s", w.Body.String())
			}
			in, err := f.s.buildViewsInput(t.Context(), f.s.cm.boot, viewsRequest{PinSnapshot: true, OmitEvents: true, StateOnly: true, ForStatement: true, LocalCopy: true})
			if err == nil && (in.BaselineSource == f.root || len(in.Baselines) > 0) {
				t.Fatalf("views were built from %q (%d tables): the state folder was read", in.BaselineSource, len(in.Baselines))
			}
			if err != nil && !errors.Is(err, errNoViewSources) && !errors.Is(err, os.ErrNotExist) {
				t.Logf("views input: %v", err)
			}
		})
	}
	t.Logf("the refusal a client reads: %s", sqlPortFeedNotHereMessage)
	if len(sqlPortFeedNotHereMessage) > 512 {
		t.Errorf("the refusal is %d bytes; a client cuts a message at 512", len(sqlPortFeedNotHereMessage))
	}
	for _, w := range []string{"MySQL", "PostgreSQL", "Snapshots"} {
		if strings.Contains(sqlPortFeedNotHereMessage, w) {
			t.Errorf("the refusal names %q; it is read by clients of either port, which have no such page", w)
		}
	}
}

// The registry's servers get their copy's folder when the root is set, and
// keep everything as before when it is not.
func TestPortFeedCopy_everyBundleIsGivenItsFolder(t *testing.T) {
	reg, err := LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	vol := t.TempDir()
	entry, err := reg.Add(ServerEntry{Name: "shop", DSN: "u:p@tcp(127.0.0.1:1)/idx", BaselineDir: vol})
	if err != nil {
		t.Fatal(err)
	}
	s3only, err := reg.Add(ServerEntry{Name: "s3only", DSN: "u:p@tcp(127.0.0.1:1)/idx", BaselineS3: "s3://bucket/prefix"})
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	srv, err := New(Config{Listen: "127.0.0.1:8090", Token: "t", Registry: reg, PortFeedMirrorRoot: root})
	if err != nil {
		t.Fatal(err)
	}
	cm := srv.cm
	cm.lazyIndex = true
	for _, e := range []ServerEntry{entry, s3only} {
		b, err := cm.buildBundle(e)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { b.db.Close() })
		want := filepath.Join(root, e.ID)
		if !b.sqlFeedOnly || b.sqlMirrorDir != want || b.sqlMirrorOff || b.sqlCopySource() != want {
			t.Errorf("%s: feedOnly=%v dir=%q off=%v source=%q, want %q", e.Name, b.sqlFeedOnly, b.sqlMirrorDir, b.sqlMirrorOff, b.sqlCopySource(), want)
		}
		if b.baselineSrc == want {
			t.Errorf("%s: the server's own snapshot location became the copy", e.Name)
		}
		// Rebuilt after the server's settings were saved: still the copy.
		cm.mu.Lock()
		cm.bundles[e.ID] = b
		cm.mu.Unlock()
		cm.rebuildDerived(e)
		cm.mu.Lock()
		nb := cm.bundles[e.ID]
		cm.mu.Unlock()
		if !nb.sqlFeedOnly || nb.sqlMirrorDir != want {
			t.Errorf("%s rebuilt: feedOnly=%v dir=%q", e.Name, nb.sqlFeedOnly, nb.sqlMirrorDir)
		}
	}
	if got := srv.RegistryServerIDs(); len(got) != 2 {
		t.Errorf("RegistryServerIDs = %v", got)
	}

	// Without the root, as before: the folder, or the watch daemon's mirror.
	plain := newConnManager(reg, false)
	plain.lazyIndex = true
	b, err := plain.buildBundle(entry)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { b.db.Close() })
	if b.sqlFeedOnly || b.sqlCopySource() != vol {
		t.Errorf("no root: feedOnly=%v source=%q, want the folder %q", b.sqlFeedOnly, b.sqlCopySource(), vol)
	}
}

func TestPortFeedMirrorDir(t *testing.T) {
	if got := PortFeedMirrorDir("/copies", "abc123"); got != filepath.Join("/copies", "abc123") {
		t.Errorf("got %q", got)
	}
	for _, id := range []string{"", "../x", "a/b", ".", "..", "a b", "a.b"} {
		if got := PortFeedMirrorDir("/copies", id); got != "" {
			t.Errorf("id %q got %q", id, got)
		}
	}
	if got := PortFeedMirrorDir("", "abc"); got != "" {
		t.Errorf("no root got %q", got)
	}
}
