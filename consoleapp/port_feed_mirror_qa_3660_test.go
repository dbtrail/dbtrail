package consoleapp

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/copymirror"
)

// QA 1: router y pg-router con la MISMA carpeta de copias. El barrido del
// router de MySQL borra la copia de un servidor PostgreSQL que el pg-router
// trajo del mismo feed.
func TestQA_sweepRemovesTheOtherFamilysCopy(t *testing.T) {
	ft := newFeedTest(t)
	root := ft.f.set.Dir
	pgDir := filepath.Join(root, "pg3")
	if err := os.MkdirAll(filepath.Join(pgDir, "2026-12-15T10-00-00Z", "s"), 0o700); err != nil {
		t.Fatal(err)
	}
	// Lo que copymirror del pg-router deja: el archivo de origen con el MISMO feed.
	os.WriteFile(filepath.Join(pgDir, copymirror.SourceFile), []byte("s3://bucket/feed/pg3\n"), 0o600)
	os.WriteFile(filepath.Join(pgDir, "2026-12-15T10-00-00Z", "s", "t.parquet"), []byte("x"), 0o600)
	ft.mu.Lock()
	ft.ids = []string{"pg3"} // pg3 sigue en el registro
	ft.pg["pg3"] = true
	ft.mu.Unlock()
	ft.f.pass(context.Background())
	if _, err := os.Stat(pgDir); err != nil {
		t.Fatalf("BUG: el router de MySQL borro la copia del servidor PostgreSQL pg3 (sigue en el registro): %v", err)
	}
}

// QA 2: router reiniciado con una copia completa en disco y una snapshot
// nueva publicada: mientras baja la nueva, /readyz dice "no hay copia".
func TestQA_restartWithACopyOnDiskIsNotReadyWhileDownloading(t *testing.T) {
	ft := newFeedTest(t)
	ctx := context.Background()
	dir, mem := ft.register("a1")
	s1 := ft.src("a1").publish(feedT0, map[string]string{"s/t.parquet": "one"})
	ft.point("a1", pointerAnswer{name: s1, found: true})
	ft.f.step(ctx, "a1", dir, mem)
	if ft.f.state("a1").local != s1 {
		t.Fatal("sin copia inicial")
	}
	// "Reinicio": estado en memoria nuevo, mismo disco.
	ft.f.mu.Lock()
	ft.f.servers = map[string]*feedServer{}
	ft.f.mu.Unlock()
	s2 := ft.src("a1").publish(feedT0.Add(5*time.Minute), map[string]string{"s/t.parquet": "two"})
	ft.point("a1", pointerAnswer{name: s2, found: true})
	gate := make(chan struct{})
	real := ft.f.sync
	ft.f.sync = func(ctx context.Context, cfg copymirror.Config) (copymirror.Result, error) { <-gate; return real(ctx, cfg) }
	ft.f.now = time.Now
	ft.f.passAt = time.Now()
	dir, mem = ft.register("a1")
	done := make(chan struct{})
	go func() { defer close(done); ft.f.step(ctx, "a1", dir, mem) }()
	waitFeed(t, "primer sondeo", func() bool { return ft.f.state("a1").syncing })
	doc := readyFor(ft.f, time.Now(), nil, 0).check()
	t.Logf("readyz durante la descarga, con %s completa en disco: ready=%v reasons=%q", s1, doc.Ready, doc.Reasons)
	close(gate)
	<-done
	if !doc.Ready {
		t.Errorf("BUG: no listo durante la descarga aunque la copia %s esta completa en disco y se sirve", s1)
	}
}

// A copy whose folder goes away is no copy: /readyz says so and the next
// poll brings it again.
func TestFeedMirror_aCopyThatGoesAwayIsNoCopy_3660(t *testing.T) {
	ft := newFeedTest(t)
	ctx := context.Background()
	dir, mem := ft.register("a1")
	s1 := ft.src("a1").publish(feedT0, map[string]string{"s/t.parquet": "one"})
	ft.point("a1", pointerAnswer{name: s1, found: true})
	ft.f.step(ctx, "a1", dir, mem)
	if ft.f.state("a1").local != s1 {
		t.Fatal("no copy to start from")
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	ft.f.sync = func(context.Context, copymirror.Config) (copymirror.Result, error) {
		if st := ft.f.state("a1"); st.local != "" {
			t.Errorf("the round started with the copy still counted: %+v", st)
		}
		ft.f.passAt = ft.f.now()
		if doc := readyFor(ft.f, ft.f.now(), nil, 0).check(); doc.Ready {
			t.Errorf("ready with the copy's folder gone: %+v", doc)
		}
		return copymirror.Result{}, nil
	}
	ft.advance(20 * time.Second)
	ft.f.step(ctx, "a1", dir, mem)
	if ft.f.state("a1").local != "" {
		t.Fatal("a folder that went away still counts as the copy")
	}
}

// The sweep never removes a copy a round holds (another process, the other
// router), nor one whose server's goroutine is still in the map.
func TestFeedMirror_sweepLeavesWhatARoundOrAGoroutineHolds_3660(t *testing.T) {
	ft := newFeedTest(t)
	root := ft.f.set.Dir
	mk := func(id string) string {
		d := filepath.Join(root, id)
		if err := os.MkdirAll(filepath.Join(d, "2026-12-15T10-00-00Z"), 0o700); err != nil {
			t.Fatal(err)
		}
		os.WriteFile(filepath.Join(d, copymirror.SourceFile), []byte("s3://bucket/feed/"+id+"\n"), 0o600)
		return d
	}
	locked := mk("gone1")
	unlock, busy, err := copymirror.TryLock(locked)
	if err != nil || busy {
		t.Fatalf("lock: %v %v", busy, err)
	}
	exiting := mk("gone2")
	ft.register("gone2") // its goroutine has not left the map yet
	ft.f.pass(context.Background())
	for _, d := range []string{locked, exiting} {
		if _, err := os.Stat(d); err != nil {
			t.Errorf("%s was removed: %v", d, err)
		}
	}
	unlock()
	ft.f.mu.Lock()
	delete(ft.f.servers, "gone2")
	ft.f.mu.Unlock()
	ft.f.pass(context.Background())
	for _, d := range []string{locked, exiting} {
		if _, err := os.Stat(d); !os.IsNotExist(err) {
			t.Errorf("%s was left once nothing held it: %v", d, err)
		}
	}
}
