package statefollow

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

const testToken = "tok-3888"

// rig is a capture side (its state folder, served over TLS) and a follower
// with a folder of its own. Both keep the server's snapshots at the same
// path below their root, as two pods with a volume each at one mount path do.
type rig struct {
	t        *testing.T
	src, dst string // the two roots
	srv      *httptest.Server
	f        *Follower
}

const copyRel = "snapshots/s1"

func newRig(t *testing.T) *rig {
	t.Helper()
	r := &rig{t: t, src: t.TempDir(), dst: t.TempDir()}
	// The follower is told the capture side's path for the folder; the test
	// maps it onto the follower's own root the way a mount would.
	exp := &Export{
		Token: testToken,
		Files: func() map[string]string {
			return map[string]string{
				"servers": filepath.Join(r.src, "console-servers.yaml"),
				"port":    filepath.Join(r.src, "console-mysql-port.yaml"),
			}
		},
		Servers: func() []Server {
			return []Server{{ID: "s1", Name: "shop", Dir: filepath.Join(r.dst, copyRel)}}
		},
	}
	// The export opens Server.Dir, which here names the follower's path:
	// serve through a handler that points the export at the source folder.
	served := &Export{Token: exp.Token, Files: exp.Files, Servers: func() []Server {
		return []Server{{ID: "s1", Name: "shop", Dir: filepath.Join(r.src, copyRel)}}
	}}
	mux := http.NewServeMux()
	mux.Handle("GET /v1/state", exp.Handler())
	mux.Handle("/", served.Handler())
	r.srv = httptest.NewTLSServer(mux)
	t.Cleanup(r.srv.Close)
	r.f = &Follower{
		Client: &Client{Base: r.srv.URL, Token: testToken, HTTP: r.srv.Client()},
		Files: map[string]string{
			"servers": filepath.Join(r.dst, "console-servers.yaml"),
			"port":    filepath.Join(r.dst, "console-mysql-port.yaml"),
		},
		CopyRoot:   r.dst,
		SourceName: "dbtrail://capture",
	}
	return r
}

func (r *rig) write(rel, content string) {
	r.t.Helper()
	p := filepath.Join(r.src, rel)
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		r.t.Fatal(err)
	}
}

// snapshot publishes a complete snapshot on the capture side, as a refresh
// does: the files, the manifest, then _SUCCESS.
func (r *rig) snapshot(at time.Time, files map[string]string) string {
	r.t.Helper()
	return r.snapshotWith(at, files, nil)
}

// snapshotWith is snapshot with a step between the files and the manifest,
// for what a refresh puts in the folder besides files it writes.
func (r *rig) snapshotWith(at time.Time, files map[string]string, more func(dir string)) string {
	r.t.Helper()
	name := snapshotdir.Name(at)
	for rel, content := range files {
		r.write(filepath.Join(copyRel, name, rel), content)
	}
	dir := filepath.Join(r.src, copyRel, name)
	if more != nil {
		more(dir)
	}
	if err := baselineintegrity.WriteManifest(dir); err != nil {
		r.t.Fatal(err)
	}
	if err := baseline.WriteSuccessMarker(dir); err != nil {
		r.t.Fatal(err)
	}
	return name
}

func (r *rig) once() Round {
	r.t.Helper()
	round, err := r.f.Once(context.Background())
	if err != nil {
		r.t.Fatalf("round: %v", err)
	}
	return round
}

func (r *rig) read(rel string) string {
	r.t.Helper()
	b, err := os.ReadFile(filepath.Join(r.dst, rel))
	if err != nil {
		r.t.Fatal(err)
	}
	return string(b)
}

func sameFile(t *testing.T, a, b string) bool {
	t.Helper()
	ia, err := os.Stat(a)
	if err != nil {
		t.Fatal(err)
	}
	ib, err := os.Stat(b)
	if err != nil {
		t.Fatal(err)
	}
	return os.SameFile(ia, ib)
}

// A follower with an empty folder ends a round with the saved files and the
// newest complete snapshot, and the next snapshot costs only what changed.
func TestFollower_bringsTheSavedFilesAndTheNewestSnapshot_3888(t *testing.T) {
	r := newRig(t)
	r.write("console-servers.yaml", "servers: one\n")
	r.write("console-mysql-port.yaml", "enabled: true\n")
	t0 := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Second)
	first := r.snapshot(t0, map[string]string{"shop/orders.parquet": "orders v1", "shop/items.parquet": "items v1"})

	round := r.once()
	if got := round.Downloaded["s1"]; got != first {
		t.Fatalf("first round brought %q, want %q", got, first)
	}
	if got := r.read("console-servers.yaml"); got != "servers: one\n" {
		t.Errorf("server list = %q", got)
	}
	if got := r.read(filepath.Join(copyRel, first, "shop/orders.parquet")); got != "orders v1" {
		t.Errorf("orders = %q", got)
	}
	if !baseline.SnapshotComplete(filepath.Join(r.dst, copyRel, first)) {
		t.Error("the mirrored snapshot is not marked complete")
	}
	if info, err := os.Stat(filepath.Join(r.dst, "console-servers.yaml")); err != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("server list mode = %v, %v; it holds passwords and must be 0600", info.Mode().Perm(), err)
	}

	// Nothing changed: the round brings nothing and rewrites nothing.
	round = r.once()
	if len(round.Downloaded) != 0 || len(round.FilesWritten) != 0 {
		t.Errorf("a round with nothing new did work: %+v", round)
	}

	// A refresh: one table changed, one did not. The server list changed too.
	second := r.snapshot(t0.Add(5*time.Minute), map[string]string{"shop/orders.parquet": "orders v2", "shop/items.parquet": "items v1"})
	r.write("console-servers.yaml", "servers: two\n")
	round = r.once()
	if got := round.Downloaded["s1"]; got != second {
		t.Fatalf("second round brought %q, want %q", got, second)
	}
	if len(round.FilesWritten) != 1 || round.FilesWritten[0] != "servers" {
		t.Errorf("files written = %v, want only the server list", round.FilesWritten)
	}
	if got := r.read(filepath.Join(copyRel, second, "shop/orders.parquet")); got != "orders v2" {
		t.Errorf("orders = %q", got)
	}
	mirror := filepath.Join(r.dst, copyRel)
	if !sameFile(t, filepath.Join(mirror, first, "shop/items.parquet"), filepath.Join(mirror, second, "shop/items.parquet")) {
		t.Error("the unchanged table was downloaded again, not linked to the copy this folder already had")
	}
	if sameFile(t, filepath.Join(mirror, first, "shop/orders.parquet"), filepath.Join(mirror, second, "shop/orders.parquet")) {
		t.Error("the changed table is one file in both snapshots")
	}
}

// A snapshot a refresh is still writing is not brought.
func TestFollower_leavesASnapshotStillBeingWritten_3888(t *testing.T) {
	r := newRig(t)
	r.write("console-servers.yaml", "servers: one\n")
	t0 := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Second)
	done := r.snapshot(t0, map[string]string{"shop/orders.parquet": "orders v1"})
	writing := snapshotdir.Name(t0.Add(5 * time.Minute))
	r.write(filepath.Join(copyRel, writing, "shop/orders.parquet"), "half")
	if err := baseline.WriteIncompleteMarker(filepath.Join(r.src, copyRel, writing)); err != nil {
		t.Fatal(err)
	}

	round := r.once()
	if got := round.Mirrored["s1"]; got != done {
		t.Fatalf("the folder's newest is %q, want the complete one %q", got, done)
	}
	if _, err := os.Stat(filepath.Join(r.dst, copyRel, writing)); !os.IsNotExist(err) {
		t.Errorf("the snapshot still being written reached the follower: %v", err)
	}
}

// The folder a server's snapshots go to comes from the other machine. One
// outside this machine's copy folder is not written.
func TestFollower_refusesAFolderOutsideItsCopyRoot_3888(t *testing.T) {
	f := &Follower{CopyRoot: "/var/lib/bintrail"}
	for _, dir := range []string{"/etc", "/var/lib/bintrail", "/var/lib/bintrail/../x", "/var/lib/bintrail-other/s", "relative/s", ""} {
		if got, why := f.copyDir(Server{ID: "s", Dir: dir}); why == "" {
			t.Errorf("folder %q was accepted as %q", dir, got)
		}
	}
	if got, why := f.copyDir(Server{ID: "s", Dir: "/var/lib/bintrail/snapshots/s"}); why != "" || got != "/var/lib/bintrail/snapshots/s" {
		t.Errorf("a folder under the copy root was refused: %q, %q", got, why)
	}
}

// The export answers only with the token, only for names it was given, and
// only below a server's folder.
func TestExport_servesOnlyWhatItWasGiven_3888(t *testing.T) {
	r := newRig(t)
	r.write("console-servers.yaml", "servers: one\n")
	r.write("console-auth.yaml", "hash: secret\n") // beside the others, never named
	t0 := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Second)
	name := r.snapshot(t0, map[string]string{"shop/orders.parquet": "orders v1"})
	// A link out of the snapshot folder, as someone with a shell could leave.
	if err := os.Symlink(filepath.Join(r.src, "console-auth.yaml"), filepath.Join(r.src, copyRel, name, "leak")); err != nil {
		t.Fatal(err)
	}

	get := func(token, path string) (int, string) {
		t.Helper()
		req, _ := http.NewRequest(http.MethodGet, r.srv.URL+path, nil)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		resp, err := r.srv.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		b := make([]byte, 4096)
		n, _ := resp.Body.Read(b)
		return resp.StatusCode, string(b[:n])
	}
	for _, tc := range []struct {
		name, token, path string
		want              int
	}{
		{"no token", "", "/v1/state", http.StatusForbidden},
		{"wrong token", "nope", "/v1/copy/get?server=s1&key=" + name + "/shop/orders.parquet", http.StatusForbidden},
		{"a file not named", testToken, "/v1/file?name=auth", http.StatusNotFound},
		{"a path as a name", testToken, "/v1/file?name=../console-auth.yaml", http.StatusNotFound},
		{"a key that walks up", testToken, "/v1/copy/get?server=s1&key=../../console-auth.yaml", http.StatusBadRequest},
		{"an absolute key", testToken, "/v1/copy/get?server=s1&key=/etc/passwd", http.StatusBadRequest},
		{"an unknown server", testToken, "/v1/copy/dirs?server=other", http.StatusNotFound},
		{"a snapshot file", testToken, "/v1/copy/get?server=s1&key=" + name + "/shop/orders.parquet", http.StatusOK},
	} {
		if got, body := get(tc.token, tc.path); got != tc.want {
			t.Errorf("%s: status %d, want %d (%s)", tc.name, got, tc.want, strings.TrimSpace(body))
		}
	}
	if status, body := get(testToken, "/v1/copy/get?server=s1&key="+name+"/leak"); status == http.StatusOK || strings.Contains(body, "secret") {
		t.Errorf("a link out of the snapshot folder was served: %d %q", status, body)
	}
	if _, body := get(testToken, "/v1/copy/list?server=s1&prefix="+name); strings.Contains(body, "leak") {
		t.Errorf("the listing names the link: %s", body)
	}
	if _, body := get(testToken, "/v1/state"); strings.Contains(body, "auth") || strings.Contains(body, "secret") {
		t.Errorf("the state listing names a file it was not given: %s", body)
	}
}

// A token the export refuses is said so, not reported as nothing to bring.
func TestFollower_saysWhenItsTokenIsRefused_3888(t *testing.T) {
	r := newRig(t)
	r.f.Client.Token = "wrong"
	_, err := r.f.Once(context.Background())
	if err == nil || !strings.Contains(err.Error(), "token was refused") {
		t.Fatalf("err = %v, want the refused token named", err)
	}
}

// A table's key index is not brought: only a refresh reads it, and the
// manifest does not record it, so it could never be linked.
func TestFollower_leavesTheKeyIndex_3888(t *testing.T) {
	r := newRig(t)
	t0 := time.Date(2026, 12, 28, 13, 0, 0, 0, time.UTC)
	snap := r.snapshot(t0, map[string]string{"shop/orders.parquet": "orders v1"})
	r.write(filepath.Join(copyRel, snap, "shop/orders.parquet.keyidx"), "an index")
	r.write(filepath.Join(copyRel, snap, "shop/orders.parquet.keyidx.tmp"), "half an index")
	r.once()
	if got := r.read(filepath.Join(copyRel, snap, "shop/orders.parquet")); got != "orders v1" {
		t.Fatalf("orders = %q", got)
	}
	for _, name := range []string{"shop/orders.parquet.keyidx", "shop/orders.parquet.keyidx.tmp"} {
		if _, err := os.Stat(filepath.Join(r.dst, copyRel, snap, name)); !os.IsNotExist(err) {
			t.Errorf("%s was brought (stat: %v)", name, err)
		}
	}
}
