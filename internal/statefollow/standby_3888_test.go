package statefollow

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// A process that waits to take the capturing one's place keeps every saved
// file of its folder, not only what a router reads; a router's follower,
// asking the same export, keeps only its own.
func TestFollower_keepsTheWholeFolderForAStandby_3888(t *testing.T) {
	src, dst, routerDst := t.TempDir(), t.TempDir(), t.TempDir()
	put := func(rel, content string) {
		t.Helper()
		p := filepath.Join(src, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	put("console-servers.yaml", "servers: one")
	put("console-auth.yaml", "users: admin")
	put("console-baseline-history.json", "{}")
	put(".current.lock", "a lock")
	put("snapshot-jobs/job1.json", "in a folder")

	exp := &Export{
		Token: testToken,
		Files: func() map[string]string {
			return map[string]string{"servers": filepath.Join(src, "console-servers.yaml")}
		},
		Dir: func() string { return src },
	}
	srv := httptest.NewTLSServer(exp.Handler())
	defer srv.Close()
	client := &Client{Base: srv.URL, Token: testToken, HTTP: srv.Client()}

	standby := &Follower{Client: client, Dir: dst, CopyRoot: dst, SourceName: "capture"}
	if _, err := standby.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]string{
		"console-servers.yaml":          "servers: one",
		"console-auth.yaml":             "users: admin",
		"console-baseline-history.json": "{}",
	} {
		got, err := os.ReadFile(filepath.Join(dst, name))
		if err != nil || string(got) != want {
			t.Errorf("%s = %q, %v; want %q", name, got, err, want)
		}
	}
	for _, name := range []string{".current.lock", "snapshot-jobs", "servers"} {
		if _, err := os.Stat(filepath.Join(dst, name)); err == nil {
			t.Errorf("%s was brought: only the folder's own, visible files are", name)
		}
	}

	// A change travels at the next round; an unchanged file is not rewritten.
	put("console-auth.yaml", "users: admin, ana")
	r, err := standby.Once(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(r.FilesWritten) != 1 || r.FilesWritten[0] != StateFilePrefix+"console-auth.yaml" {
		t.Errorf("second round wrote %v, want only the changed file", r.FilesWritten)
	}

	router := &Follower{Client: client, CopyRoot: routerDst, SourceName: "capture",
		Files: map[string]string{"servers": filepath.Join(routerDst, "console-servers.yaml")}}
	if _, err := router.Once(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(routerDst, "console-auth.yaml")); err == nil {
		t.Error("a router's follower was given the web login")
	}
	if _, err := os.Stat(filepath.Join(routerDst, "console-servers.yaml")); err != nil {
		t.Errorf("a router's follower lost its server list: %v", err)
	}
}

// A name from the other machine never writes outside the folder.
func TestFollower_refusesAStateNameThatLeavesTheFolder_3888(t *testing.T) {
	f := &Follower{Dir: t.TempDir()}
	for _, name := range []string{"state/../x", "state/a/b", "state/.hidden", "state/", `state/a\b`, "other/x"} {
		if p, ok := f.dest(name); ok {
			t.Errorf("dest(%q) = %q, want refused", name, p)
		}
	}
	if p, ok := f.dest("state/console-auth.yaml"); !ok || filepath.Dir(p) != f.Dir {
		t.Errorf("dest of a plain name = %q, %v", p, ok)
	}
}
