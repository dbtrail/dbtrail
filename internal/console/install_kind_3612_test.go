package console

import (
	"encoding/json"
	"io/fs"
	"net/http/httptest"
	"os"
	"testing"
	"time"
)

type fakeStat struct {
	mode fs.FileMode
}

func (f fakeStat) Name() string       { return "x" }
func (f fakeStat) Size() int64        { return 0 }
func (f fakeStat) Mode() fs.FileMode  { return f.mode }
func (f fakeStat) ModTime() time.Time { return time.Time{} }
func (f fakeStat) IsDir() bool        { return f.mode.IsDir() }
func (f fakeStat) Sys() any           { return nil }

// TestInstallKind3612 pins how the console tells the way DBTrail was
// installed, for the advice that names a setting to change.
func TestInstallKind3612(t *testing.T) {
	cases := []struct {
		name  string
		env   map[string]string
		files map[string]fs.FileMode
		want  string
	}{
		{"nothing", nil, nil, ""},
		{"kubernetes", map[string]string{"KUBERNETES_SERVICE_HOST": "10.0.0.1"}, nil, installKubernetes},
		// A runtime may leave its marker in a pod: Kubernetes still.
		{"kubernetes with a marker", map[string]string{"KUBERNETES_SERVICE_HOST": "10.0.0.1"}, map[string]fs.FileMode{"/.dockerenv": 0}, installKubernetes},
		{"empty kubernetes variable", map[string]string{"KUBERNETES_SERVICE_HOST": ""}, nil, ""},
		{"docker", nil, map[string]fs.FileMode{"/.dockerenv": 0}, installContainer},
		{"podman", nil, map[string]fs.FileMode{"/run/.containerenv": 0}, installContainer},
		// The options file mounted into a container is not a system install.
		{"container with the options file", nil, map[string]fs.FileMode{"/.dockerenv": 0, historyStoreOptions: 0}, installContainer},
		{"system", nil, map[string]fs.FileMode{historyStoreOptions: 0}, installSystem},
		{"options path is a folder", nil, map[string]fs.FileMode{historyStoreOptions: fs.ModeDir}, ""},
	}
	t.Cleanup(func() { installGetenv, installStat = os.Getenv, os.Stat })
	for _, tc := range cases {
		installGetenv = func(k string) string { return tc.env[k] }
		installStat = func(p string) (fs.FileInfo, error) {
			if m, ok := tc.files[p]; ok {
				return fakeStat{m}, nil
			}
			return nil, fs.ErrNotExist
		}
		if got := installKind(); got != tc.want {
			t.Errorf("%s: installKind() = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// TestCapabilitiesInstall3612 pins the wire: the endpoint carries what
// installKind says, and nothing when it cannot tell.
func TestCapabilitiesInstall3612(t *testing.T) {
	srv, _ := newPasswordServer(t, "secret", "admin", "correct-horse-battery")
	srv.cm.boot = &bundle{}
	tok := loginToken(t, srv, "admin", "correct-horse-battery")
	t.Cleanup(func() { installGetenv, installStat = os.Getenv, os.Stat })
	installStat = func(string) (fs.FileInfo, error) { return nil, fs.ErrNotExist }
	get := func() map[string]any {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("GET", "http://127.0.0.1:8090/api/capabilities", nil)
		req.Header.Set("Authorization", "Bearer "+tok)
		srv.Handler().ServeHTTP(rec, req)
		if rec.Code != 200 {
			t.Fatalf("capabilities = %d body=%s", rec.Code, rec.Body.String())
		}
		var doc map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
			t.Fatal(err)
		}
		return doc
	}
	installGetenv = func(k string) string {
		if k == "KUBERNETES_SERVICE_HOST" {
			return "10.0.0.1"
		}
		return ""
	}
	if got := get()["install"]; got != "kubernetes" {
		t.Errorf("install = %v, want kubernetes", got)
	}
	installGetenv = func(string) string { return "" }
	if got, ok := get()["install"]; ok {
		t.Errorf("install = %v, want it omitted when unknown", got)
	}
}
