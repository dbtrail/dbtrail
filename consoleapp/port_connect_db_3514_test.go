package consoleapp

import (
	"bytes"
	"context"
	"io"
	"path/filepath"
	"strings"
	"testing"
)

// #3514: a server that records exactly one database opens the client on it,
// so a statement pasted after `port connect <server>` names its tables as
// the application does. Zero or several databases: the client opens on none,
// as before. The client's own -D, --database or database argument comes
// after this one and wins.
func TestPortConnectOpensTheOnlyDatabase3514(t *testing.T) {
	fx := newPortFixture(t)
	fx.writeSetting(t, "127.0.0.1:3309", pw3440)
	d, c := portDaemon(t, true, fx, fx.setting)
	d.on("GET /api/servers", 200, map[string]any{"servers": []map[string]any{
		{"id": "id1", "name": "one", "kind": "registry", "has_source": true, "schemas": "shop"},
		{"id": "id2", "name": "spaced", "kind": "registry", "has_source": true, "schemas": " shop , "},
		{"id": "id3", "name": "twice", "kind": "registry", "has_source": true, "schemas": "shop,shop"},
		{"id": "id4", "name": "two", "kind": "registry", "has_source": true, "schemas": "shop,crm"},
		{"id": "id5", "name": "cases", "kind": "registry", "has_source": true, "schemas": "Shop,shop"},
		{"id": "id6", "name": "none", "kind": "registry", "has_source": true},
		{"id": "id7", "name": "commas", "kind": "registry", "has_source": true, "schemas": " , "},
		{"id": "id8", "name": "odd", "kind": "registry", "has_source": true, "schemas": "my db"},
	}})
	tmp := t.TempDir()
	for _, tc := range []struct {
		target string
		extra  []string
		user   string
		db     string
	}{
		{"one", nil, "one", "shop"},
		{"one@copy", nil, "one@copy", "shop"},
		{"spaced", nil, "spaced", "shop"},
		{"twice", nil, "twice", "shop"},
		{"odd", nil, "odd", "my db"},
		{"one", []string{"-D", "other", "-e", "SELECT DATABASE()"}, "one", "shop"},
		{"two", nil, "two", ""},
		{"cases", nil, "cases", ""},
		{"none", nil, "none", ""},
		{"commas", nil, "commas", ""},
	} {
		var f fakeClient
		if err := runPortConnect(context.Background(), c, tc.target, tc.extra, false, io.Discard, f.deps(map[string]bool{"mysql": true}, "ubuntu", false, tmp)); err != nil {
			t.Fatalf("%s: %v", tc.target, err)
		}
		want := []string{"--defaults-file=" + filepath.Join(f.dir, "port.cnf"), "--user=" + tc.user}
		if tc.db != "" {
			want = append(want, "--database="+tc.db)
		}
		want = append(want, tc.extra...)
		if !sameStrings(f.args, want) {
			t.Errorf("%s %q: ran with %q, want %q", tc.target, tc.extra, f.args, want)
		}
		// The database is the run's argument, never a line of the option
		// file: the kept copy serves every server.
		if strings.Contains(f.file, "database") {
			t.Errorf("%s: the option file names a database:\n%s", tc.target, f.file)
		}
	}

	// The Docker install's command reads the option file alone: unchanged.
	var out bytes.Buffer
	if err := runPortConnect(context.Background(), c, "one", nil, true, &out, (&fakeClient{}).deps(map[string]bool{"mysql": true}, "ubuntu", false, tmp)); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "database") || !strings.Contains(out.String(), "user=one\n") {
		t.Errorf("--print-option-file printed:\n%s", out.String())
	}
}

func TestOnlyDatabase3514(t *testing.T) {
	for in, want := range map[string]string{
		"":             "",
		"shop":         "shop",
		" shop ":       "shop",
		"shop,":        "shop",
		",shop,,shop":  "shop",
		"shop,crm":     "",
		"Shop,shop":    "",
		" , ":          "",
		"my db":        "my db",
		"shop,crm,crm": "",
	} {
		if got := onlyDatabase(in); got != want {
			t.Errorf("onlyDatabase(%q) = %q, want %q", in, got, want)
		}
	}
}
