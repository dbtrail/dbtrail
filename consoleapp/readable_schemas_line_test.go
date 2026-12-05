package consoleapp

import (
	"bytes"
	"context"
	"fmt"
	"strings"
	"testing"
)

// server add with no databases named prints which ones are recorded (the
// ones its user reads) and the command that adds one made later.
func TestServerAddSaysWhichDatabasesItRecords(t *testing.T) {
	d, c := addDaemon(t)
	a := addedAnswer()
	a["schemas_readable"] = []string{"shop", "shop2"}
	d.on("POST /api/servers/check", 200, a)
	var out bytes.Buffer
	in := addInput{Host: "db1", Port: "3306", User: "dbtrail", Password: "capture-pw", Name: "shop"}
	if err := runServerAdd(context.Background(), c, in, false, &out); err != nil {
		t.Fatalf("err = %v\n%s", err, out.String())
	}
	t.Logf("server add printed:\n%s", out.String())
	const want = `"shop" records only the databases dbtrail can read: shop, shop2. A database made later is recorded once you name it:  bintrail-console server edit shop --schemas 'shop,shop2,<database>'`
	if !strings.Contains(out.String(), want+"\n") {
		t.Errorf("output does not hold\n%s\n---\n%s", want, out.String())
	}
	if _, ok := d.bodies["POST /api/servers/check"]["schemas"]; !ok {
		t.Error("the request no longer sends schemas")
	}

	// Databases named, or every one readable: the answer names no list and
	// nothing is said.
	d, c = addDaemon(t)
	out.Reset()
	if err := runServerAdd(context.Background(), c, in, false, &out); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "records only") {
		t.Errorf("said with no list in the answer:\n%s", out.String())
	}
}

func TestReadableSchemasLine(t *testing.T) {
	for _, tc := range []struct {
		name              string
		server, user      string
		schemas, unlisted []string
		want              string
	}{
		{"one", "shop", "dbtrail", []string{"shop"}, nil,
			`"shop" records only the databases dbtrail can read: shop. A database made later is recorded once you name it:  X shop --schemas 'shop,<database>'`},
		{"unlisted before the command", "db1.example.com", "dbtrail", []string{"Shop"}, []string{"a,b", " lead"},
			`"db1.example.com" records only the databases dbtrail can read: Shop. Not recorded, though it can read them: "a,b", " lead" (a comma, or a space at an end of a name, cannot be in a list of databases). A database made later is recorded once you name it:  X db1.example.com --schemas 'Shop,<database>'`},
		{"a quote in a name and a server name the shell cannot take", "my shop", "o'k", []string{"it's"}, nil,
			`"my shop" records only the databases o'k can read: it's. A database made later is recorded once you name it:  X <server name> --schemas 'it'\''s,<database>'`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := readableSchemasLine(tc.server, tc.user, editSchemasCommand("X", tc.server, tc.schemas), tc.schemas, tc.unlisted)
			if got != tc.want {
				t.Errorf("got\n%s\nwant\n%s", got, tc.want)
			}
		})
	}
}

func TestShellWord(t *testing.T) {
	for in, want := range map[string]string{
		"shop,shop2":   "shop,shop2",
		"a-b.c_d":      "a-b.c_d",
		"x,<database>": "'x,<database>'",
		"it's":         `'it'\''s'`,
		"a b":          "'a b'",
		"$x":           "'$x'",
	} {
		if got := shellWord(in); got != want {
			t.Errorf("%q: %q, want %q", in, got, want)
		}
	}
}

// Thousands of databases: the line says 20 and a count, and the command a
// placeholder, not 30 KB of names.
func TestReadableSchemasLineManyDatabases(t *testing.T) {
	many := make([]string, 3000)
	for i := range many {
		many[i] = fmt.Sprintf("db%04d", i)
	}
	got := readableSchemasLine("shop", "dbtrail", editSchemasCommand("X", "shop", many), many, many[:30])
	t.Logf("%d bytes: %s", len(got), got)
	if len(got) > 1200 || !strings.Contains(got, `db0019, and 2980 more. See them all:  bintrail-console server list --format json  (the server's "schemas").`) ||
		!strings.Contains(got, `"db0019", and 10 more (a comma`) || !strings.HasSuffix(got, "X shop --schemas '<its list>,<database>'") {
		t.Errorf("got %d bytes:\n%s", len(got), got)
	}
}

// The command the line suggests, copied with its placeholders left in, is
// refused before anything is sent: saved, it would stop recording.
func TestServerEditRefusesThePlaceholders(t *testing.T) {
	for _, v := range []string{"<its list>,orders", "shop,<database>", "'<its list>,<database>'"} {
		d, c := newFakeDaemon(t)
		var out bytes.Buffer
		err := runServerEdit(context.Background(), c, "shop", editFlags{Schemas: v}, namedFlags("schemas"), &fakeAsker{t: t}, strings.NewReader(""), &out)
		if err == nil || !strings.Contains(err.Error(), "Nothing was changed") || !strings.Contains(err.Error(), "server list --format json") {
			t.Errorf("%q: %v", v, err)
		}
		if len(d.bodies) != 0 {
			t.Errorf("%q: the daemon was asked %v", v, d.bodies)
		}
	}
	// Not named: a placeholder in an unset field changes nothing.
	if placeholderLeft("shop,orders") != "" {
		t.Error("a list with no placeholder is refused")
	}
}

// The command the line names prints every server's whole list.
func TestServerListJSONShowsTheSchemas(t *testing.T) {
	d, c := newFakeDaemon(t)
	d.on("GET /api/servers", 200, map[string]any{"servers": []map[string]any{{"id": "id9", "name": "shop", "schemas": "db0000,db0001,db2999"}}})
	var out bytes.Buffer
	if err := runServerList(context.Background(), c, "json", &out); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), `"schemas": "db0000,db0001,db2999"`) {
		t.Errorf("server list --format json:\n%s", out.String())
	}
}
