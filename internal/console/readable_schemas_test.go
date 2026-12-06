package console

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/readableschemas"
)

// finderCtrl is stubMonitorCtrl that also answers which databases the
// capture user reads, and records each ask.
type finderCtrl struct {
	stubMonitorCtrl
	res   readableschemas.Result
	err   error
	asked []ServerEntry
}

func (c *finderCtrl) ReadableSchemas(_ context.Context, e ServerEntry) (readableschemas.Result, error) {
	c.asked = append(c.asked, e)
	return c.res, c.err
}

func newFinderServer(t *testing.T, res readableschemas.Result, err error) (*Server, *finderCtrl) {
	t.Helper()
	reg, rerr := LoadRegistry(t.TempDir() + "/console-servers.yaml")
	if rerr != nil {
		t.Fatal(rerr)
	}
	ctrl := &finderCtrl{res: res, err: err}
	srv, nerr := New(Config{Listen: "127.0.0.1:8090", Token: "t", Registry: reg, MonitorCtrl: ctrl})
	if nerr != nil {
		t.Fatal(nerr)
	}
	return srv, ctrl
}

func onlyEntry(t *testing.T, srv *Server) ServerEntry {
	t.Helper()
	all := srv.cm.reg.List()
	if len(all) != 1 {
		t.Fatalf("registry holds %d entries, want 1", len(all))
	}
	return all[0]
}

func failedNamed(r *DoctorReport, name string) *DoctorCheck {
	if r == nil {
		return nil
	}
	for i := range r.Checks {
		if r.Checks[i].Name == name && r.Checks[i].Status == "fail" {
			return &r.Checks[i]
		}
	}
	return nil
}

// Added with no databases named: the ones its user reads are saved as its
// schemas, asked BEFORE the checks, which then check those.
func TestCheckSavesTheReadableSchemas(t *testing.T) {
	for _, start := range []string{"", `,"start":false`} {
		srv, ctrl := newFinderServer(t, readableschemas.Result{Schemas: []string{"Shop", "shop2"}, Unlisted: []string{"a,b"}}, nil)
		rec, body := doServersReq(t, srv, "POST", "/api/servers/check",
			`{"source_host":"db.example.com","source_user":"dbtrail","source_password":"Ab3-xyz"`+start+`}`)
		got := decodeCheck(t, body)
		if rec.Code != 200 || !got.OK {
			t.Fatalf("code=%d body=%s", rec.Code, body)
		}
		if e := onlyEntry(t, srv); e.Schemas != "Shop,shop2" {
			t.Errorf("saved with schemas %q, want Shop,shop2", e.Schemas)
		}
		if len(ctrl.unsaved) != 1 || ctrl.unsaved[0].Schemas != "Shop,shop2" {
			t.Errorf("the checks ran on %+v, want the schemas Shop,shop2", ctrl.unsaved)
		}
		if !slices.Equal(got.SchemasReadable, []string{"Shop", "shop2"}) || !slices.Equal(got.SchemasUnlisted, []string{"a,b"}) {
			t.Errorf("answer: readable %v unlisted %v", got.SchemasReadable, got.SchemasUnlisted)
		}
	}
}

// SELECT on *.*: every database, as before; the answer names no list.
func TestCheckAllReadableKeepsEveryDatabase(t *testing.T) {
	srv, ctrl := newFinderServer(t, readableschemas.Result{All: true}, nil)
	_, body := doServersReq(t, srv, "POST", "/api/servers/check", checkBody)
	got := decodeCheck(t, body)
	if !got.OK || len(ctrl.asked) != 1 {
		t.Fatalf("ok=%v asked %d times: %s", got.OK, len(ctrl.asked), body)
	}
	if e := onlyEntry(t, srv); e.Schemas != "" {
		t.Errorf("saved with schemas %q, want none (every database)", e.Schemas)
	}
	if got.SchemasReadable != nil || strings.Contains(string(body), "schemas_readable") {
		t.Errorf("the answer names a list: %s", body)
	}
}

// Databases named are kept as typed; the source is not asked.
func TestCheckTypedSchemasAreNotAsked(t *testing.T) {
	srv, ctrl := newFinderServer(t, readableschemas.Result{Schemas: []string{"other"}}, nil)
	_, body := doServersReq(t, srv, "POST", "/api/servers/check",
		`{"source_host":"db.example.com","source_user":"u","source_password":"p","schemas":"shop"}`)
	if got := decodeCheck(t, body); !got.OK || got.SchemasReadable != nil {
		t.Fatalf("%s", body)
	}
	if len(ctrl.asked) != 0 {
		t.Errorf("the source was asked %d times", len(ctrl.asked))
	}
	if e := onlyEntry(t, srv); e.Schemas != "shop" {
		t.Errorf("schemas %q, want shop", e.Schemas)
	}
}

// A PostgreSQL is never asked.
func TestCheckPostgresIsNotAsked(t *testing.T) {
	srv, ctrl := newFinderServer(t, readableschemas.Result{Schemas: []string{"x"}}, nil)
	_, body := doServersReq(t, srv, "POST", "/api/servers/check",
		`{"flavor":"postgres","source_host":"pg.example.com","source_user":"u","source_password":"p","source_database":"appdb","source_slot":"s","source_publication":"pub"}`)
	if len(ctrl.unsaved) != 1 {
		t.Fatalf("the checks did not run, so nothing was tested: %s", body)
	}
	if len(ctrl.asked) != 0 {
		t.Errorf("a PostgreSQL source was asked %d times", len(ctrl.asked))
	}
}

// A user that reads no database: a failed check that says how to grant,
// and nothing saved.
func TestCheckRefusesAUserThatReadsNothing(t *testing.T) {
	for _, tc := range []struct {
		name string
		res  readableschemas.Result
		want []string
	}{
		{"nothing", readableschemas.Result{}, []string{"'dbtrail'@'<host>' can read no database", "GRANT SELECT, SHOW VIEW ON <database>.* TO 'dbtrail'@'<host>';", "SELECT on single tables is not enough"}},
		// #3528: the account SHOW GRANTS printed, so the GRANT runs as written.
		{"the account the source names", readableschemas.Result{Account: "`dbtrail`@`10.0.%`", Role: true}, []string{"`dbtrail`@`10.0.%` can read no database", "  GRANT SELECT, SHOW VIEW ON <database>.* TO `dbtrail`@`10.0.%`;\n", "SET DEFAULT ROLE ALL TO `dbtrail`@`10.0.%`;"}},
		{"other privileges", readableschemas.Result{Unreadable: []string{"shop"}}, []string{"it has other privileges on shop, not SELECT on the whole database", "To record one it reads only in part anyway, name it: --schemas"}},
		{"a role", readableschemas.Result{Role: true}, []string{"SET DEFAULT ROLE ALL TO 'dbtrail'@'<host>';"}},
		{"unlisted only", readableschemas.Result{Unlisted: []string{"a,b"}}, []string{`it reads "a,b", a name a comma-separated list`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, ctrl := newFinderServer(t, tc.res, nil)
			_, body := doServersReq(t, srv, "POST", "/api/servers/check", checkBody)
			got := decodeCheck(t, body)
			c := failedNamed(got.Doctor, ReadableSchemasCheckName)
			if got.OK || c == nil || got.Doctor.Failed != 1 {
				t.Fatalf("ok=%v check=%+v: %s", got.OK, c, body)
			}
			text := c.Detail + "\n" + c.Remediation
			t.Logf("%s:\n%s", tc.name, text)
			for _, w := range tc.want {
				if !strings.Contains(text, w) {
					t.Errorf("the check does not say %q:\n%s", w, text)
				}
			}
			if tc.name != "other privileges" && strings.Contains(text, "in part") {
				t.Errorf("naming a database read in part is offered with none:\n%s", text)
			}
			// <database> unquoted: run without its name it is a syntax error, never
			// a grant on a database named "<database>".
			if strings.Contains(text, "`<database>`") || (tc.res.Account != "" && strings.Contains(text, "<host>")) {
				t.Errorf("a GRANT that runs as written on the wrong thing:\n%s", text)
			}
			if tc.name != "a role" && tc.name != "the account the source names" && strings.Contains(text, "ROLE") {
				t.Errorf("a role is mentioned with none granted:\n%s", text)
			}
			if srv.cm.reg.Len() != 0 || len(ctrl.started) != 0 {
				t.Errorf("saved %d, started %d; want nothing", srv.cm.reg.Len(), len(ctrl.started))
			}
		})
	}
}

// The source could not be asked: refused when the checks passed (saved with
// no list it would record every database), left to the checks when they
// failed already.
func TestCheckSourceNotAsked(t *testing.T) {
	srv, ctrl := newFinderServer(t, readableschemas.Result{}, errors.New("cannot list the databases: boom"))
	_, body := doServersReq(t, srv, "POST", "/api/servers/check", checkBody)
	got := decodeCheck(t, body)
	c := failedNamed(got.Doctor, ReadableSchemasCheckName)
	if got.OK || c == nil || !strings.Contains(c.Detail, "cannot tell which databases 'dbtrail'@'<host>' can read: cannot list the databases: boom") {
		t.Fatalf("ok=%v check=%+v", got.OK, c)
	}
	if srv.cm.reg.Len() != 0 || len(ctrl.started) != 0 {
		t.Errorf("saved %d, started %d", srv.cm.reg.Len(), len(ctrl.started))
	}
	// Read on the Connect screen too, which has no Schemas field.
	if !strings.Contains(c.Remediation, `the Schemas field of "+ Add server" in the web interface`) {
		t.Errorf("the fix sends nowhere the Connect screen has: %s", c.Remediation)
	}

	srv, ctrl = newFinderServer(t, readableschemas.Result{}, errors.New("dial tcp: refused"))
	ctrl.report = &DoctorReport{Failed: 1, Checks: []DoctorCheck{{Name: "Source connection", Status: "fail"}}}
	_, body = doServersReq(t, srv, "POST", "/api/servers/check", checkBody)
	got = decodeCheck(t, body)
	if got.OK || got.Doctor.Failed != 1 || failedNamed(got.Doctor, ReadableSchemasCheckName) != nil {
		t.Errorf("a failed connection got a second failure: %+v", got.Doctor)
	}
}

// The new-server form (POST /api/servers) saves the same list, and refuses
// what the check refuses.
func TestCreateSavesTheReadableSchemas(t *testing.T) {
	srv, _ := newFinderServer(t, readableschemas.Result{Schemas: []string{"shop"}}, nil)
	rec, body := doServersReq(t, srv, "POST", "/api/servers", checkBody)
	if rec.Code != 201 {
		t.Fatalf("code=%d %s", rec.Code, body)
	}
	if e := onlyEntry(t, srv); e.Schemas != "shop" {
		t.Errorf("saved with schemas %q, want shop", e.Schemas)
	}

	srv, _ = newFinderServer(t, readableschemas.Result{}, nil)
	rec, body = doServersReq(t, srv, "POST", "/api/servers", checkBody)
	if rec.Code != 400 || !strings.Contains(string(body), "can read no database") || srv.cm.reg.Len() != 0 {
		t.Errorf("a user that reads nothing: code=%d %s, %d saved", rec.Code, body, srv.cm.reg.Len())
	}

	srv, _ = newFinderServer(t, readableschemas.Result{}, errors.New("boom"))
	rec, body = doServersReq(t, srv, "POST", "/api/servers", checkBody)
	if rec.Code != 502 || !strings.Contains(string(body), "cannot tell which databases") || srv.cm.reg.Len() != 0 {
		t.Errorf("a source that cannot be asked: code=%d %s, %d saved", rec.Code, body, srv.cm.reg.Len())
	}

	srv, ctrl := newFinderServer(t, readableschemas.Result{All: true}, nil)
	rec, _ = doServersReq(t, srv, "POST", "/api/servers", checkBody)
	if rec.Code != 201 || onlyEntry(t, srv).Schemas != "" || len(ctrl.asked) != 1 {
		t.Errorf("every database: code=%d schemas=%q", rec.Code, onlyEntry(t, srv).Schemas)
	}

	// Index-only: no source, nothing to ask.
	srv, ctrl = newFinderServer(t, readableschemas.Result{}, nil)
	rec, body = doServersReq(t, srv, "POST", "/api/servers", `{"name":"idx","host":"idx.example.com","user":"u","password":"p","dbname":"bintrail"}`)
	if rec.Code != 201 || len(ctrl.asked) != 0 {
		t.Errorf("index-only: code=%d asked=%d %s", rec.Code, len(ctrl.asked), body)
	}
}

// A server already saved is never asked again: an edit that leaves its
// schemas empty keeps every database, as it was.
func TestEditDoesNotAsk(t *testing.T) {
	srv, ctrl := newFinderServer(t, readableschemas.Result{Schemas: []string{"shop"}}, nil)
	added, err := srv.cm.reg.Add(ServerEntry{Name: "old", SourceDSN: "dbtrail:p@tcp(db.example.com:3306)/", DSN: "u:p@tcp(idx:3306)/i"})
	if err != nil {
		t.Fatal(err)
	}
	rec, body := doServersReq(t, srv, "PATCH", "/api/servers/"+added.ID, `{"schemas":""}`)
	if rec.Code != 200 {
		t.Fatalf("code=%d %s", rec.Code, body)
	}
	rec, body = doServersReq(t, srv, "PUT", "/api/servers/"+added.ID, `{"name":"old","source_host":"db.example.com","source_user":"dbtrail","schemas":""}`)
	if rec.Code != 200 {
		t.Fatalf("code=%d %s", rec.Code, body)
	}
	if len(ctrl.asked) != 0 || onlyEntry(t, srv).Schemas != "" {
		t.Errorf("an edit asked the source %d times; schemas %q", len(ctrl.asked), onlyEntry(t, srv).Schemas)
	}
}

func TestSourceAccount(t *testing.T) {
	for dsn, want := range map[string]string{
		"dbtrail:p@tcp(h:3306)/": "'dbtrail'@'<host>'",
		"o'k:p@tcp(h:3306)/":     "'o''k'@'<host>'",
		"not a dsn":              "the capture user",
		"":                       "the capture user",
	} {
		if got := sourceAccount(dsn); got != want {
			t.Errorf("%q: %q, want %q", dsn, got, want)
		}
	}
}

// Thousands of databases are said as the first MaxNamesSaid and a count.
func TestNamesUpTo(t *testing.T) {
	many := make([]string, 25)
	for i := range many {
		many[i] = "d" + strconv.Itoa(i)
	}
	if got := NamesUpTo(many, 20, false); !strings.HasPrefix(got, "d0, d1, ") || !strings.HasSuffix(got, "d19, and 5 more") {
		t.Errorf("25 names: %q", got)
	}
	if got := NamesUpTo([]string{"a,b", "c"}, 20, true); got != `"a,b", "c"` {
		t.Errorf("quoted: %q", got)
	}
	if got := NamesUpTo(many[:20], 20, false); strings.Contains(got, "more") {
		t.Errorf("20 names: %q", got)
	}
	p := readablePick{asked: true, res: readableschemas.Result{Unreadable: many}}
	detail, fix := p.refusal("'u'@'<host>'")
	if !strings.Contains(detail, "d19, and 5 more, not SELECT") || strings.Contains(detail, "d20") {
		t.Errorf("detail: %s", detail)
	}
	if strings.Contains(fix, "MySQL") {
		t.Errorf("the fix names MySQL, and the source may be a MariaDB: %s", fix)
	}
}
