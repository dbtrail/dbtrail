//go:build integration

package consoleapp

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// #3780: a schema added to a server's list with PATCH /api/servers/{id} (what
// `server edit --schemas` sends) is recorded from then on, with no other step,
// and the schemas recorded before keep every change exactly once.

type schemasFixture struct {
	t        *testing.T
	ctx      context.Context
	src, idx *sql.DB
	reg      *console.Registry
	sup      *monitorSupervisor
	srv      *console.Server
	id       string
}

type schemasEditAnswer struct {
	Schemas     string `json:"schemas"`
	SchemasEdit *struct {
		Capture       string   `json:"capture"`
		NotVisible    []string `json:"not_visible"`
		NotReadable   []string `json:"not_readable"`
		Missing       []string `json:"missing"`
		NotInSnapshot []string `json:"not_in_snapshot"`
		CheckError    string   `json:"check_error"`
	} `json:"schemas_edit"`
}

func qname(s string) string { return "`" + strings.ReplaceAll(s, "`", "``") + "`" }

// newSchemasFixture starts the capture of a server that records schemas,
// read from srcBase (no trailing slash) as sourceDSN.
func newSchemasFixture(t *testing.T, srcBase, sourceDSN, schemas, flavor string, live string) *schemasFixture {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	_, bootName := testutil.CreateTestDB(t)
	src, err := sql.Open("mysql", srcBase+"/?parseTime=true")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	reg := testRegistryWithEntries(t, console.ServerEntry{Name: "edit3780", DSN: "u:p@tcp(127.0.0.1:1)/x", SourceDSN: sourceDSN, Schemas: schemas, Flavor: flavor, MonitorDesired: true})
	id := reg.List()[0].ID
	sup := newMonitorSupervisor(ctx, testutil.IntegrationDSN(bootName), reg, nil)
	derived, err := sup.DeriveIndexDSN(id)
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.UpdateWith(id, func(e console.ServerEntry) (console.ServerEntry, bool) { e.DSN = derived; return e, true }); err != nil {
		t.Fatal(err)
	}
	boot, err := sql.Open("mysql", testutil.BaseDSN()+"/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _, _ = boot.Exec("DROP DATABASE IF EXISTS bintrail_idx_" + id); boot.Close() })
	entry, _ := reg.Get(id)
	if err := sup.Start(ctx, entry); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sup.Stop(context.Background(), id) })
	idx, err := sql.Open("mysql", derived)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { idx.Close() })
	waitStreamLive(t, src, idx, live, "items", "id")
	srv, err := console.New(console.Config{Listen: "127.0.0.1:18097", Token: "t", Registry: reg, MonitorCtrl: sup})
	if err != nil {
		t.Fatal(err)
	}
	return &schemasFixture{t: t, ctx: ctx, src: src, idx: idx, reg: reg, sup: sup, srv: srv, id: id}
}

func (f *schemasFixture) patchSchemas(list string) schemasEditAnswer {
	f.t.Helper()
	body, _ := json.Marshal(map[string]string{"schemas": list})
	req := httptest.NewRequest("PATCH", "http://127.0.0.1:18097/api/servers/"+f.id, strings.NewReader(string(body)))
	req.Host = "127.0.0.1:18097"
	req.Header.Set("Authorization", "Bearer t")
	rec := httptest.NewRecorder()
	f.srv.Handler().ServeHTTP(rec, req)
	var out schemasEditAnswer
	if rec.Code != 200 || json.Unmarshal(rec.Body.Bytes(), &out) != nil {
		f.t.Fatalf("PATCH schemas %q = %d %s", list, rec.Code, rec.Body)
	}
	f.t.Logf("PATCH schemas %q -> %s", list, strings.TrimSpace(rec.Body.String()))
	return out
}

func (f *schemasFixture) insert(schema string, ids ...int) {
	f.t.Helper()
	for _, id := range ids {
		testutil.MustExec(f.t, f.src, fmt.Sprintf("INSERT INTO %s.items (id) VALUES (%d)", qname(schema), id))
	}
}

// events is how many events of schema.items the index holds for id.
func (f *schemasFixture) events(schema string, id int) int {
	f.t.Helper()
	var n int
	if err := f.idx.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE CAST(schema_name AS BINARY) = CAST(? AS BINARY) AND table_name = 'items' AND pk_values = ?", schema, fmt.Sprint(id)).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

// total is how many events of schema.items the index holds for ids below
// 50: the sentinels waitStreamLive writes and the liveness row 50 are left out.
func (f *schemasFixture) total(schema string) int {
	f.t.Helper()
	var n int
	if err := f.idx.QueryRow("SELECT COUNT(*) FROM binlog_events WHERE CAST(schema_name AS BINARY) = CAST(? AS BINARY) AND table_name = 'items' AND CAST(pk_values AS UNSIGNED) < 50", schema).Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

func (f *schemasFixture) waitOnce(what, schema string, ids ...int) {
	f.t.Helper()
	count := func() (once int, seen []int) {
		for _, id := range ids {
			c := f.events(schema, id)
			seen = append(seen, c)
			if c == 1 {
				once++
			}
		}
		return once, seen
	}
	for deadline := time.Now().Add(45 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
		if once, _ := count(); once == len(ids) {
			return
		}
	}
	once, seen := count()
	f.t.Fatalf("timed out waiting for %s: %d of %d changes of %s recorded once (events per change: %v)", what, once, len(ids), schema, seen)
}

func (f *schemasFixture) snapshotID() int {
	f.t.Helper()
	var n int
	if err := f.idx.QueryRow("SELECT COALESCE(MAX(snapshot_id), 0) FROM schema_snapshots").Scan(&n); err != nil {
		f.t.Fatal(err)
	}
	return n
}

func seq(from, to int) []int {
	var out []int
	for i := from; i <= to; i++ {
		out = append(out, i)
	}
	return out
}

func makeSchemas(t *testing.T, src *sql.DB, names ...string) {
	t.Helper()
	for _, s := range names {
		testutil.MustExec(t, src, "CREATE DATABASE "+qname(s))
		testutil.MustExec(t, src, "CREATE TABLE "+qname(s)+".items (id INT PRIMARY KEY)")
		t.Cleanup(func() { _, _ = src.Exec("DROP DATABASE IF EXISTS " + qname(s)) })
	}
}

// runSchemasEditWhileRecording is the case seen on a live source: a schema
// added while the capture runs.
func runSchemasEditWhileRecording(t *testing.T, srcBase string, flavor string, minimalUser bool) {
	n := time.Now().UnixNano() % 1e9
	alpha, delta, odd, later := fmt.Sprintf("alpha_%d", n), fmt.Sprintf("delta_%d", n), fmt.Sprintf("o'b sh`op_%d", n), fmt.Sprintf("later_%d", n)
	admin, err := sql.Open("mysql", srcBase+"/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	makeSchemas(t, admin, alpha, delta, odd)
	t.Cleanup(func() { _, _ = admin.Exec("DROP DATABASE IF EXISTS " + qname(later)) })
	sourceDSN := srcBase + "/"
	if minimalUser {
		user := fmt.Sprintf("edit3780_%d", n)
		t.Cleanup(func() { _, _ = admin.Exec("DROP USER IF EXISTS '" + user + "'@'%'") })
		testutil.MustExec(t, admin, "CREATE USER '"+user+"'@'%' IDENTIFIED BY 'Edit3780-pass'")
		testutil.MustExec(t, admin, "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '"+user+"'@'%'")
		// later is granted before it exists, as a GRANT on a database name
		// allows: it is made after the edit.
		for _, s := range []string{alpha, delta, odd, later} {
			testutil.MustExec(t, admin, "GRANT SELECT ON "+qname(s)+".* TO '"+user+"'@'%'")
		}
		sourceDSN = user + ":Edit3780-pass" + sourceDSN[strings.LastIndex(sourceDSN, "@"):]
	}
	f := newSchemasFixture(t, srcBase, sourceDSN, alpha, flavor, alpha)

	f.insert(alpha, seq(1, 5)...)
	f.insert(delta, seq(1, 5)...)
	f.waitOnce("alpha before the edit", alpha, seq(1, 5)...)

	// Added while recording; a name with a space, an apostrophe and a
	// backtick, and one schema named twice.
	got := f.patchSchemas(alpha + "," + delta + ", " + odd + "," + delta)
	f.insert(alpha, seq(6, 10)...)
	f.insert(delta, seq(6, 10)...)
	f.insert(odd, seq(1, 3)...)
	f.waitOnce("the added schema's changes after the edit", delta, seq(6, 10)...)
	f.waitOnce("the odd name's changes after the edit", odd, seq(1, 3)...)
	f.waitOnce("alpha around the restart", alpha, seq(1, 10)...)
	// On a slow machine the answer comes before the capture reached the source.
	if e := got.SchemasEdit; e == nil || (e.Capture != console.SchemasCaptureRestarted && e.Capture != console.SchemasCaptureStarting) {
		t.Errorf("schemas_edit = %+v, want the capture restarted", e)
	}
	if e := got.SchemasEdit; e != nil && (len(e.NotVisible)+len(e.NotReadable)+len(e.Missing)+len(e.NotInSnapshot) > 0 || e.CheckError != "") {
		t.Errorf("schemas_edit names a readable schema as not recorded: %+v", *e)
	}

	// The same list again, spelled with other spaces: nothing to restart.
	if again := f.patchSchemas(" " + alpha + " ,  " + delta + "," + odd); again.SchemasEdit != nil {
		t.Errorf("an unchanged list restarted the capture: %+v", *again.SchemasEdit)
	}

	// A schema that does not exist yet: named as not visible to a user
	// that reads a list of databases, recorded from its first table on.
	got = f.patchSchemas(strings.Join([]string{alpha, delta, odd, later}, ","))
	if minimalUser && (got.SchemasEdit == nil || !slices.Equal(got.SchemasEdit.NotVisible, []string{later})) {
		t.Errorf("schemas_edit = %+v, want %s named as not visible", got.SchemasEdit, later)
	}
	if !minimalUser && (got.SchemasEdit == nil || !slices.Equal(got.SchemasEdit.Missing, []string{later})) {
		t.Errorf("schemas_edit = %+v, want %s named as missing", got.SchemasEdit, later)
	}
	makeSchemas(t, admin, later)
	f.insert(later, seq(1, 3)...)
	f.waitOnce("a schema made after the edit", later, seq(1, 3)...)

	// Restarts after that take no new snapshot: the snapshot holds the list.
	// Asked only of a source that is not the index's server: on that one each
	// start's CREATE TABLE IF NOT EXISTS on the index reaches the binary log
	// and the DDL hook takes snapshots of its own.
	before := f.snapshotID()
	if err := f.sup.RestartCapture(f.ctx, f.id); err != nil {
		t.Fatal(err)
	}
	f.insert(alpha, 50)
	f.waitOnce("alpha after a restart with the list unchanged", alpha, 50)
	if after := f.snapshotID(); flavor == console.FlavorMariaDB && after != before {
		t.Errorf("a restart with the list unchanged took snapshot %d after %d", after, before)
	}

	// Removed from the list: its later changes are not recorded, the others are.
	f.patchSchemas(strings.Join([]string{alpha, odd, later}, ","))
	f.insert(delta, 11)
	f.insert(alpha, 11)
	f.waitOnce("alpha after a schema was removed", alpha, 11)
	if got := f.events(delta, 11); got != 0 {
		t.Errorf("a change of a removed schema was recorded %d times", got)
	}

	if minimalUser {
		// Emptied: every database the user can read, delta again among them.
		f.patchSchemas("")
		f.insert(delta, 12)
		f.insert(alpha, 12)
		f.waitOnce("a schema recorded again after the list was emptied", delta, 12)
		f.waitOnce("alpha after the list was emptied", alpha, 12)
	}

	// Every change of alpha exactly once across every restart.
	want := 11
	if minimalUser {
		want = 12
	}
	if got := f.total(alpha); got != want {
		t.Errorf("alpha holds %d events, want %d (one per insert)", got, want)
	}
	for _, id := range seq(1, want) {
		if c := f.events(alpha, id); c != 1 {
			t.Errorf("alpha id %d recorded %d times", id, c)
		}
	}
	t.Logf("rows: alpha %d events for %d inserts; delta after the edit %d/5; odd %d/3; later %d/3",
		f.total(alpha), want, eventsOf(f, delta, seq(6, 10)), eventsOf(f, odd, seq(1, 3)), eventsOf(f, later, seq(1, 3)))
}

func eventsOf(f *schemasFixture, schema string, ids []int) int {
	n := 0
	for _, id := range ids {
		n += f.events(schema, id)
	}
	return n
}

func TestIntegrationSchemasEditRecordsMySQL(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	runSchemasEditWhileRecording(t, testutil.BaseDSN(), console.FlavorMySQL, true)
}

func TestIntegrationSchemasEditRecordsMariaDB(t *testing.T) {
	testutil.SkipIfNoMariaDB(t)
	runSchemasEditWhileRecording(t, testutil.MariaDBBaseDSN(), console.FlavorMariaDB, false)
}

// Added while the capture is stopped: nothing is restarted, and the next
// start records it (the start takes the snapshot the wider list needs).
//
// The source is the MariaDB server, not the MySQL one the index lives on: a
// start writes CREATE TABLE IF NOT EXISTS to its index, and on a source that
// is the same server those statements reach the binary log the capture reads
// and take a new snapshot by accident (the DDL hook), hiding the bug.
func TestIntegrationSchemasEditWhileStoppedMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	testutil.SkipIfNoMariaDB(t)
	srcBase := testutil.MariaDBBaseDSN()
	n := time.Now().UnixNano() % 1e9
	alpha, eps := fmt.Sprintf("alpha_s%d", n), fmt.Sprintf("eps_s%d", n)
	admin, err := sql.Open("mysql", srcBase+"/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	makeSchemas(t, admin, alpha, eps)
	f := newSchemasFixture(t, srcBase, srcBase+"/", alpha, console.FlavorMariaDB, alpha)
	f.insert(alpha, 1)
	f.waitOnce("alpha before the stop", alpha, 1)

	if err := f.reg.UpdateWith(f.id, func(e console.ServerEntry) (console.ServerEntry, bool) { e.MonitorDesired = false; return e, true }); err != nil {
		t.Fatal(err)
	}
	if err := f.sup.Stop(f.ctx, f.id); err != nil {
		t.Fatal(err)
	}
	got := f.patchSchemas(alpha + "," + eps)
	if got.SchemasEdit != nil && got.SchemasEdit.Capture != "" {
		t.Errorf("a stopped capture was restarted: %+v", *got.SchemasEdit)
	}
	f.insert(alpha, 2)
	if err := f.reg.UpdateWith(f.id, func(e console.ServerEntry) (console.ServerEntry, bool) { e.MonitorDesired = true; return e, true }); err != nil {
		t.Fatal(err)
	}
	entry, _ := f.reg.Get(f.id)
	if err := f.sup.Start(f.ctx, entry); err != nil {
		t.Fatal(err)
	}
	f.insert(eps, 1, 2)
	f.insert(alpha, 3)
	f.waitOnce("the schema added while stopped, after the start", eps, 1, 2)
	f.waitOnce("alpha across the stop", alpha, 1, 2, 3)
	if got := f.total(alpha); got != 3 {
		t.Errorf("alpha holds %d events, want 3", got)
	}
}

// The blocker of the review of #3781. Capture stops, the tables it records are
// written and then altered, a schema is added, and capture starts: it resumes
// from before the ALTER, so those rows must be read with the tables as they
// were. A start that read every table again dropped the ones of a table that
// got a column and stored the ones of a renamed column under its new name.
func TestIntegrationSchemasEditAfterAlterWhileStoppedMariaDB(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	testutil.SkipIfNoMariaDB(t)
	srcBase := testutil.MariaDBBaseDSN()
	n := time.Now().UnixNano() % 1e9
	alpha, eps := fmt.Sprintf("alpha_a%d", n), fmt.Sprintf("eps_a%d", n)
	admin, err := sql.Open("mysql", srcBase+"/")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { admin.Close() })
	makeSchemas(t, admin, alpha, eps)
	testutil.MustExec(t, admin, "CREATE TABLE "+qname(alpha)+".renamed (id INT PRIMARY KEY, name VARCHAR(20))")
	f := newSchemasFixture(t, srcBase, srcBase+"/", alpha, console.FlavorMariaDB, alpha)
	desire := func(on bool) {
		if err := f.reg.UpdateWith(f.id, func(e console.ServerEntry) (console.ServerEntry, bool) { e.MonitorDesired = on; return e, true }); err != nil {
			t.Fatal(err)
		}
	}
	f.insert(alpha, 1)
	f.waitOnce("alpha before the stop", alpha, 1)
	desire(false)
	if err := f.sup.Stop(f.ctx, f.id); err != nil {
		t.Fatal(err)
	}

	f.insert(alpha, 2, 3)
	testutil.MustExec(t, admin, "INSERT INTO "+qname(alpha)+".renamed VALUES (1, 'before')")
	testutil.MustExec(t, admin, "ALTER TABLE "+qname(alpha)+".items ADD COLUMN extra INT")
	testutil.MustExec(t, admin, "ALTER TABLE "+qname(alpha)+".renamed CHANGE name title VARCHAR(20)")
	testutil.MustExec(t, admin, "INSERT INTO "+qname(alpha)+".items VALUES (4, 40)")
	f.patchSchemas(alpha + "," + eps)
	desire(true)
	entry, _ := f.reg.Get(f.id)
	if err := f.sup.Start(f.ctx, entry); err != nil {
		t.Fatal(err)
	}
	f.insert(eps, 1)
	testutil.MustExec(t, admin, "INSERT INTO "+qname(alpha)+".renamed VALUES (2, 'after')")
	f.waitOnce("the schema added while stopped", eps, 1)
	f.waitOnce("alpha across the ALTER made while stopped", alpha, 1, 2, 3, 4)
	image := func(id int) (row string) {
		for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(50 * time.Millisecond) {
			err := f.idx.QueryRow("SELECT row_after FROM binlog_events WHERE schema_name = ? AND table_name = 'renamed' AND pk_values = ?", alpha, fmt.Sprint(id)).Scan(&row)
			if err == nil {
				return row
			}
			if err != sql.ErrNoRows {
				t.Fatal(err)
			}
		}
		t.Fatalf("renamed id %d is not in the index", id)
		return ""
	}
	if got := image(1); !strings.Contains(got, `"name": "before"`) {
		t.Errorf("the row written before the rename is %s, want it under the name column", got)
	}
	if got := image(2); !strings.Contains(got, `"title": "after"`) {
		t.Errorf("the row written after the rename is %s, want it under the title column", got)
	}
}
