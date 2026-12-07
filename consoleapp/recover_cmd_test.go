package consoleapp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/dbtrail/dbtrail/internal/console"
)

// recoverFake is a daemon with the two routes `recover` asks: the server
// list and POST /api/recover.
type recoverFake struct {
	servers []ctlServer
	status  int
	// answer is the body of /api/recover; nil answers recoverOK.
	answer []byte

	mu        sync.Mutex
	calls     int
	gotBody   map[string]any
	gotRaw    []byte
	gotServer string
	gotAuth   string
}

var recoverOK = recoverAnswerJSON("-- undo\nINSERT INTO `shop`.`orders` (`id`) VALUES (1);\n", 1, 1, nil, nil)

func recoverAnswerJSON(sql string, statements, rows int, warnings, notes []string) []byte {
	b, _ := json.Marshal(map[string]any{
		"sql": sql, "statement_count": statements, "row_count": rows,
		"warnings": warnings, "notes": notes, "generated_in_ms": 3,
	})
	return b
}

func (f *recoverFake) client(t *testing.T) *ctlClient {
	t.Helper()
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/api/servers" && r.Method == http.MethodGet:
			servers := f.servers
			if servers == nil {
				servers = []ctlServer{}
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{"servers": servers})
		case r.URL.Path == "/api/recover" && r.Method == http.MethodPost:
			raw := new(bytes.Buffer)
			_, _ = raw.ReadFrom(r.Body)
			f.mu.Lock()
			f.calls++
			f.gotRaw = raw.Bytes()
			f.gotBody = nil
			_ = json.Unmarshal(raw.Bytes(), &f.gotBody)
			f.gotServer = r.Header.Get(console.ServerHeader)
			f.gotAuth = r.Header.Get("Authorization")
			f.mu.Unlock()
			status := f.status
			if status == 0 {
				status = http.StatusOK
			}
			body := f.answer
			if body == nil {
				body = recoverOK
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write(body)
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(ts.Close)
	return &ctlClient{base: ts.URL, token: "tok", hc: ts.Client()}
}

var pgShopServer = ctlServer{ID: "pg77", Name: "pgshop", Flavor: console.FlavorPostgres}

// The filters reach the route under the names the route reads
// (console.recoverRequest), for the server named and not the daemon's
// default, with the daemon's token. Times go as typed: the daemon parses
// them, with the parser the old command used.
func TestRecoverSendsTheFiltersAsTheRouteNamesThem(t *testing.T) {
	f := &recoverFake{servers: []ctlServer{{ID: "zz9", Name: "other"}, shopServer}}
	in := recoverFilters{
		Schema: "shop", Table: "orders", PK: "1042", EventType: "delete", GTID: "3e11fa47-71ca-11e1-9e33-c80aa9429562:42",
		Since: "2026-12-07 09:00:00", Until: "2026-12-07T10:00:00-05:00", ChangedColumn: "status",
		Limit: 50, LimitPerPK: 2,
	}
	var out, note bytes.Buffer
	if err := runRecover(context.Background(), f.client(t), "shop", in, "", &out, &note); err != nil {
		t.Fatal(err)
	}
	want := map[string]any{
		"schema": "shop", "table": "orders", "pk": "1042", "event_type": "delete",
		"gtid": "3e11fa47-71ca-11e1-9e33-c80aa9429562:42", "since": "2026-12-07 09:00:00",
		"until": "2026-12-07T10:00:00-05:00", "changed_column": "status",
		"limit": float64(50), "limit_per_pk": float64(2),
	}
	if len(f.gotBody) != len(want) {
		t.Errorf("the route was sent %s, want exactly the keys of %v", f.gotRaw, want)
	}
	for k, v := range want {
		if f.gotBody[k] != v {
			t.Errorf("%s = %#v, want %#v (sent %s)", k, f.gotBody[k], v, f.gotRaw)
		}
	}
	if f.gotServer != shopServer.ID {
		t.Errorf("asked about server %q, want %q (without it the daemon answers for its default)", f.gotServer, shopServer.ID)
	}
	if f.gotAuth != "Bearer tok" {
		t.Errorf("Authorization = %q", f.gotAuth)
	}
}

// With only --schema, the body says nothing else: an unset filter is the
// route's own default, never a zero the route would read as a choice.
func TestRecoverSendsOnlyWhatWasGiven(t *testing.T) {
	f := &recoverFake{servers: []ctlServer{shopServer}}
	if err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, "", new(bytes.Buffer), new(bytes.Buffer)); err != nil {
		t.Fatal(err)
	}
	if string(f.gotRaw) != `{"schema":"shop"}` {
		t.Errorf("sent %s, want {\"schema\":\"shop\"}", f.gotRaw)
	}
}

// A body with what a rewrite or a trim would change: a command name the
// program-name rewrite matches, a CRLF, a trailing space, no final newline.
const trickyRecoverSQL = "-- see `bintrail-console server list`\r\nINSERT INTO `shop`.`orders` (`id`,`note`) VALUES (1,'bintrail-console recover shop');   \n\n-- end, no newline after this "

// The script reaches standard output as the route wrote it, byte for byte.
// What is said about it goes to the other writer, never into the script.
func TestRecoverScriptReachesStdoutByteForByte(t *testing.T) {
	asProg(t, "./dbtrail")
	f := &recoverFake{servers: []ctlServer{shopServer}, answer: recoverAnswerJSON(trickyRecoverSQL, 1, 1, nil, nil)}
	var out, note bytes.Buffer
	if err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, "", &out, progWriter{&note}); err != nil {
		t.Fatal(err)
	}
	if out.String() != trickyRecoverSQL {
		t.Errorf("wrote\n%q\nwant the route's script\n%q", out.String(), trickyRecoverSQL)
	}
	if !strings.Contains(note.String(), "undoes 1 change") {
		t.Errorf("the note says nothing of what the script undoes:\n%s", note.String())
	}
}

// Every warning and note of the route is said, after the script: they are
// what makes a script partial (a limit hit, a gap, a redacted column, a
// cascade not repaired), and dropping one hands over a partial script that
// reads as whole.
func TestRecoverSaysEveryWarningAndNote(t *testing.T) {
	warnings := []string{"Matched events were truncated at the limit (2); only the most recent events of the window are being reversed.", "coverage gap: 2026-12-07 03:00"}
	notes := []string{"The archives were not read: the newest events filled the window."}
	f := &recoverFake{servers: []ctlServer{shopServer}, answer: recoverAnswerJSON("-- s\n", 2, 2, warnings, notes)}
	var out, note bytes.Buffer
	if err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop", Limit: 2}, "", &out, &note); err != nil {
		t.Fatal(err)
	}
	for _, w := range warnings {
		if !strings.Contains(note.String(), "Warning: "+w) {
			t.Errorf("the warning %q is not said:\n%s", w, note.String())
		}
	}
	for _, n := range notes {
		if !strings.Contains(note.String(), "Note: "+n) {
			t.Errorf("the note %q is not said:\n%s", n, note.String())
		}
	}
	if out.String() != "-- s\n" {
		t.Errorf("the script holds more than the route's: %q", out.String())
	}
}

// --output writes the script to the file, readable by its owner alone (it
// holds rows of the database), and nothing to standard output.
func TestRecoverOutputWritesTheFile(t *testing.T) {
	f := &recoverFake{servers: []ctlServer{shopServer}, answer: recoverAnswerJSON(trickyRecoverSQL, 1, 1, nil, nil)}
	path := filepath.Join(t.TempDir(), "undo.sql")
	var out, note bytes.Buffer
	if err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, path, &out, &note); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != trickyRecoverSQL {
		t.Errorf("the file holds\n%q\nwant\n%q", got, trickyRecoverSQL)
	}
	if out.Len() != 0 {
		t.Errorf("standard output got %q with --output", out.String())
	}
	if st, err := os.Stat(path); err != nil || st.Mode().Perm() != 0o600 {
		t.Errorf("the file's mode is %v (%v), want 0600", st.Mode().Perm(), err)
	}
	if !strings.Contains(note.String(), path) {
		t.Errorf("the note does not name the file:\n%s", note.String())
	}
}

// Whatever fails, --output leaves no file: an empty or partial undo script
// on disk is one someone may run.
func TestRecoverLeavesNoFileOnFailure(t *testing.T) {
	cases := []struct {
		name    string
		fake    *recoverFake
		server  string
		filters recoverFilters
	}{
		{"unknown server", &recoverFake{servers: []ctlServer{shopServer}}, "nope", recoverFilters{Schema: "shop"}},
		{"no schema", &recoverFake{servers: []ctlServer{shopServer}}, "shop", recoverFilters{}},
		{"refused", &recoverFake{servers: []ctlServer{shopServer}, status: http.StatusBadRequest, answer: jsonError("invalid since")}, "shop", recoverFilters{Schema: "shop"}},
		{"failed", &recoverFake{servers: []ctlServer{shopServer}, status: http.StatusInternalServerError, answer: jsonError("index unreachable")}, "shop", recoverFilters{Schema: "shop"}},
		{"not DBTrail's answer", &recoverFake{servers: []ctlServer{shopServer}, answer: []byte(`{"ok":true}`)}, "shop", recoverFilters{Schema: "shop"}},
		{"not JSON", &recoverFake{servers: []ctlServer{shopServer}, answer: []byte(`<html>proxy</html>`)}, "shop", recoverFilters{Schema: "shop"}},
	}
	for _, cs := range cases {
		t.Run(cs.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "undo.sql")
			var out bytes.Buffer
			err := runRecover(context.Background(), cs.fake.client(t), cs.server, cs.filters, path, &out, new(bytes.Buffer))
			if err == nil {
				t.Fatal("no error")
			}
			if _, serr := os.Stat(path); !errors.Is(serr, os.ErrNotExist) {
				t.Errorf("a file was left at %s (%v)", path, serr)
			}
			if out.Len() != 0 {
				t.Errorf("standard output got %q", out.String())
			}
		})
	}
}

// A write that fails halfway leaves no file: half an undo script is one
// someone may run.
func TestRecoverRemovesAHalfWrittenFile(t *testing.T) {
	old := writeScript
	writeScript = func(w io.Writer, sql string) error {
		_, _ = io.WriteString(w, sql[:len(sql)/2])
		return errors.New("no space left on device")
	}
	t.Cleanup(func() { writeScript = old })
	f := &recoverFake{servers: []ctlServer{shopServer}}
	path := filepath.Join(t.TempDir(), "undo.sql")
	err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, path, new(bytes.Buffer), new(bytes.Buffer))
	if err == nil || !strings.Contains(err.Error(), "no space left on device") {
		t.Fatalf("err = %v", err)
	}
	if _, serr := os.Stat(path); !errors.Is(serr, os.ErrNotExist) {
		t.Errorf("the half-written file is still at %s (%v)", path, serr)
	}
}

// A file --output names that cannot be opened is left as it was: it may be
// someone else's, and removing it "because the write failed" would delete it.
func TestRecoverLeavesAFileItCannotOpen(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root opens a read-only file")
	}
	path := filepath.Join(t.TempDir(), "keep.sql")
	if err := os.WriteFile(path, []byte("someone's file\n"), 0o400); err != nil {
		t.Fatal(err)
	}
	f := &recoverFake{servers: []ctlServer{shopServer}}
	if err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, path, new(bytes.Buffer), new(bytes.Buffer)); err == nil {
		t.Fatal("no error writing over a read-only file")
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "someone's file\n" {
		t.Errorf("the file was changed or removed: %q, %v", got, err)
	}
}

// Nothing answering (the service stopped) is the ctl client's sentence, and
// leaves no file either.
func TestRecoverServiceStopped(t *testing.T) {
	ts := httptest.NewServer(http.NotFoundHandler())
	base := ts.URL
	ts.Close()
	path := filepath.Join(t.TempDir(), "undo.sql")
	err := runRecover(context.Background(), &ctlClient{base: base, token: "tok", hc: http.DefaultClient}, "shop", recoverFilters{Schema: "shop"}, path, new(bytes.Buffer), new(bytes.Buffer))
	if err == nil || !strings.Contains(err.Error(), "nothing answered at "+base) || !strings.Contains(err.Error(), "systemctl status bintrail-console") {
		t.Fatalf("err = %v, want the ctl client's sentence for a daemon that is not running", err)
	}
	if _, serr := os.Stat(path); !errors.Is(serr, os.ErrNotExist) {
		t.Errorf("a file was left at %s", path)
	}
}

// What the route would refuse, or would read in a way the person did not
// mean, is refused here first in the flags' own words, before anything is
// asked of the daemon.
func TestRecoverRefusesBeforeAsking(t *testing.T) {
	for _, cs := range []struct {
		name string
		f    recoverFilters
		want string
	}{
		{"no schema", recoverFilters{Table: "orders"}, "--schema"},
		{"blank schema", recoverFilters{Schema: "  \t"}, "--schema"},
		{"pk without table", recoverFilters{Schema: "shop", PK: "1"}, "--pk needs --table"},
		{"pk with blank table", recoverFilters{Schema: "shop", Table: " ", PK: "1"}, "--pk needs --table"},
		{"changed column without table", recoverFilters{Schema: "shop", ChangedColumn: "status"}, "--changed-column needs --table"},
		{"latest per row without pk", recoverFilters{Schema: "shop", Table: "orders", LimitPerPK: 1}, "--limit-per-pk needs --pk"},
		{"latest per row below zero", recoverFilters{Schema: "shop", Table: "orders", PK: "1", LimitPerPK: -1}, "--limit-per-pk"},
		{"limit below zero", recoverFilters{Schema: "shop", Limit: -5}, "--limit"},
		{"limit above the route's", recoverFilters{Schema: "shop", Limit: console.RecoverMaxLimit + 1}, "--limit"},
		{"bad event type", recoverFilters{Schema: "shop", EventType: "REPLACE"}, "--event-type"},
		{"bad since", recoverFilters{Schema: "shop", Since: "yesterday"}, "--since"},
		{"bad until", recoverFilters{Schema: "shop", Until: "07/12/2026"}, "--until"},
		{"since after until", recoverFilters{Schema: "shop", Since: "2026-12-07 10:00:00", Until: "2026-12-07 09:00:00"}, "--since"},
	} {
		t.Run(cs.name, func(t *testing.T) {
			f := &recoverFake{servers: []ctlServer{shopServer}}
			err := runRecover(context.Background(), f.client(t), "shop", cs.f, "", new(bytes.Buffer), new(bytes.Buffer))
			if err == nil || !strings.Contains(err.Error(), cs.want) {
				t.Fatalf("err = %v, want one naming %s", err, cs.want)
			}
			if f.calls != 0 {
				t.Errorf("the route was asked %d times for a refused command", f.calls)
			}
		})
	}
	// The edges that are allowed: the route's own maximum, and since equal
	// to until (one second).
	for _, ok := range []recoverFilters{
		{Schema: "shop", Limit: console.RecoverMaxLimit},
		{Schema: "shop", Since: "2026-12-07 09:00:00", Until: "2026-12-07 09:00:00"},
		{Schema: "shop", EventType: "Delete"},
	} {
		if err := ok.check(); err != nil {
			t.Errorf("%+v refused: %v", ok, err)
		}
	}
}

// An unknown server is the sentence every other command gives; one that
// differs only in capital letters is that server.
func TestRecoverServerByName(t *testing.T) {
	f := &recoverFake{servers: []ctlServer{{ID: "zz9", Name: "other"}, shopServer}}
	err := runRecover(context.Background(), f.client(t), "nope", recoverFilters{Schema: "shop"}, "", new(bytes.Buffer), new(bytes.Buffer))
	_, want := findServer(f.servers, "nope")
	if err == nil || want == nil || err.Error() != want.Error() {
		t.Fatalf("err = %v, want %v", err, want)
	}
	if f.calls != 0 {
		t.Errorf("the route was asked about a server that does not exist")
	}
	if err := runRecover(context.Background(), f.client(t), "SHOP", recoverFilters{Schema: "shop"}, "", new(bytes.Buffer), new(bytes.Buffer)); err != nil {
		t.Fatal(err)
	}
	if f.gotServer != shopServer.ID {
		t.Errorf("SHOP asked about %q, want %q", f.gotServer, shopServer.ID)
	}
}

// The route's refusal of a script too large names a command and a flag that
// do not exist on a DBTrail installed without the core package. Said here,
// the fix is this command's flags.
func TestRecoverTooLargeSaysThisCommandsFix(t *testing.T) {
	msg := console.RecoverBudgetRefusalPrefix + " ~40.2 MiB of row data, over the 32 MiB budget the web interface allows for a single recovery. Narrow the recovery filter (schema/table/pk/time range) to shrink the window, or use `bintrail recover` from the CLI for large recoveries; it runs outside DBTrail's shared process and supports --max-script-bytes to raise or disable this budget."
	f := &recoverFake{servers: []ctlServer{shopServer}, status: http.StatusUnprocessableEntity, answer: jsonError(msg)}
	err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, "", new(bytes.Buffer), new(bytes.Buffer))
	if err == nil {
		t.Fatal("no error")
	}
	for _, bad := range []string{"bintrail recover", "--max-script-bytes", "from the CLI"} {
		if strings.Contains(err.Error(), bad) {
			t.Errorf("the refusal still says %q:\n%v", bad, err)
		}
	}
	for _, want := range []string{"40.2 MiB", "--since", "--until", "--pk", "--limit"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q:\n%v", want, err)
		}
	}
	// Any other refusal is the daemon's own sentence.
	f = &recoverFake{servers: []ctlServer{shopServer}, status: http.StatusUnprocessableEntity, answer: jsonError("table public.orders: the earlier row was not captured")}
	err = runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, "", new(bytes.Buffer), new(bytes.Buffer))
	if err == nil || !strings.Contains(err.Error(), "the earlier row was not captured") {
		t.Fatalf("err = %v, want the daemon's own sentence", err)
	}
}

// A script that undoes nothing is not a failure (the old command exited 0
// too), and says why it is empty.
func TestRecoverNothingMatched(t *testing.T) {
	sql := "-- No events matched the specified criteria.\n"
	f := &recoverFake{servers: []ctlServer{shopServer}, answer: recoverAnswerJSON(sql, 0, 0, nil, nil)}
	var out, note bytes.Buffer
	if err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop", Table: "orders"}, "", &out, &note); err != nil {
		t.Fatal(err)
	}
	if out.String() != sql {
		t.Errorf("stdout = %q", out.String())
	}
	if !strings.Contains(note.String(), "No recorded change") || strings.Contains(note.String(), "undoes 0") {
		t.Errorf("note = %q", note.String())
	}
	// Changes that matched and have no undo are not "nothing matched".
	f = &recoverFake{servers: []ctlServer{shopServer}, answer: recoverAnswerJSON("-- s\n", 0, 3, nil, nil)}
	note.Reset()
	if err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, "", new(bytes.Buffer), &note); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(note.String(), "No recorded change") || !strings.Contains(note.String(), "3 changes matched") {
		t.Errorf("note = %q", note.String())
	}
}

// A script larger than what the other commands read (ctlAnswerLimit) is
// still one the route may send: the route allows 32 MiB of row data, and
// the SQL grows when written into JSON. One larger than this command reads
// is refused whole, never written cut short.
func TestRecoverReadsALargeScript(t *testing.T) {
	big := "-- big\n" + strings.Repeat("INSERT INTO `t` VALUES ('\"quoted\"');\n", (ctlAnswerLimit/36)+1000)
	f := &recoverFake{servers: []ctlServer{shopServer}, answer: recoverAnswerJSON(big, 1, 1, nil, nil)}
	var out bytes.Buffer
	if err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, "", &out, new(bytes.Buffer)); err != nil {
		t.Fatal(err)
	}
	if out.Len() != len(big) {
		t.Fatalf("wrote %d bytes, want %d", out.Len(), len(big))
	}
	old := recoverAnswerLimit
	recoverAnswerLimit = 1 << 10
	t.Cleanup(func() { recoverAnswerLimit = old })
	out.Reset()
	err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, "", &out, new(bytes.Buffer))
	if err == nil || out.Len() != 0 {
		t.Fatalf("err = %v, wrote %d bytes: want a refusal and nothing written", err, out.Len())
	}
}

// When the daemon repaired a foreign-key cascade in the script, it is said.
func TestRecoverSaysTheCascade(t *testing.T) {
	b, _ := json.Marshal(map[string]any{"sql": "-- s\n", "statement_count": 5, "row_count": 1, "cascade_detected": true, "victim_count": 3, "set_null_count": 1, "key_restore_count": 0})
	f := &recoverFake{servers: []ctlServer{shopServer}, answer: b}
	var note bytes.Buffer
	if err := runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop", Table: "customers"}, "", new(bytes.Buffer), &note); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(note.String(), "3 child rows") || !strings.Contains(note.String(), "1 reference") {
		t.Errorf("note = %q", note.String())
	}
}

// No text of this command says MySQL: someone with a PostgreSQL server
// reads all of it. The help, every refusal it makes itself, and every line it
// adds to an answer.
func TestRecoverTextsForPGReaders(t *testing.T) {
	var all strings.Builder
	cmd := newRecoverCmd()
	all.WriteString(cmd.Short + cmd.Long)
	all.WriteString(cmd.Flags().FlagUsages())
	for _, bad := range []recoverFilters{{}, {Schema: "public", PK: "1"}, {Schema: "public", ChangedColumn: "c"}, {Schema: "public", Table: "t", LimitPerPK: 1}, {Schema: "public", Limit: -1}, {Schema: "public", EventType: "x"}, {Schema: "public", Since: "x"}, {Schema: "public", Since: "2026-12-07", Until: "2026-12-06"}} {
		if err := bad.check(); err != nil {
			all.WriteString(err.Error() + "\n")
		}
	}
	answers := [][]byte{
		recoverAnswerJSON("-- s\n", 2, 2, nil, nil),
		recoverAnswerJSON("-- s\n", 0, 0, nil, nil),
		recoverAnswerJSON("-- s\n", 0, 2, nil, nil),
	}
	for _, a := range answers {
		for _, output := range []string{"", filepath.Join(t.TempDir(), "undo.sql")} {
			f := &recoverFake{servers: []ctlServer{pgShopServer}, answer: a}
			var note bytes.Buffer
			if err := runRecover(context.Background(), f.client(t), "pgshop", recoverFilters{Schema: "public", Table: "orders"}, output, new(bytes.Buffer), &note); err != nil {
				t.Fatal(err)
			}
			all.WriteString(note.String())
		}
	}
	f := &recoverFake{servers: []ctlServer{pgShopServer}, status: http.StatusUnprocessableEntity, answer: jsonError(console.RecoverBudgetRefusalPrefix + " ~40.0 MiB of row data, over the 32 MiB budget the web interface allows for a single recovery. Narrow it.")}
	if err := runRecover(context.Background(), f.client(t), "pgshop", recoverFilters{Schema: "public"}, "", new(bytes.Buffer), new(bytes.Buffer)); err != nil {
		all.WriteString(err.Error())
	}
	if strings.Contains(all.String(), "MySQL") {
		t.Errorf("a text says MySQL:\n%s", all.String())
	}
	if !strings.Contains(all.String(), "--schema") {
		t.Fatalf("the texts were not gathered:\n%s", all.String())
	}
}

// The real texts, printed for the reader of a test run (go test -v -run
// TestRecoverTextsAsShown): the help, a run, and the refusals.
func TestRecoverTextsAsShown(t *testing.T) {
	asProg(t, "dbtrail")
	t.Log("\n" + mainHelp(t, "recover", "--help"))
	f := &recoverFake{servers: []ctlServer{{ID: "zz9", Name: "other"}, shopServer}, answer: recoverAnswerJSON("-- undo\n", 50, 50,
		[]string{"Matched events were truncated at the limit (50); only the most recent events of the window are being reversed."}, nil)}
	var note bytes.Buffer
	_ = runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop", Table: "orders", Limit: 50}, "", new(bytes.Buffer), progWriter{&note})
	_ = runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop", Table: "orders"}, filepath.Join(t.TempDir(), "undo.sql"), new(bytes.Buffer), progWriter{&note})
	f.answer = recoverAnswerJSON("-- No events matched the specified criteria.\n", 0, 0, nil, nil)
	_ = runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop", Table: "orders"}, "", new(bytes.Buffer), progWriter{&note})
	t.Log("\n" + note.String())
	for _, bad := range []recoverFilters{{}, {Schema: "shop", PK: "1"}, {Schema: "shop", Limit: 20000}, {Schema: "shop", Since: "yesterday"}} {
		t.Log(useProgName(bad.check().Error()))
	}
	t.Log(useProgName(runRecover(context.Background(), f.client(t), "nope", recoverFilters{Schema: "shop"}, "", new(bytes.Buffer), new(bytes.Buffer)).Error()))
	f.status, f.answer = http.StatusUnprocessableEntity, jsonError(console.RecoverBudgetRefusalPrefix+" ~40.2 MiB of row data, over the 32 MiB budget the web interface allows for a single recovery. Narrow the recovery filter.")
	t.Log(useProgName(runRecover(context.Background(), f.client(t), "shop", recoverFilters{Schema: "shop"}, "", new(bytes.Buffer), new(bytes.Buffer)).Error()))
}
