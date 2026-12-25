package console

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/readableschemas"
)

// #3780: an edit that changes a MySQL or MariaDB server's schemas restarts
// its capture, and names the added databases its user cannot record.

func TestSchemaSetAndAdded(t *testing.T) {
	for _, c := range []struct {
		before, now string
		set, added  []string
	}{
		{"", "", nil, nil},
		{"a", " a ,, a,", []string{"a"}, nil},
		{"a,b", "b, a", []string{"a", "b"}, nil},
		{"a", "a,delta,delta", []string{"a", "delta"}, []string{"delta"}},
		{"a,b", "a", []string{"a"}, nil},
		{"a", "A", []string{"A"}, []string{"A"}}, // capture compares names byte for byte
		{"alpha", "alpha,o'b sh`op", []string{"alpha", "o'b sh`op"}, []string{"o'b sh`op"}},
		{"a", "", nil, nil},
	} {
		if got := schemaSet(c.now); !slices.Equal(got, c.set) {
			t.Errorf("schemaSet(%q) = %q, want %q", c.now, got, c.set)
		}
		if got := addedSchemas(c.before, c.now); !slices.Equal(got, c.added) {
			t.Errorf("addedSchemas(%q, %q) = %q, want %q", c.before, c.now, got, c.added)
		}
	}
}

type editAnswer struct {
	Schemas     string       `json:"schemas"`
	SchemasEdit *schemasEdit `json:"schemas_edit"`
}

func patchSchemasUnit(t *testing.T, srv *Server, id, body string) editAnswer {
	t.Helper()
	rec, raw := doServersReq(t, srv, "PATCH", "/api/servers/"+id, body)
	var out editAnswer
	if rec.Code != 200 || json.Unmarshal(raw, &out) != nil {
		t.Fatalf("PATCH %s = %d %s", body, rec.Code, raw)
	}
	return out
}

func addSchemasEntry(t *testing.T, srv *Server, e ServerEntry) string {
	t.Helper()
	if e.DSN == "" {
		e.DSN = "u:p@tcp(idx:3306)/bintrail_idx"
	}
	if e.SourceDSN == "" && e.Flavor != FlavorPostgres {
		e.SourceDSN = "cap:pw@tcp(src:3306)/"
	}
	added, err := srv.cm.reg.Add(e)
	if err != nil {
		t.Fatal(err)
	}
	return added.ID
}

func TestSchemasEditRestartsCapture(t *testing.T) {
	shortRestartWait(t)
	srv, ctrl := newFinderServer(t, readableschemas.Result{Schemas: []string{"alpha", "delta"}, Unreadable: []string{"locked"}}, nil)
	ctrl.status = MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}
	id := addSchemasEntry(t, srv, ServerEntry{Name: "m", Schemas: "alpha", MonitorDesired: true})

	got := patchSchemasUnit(t, srv, id, `{"schemas":"alpha,delta"}`)
	if !slices.Equal(ctrl.restarted, []string{id}) {
		t.Fatalf("restarted = %q, want the server once", ctrl.restarted)
	}
	if e := got.SchemasEdit; e == nil || e.Capture != SchemasCaptureRestarted || e.CaptureDetail != "" || len(e.NotVisible)+len(e.NotReadable) > 0 || e.CheckError != "" {
		t.Errorf("schemas_edit = %+v", got.SchemasEdit)
	}
	if got.Schemas != "alpha,delta" {
		t.Errorf("schemas = %q", got.Schemas)
	}

	// The same set, spelled otherwise: no restart, no schemas_edit.
	got = patchSchemasUnit(t, srv, id, `{"schemas":" delta , alpha,alpha"}`)
	if len(ctrl.restarted) != 1 || got.SchemasEdit != nil {
		t.Errorf("an unchanged set restarted the capture: %q %+v", ctrl.restarted, got.SchemasEdit)
	}
	// An edit that does not name the schemas: nothing to restart.
	if got = patchSchemasUnit(t, srv, id, `{"name":"m2"}`); len(ctrl.restarted) != 1 || got.SchemasEdit != nil {
		t.Errorf("a rename restarted the capture: %q", ctrl.restarted)
	}

	// Added names the user cannot record are named; the list is saved.
	got = patchSchemasUnit(t, srv, id, `{"schemas":"alpha,delta,locked,missing"}`)
	if e := got.SchemasEdit; e == nil || !slices.Equal(e.NotReadable, []string{"locked"}) || !slices.Equal(e.NotVisible, []string{"missing"}) {
		t.Errorf("schemas_edit = %+v, want locked unreadable and missing not visible", got.SchemasEdit)
	}
	if len(ctrl.asked) != 2 {
		t.Errorf("the source was asked %d times, want 2 (only the edits that add a name)", len(ctrl.asked))
	}

	// Removed and emptied: restarted, nothing asked.
	patchSchemasUnit(t, srv, id, `{"schemas":"alpha"}`)
	if got = patchSchemasUnit(t, srv, id, `{"schemas":""}`); got.SchemasEdit == nil || got.SchemasEdit.Capture != SchemasCaptureRestarted {
		t.Errorf("emptying the list: %+v", got.SchemasEdit)
	}
	if len(ctrl.restarted) != 4 || len(ctrl.asked) != 2 {
		t.Errorf("restarted %d times, asked %d times; want 4 and 2", len(ctrl.restarted), len(ctrl.asked))
	}

	// PUT, the edit form's route, restarts it too.
	rec, raw := doServersReq(t, srv, "PUT", "/api/servers/"+id, `{"name":"m2","schemas":"alpha"}`)
	if rec.Code != 200 || len(ctrl.restarted) != 5 {
		t.Errorf("PUT = %d %s, restarted %d times, want 5", rec.Code, raw, len(ctrl.restarted))
	}
}

func TestSchemasEditNoRestart(t *testing.T) {
	shortRestartWait(t)
	t.Run("not being recorded", func(t *testing.T) {
		srv, ctrl := newFinderServer(t, readableschemas.Result{Schemas: []string{"alpha"}}, nil)
		id := addSchemasEntry(t, srv, ServerEntry{Name: "m", Schemas: "alpha"})
		got := patchSchemasUnit(t, srv, id, `{"schemas":"alpha,delta"}`)
		if len(ctrl.restarted) != 0 {
			t.Errorf("a server not being recorded was restarted")
		}
		if e := got.SchemasEdit; e == nil || e.Capture != "" || !slices.Equal(e.NotVisible, []string{"delta"}) {
			t.Errorf("schemas_edit = %+v", got.SchemasEdit)
		}
	})
	t.Run("postgres", func(t *testing.T) {
		srv, ctrl := newFinderServer(t, readableschemas.Result{}, nil)
		id := addSchemasEntry(t, srv, ServerEntry{Name: "p", Flavor: FlavorPostgres, SourceDSN: "postgres://u:p@h/db", SourceSlot: "s", SourcePublication: "p", Schemas: "public", MonitorDesired: true})
		ctrl.status = MonitorStatus{State: "running"}
		got := patchSchemasUnit(t, srv, id, `{"schemas":"public,sales"}`)
		if e := got.SchemasEdit; len(ctrl.restarted) != 0 || len(ctrl.asked) != 0 || e == nil || e.Capture != SchemasCaptureNextStart {
			t.Errorf("a PostgreSQL edit: restarted %q, asked %d, %+v", ctrl.restarted, len(ctrl.asked), got.SchemasEdit)
		}
	})
	t.Run("user reads every database", func(t *testing.T) {
		srv, ctrl := newFinderServer(t, readableschemas.Result{All: true}, nil)
		ctrl.status = MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}
		id := addSchemasEntry(t, srv, ServerEntry{Name: "m", Schemas: "alpha", MonitorDesired: true})
		got := patchSchemasUnit(t, srv, id, `{"schemas":"alpha,later"}`)
		if e := got.SchemasEdit; e == nil || e.Capture != SchemasCaptureRestarted || len(e.NotVisible)+len(e.NotReadable) > 0 {
			t.Errorf("schemas_edit = %+v", got.SchemasEdit)
		}
	})
	t.Run("source not answering, restart refused", func(t *testing.T) {
		srv, ctrl := newFinderServer(t, readableschemas.Result{}, errors.New("dial tcp: connection refused"))
		ctrl.status = MonitorStatus{State: "running"}
		ctrl.restart = func(string) error { return ErrCaptureLockWaiting }
		id := addSchemasEntry(t, srv, ServerEntry{Name: "m", Schemas: "alpha", MonitorDesired: true})
		got := patchSchemasUnit(t, srv, id, `{"schemas":"alpha,delta"}`)
		e := got.SchemasEdit
		if e == nil || e.Capture != SchemasCaptureLockWaiting || !strings.Contains(e.CaptureDetail, "another DBTrail process holds") || e.CheckError == "" {
			t.Errorf("schemas_edit = %+v", e)
		}
		if got.Schemas != "alpha,delta" {
			t.Errorf("the list was not saved: %q", got.Schemas)
		}
	})
}

// shortRestartWait shortens how long an edit waits for the restarted
// capture to hold, as the source-login tests do.
func shortRestartWait(t *testing.T) {
	settle, hold := sourceLoginSettle, sourceLoginHold
	sourceLoginSettle, sourceLoginHold = 150*time.Millisecond, 10*time.Millisecond
	t.Cleanup(func() { sourceLoginSettle, sourceLoginHold = settle, hold })
}

// Each way a restart can end, as the edit's answer says it.
func TestSchemasEditCaptureOutcomes(t *testing.T) {
	shortRestartWait(t)
	for _, c := range []struct {
		name    string
		restart func(string) error
		status  MonitorStatus
		want    string
	}{
		{"reached the source", nil, MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}, SchemasCaptureRestarted},
		{"not reached yet", func(string) error { return nil }, MonitorStatus{State: "pending"}, SchemasCaptureStarting},
		{"still stopping", func(string) error { return ErrCaptureStillStopping }, MonitorStatus{State: "running"}, SchemasCaptureStarting},
		{"another run holds it", func(string) error { return ErrCaptureLockWaiting }, MonitorStatus{State: "running"}, SchemasCaptureLockWaiting},
		{"stopped meanwhile", nil, MonitorStatus{State: "stopped"}, SchemasCaptureStopped},
		{"failed and retrying", nil, MonitorStatus{State: "failed", LastError: "connection refused (retrying)"}, SchemasCaptureRetrying},
		{"start refused, retrying", func(string) error { return errors.New("connection refused") }, MonitorStatus{State: "failed", LastError: "connection refused (retrying)"}, SchemasCaptureRetrying},
		{"start refused", func(string) error { return errors.New("dial tcp: connection refused") }, MonitorStatus{State: "running"}, SchemasCaptureFailed},
		{"failed after the start", func(string) error { return nil }, MonitorStatus{State: "failed", LastError: "Access denied"}, SchemasCaptureFailed},
	} {
		t.Run(c.name, func(t *testing.T) {
			srv, ctrl := newFinderServer(t, readableschemas.Result{All: true}, nil)
			ctrl.status = MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}
			id := addSchemasEntry(t, srv, ServerEntry{Name: "m", Schemas: "alpha", MonitorDesired: true})
			ctrl.restart = func(id string) error {
				ctrl.status = c.status
				if c.restart != nil {
					return c.restart(id)
				}
				return nil
			}
			got := patchSchemasUnit(t, srv, id, `{"schemas":"alpha,delta"}`).SchemasEdit
			if got == nil || got.Capture != c.want {
				t.Fatalf("schemas_edit = %+v, want capture %q", got, c.want)
			}
			if strings.Contains(got.CaptureDetail, "(retrying)") {
				t.Errorf("capture_detail = %q", got.CaptureDetail)
			}
			if (c.want == SchemasCaptureRestarted || c.want == SchemasCaptureStopped) != (got.CaptureDetail == "") {
				t.Errorf("capture_detail = %q", got.CaptureDetail)
			}
			t.Logf("%s: %+v", c.name, *got)
		})
	}
}

// checkerCtrl also answers AddedSchemasChecker.
type checkerCtrl struct {
	*finderCtrl
	source      []string
	notHeld     []string
	err         error
	askedNotIn  [][]string
	askedSource int
}

func (c *checkerCtrl) SourceSchemas(context.Context, ServerEntry) ([]string, error) {
	c.askedSource++
	return c.source, c.err
}

func (c *checkerCtrl) SchemasNotInSnapshot(_ context.Context, _ ServerEntry, schemas []string) ([]string, error) {
	c.askedNotIn = append(c.askedNotIn, schemas)
	return c.notHeld, c.err
}

// What the edit says of each added database, beyond "restarted".
func TestSchemasEditChecksAdded(t *testing.T) {
	shortRestartWait(t)
	up := MonitorStatus{State: "running", SourceConnected: true, CaptureConnected: true}
	run := func(t *testing.T, res readableschemas.Result, c *checkerCtrl, st MonitorStatus, list string) *schemasEdit {
		srv, finder := newFinderServer(t, res, nil)
		finder.restart = func(string) error { finder.status = st; return nil }
		c.finderCtrl = finder
		srv.monitorCtrl = c
		id := addSchemasEntry(t, srv, ServerEntry{Name: "m", Schemas: "alpha", MonitorDesired: true})
		got := patchSchemasUnit(t, srv, id, `{"schemas":"`+list+`"}`).SchemasEdit
		if got == nil {
			t.Fatal("no schemas_edit")
		}
		return got
	}
	t.Run("a user that reads everything: a name that does not exist, or in another case", func(t *testing.T) {
		c := &checkerCtrl{source: []string{"alpha", "Shop", "delta"}}
		got := run(t, readableschemas.Result{All: true}, c, up, "alpha,shop,typo,delta")
		if !slices.Equal(got.Missing, []string{"shop", "typo"}) || got.SpelledAs["shop"] != "Shop" || len(got.SpelledAs) != 1 {
			t.Errorf("schemas_edit = %+v", *got)
		}
		if len(c.askedNotIn) != 1 || !slices.Equal(c.askedNotIn[0], []string{"delta"}) {
			t.Errorf("asked the snapshot about %q, want delta only", c.askedNotIn)
		}
	})
	t.Run("a listed user, another case", func(t *testing.T) {
		c := &checkerCtrl{}
		got := run(t, readableschemas.Result{Schemas: []string{"alpha", "Shop"}}, c, up, "alpha,shop")
		if !slices.Equal(got.NotVisible, []string{"shop"}) || got.SpelledAs["shop"] != "Shop" || c.askedSource != 0 || len(c.askedNotIn) != 0 {
			t.Errorf("schemas_edit = %+v", *got)
		}
	})
	t.Run("the snapshot does not hold it", func(t *testing.T) {
		c := &checkerCtrl{notHeld: []string{"delta"}}
		got := run(t, readableschemas.Result{Schemas: []string{"alpha", "delta"}}, c, up, "alpha,delta")
		if !slices.Equal(got.NotInSnapshot, []string{"delta"}) {
			t.Errorf("schemas_edit = %+v", *got)
		}
	})
	t.Run("the snapshot is not asked before the capture runs", func(t *testing.T) {
		c := &checkerCtrl{notHeld: []string{"delta"}}
		got := run(t, readableschemas.Result{Schemas: []string{"alpha", "delta"}}, c, MonitorStatus{State: "pending"}, "alpha,delta")
		if got.Capture != SchemasCaptureStarting || len(c.askedNotIn) != 0 || len(got.NotInSnapshot) != 0 {
			t.Errorf("schemas_edit = %+v", *got)
		}
	})
	t.Run("could not be checked", func(t *testing.T) {
		c := &checkerCtrl{err: errors.New("i/o timeout")}
		if got := run(t, readableschemas.Result{All: true}, c, up, "alpha,delta"); got.CheckError != "i/o timeout" {
			t.Errorf("schemas_edit = %+v", *got)
		}
	})
}
