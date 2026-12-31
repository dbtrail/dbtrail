//go:build integration

package console

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// On a port, each server of a group is read with its own newest captured
// changes over its own snapshot; a server that has none to lay is read from
// its snapshot, and the note says of each how far it reaches. Off the ports
// the snapshots alone answer.
func TestIntegrationSQLGroupReadsTheNewestChanges_3925(t *testing.T) {
	t.Setenv("BINTRAIL_SQL_TAILS", "on")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	r, _ := newTailRig(t)
	s := r.s
	s.sqlRunner = sandboxRunner{sqlsandbox.New(sqlsandbox.Config{Exe: exe, Args: []string{}, Limits: sqlsandbox.Limits{Timeout: 60 * time.Second}})}
	s.sqlLimits = resolveSQLLimits(sqlsandbox.Limits{})
	s.tailCapturesHook = func(string) (func(string, string) bool, bool) { return nil, true }
	r.b.baselineConfigured = true
	tbl := r.table(nil) // one row: 1=new
	r.change(tbl.Table, event.EventUpdate, "1", "paid", "binlog.000008", 100, time.Now().UTC().Add(-time.Hour))
	r.change(tbl.Table, event.EventInsert, "2", "two", "binlog.000008", 200, time.Now().UTC().Add(-time.Hour))

	reg := loadReg(t, filepath.Join(t.TempDir(), "servers.yaml"))
	s.cm.reg = reg
	var ids []string
	for _, n := range []string{"East", "West"} {
		e, err := reg.Add(ServerEntry{Name: n, DSN: "u:p@tcp(" + n + ":3306)/db"})
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, e.ID)
	}
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS(r.root)); err != nil {
		t.Fatal(err)
	}
	if s.cm.bundles == nil {
		s.cm.bundles = map[string]*bundle{}
	}
	s.cm.bundles[ids[0]] = r.b
	s.cm.bundles[ids[1]] = &bundle{serverID: ids[1], baselineSrc: root, baselineConfigured: true}
	g, err := reg.SetGroup("shards", ids)
	if err != nil {
		t.Fatal(err)
	}
	stmt := "SELECT dbtrail_server, id, status FROM shop." + tbl.Table + " ORDER BY 1, 2"
	read := func() (string, string) {
		res, err := (&SQLOnGroup{s: s, name: g.Name}).Run(context.Background(), stmt, "", sqlsandbox.Session{})
		if err != nil {
			t.Fatal(err)
		}
		return fmt.Sprint(res.Rows), res.Note
	}
	read()
	s.tails.mu.Lock()
	k := s.tails.by[ids[0]]
	s.tails.mu.Unlock()
	if k == nil {
		t.Fatal("no keeper for the group's server")
	}
	k.followOnce(context.Background(), time.Minute)
	k.settle()
	k.followOnce(context.Background(), time.Minute)
	rows, note := read()
	if rows != "[[East 1 paid] [East 2 two] [West 1 new]]" {
		t.Errorf("rows = %s", rows)
	}
	if !strings.Contains(note, "East (snapshot of ") || strings.Count(note, "its changes since") != 1 {
		t.Errorf("note = %s", note)
	}
	out, err := groupRun(t, &sqlFixture{s: s}, g, stmt)
	if err != nil || fmt.Sprint(out.Result.Rows) != "[[East 1 new] [West 1 new]]" {
		t.Errorf("off the ports: %v %v", out.Result.Rows, err)
	}
}
