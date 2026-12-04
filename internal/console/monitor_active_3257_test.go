package console

import (
	"strings"
	"testing"
)

// TestSourceEditAndDeleteByCaptureState (#3257): the web interface's refusal
// of a source edit or a delete is for a capture that runs or starts, as
// before. A capture that failed and will retry, is stalled or lost its
// position is edited and deleted as before too: the web interface shows Start
// for a failed one, and its Save must keep working. The MySQL port's CHANGE
// treats those states as running on its own side (consoleapp).
func TestSourceEditAndDeleteByCaptureState(t *testing.T) {
	for _, c := range []struct {
		st      MonitorStatus
		refused bool
	}{
		{MonitorStatus{State: "running"}, true},
		{MonitorStatus{State: "pending"}, true},
		{MonitorStatus{State: "failed", Retrying: true}, false},
		{MonitorStatus{State: "failed"}, false},
		{MonitorStatus{State: "stalled"}, false},
		{MonitorStatus{State: "lost_position"}, false},
		{MonitorStatus{State: "stopped"}, false},
	} {
		srv, ctrl := newSupervisorServer(t)
		e, err := srv.cm.reg.Add(ServerEntry{Name: "shop", DSN: "u:p@tcp(idx:3306)/i", SourceDSN: "repl:pw@tcp(db1:3306)/"})
		if err != nil {
			t.Fatal(err)
		}
		ctrl.status = c.st
		for _, m := range []string{"PATCH", "PUT"} {
			body := `{"source_host":"db2"}`
			if m == "PUT" {
				body = `{"name":"shop","dsn":"u:p@tcp(idx:3306)/i","source_host":"db3","schemas":""}`
			}
			rec, out := doServersReq(t, srv, m, "/api/servers/"+e.ID, body)
			if c.refused && (rec.Code != 409 || !strings.Contains(string(out), "being monitored")) {
				t.Errorf("%+v: %s of the source answered %d %s, want 409", c.st, m, rec.Code, out)
			}
			if !c.refused && rec.Code != 200 {
				t.Errorf("%+v: %s of the source answered %d %s, want 200", c.st, m, rec.Code, out)
			}
		}
		rec, out := doServersReq(t, srv, "DELETE", "/api/servers/"+e.ID, "")
		if c.refused && rec.Code != 409 {
			t.Errorf("%+v: a delete answered %d %s, want 409", c.st, rec.Code, out)
		}
		if !c.refused && rec.Code != 204 {
			t.Errorf("%+v: a delete answered %d %s, want 204", c.st, rec.Code, out)
		}
	}
}
