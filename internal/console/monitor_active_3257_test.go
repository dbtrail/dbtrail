package console

import (
	"strings"
	"testing"
)

// TestMonitorActiveCountsEveryLiveState (#3257): an edit of the source, or a
// delete, is refused while capture is live, and live is not only running
// and starting: a stalled capture and one that lost its position are the
// same running stream, and a failed one that retries starts again with the
// entry it read. Only stopped, and failed with no retry, let them through.
func TestMonitorActiveCountsEveryLiveState(t *testing.T) {
	for _, c := range []struct {
		st   MonitorStatus
		live bool
	}{
		{MonitorStatus{State: "running"}, true},
		{MonitorStatus{State: "pending"}, true},
		{MonitorStatus{State: "stalled"}, true},
		{MonitorStatus{State: "lost_position"}, true},
		{MonitorStatus{State: "failed", Retrying: true}, true},
		{MonitorStatus{State: "failed"}, false},
		{MonitorStatus{State: "stopped"}, false},
	} {
		srv, ctrl := newSupervisorServer(t)
		e, err := srv.cm.reg.Add(ServerEntry{Name: "shop", DSN: "u:p@tcp(idx:3306)/i", SourceDSN: "repl:pw@tcp(db1:3306)/"})
		if err != nil {
			t.Fatal(err)
		}
		ctrl.status = c.st
		if got := srv.monitorActive(e.ID); got != c.live {
			t.Errorf("%+v: monitorActive = %v, want %v", c.st, got, c.live)
		}
		rec, body := doServersReq(t, srv, "PATCH", "/api/servers/"+e.ID, `{"source_host":"db2"}`)
		if c.live && (rec.Code != 409 || !strings.Contains(string(body), "being monitored")) {
			t.Errorf("%+v: an edit of the source answered %d %s, want 409", c.st, rec.Code, body)
		}
		if !c.live && rec.Code != 200 {
			t.Errorf("%+v: an edit of the source answered %d %s, want 200", c.st, rec.Code, body)
		}
		rec, body = doServersReq(t, srv, "PATCH", "/api/servers/"+e.ID, `{"ssl_mode":"required"}`)
		if c.live && rec.Code != 409 {
			t.Errorf("%+v: an edit of the source's TLS answered %d %s, want 409", c.st, rec.Code, body)
		}
		rec, body = doServersReq(t, srv, "DELETE", "/api/servers/"+e.ID, "")
		if c.live && rec.Code != 409 {
			t.Errorf("%+v: a delete answered %d %s, want 409", c.st, rec.Code, body)
		}
		if !c.live && rec.Code != 204 {
			t.Errorf("%+v: a delete answered %d %s, want 204", c.st, rec.Code, body)
		}
	}
}
