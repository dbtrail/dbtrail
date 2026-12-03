package console

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

// estimatingCtrl is a stubBaselineCtrl that also sizes a full read.
type estimatingCtrl struct {
	stubBaselineCtrl
	got  ReadEstimate
	err  error
	asks []BaselineRequest
}

func (c *estimatingCtrl) ReadEstimate(_ context.Context, req BaselineRequest) (ReadEstimate, error) {
	c.asks = append(c.asks, req)
	return c.got, c.err
}

func estimateServer(t *testing.T, ctrl BaselineController) *Server {
	t.Helper()
	reg, err := LoadRegistry(t.TempDir() + "/console-servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg := Config{Listen: "127.0.0.1:8090", Token: "t", Registry: reg, MonitorCtrl: &stubMonitorCtrl{}}
	if ctrl != nil {
		cfg.BaselineCtrl = ctrl
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return srv
}

// GET /api/servers/{id}/baseline/estimate (#3442): the size server add says
// before the first snapshot.
func TestBaselineEstimateRoute(t *testing.T) {
	t.Run("sized, for the server's own read", func(t *testing.T) {
		ctrl := &estimatingCtrl{got: ReadEstimate{Tables: 167, Bytes: 180 << 30, Unsized: 2}}
		srv := estimateServer(t, ctrl)
		id := addBaselineEntry(t, srv, "u:"+baselineSecretPW+"@tcp(127.0.0.1:3306)/", "", "/srv/snaps", "shop,crm")
		rec, body := doServersReq(t, srv, "GET", "/api/servers/"+id+"/baseline/estimate", "")
		if rec.Code != 200 {
			t.Fatalf("code=%d body=%s", rec.Code, body)
		}
		var got struct {
			Estimate ReadEstimate `json:"estimate"`
		}
		if err := json.Unmarshal(body, &got); err != nil {
			t.Fatal(err)
		}
		if got.Estimate != ctrl.got {
			t.Errorf("estimate = %+v, want %+v", got.Estimate, ctrl.got)
		}
		if len(ctrl.asks) != 1 || strings.Join(ctrl.asks[0].Schemas, ",") != "shop,crm" || ctrl.asks[0].ServerID != id {
			t.Errorf("asked %+v: want one question for the server's own schemas", ctrl.asks)
		}
		if strings.Contains(string(body), baselineSecretPW) {
			t.Errorf("the source password in the answer: %s", body)
		}
		if len(ctrl.triggered) != 0 {
			t.Error("sizing a read started one")
		}
	})
	t.Run("a source that cannot be sized", func(t *testing.T) {
		ctrl := &estimatingCtrl{err: errors.New("i/o timeout")}
		srv := estimateServer(t, ctrl)
		id := addBaselineEntry(t, srv, "u:p@tcp(127.0.0.1:3306)/", "", "/srv/snaps", "")
		rec, body := doServersReq(t, srv, "GET", "/api/servers/"+id+"/baseline/estimate", "")
		if rec.Code != 502 || !strings.Contains(string(body), "i/o timeout") {
			t.Fatalf("code=%d body=%s", rec.Code, body)
		}
	})
	t.Run("snapshots not enabled", func(t *testing.T) {
		srv := estimateServer(t, nil)
		id := addBaselineEntry(t, srv, "u:p@tcp(127.0.0.1:3306)/", "", "/srv/snaps", "")
		if rec, _ := doServersReq(t, srv, "GET", "/api/servers/"+id+"/baseline/estimate", ""); rec.Code != 404 {
			t.Fatalf("code=%d, want 404", rec.Code)
		}
	})
	t.Run("a controller that does not size", func(t *testing.T) {
		srv := estimateServer(t, &stubBaselineCtrl{})
		id := addBaselineEntry(t, srv, "u:p@tcp(127.0.0.1:3306)/", "", "/srv/snaps", "")
		if rec, _ := doServersReq(t, srv, "GET", "/api/servers/"+id+"/baseline/estimate", ""); rec.Code != 404 {
			t.Fatalf("code=%d, want 404", rec.Code)
		}
	})
	t.Run("a server with no source", func(t *testing.T) {
		ctrl := &estimatingCtrl{}
		srv := estimateServer(t, ctrl)
		id := addBaselineEntry(t, srv, "", "", "/srv/snaps", "")
		if rec, _ := doServersReq(t, srv, "GET", "/api/servers/"+id+"/baseline/estimate", ""); rec.Code != 400 || len(ctrl.asks) != 0 {
			t.Fatalf("code=%d asks=%d, want 400 and no question", rec.Code, len(ctrl.asks))
		}
	})
	t.Run("an unknown server", func(t *testing.T) {
		srv := estimateServer(t, &estimatingCtrl{})
		if rec, _ := doServersReq(t, srv, "GET", "/api/servers/nope/baseline/estimate", ""); rec.Code != 404 {
			t.Fatalf("code=%d, want 404", rec.Code)
		}
	})
}

// The progress travels in the status answer the page and the commands poll.
func TestBaselineStatusCarriesProgress(t *testing.T) {
	srv, ctrl := newBaselineTriggerServer(t)
	id := addBaselineEntry(t, srv, "u:p@tcp(127.0.0.1:3306)/", "", "/srv/snaps", "")
	ctrl.status = BaselineStatus{State: "running", Progress: &ReadProgress{Step: ReadStepCopy, Tables: 3, TablesDone: 1, Line: "1 of 3 tables"}}
	rec, body := doServersReq(t, srv, "GET", "/api/servers/"+id+"/baseline", "")
	if rec.Code != 200 || !strings.Contains(string(body), `"progress":{"step":"copy","tables":3,"tables_done":1,"bytes_done":0,"line":"1 of 3 tables"}`) {
		t.Fatalf("code=%d body=%s", rec.Code, body)
	}
}
