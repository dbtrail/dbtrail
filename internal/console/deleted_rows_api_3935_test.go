package console

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/ext"
)

type stubEraser3935 struct {
	got []EraseDeletedRowsRequest
	err error
}

func (s *stubEraser3935) EraseDeletedRows(_ context.Context, req EraseDeletedRowsRequest) (int64, error) {
	s.got = append(s.got, req)
	return 3, s.err
}

func eraseServer3935(t *testing.T, eraser DeletedRowsEraser) (*Server, string) {
	t.Helper()
	reg, err := LoadRegistry(t.TempDir() + "/console-servers.yaml")
	if err != nil {
		t.Fatal(err)
	}
	srv, err := New(Config{Listen: "127.0.0.1:8090", Token: "t", Registry: reg, MonitorCtrl: &stubMonitorCtrl{}, DeletedRowsEraser: eraser})
	if err != nil {
		t.Fatal(err)
	}
	e := mysqlSnapshotEntry()
	e.BaselineDir, e.BaselineS3 = "/data/shop", "s3://b/shop"
	return srv, "/api/servers/" + addSnapshotEntry(t, srv, e) + "/deleted-rows/erase"
}

func TestEraseDeletedRowsAPI_3935(t *testing.T) {
	eraser := &stubEraser3935{}
	srv, path := eraseServer3935(t, eraser)
	for body, why := range map[string]string{
		`{"table":"orders","keys":["1"],"dry_run":false}`:       "with its schema",
		`{"table":"shop.../../x","keys":["1"],"dry_run":false}`: "with its schema",
		`{"table":"shop.orders","keys":["1"]}`:                  "dry_run",
		`{"table":"shop.orders","key":"1","dry_run":false}`:     "",
		`{"table":"_x/..","keys":["1"],"dry_run":false}`:        "with its schema",
	} {
		if w := postJSON(t, srv, path, "t", body); w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), why) {
			t.Errorf("%s: %d %s", body, w.Code, w.Body.String())
		}
	}
	if len(eraser.got) != 0 {
		t.Fatalf("a bad request reached the eraser: %+v", eraser.got)
	}
	w := postJSON(t, srv, path, "t", `{"table":"shop.orders","match":{"customer_id":"7"},"dry_run":true}`)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"rows":3`) || !strings.Contains(w.Body.String(), `"erased":false`) {
		t.Fatalf("count: %d %s", w.Code, w.Body.String())
	}
	got := eraser.got[0]
	if !got.DryRun || got.Schema != "shop" || got.Table != "orders" || got.Match["customer_id"] != "7" || got.BaselineDir != "/data/shop" || got.BaselineS3 != "s3://b/shop" {
		t.Fatalf("request: %+v", got)
	}
	eraser.err = &EraseRefusal{"no such column"}
	if w := postJSON(t, srv, path, "t", `{"table":"shop.orders","keys":["7"],"dry_run":false}`); w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("refused: %d %s", w.Code, w.Body.String())
	}
	eraser.err = errors.New("disk")
	if w := postJSON(t, srv, path, "t", `{"table":"shop.orders","keys":["7"],"dry_run":false}`); w.Code != http.StatusInternalServerError {
		t.Fatalf("failed: %d %s", w.Code, w.Body.String())
	}
	reader, _, err := srv.sessions.IssueWithPolicy("ana@example.com", &ext.AccessPolicy{Permissions: []ext.Permission{ext.PermServersRead, ext.PermBaselineCreate}})
	if err != nil {
		t.Fatal(err)
	}
	if w := postJSON(t, srv, path, reader, `{"table":"shop.orders","keys":["7"],"dry_run":false}`); w.Code != http.StatusForbidden {
		t.Fatalf("a session that cannot write servers erased rows: %d", w.Code)
	}
	none, path := eraseServer3935(t, nil)
	if w := postJSON(t, none, path, "t", `{"table":"shop.orders","keys":["7"],"dry_run":false}`); w.Code != http.StatusForbidden {
		t.Fatalf("a process that keeps no rows: %d %s", w.Code, w.Body.String())
	}
}
