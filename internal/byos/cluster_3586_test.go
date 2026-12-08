package byos

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// #3586: which Galera cluster the source is a node of, and whether capture
// can go on reading it where it stopped, read when capture resolves the
// source's identity.

const statusQuery = "SHOW GLOBAL STATUS WHERE Variable_name IN"

const clusterID = "a1b2c3d4-0000-11ee-8000-000000000001"

// node is a ready node of the Primary component with GTIDs on; edit changes it.
func node(edit map[string]string) map[string]string {
	s := map[string]string{"gtid_mode": "ON", "wsrep_ready": "ON", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": clusterID}
	for k, v := range edit {
		if v == "-" {
			delete(s, k)
		} else {
			s[k] = v
		}
	}
	return s
}

func TestClusterCheckFrom_membership_3586(t *testing.T) {
	gtid := captureCheckpoint{mode: "gtid", gtidSet: clusterID + ":1-39"}
	for name, c := range map[string]struct {
		status  map[string]string
		want    string
		offHint string // a word the Off reason must hold ("" = no reason)
	}{
		"a ready node of the Primary component": {node(map[string]string{"gtid_subset": "1"}), clusterID, ""},
		"values in other cases and with spaces": {node(map[string]string{"gtid_subset": "1", "gtid_mode": "on ", "wsrep_ready": " on", "wsrep_cluster_status": "primary ", "wsrep_cluster_state_uuid": " A1B2C3D4-0000-11EE-8000-000000000001 "}), clusterID, ""},
		"a server without Galera":               {map[string]string{"gtid_mode": "ON"}, "", ""},
		"a server without Galera, GTIDs off":    {map[string]string{"gtid_mode": "OFF"}, "", ""},
		"not ready":                             {node(map[string]string{"wsrep_ready": "OFF"}), "", "not ready"},
		"cut off from the Primary component":    {node(map[string]string{"wsrep_cluster_status": "non-Primary"}), "", "Primary"},
		"disconnected":                          {node(map[string]string{"wsrep_cluster_status": "Disconnected"}), "", "Primary"},
		"no wsrep_ready":                        {node(map[string]string{"wsrep_ready": "-"}), "", "not ready"},
		"no cluster id yet (all zeros)":         {node(map[string]string{"wsrep_cluster_state_uuid": "00000000-0000-0000-0000-000000000000"}), "", ""},
		"an empty cluster id":                   {node(map[string]string{"wsrep_cluster_state_uuid": ""}), "", ""},
		"a cluster id that is not a UUID":       {node(map[string]string{"wsrep_cluster_state_uuid": "c1"}), "", ""},
		"GTIDs off":                             {node(map[string]string{"gtid_mode": "OFF"}), "", "gtid_mode=ON"},
		"GTIDs on the way, not on":              {node(map[string]string{"gtid_mode": "ON_PERMISSIVE"}), "", "gtid_mode=ON"},
		"no gtid_mode":                          {node(map[string]string{"gtid_mode": "-"}), "", "gtid_mode=ON"},
	} {
		t.Run(name, func(t *testing.T) {
			got := clusterCheckFrom(c.status, gtid)
			if got.UUID != c.want {
				t.Fatalf("UUID = %q, want %q", got.UUID, c.want)
			}
			if (c.offHint == "") != (got.Off == "") || !strings.Contains(got.Off, c.offHint) {
				t.Fatalf("Off = %q, want one holding %q", got.Off, c.offHint)
			}
		})
	}
}

// Capture continues on a node only in GTID mode and when the node holds every
// transaction capture already recorded. The QA shape: a cluster bootstrapped
// again from a node that was behind keeps its id, and its new transactions
// reuse the numbers of the lost ones, so its @@gtid_executed (1-34) lacks part
// of capture's set (1-39).
func TestClusterCheckFrom_continues_3586(t *testing.T) {
	for name, c := range map[string]struct {
		subset    string
		saved     captureCheckpoint
		continues bool
		offHint   string
	}{
		"GTID mode, the node holds capture's set":         {"1", captureCheckpoint{"gtid", clusterID + ":1-39"}, true, ""},
		"the node lacks part of capture's set":            {"0", captureCheckpoint{"gtid", clusterID + ":1-39"}, false, "does not hold every transaction"},
		"containment could not be read":                   {"error: bad set", captureCheckpoint{"gtid", "x"}, false, "could not be read"},
		"containment not asked":                           {"", captureCheckpoint{"gtid", clusterID + ":1-39"}, false, "could not be read"},
		"capture follows positions":                       {"1", captureCheckpoint{"position", ""}, false, "positions"},
		"capture follows positions though a set is saved": {"1", captureCheckpoint{"position", clusterID + ":1-39"}, false, "positions"},
		"no checkpoint yet":                               {"", captureCheckpoint{}, false, ""},
		"GTID mode with nothing recorded":                 {"", captureCheckpoint{"gtid", "  "}, false, ""},
	} {
		t.Run(name, func(t *testing.T) {
			st := node(nil)
			if c.subset != "" {
				st["gtid_subset"] = c.subset
			}
			got := clusterCheckFrom(st, c.saved)
			if got.UUID != clusterID {
				t.Fatalf("UUID = %q: membership does not depend on capture", got.UUID)
			}
			if got.Continues != c.continues {
				t.Fatalf("Continues = %v, want %v", got.Continues, c.continues)
			}
			if (c.offHint == "") != (got.Off == "") || !strings.Contains(got.Off, c.offHint) {
				t.Fatalf("Off = %q, want one holding %q", got.Off, c.offHint)
			}
		})
	}
}

func TestLoadClusterCheck_3586(t *testing.T) {
	const uuid = "11111111-2222-3333-4444-555555555555"
	saved := captureCheckpoint{mode: "gtid", gtidSet: clusterID + ":1-39"}
	galera := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"Variable_name", "Value"}).
			AddRow("wsrep_cluster_state_uuid", clusterID).
			AddRow("wsrep_cluster_status", "Primary").
			AddRow("wsrep_ready", "ON")
	}
	ident := func(m sqlmock.Sqlmock, u, mode string) {
		m.ExpectQuery("SELECT @@server_uuid").WillReturnRows(sqlmock.NewRows([]string{"u", "g"}).AddRow(u, mode))
	}
	subset := func(m sqlmock.Sqlmock, v int) {
		m.ExpectQuery(`SELECT GTID_SUBSET\(\?, @@GLOBAL.gtid_executed\)`).WithArgs(saved.gtidSet).
			WillReturnRows(sqlmock.NewRows([]string{"s"}).AddRow(v))
	}
	for name, c := range map[string]struct {
		saved     captureCheckpoint
		expect    func(m sqlmock.Sqlmock)
		want      string
		continues bool
	}{
		"a node that holds capture's set": {saved, func(m sqlmock.Sqlmock) {
			ident(m, uuid, "ON")
			m.ExpectQuery(statusQuery).WillReturnRows(galera())
			subset(m, 1)
		}, clusterID, true},
		"a node bootstrapped again from one that was behind": {saved, func(m sqlmock.Sqlmock) {
			ident(m, uuid, "ON")
			m.ExpectQuery(statusQuery).WillReturnRows(galera())
			subset(m, 0)
		}, clusterID, false},
		"no checkpoint: containment not asked": {captureCheckpoint{}, func(m sqlmock.Sqlmock) {
			ident(m, uuid, "ON")
			m.ExpectQuery(statusQuery).WillReturnRows(galera())
		}, clusterID, false},
		"a node of a cluster with GTIDs off": {saved, func(m sqlmock.Sqlmock) {
			ident(m, uuid, "OFF")
			m.ExpectQuery(statusQuery).WillReturnRows(galera())
			subset(m, 1)
		}, "", false},
		"the connection reached another server than the identity's": {saved, func(m sqlmock.Sqlmock) {
			ident(m, "99999999-2222-3333-4444-555555555555", "ON")
			m.ExpectQuery(statusQuery).WillReturnRows(galera())
			subset(m, 1)
		}, "", false},
		"a server without Galera: containment not asked": {saved, func(m sqlmock.Sqlmock) {
			ident(m, uuid, "ON")
			m.ExpectQuery(statusQuery).WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}))
		}, "", false},
		"the status cannot be read": {saved, func(m sqlmock.Sqlmock) {
			ident(m, uuid, "ON")
			m.ExpectQuery(statusQuery).WillReturnError(errors.New("access denied"))
		}, "", false},
		"no server_uuid (MariaDB)": {saved, func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SELECT @@server_uuid").WillReturnError(errors.New("Unknown system variable 'server_uuid'"))
		}, "", false},
	} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			c.expect(mock)
			got := LoadClusterCheck(context.Background(), db, uuid, c.saved)
			if got.UUID != c.want || got.Continues != c.continues {
				t.Fatalf("LoadClusterCheck = %+v, want UUID %q, Continues %v", got, c.want, c.continues)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestLoadCaptureCheckpoint_3586(t *testing.T) {
	const q = "SELECT COALESCE\\(mode, ''\\), COALESCE\\(gtid_set, ''\\) FROM stream_state WHERE id = 1"
	for name, c := range map[string]struct {
		expect func(m sqlmock.Sqlmock)
		want   captureCheckpoint
	}{
		"a GTID checkpoint": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery(q).WillReturnRows(sqlmock.NewRows([]string{"m", "g"}).AddRow("gtid", clusterID+":1-39"))
		}, captureCheckpoint{"gtid", clusterID + ":1-39"}},
		"a position checkpoint": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery(q).WillReturnRows(sqlmock.NewRows([]string{"m", "g"}).AddRow("position", ""))
		}, captureCheckpoint{"position", ""}},
		"no checkpoint": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery(q).WillReturnRows(sqlmock.NewRows([]string{"m", "g"}))
		}, captureCheckpoint{}},
		"the index cannot say": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery(q).WillReturnError(errors.New("table stream_state does not exist"))
		}, captureCheckpoint{}},
	} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			c.expect(mock)
			if got := loadCaptureCheckpoint(context.Background(), db); got != c.want {
				t.Fatalf("loadCaptureCheckpoint = %+v, want %+v", got, c.want)
			}
		})
	}
}
