package byos

import (
	"context"
	"errors"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// #3586: which Galera cluster the source is a node of, read when capture
// resolves the source's identity.

const statusQuery = "SHOW GLOBAL STATUS WHERE Variable_name IN"

func TestClusterUUIDFromStatus_3586(t *testing.T) {
	const id = "a1b2c3d4-0000-11ee-8000-000000000001"
	for name, c := range map[string]struct {
		status map[string]string
		want   string
	}{
		"a ready node of the Primary component": {map[string]string{"gtid_mode": "ON", "wsrep_ready": "ON", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": id}, id},
		"values in other cases and with spaces": {map[string]string{"gtid_mode": "on ", "wsrep_ready": " on", "wsrep_cluster_status": "primary ", "wsrep_cluster_state_uuid": " A1B2C3D4-0000-11EE-8000-000000000001 "}, id},
		"a server without Galera":               {map[string]string{"gtid_mode": "ON"}, ""},
		"not ready":                             {map[string]string{"gtid_mode": "ON", "wsrep_ready": "OFF", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": id}, ""},
		"cut off from the Primary component":    {map[string]string{"gtid_mode": "ON", "wsrep_ready": "ON", "wsrep_cluster_status": "non-Primary", "wsrep_cluster_state_uuid": id}, ""},
		"disconnected":                          {map[string]string{"gtid_mode": "ON", "wsrep_ready": "ON", "wsrep_cluster_status": "Disconnected", "wsrep_cluster_state_uuid": id}, ""},
		"no cluster id yet (all zeros)":         {map[string]string{"gtid_mode": "ON", "wsrep_ready": "ON", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": "00000000-0000-0000-0000-000000000000"}, ""},
		"an empty cluster id":                   {map[string]string{"gtid_mode": "ON", "wsrep_ready": "ON", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": ""}, ""},
		"a cluster id that is not a UUID":       {map[string]string{"gtid_mode": "ON", "wsrep_ready": "ON", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": "c1"}, ""},
		"no wsrep_ready":                        {map[string]string{"gtid_mode": "ON", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": id}, ""},
		"GTIDs off (capture follows positions)": {map[string]string{"gtid_mode": "OFF", "wsrep_ready": "ON", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": id}, ""},
		"GTIDs on the way, not on":              {map[string]string{"gtid_mode": "ON_PERMISSIVE", "wsrep_ready": "ON", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": id}, ""},
		"no gtid_mode":                          {map[string]string{"wsrep_ready": "ON", "wsrep_cluster_status": "Primary", "wsrep_cluster_state_uuid": id}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			if got := clusterUUIDFromStatus(c.status); got != c.want {
				t.Fatalf("clusterUUIDFromStatus = %q, want %q", got, c.want)
			}
		})
	}
}

func TestLoadClusterUUID_3586(t *testing.T) {
	const node = "11111111-2222-3333-4444-555555555555"
	const id = "a1b2c3d4-0000-11ee-8000-000000000001"
	galera := func() *sqlmock.Rows {
		return sqlmock.NewRows([]string{"Variable_name", "Value"}).
			AddRow("wsrep_cluster_state_uuid", id).
			AddRow("wsrep_cluster_status", "Primary").
			AddRow("wsrep_ready", "ON")
	}
	for name, c := range map[string]struct {
		expect func(m sqlmock.Sqlmock)
		want   string
	}{
		"a node of a cluster": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SELECT @@server_uuid").WillReturnRows(sqlmock.NewRows([]string{"u", "g"}).AddRow(node, "ON"))
			m.ExpectQuery(statusQuery).WillReturnRows(galera())
		}, id},
		"a node of a cluster with GTIDs off": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SELECT @@server_uuid").WillReturnRows(sqlmock.NewRows([]string{"u", "g"}).AddRow(node, "OFF"))
			m.ExpectQuery(statusQuery).WillReturnRows(galera())
		}, ""},
		"the connection reached another server than the identity's": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SELECT @@server_uuid").WillReturnRows(sqlmock.NewRows([]string{"u", "g"}).AddRow("99999999-2222-3333-4444-555555555555", "ON"))
			m.ExpectQuery(statusQuery).WillReturnRows(galera())
		}, ""},
		"a server without Galera": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SELECT @@server_uuid").WillReturnRows(sqlmock.NewRows([]string{"u", "g"}).AddRow(node, "ON"))
			m.ExpectQuery(statusQuery).WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}))
		}, ""},
		"the status cannot be read": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SELECT @@server_uuid").WillReturnRows(sqlmock.NewRows([]string{"u", "g"}).AddRow(node, "ON"))
			m.ExpectQuery(statusQuery).WillReturnError(errors.New("access denied"))
		}, ""},
		"no server_uuid (MariaDB)": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery("SELECT @@server_uuid").WillReturnError(errors.New("Unknown system variable 'server_uuid'"))
		}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			c.expect(mock)
			if got := LoadClusterUUID(context.Background(), db, node); got != c.want {
				t.Fatalf("LoadClusterUUID = %q, want %q", got, c.want)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
