package doctor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// #3586: a node of a Galera cluster with GTIDs off gets a warning line (never a
// refusal); every other source gets no line at all.
func TestCheckGaleraGTID_3586(t *testing.T) {
	const statusQ = "SHOW GLOBAL STATUS LIKE 'wsrep_cluster_state_uuid'"
	const gtidQ = "SELECT @@GLOBAL.gtid_mode, @@GLOBAL.enforce_gtid_consistency"
	cluster := func(m sqlmock.Sqlmock) {
		m.ExpectQuery(statusQ).WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}).
			AddRow("wsrep_cluster_state_uuid", "7b041555-f28f-11f1-a104-471558c70297"))
	}
	gtid := func(m sqlmock.Sqlmock, mode, consistency string) {
		m.ExpectQuery(gtidQ).WillReturnRows(sqlmock.NewRows([]string{"m", "c"}).AddRow(mode, consistency))
	}
	for name, c := range map[string]struct {
		expect     func(m sqlmock.Sqlmock)
		ok         bool
		status     CheckStatus
		detailFrag string
	}{
		"not a cluster node (no status row)": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery(statusQ).WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}))
		}, false, "", ""},
		"not a cluster node (empty id)": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery(statusQ).WillReturnRows(sqlmock.NewRows([]string{"Variable_name", "Value"}).AddRow("wsrep_cluster_state_uuid", ""))
		}, false, "", ""},
		"the status cannot be read": {func(m sqlmock.Sqlmock) {
			m.ExpectQuery(statusQ).WillReturnError(errors.New("denied"))
		}, false, "", ""},
		"a cluster node with GTIDs on": {func(m sqlmock.Sqlmock) {
			cluster(m)
			gtid(m, "ON", "ON")
		}, true, StatusPass, "gtid_mode=ON"},
		"a cluster node with GTIDs off": {func(m sqlmock.Sqlmock) {
			cluster(m)
			gtid(m, "OFF", "OFF")
		}, true, StatusWarn, "gtid_mode=OFF"},
		"GTIDs on the way": {func(m sqlmock.Sqlmock) {
			cluster(m)
			gtid(m, "ON_PERMISSIVE", "ON")
		}, true, StatusWarn, "stops the MySQL port's fresh mode"},
		"GTIDs on, consistency not enforced": {func(m sqlmock.Sqlmock) {
			cluster(m)
			gtid(m, "ON", "WARN")
		}, true, StatusWarn, "enforce_gtid_consistency=WARN"},
		"no gtid_mode (MariaDB)": {func(m sqlmock.Sqlmock) {
			cluster(m)
			m.ExpectQuery(gtidQ).WillReturnError(errors.New("Unknown system variable 'gtid_mode'"))
		}, false, "", ""},
	} {
		t.Run(name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			c.expect(mock)
			got, ok := checkGaleraGTID(context.Background(), db)
			if ok != c.ok {
				t.Fatalf("ok = %v, want %v (%+v)", ok, c.ok, got)
			}
			if ok && (got.Status != c.status || !strings.Contains(got.Detail, c.detailFrag)) {
				t.Fatalf("got %+v, want status %s with %q", got, c.status, c.detailFrag)
			}
			if ok && got.Status == StatusWarn && got.Remediation == "" {
				t.Fatal("a warning with no remediation")
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
			if ok {
				t.Logf("%s: [%s] %s\n%s", got.Name, got.Status, got.Detail, got.Remediation)
			}
		})
	}
}
