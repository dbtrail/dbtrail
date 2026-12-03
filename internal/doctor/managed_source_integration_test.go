//go:build integration

package doctor

import (
	"context"
	"net"
	"strings"
	"testing"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// Build on a source whose host name is an RDS endpoint (dialed to the test
// MySQL): the binary log settings print a fix that exists there. The same
// server under its own address keeps the fix it had.
func TestIntegrationBuildBinlogFixOnRDS(t *testing.T) {
	testutil.SkipIfNoMySQL(t)
	cfg, err := mysql.ParseDSN(testutil.BaseDSN() + "/")
	if err != nil {
		t.Fatal(err)
	}
	addr := cfg.Addr
	mysql.RegisterDialContext("rdstest", func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	})
	cfg.Params = map[string]string{"binlog_format": "'MIXED'"}
	fix := func() string {
		r := Build(t.Context(), cfg.FormatDSN(), "", "", 0, ForUnsavedServer())
		for _, c := range r.Checks {
			if c.Name == "binlog_format=ROW" && c.Status == StatusFail {
				return c.Remediation
			}
		}
		t.Fatalf("binlog_format did not fail: %+v", r.Checks)
		return ""
	}
	if got := fix(); !strings.Contains(got, "my.cnf") {
		t.Errorf("a server that is not RDS: %s", got)
	}
	cfg.Net, cfg.Addr = "rdstest", "db1.abc123xyz.us-west-2.rds.amazonaws.com:3306"
	if got := fix(); strings.Contains(got, "my.cnf") || !strings.Contains(got, "DB parameter group") {
		t.Errorf("RDS: %s", got)
	}
}
