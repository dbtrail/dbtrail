//go:build integration

package pgstreamrun_test

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/pgstreamrun"
)

// A wrong password against a real PostgreSQL, as the console asks it.
func TestBuildPGReport_WrongPassword(t *testing.T) {
	dsn := os.Getenv("BINTRAIL_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("BINTRAIL_TEST_PG_DSN not set")
	}
	u, err := url.Parse(dsn)
	if err != nil || u.User == nil {
		t.Skipf("not a URL with a user: %v", err)
	}
	user := u.User.Username()
	u.User = url.UserPassword(user, "not-the-password")
	r := pgstreamrun.BuildPGReport(context.Background(), pgstreamrun.PGDoctorConfig{QueryDSN: u.String(), Typed: true})
	c := r.Checks[0]
	if c.Status != "fail" {
		t.Skip("this PostgreSQL takes any password")
	}
	t.Logf("%s\n%s", c.Detail, c.Remediation)
	if !strings.Contains(c.Remediation, `ALTER ROLE "`+user+`" WITH PASSWORD`) {
		t.Errorf("remediation = %q", c.Remediation)
	}
}
