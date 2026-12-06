package doctor

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
)

// #3528: when SELECT VERSION() fails on a connection that opened, the fix
// never asks for SELECT on every database. The connection was already pinged,
// so it logged in, and SELECT VERSION() needs no privilege: SELECT on *.* would
// fix nothing and also let the account read the mysql schema.
func TestSourceConnectionRemedyAsksForNoGlobalSelect(t *testing.T) {
	db, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	mock.ExpectQuery("SELECT VERSION").WillReturnError(errors.New("invalid connection"))
	res, version := checkSourceConnection(context.Background(), db)
	t.Logf("%s: %s\n%s", res.Name, res.Detail, res.Remediation)
	if res.Status != StatusFail || version != "" {
		t.Fatalf("status %s, version %q", res.Status, version)
	}
	if strings.Contains(res.Remediation, "*.*") || strings.Contains(strings.ToUpper(res.Remediation), "SELECT ON") {
		t.Errorf("the fix asks for a grant on every database:\n%s", res.Remediation)
	}
	if !strings.Contains(res.Remediation, "retry") {
		t.Errorf("the fix lost its advice:\n%s", res.Remediation)
	}
}
