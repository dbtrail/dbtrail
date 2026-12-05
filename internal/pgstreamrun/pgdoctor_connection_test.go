package pgstreamrun

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// What a failed connection asks to be checked: what the caller was given, by
// what the source answered.
func TestPGConnectionRemediation(t *testing.T) {
	const old = "Check --query-dsn (or BINTRAIL_PG_QUERY_DSN) is reachable and the credentials are valid."
	dsn := func(user string) string { return "postgres://" + user + ":S3cret-Pass@db.example.com:5432/shop" }
	badPassword := fmt.Errorf("failed to connect: %w", &pgconn.PgError{Code: "28P01", Message: "password authentication failed"})
	for name, c := range map[string]struct {
		cfg  PGDoctorConfig
		err  error
		want []string
		not  []string
	}{
		"bintrail-pg, a bad password":    {PGDoctorConfig{QueryDSN: dsn("dbtrail")}, badPassword, []string{old}, nil},
		"bintrail-pg, no answer":         {PGDoctorConfig{QueryDSN: dsn("dbtrail")}, errors.New("connection refused"), []string{old}, nil},
		"a bad password":                 {PGDoctorConfig{QueryDSN: dsn("dbtrail"), Typed: true}, badPassword, []string{"The password is not that user's, or the user does not exist", "\n  ALTER ROLE \"dbtrail\" WITH PASSWORD '<the new password>';\n", "master user"}, nil},
		"a user with capitals":           {PGDoctorConfig{QueryDSN: dsn("App%20User"), Typed: true}, badPassword, []string{`ALTER ROLE "App User" WITH`}, nil},
		"a user with a quote":            {PGDoctorConfig{QueryDSN: dsn("a%22b"), Typed: true}, badPassword, []string{`ALTER ROLE "a""b" WITH`}, nil},
		"a user with a line break":       {PGDoctorConfig{QueryDSN: dsn("a%0Ab"), Typed: true}, badPassword, []string{"ALTER ROLE <user> WITH"}, []string{"a\nb"}},
		"a DSN that cannot be read":      {PGDoctorConfig{QueryDSN: "postgres://%zz", Typed: true}, badPassword, []string{"ALTER ROLE <user> WITH"}, nil},
		"no answer":                      {PGDoctorConfig{QueryDSN: dsn("dbtrail"), Typed: true}, errors.New("dial tcp: connection refused"), []string{"the host and the port", "security group"}, []string{"ALTER ROLE"}},
		"refused by pg_hba.conf":         {PGDoctorConfig{QueryDSN: dsn("dbtrail"), Typed: true}, &pgconn.PgError{Code: "28000", Message: "no pg_hba.conf entry"}, []string{"the user, the password and the database", "pg_hba.conf"}, []string{"ALTER ROLE"}},
		"a database that does not exist": {PGDoctorConfig{QueryDSN: dsn("dbtrail"), Typed: true}, &pgconn.PgError{Code: "3D000"}, []string{"the database"}, []string{"ALTER ROLE"}},
	} {
		t.Run(name, func(t *testing.T) {
			got := pgConnectionRemediation(c.cfg, c.err)
			t.Log(got)
			for _, w := range c.want {
				if !strings.Contains(got, w) {
					t.Errorf("lacks %q:\n%s", w, got)
				}
			}
			not := append([]string{"S3cret", "MySQL"}, c.not...)
			if c.cfg.Typed {
				not = append(not, "query-dsn", "BINTRAIL_PG_QUERY_DSN")
			}
			for _, w := range not {
				if strings.Contains(got, w) {
					t.Errorf("says %q:\n%s", w, got)
				}
			}
		})
	}
}
