package pgstreamrun

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// pgConnectionRemediation is what to check after a connection that failed
// with err.
func pgConnectionRemediation(cfg PGDoctorConfig, err error) string {
	if !cfg.Typed {
		return "Check --query-dsn (or BINTRAIL_PG_QUERY_DSN) is reachable and the credentials are valid."
	}
	var pe *pgconn.PgError
	if !errors.As(err, &pe) {
		return "Check the host and the port, and that your PostgreSQL answers there from the machine DBTrail runs on. " +
			"On RDS or Aurora, its security group must allow inbound connections from that machine on the database's port."
	}
	if pe.Code != "28P01" {
		return "Your PostgreSQL answered and refused the connection: check the user, the password and the database, and that its pg_hba.conf lets that user in from the machine DBTrail runs on."
	}
	// PostgreSQL says the same of a wrong password and of a user that does
	// not exist.
	role := "<user>"
	if pc, perr := pgconn.ParseConfig(cfg.QueryDSN); perr == nil && pc.User != "" && !cannotPaste(pc.User) {
		role = pgx.Identifier{pc.User}.Sanitize()
	}
	return "The password is not that user's, or the user does not exist. Check both. To give the user a new password, run on your PostgreSQL, as a superuser (on RDS or Aurora, as the master user):\n\n" +
		"  ALTER ROLE " + role + " WITH PASSWORD '<the new password>';\n\n" +
		"Then use that password here."
}

// sourceOnRDS reports whether the source is on Amazon RDS or Aurora, by the
// setting only they have. A failed query is a no.
func sourceOnRDS(ctx context.Context, conn *pgx.Conn) bool {
	var rds bool
	err := conn.QueryRow(ctx, "SELECT current_setting('rds.logical_replication', true) IS NOT NULL").Scan(&rds)
	return err == nil && rds
}
