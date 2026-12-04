package console

import (
	"context"
	"fmt"
	"strings"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/readableschemas"
)

// ReadableSchemasFinder asks a MySQL or MariaDB source, as the entry's
// capture user, which databases that user can read. A server added with no
// databases named records and copies those (decision of 2026-12-04), so a
// copy never runs into a database its user cannot read. Optional on a
// MonitorController and checked with a type assertion: a controller without
// it leaves the schemas as typed, as before.
type ReadableSchemasFinder interface {
	ReadableSchemas(ctx context.Context, e ServerEntry) (readableschemas.Result, error)
}

// ReadableSchemasCheckName is the startup check a server added with no
// databases named fails when its user can read none, or when which ones it
// can read could not be asked.
const ReadableSchemasCheckName = "Readable databases"

// readablePick is what asking the source decided for a new entry.
type readablePick struct {
	// asked: the entry named no databases, is a MySQL or MariaDB, and the
	// source was asked. Nothing else here means anything without it.
	asked bool
	res   readableschemas.Result
	err   error
}

// pickReadableSchemas fills a new entry's schemas with the databases its
// capture user can read, when it names none (the server add, Connect screen,
// CHANGE REPLICATION SOURCE TO and new-server form paths all come here). A
// user that reads every database (SELECT on *.*) leaves them empty: every
// database, those made later included, as before. Any other user gets the
// list, so a database made later is recorded only once it is named (server
// edit --schemas, or Schemas on the server's page). The entry is not changed
// when the source cannot be asked or the user reads nothing: the pick says
// so, and the caller refuses to save.
func (s *Server) pickReadableSchemas(ctx context.Context, e *ServerEntry) readablePick {
	if strings.TrimSpace(e.Schemas) != "" || e.SourceDSN == "" || !mysqlFamily(e.SourceFlavor()) {
		return readablePick{}
	}
	f, ok := s.monitorCtrl.(ReadableSchemasFinder)
	if !ok {
		return readablePick{}
	}
	res, err := f.ReadableSchemas(ctx, *e)
	p := readablePick{asked: true, res: res, err: err}
	// res.All never comes with a list (readableschemas.Result).
	if err == nil && len(res.Schemas) > 0 {
		e.Schemas = strings.Join(res.Schemas, ",")
	}
	return p
}

// listed is the databases the pick put in the entry's schemas; nil when it
// put none (the user reads every database, or the source was not asked).
func (p readablePick) listed() []string {
	if !p.asked || p.err != nil {
		return nil
	}
	return p.res.Schemas
}

// unlisted is the databases the user reads that the list could not hold,
// when the pick made a list.
func (p readablePick) unlisted() []string {
	if p.listed() == nil {
		return nil
	}
	return p.res.Unlisted
}

// refusal is why the entry must not be saved: the source could not be asked,
// or its user reads no database. Empty when it may.
func (p readablePick) refusal(user string) (detail, remediation string) {
	switch {
	case !p.asked:
		return "", ""
	case p.err != nil:
		return "cannot tell which databases " + user + " can read: " + p.err.Error(),
			"Name the databases to record (--schemas, or Schemas in the web interface), or fix what the error says and try again."
	case p.res.All || len(p.res.Schemas) > 0:
		return "", ""
	}
	detail = user + " can read no database"
	if len(p.res.Unreadable) > 0 {
		detail += "; it has other privileges on " + strings.Join(p.res.Unreadable, ", ") + ", not SELECT on the whole database"
	}
	if len(p.res.Unlisted) > 0 {
		detail += "; it reads " + quotedNames(p.res.Unlisted) + ", a name a comma-separated list of databases cannot hold (a comma, or a space at an end)"
	}
	remediation = "Let it read the databases to record, on your MySQL:\n\n" +
		"  GRANT SELECT, SHOW VIEW ON `<database>`.* TO " + user + ";\n\n" +
		"SELECT on single tables is not enough: DBTrail records and copies whole databases."
	if len(p.res.Unreadable) > 0 {
		remediation += "\nTo record one it reads only in part anyway, name it: --schemas, or Schemas in the web interface."
	}
	if p.res.Role {
		remediation += "\nGranted through a role? Make it active on login: SET DEFAULT ROLE ALL TO " + user + ";"
	}
	return detail, remediation
}

// readableFailure is the failed check a refused pick adds to report, which
// keeps the entry from being saved. Not added for a source that could not be
// asked when the checks failed already: the connection check says why.
func (p readablePick) readableFailure(report *DoctorReport, user string) {
	detail, fix := p.refusal(user)
	if detail == "" || report == nil || (p.err != nil && report.Failed > 0) {
		return
	}
	report.Checks = append(report.Checks, DoctorCheck{
		Name: ReadableSchemasCheckName, Status: "fail", Detail: detail, Remediation: fix, Light: "permissions",
	})
	report.Failed++
}

// sourceAccount is the capture user of a MySQL DSN, as GRANT names it.
func sourceAccount(dsn string) string {
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || cfg.User == "" {
		return "the capture user"
	}
	return "'" + strings.ReplaceAll(cfg.User, "'", "''") + "'@'<host>'"
}

func quotedNames(names []string) string {
	q := make([]string, len(names))
	for i, n := range names {
		q[i] = fmt.Sprintf("%q", n)
	}
	return strings.Join(q, ", ")
}
