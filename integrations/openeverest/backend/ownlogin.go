package main

// Create DBTrail's own login: a button that gives DBTrail an account of its
// own on the database, with only what DBTrail reads, in place of the account
// OpenEverest publishes (which Turn on DBTrail registers, and which can do
// everything).
//
// The password of the account DBTrail uses is never changed. The plugin
// creates a NEW account, named after the instance (ownAccountName), marks it
// as its own (a MySQL account attribute, a PostgreSQL role comment), grants
// it what DBTrail reads, logs in with it to check those grants, and only then
// hands it to DBTrail through POST /api/servers/{id}/source-login with the
// registration token. DBTrail runs its own checks with it and goes back to the
// previous login if the database refuses the new one. On PostgreSQL every
// session of the button, the plan's included, goes to the primary DBTrail
// records from, never through a pgBouncer pooler (ownLoginHost).
//
// Two steps. GET /api/own-login reads, as the account OpenEverest publishes,
// what the button would do and returns it as a plan with a hash. POST
// /api/own-login with that hash does it, after reading everything again under
// a lock: a plan that changed meanwhile (another current login, other
// databases recorded) is refused, and the user reads the new one.
//
// Where the plugin cannot mark an account (MariaDB, MySQL before 8.0.21), or
// the published account cannot create one, the plan is the SQL to run by
// hand, and nothing is created.
//
// Concurrency. One click per instance and plugin pod (turnOns, shared with
// Turn on DBTrail). Across sessions, a lock in the database: on MySQL and
// MariaDB GET_LOCK, taken on the admin session before anything is read for the
// click and released when that session closes, at the end of the click; not on
// an XtraDB Cluster, where it holds on the node the session reached only (the
// chart runs one plugin pod). On PostgreSQL pg_try_advisory_xact_lock, inside
// the transaction that changes the role and released at its commit or
// rollback, with the role read again under it (pgAdmin.exec): DBTrail is told
// after the lock is gone. An answer of DBTrail's that did not arrive leaves
// the change possibly running there, so the instance stays taken for
// ownLoginHold, in this pod's memory only: a second click on it must not
// replace the password DBTrail may be saving.

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

// ownLoginHold is how long an instance stays taken after DBTrail's answer to
// a change of login did not arrive: DBTrail gives the change 60 seconds once
// its checks passed (sourceLoginApplyTimeout).
var ownLoginHold = 75 * time.Second

// ownLoginDeadline bounds one click of the button: the database's part
// (log in, read, create, check, each bounded by ownLoginDBTimeout and
// usually a second or two), then DBTrail's change of login, which DBTrail
// bounds at 60 s and which waits up to about 9 s for the capture to settle.
// ownLoginCoreBudget is what a call to DBTrail is given at least: a busy
// DBTrail is asked again only while one more call fits. The hold above is
// longer than DBTrail's own bound, so a change whose answer was lost has
// ended in DBTrail before another click can begin. Vars for tests.
var (
	ownLoginDeadline   = 100 * time.Second
	ownLoginCoreBudget = 62 * time.Second
	ownLoginBusyPause  = 3 * time.Second
)

// isCode says whether err is a refusal of DBTrail's with code.
func isCode(err error, code string) bool {
	var se *statusError
	return errors.As(err, &se) && se.upstream != 0 && se.code == code
}

// outcomeUnknown marks err, a *statusError, as an answer that cannot say
// what the click left behind: whether the database kept the account, or
// which login DBTrail uses now. The tab keeps such an answer on screen and
// offers no plan to confirm beside it, as it does for an answer that never
// arrived. Every answer of this button that says "is not known", "may" or
// "cannot tell" about its own outcome carries the mark.
func outcomeUnknown(err error) error {
	var se *statusError
	if !errors.As(err, &se) {
		return err
	}
	marked := *se
	marked.unknown = true
	return &marked
}

// The actions of a plan.
const (
	ownCreate  = "create"
	ownRotate  = "rotate"
	ownManual  = "manual"
	ownAlready = "already"
	ownRefused = "refused"
)

// ownLoginPlan is what the button would do. The password is never in it.
type ownLoginPlan struct {
	Action string `json:"action"`
	// Engine is the database's kind as the tab names it.
	Engine string `json:"engine"`
	// Server is DBTrail's server for the database, CurrentUser the account
	// DBTrail connects with now.
	Server      string `json:"server"`
	CurrentUser string `json:"current_user"`
	// Account is the account the button creates; Host, on MySQL and
	// MariaDB, the host part of it.
	Account string `json:"account"`
	Host    string `json:"host,omitempty"`
	// Schemas are the MySQL or MariaDB databases it gets SELECT and SHOW VIEW
	// on; Database, Publication and Tables, on PostgreSQL, the database, the
	// publication, and how many tables of it it gets SELECT on.
	Schemas     []string `json:"schemas,omitempty"`
	Database    string   `json:"database,omitempty"`
	Publication string   `json:"publication,omitempty"`
	Tables      int      `json:"tables,omitempty"`
	// Statements are the SQL the button runs, with the password left out,
	// or, for manual, the SQL to run by hand.
	Statements []string `json:"statements,omitempty"`
	Notes      []string `json:"notes,omitempty"`
	// Reason says why the plan is manual, already or refused; NextStep, for
	// manual, what to do once the SQL ran.
	Reason   string `json:"reason,omitempty"`
	NextStep string `json:"next_step,omitempty"`
	// Hash is what POST /api/own-login is sent back.
	Hash string `json:"hash"`

	family, serverID string
	ref              instanceRef
	published        []pgTable
	grantConnect     bool
	// literalDB: the MySQL server reads _ and % in a GRANT's database name
	// as themselves (partial_revokes on), so mysqlGrantDB leaves them.
	literalDB bool
	// forwards: on PostgreSQL, once DBTrail uses the new login, the plugin
	// lets DBTrail's port forward as it (reports.go). Not for a server with
	// a forwarding account of its own, which the port uses instead.
	forwards bool
}

// ownPlanInput is everything a plan is made from.
type ownPlanInput struct {
	ref    instanceRef
	family string
	// srv is DBTrail's server for the instance, servers all of DBTrail's.
	srv     dbtrailServer
	servers []dbtrailServer
	// publishedUser is the account OpenEverest publishes.
	publishedUser string
	publication   string
	facts         ownFacts
}

// engineName names f's engine for the tab.
func engineName(family string, f ownFacts) string {
	switch {
	case family == familyPostgres:
		return "PostgreSQL"
	case f.engine == "mariadb":
		return "MariaDB"
	}
	return "MySQL"
}

// recordedSchemas are the databases a MySQL or MariaDB server records, read
// as DBTrail and the web interface read its list: comma-separated, trimmed,
// blanks dropped, once each, a line break as a comma. The two schemas nobody
// is granted anything on are left out, as the web interface leaves them out.
// bad names one that cannot be a database name.
func recordedSchemas(list string) (schemas []string, bad string) {
	for part := range strings.FieldsFuncSeq(list, func(r rune) bool { return r == ',' || r == '\n' || r == '\r' }) {
		name := strings.TrimSpace(part)
		switch {
		case name == "", slices.Contains(schemas, name):
			continue
		case strings.EqualFold(name, "information_schema"), strings.EqualFold(name, "performance_schema"):
			continue
		case utf8.RuneCountInString(name) > 64 || !utf8.ValidString(name) || strings.ContainsFunc(name, func(r rune) bool { return r < ' ' || r == 0x7f }):
			return nil, name
		}
		schemas = append(schemas, name)
	}
	return schemas, ""
}

// mysqlSSLRequired are the ssl_mode values DBTrail sends a new login over
// (registrationMaySendLogin in internal/console).
var mysqlSSLRequired = []string{"required", "verify-ca", "verify-identity"}

// buildOwnPlan makes the plan from what was read. It reads nothing itself.
func buildOwnPlan(in ownPlanInput) ownLoginPlan {
	f := in.facts
	p := ownLoginPlan{
		Engine: engineName(in.family, f), Server: in.srv.Name, CurrentUser: in.srv.SourceUser,
		Account: ownAccountName(in.ref.name, in.family),
		family:  in.family, serverID: in.srv.ID, ref: in.ref, literalDB: f.literalDB,
	}
	pg := in.family == familyPostgres
	word := "account"
	if pg {
		word = "role"
		p.Database, p.Publication = f.database, in.publication
	} else {
		p.Host = "%"
	}
	done := func(action, reason string) ownLoginPlan {
		p.Action, p.Reason = action, reason
		p.Hash = planHash(p)
		return p
	}
	if !accountName.MatchString(p.Account) || !ownerMark.MatchString(ownerOf(in.ref)) {
		return done(ownRefused, "the plugin could not make an account name out of this instance's name")
	}
	if pg && in.srv.SourceDatabase != "" && f.database != in.srv.SourceDatabase {
		// Grants and the check would land in a database DBTrail does not
		// connect to.
		return done(ownRefused, fmt.Sprintf("the plugin read the database %q, but DBTrail records %q on this server, so it grants nothing. Read the plan again.", f.database, in.srv.SourceDatabase))
	}
	if strings.TrimSpace(in.srv.SourceUser) == "" {
		return done(ownRefused, "DBTrail's list does not say which account it connects to this database with, so the plugin cannot tell whether it would change the account in use. Upgrade DBTrail.")
	}
	if in.srv.SourceUser == p.Account {
		return done(ownAlready, fmt.Sprintf("DBTrail already connects to this database as %s, the %s this button creates. There is nothing to do.", p.Account, word)+strings.TrimRight(ownStaleRepair(p.Server, p.Account, f.admin, word, pg), "\n"))
	}
	switch {
	case in.srv.ID == "default":
		return done(ownRefused, "this is the server given on DBTrail's command line, whose login is the one given there. Change it where DBTrail is started.")
	case in.srv.RouteIsCapture:
		return done(ownRefused, "DBTrail's port is set to forward statements for this server with a separate account that is the very account DBTrail captures with. "+
			"DBTrail does not change the capture login while that is so: remove or change that forwarding account in DBTrail first.")
	case in.srv.RouteUser != "" && in.srv.RouteUser == p.Account:
		return done(ownRefused, fmt.Sprintf("%s is the account DBTrail's port forwards statements with for this server, which DBTrail keeps apart from the one it captures with.", p.Account))
	case in.publishedUser == p.Account:
		return done(ownRefused, fmt.Sprintf("%s is the account OpenEverest publishes for this database, so it is not one this button may create or change.", p.Account))
	}
	for _, o := range in.servers {
		if o.ID != in.srv.ID && o.SourceUser == p.Account && o.HasSource &&
			normHost(o.SourceHost, "") == normHost(in.srv.SourceHost, "") && o.SourcePort == in.srv.SourcePort {
			return done(ownRefused, fmt.Sprintf("DBTrail's server %s connects to this database as %s already, so this button does not change that %s.", o.Name, p.Account, word))
		}
	}

	if pg {
		switch {
		case !f.pubExists:
			return done(ownRefused, fmt.Sprintf("the publication %s does not exist in the database %s, and the plugin does not create it. "+
				"Create it with the tables to record, then press again.", in.publication, f.database))
		case len(f.published) == 0:
			return done(ownRefused, fmt.Sprintf("the publication %s has no tables, so there is nothing to grant SELECT on. Add the tables to record to it, then press again.", in.publication))
		}
		p.Tables, p.published = len(f.published), f.published
	} else {
		if !slices.Contains(mysqlSSLRequired, strings.ToLower(in.srv.SSLMode)) {
			mode := in.srv.SSLMode
			if mode == "" {
				mode = "preferred, the default"
			}
			return done(ownRefused, fmt.Sprintf("DBTrail does not require TLS to this database (its ssl_mode is %s), so a new password could go to it in plain text. "+
				"Set the server's ssl_mode to required in DBTrail first.", mode))
		}
		schemas, bad := recordedSchemas(in.srv.Schemas)
		if bad != "" {
			return done(ownRefused, fmt.Sprintf("DBTrail's list of databases for this server has %q, which is not a database name the plugin can grant on.", bad))
		}
		if len(schemas) == 0 {
			reason := "DBTrail records every database of this server (it has no list of databases), those created later too. " +
				"An account of its own reads only the databases it is granted, so name them first in DBTrail, then press again"
			if len(f.databases) > 0 {
				return done(ownRefused, reason+". The databases there now: "+strings.Join(f.databases, ", ")+". In the DBTrail pod:"+
					strings.TrimRight(commandLine(serverEdit(in.srv.Name, "--schemas="+shellWord(strings.Join(f.databases, ",")))), "\n"))
			}
			return done(ownRefused, reason+".")
		}
		p.Schemas = schemas
	}

	manual := ""
	switch {
	case f.engine == "mariadb":
		manual = "MariaDB keeps no attribute on an account, so the plugin cannot mark one as its own and does not create it."
	case !f.marks:
		manual = fmt.Sprintf("MySQL %s keeps no attribute on an account (8.0.21 and later do), so the plugin cannot mark one as its own and does not create it.", f.version)
	case len(f.missing) > 0:
		manual = fmt.Sprintf("the account OpenEverest publishes (%s) cannot create this %s and give it what DBTrail needs: it lacks %s.", f.admin, word, strings.Join(f.missing, ", "))
	}
	if manual != "" {
		p.Statements = ownStatements(p, ownManual, "<choose a password>", "")
		p.NextStep = "Run this as an administrator, with a password of your own where it says <choose a password> (in quotes; as written the line is refused on purpose). " +
			"Then, in the DBTrail pod, run this and type that password:" + commandLine(serverEdit(in.srv.Name, "--user="+shellWord(p.Account), "-p")) +
			"DBTrail stops recording while it checks the new login, and starts again."
		return done(ownManual, manual+" Run the SQL below yourself.")
	}

	switch {
	case len(f.otherHosts) > 0:
		return done(ownRefused, fmt.Sprintf("an account named %s exists for the host %s, which this plugin did not create. Remove it or rename this instance's account by hand.",
			p.Account, strings.Join(f.otherHosts, ", ")))
	case f.exists && f.owner == "":
		return done(ownRefused, fmt.Sprintf("a %s named %s exists already and was not created by this plugin, so the plugin does not change it. "+
			"Remove it, or give DBTrail a login by hand.", word, p.Account))
	case f.exists && f.owner != ownerOf(in.ref):
		return done(ownRefused, fmt.Sprintf("a %s named %s exists already, created by this plugin for another database (%s), so the plugin does not change it.", word, p.Account, f.owner))
	case f.exists && pg && !f.mayAlter:
		return done(ownRefused, fmt.Sprintf("the role %s exists, created by this plugin, and the account OpenEverest publishes (%s) may not change it (it needs ADMIN OPTION on it).", p.Account, f.admin))
	case f.exists && pg && f.owns > 0:
		return done(ownRefused, fmt.Sprintf("the role %s exists with this plugin's mark and owns %d object(s), which a role this plugin made never does. "+
			"The plugin replaces its role (drops it and creates it again) and does not drop what a role owns, so it changed nothing. See what it owns, in each database listed:\n"+
			"SELECT db.datname, pg_catalog.pg_describe_object(d.classid, d.objid, d.objsubid) FROM pg_catalog.pg_shdepend d LEFT JOIN pg_catalog.pg_database db ON db.oid = d.dbid "+
			"WHERE d.refobjid = '%s'::pg_catalog.regrole AND d.deptype = 'o';\nGive those objects to another role (REASSIGN OWNED BY %s TO <role>;, in each database) or drop them, then press again.",
			p.Account, f.owns, p.Account, p.Account))
	case pg && f.senders.any():
		return done(ownRefused, "the plugin changed nothing. "+pgSendersText(p.Account, f.senders, "the account OpenEverest publishes ("+f.admin+")", f.exists, false)+" Then press again.")
	}
	action := ownCreate
	if f.exists {
		action = ownRotate
	}
	p.grantConnect = pg && f.grantConnect
	p.forwards = pg && in.srv.RouteUser == ""
	p.Statements = ownStatements(p, action, "<a generated password, not shown>", "")
	p.Notes = ownNotes(p, action, f)
	return done(action, "")
}

// ownStatements is the SQL of a plan. password is the SQL text in the
// password's place: the quoted password, or a placeholder that is no SQL.
// verifier, on PostgreSQL, replaces password with the SCRAM verifier when it
// is not "".
func ownStatements(p ownLoginPlan, action, password, verifier string) []string {
	if p.family == familyPostgres {
		role := pgIdent(p.Account)
		secret := password
		if verifier != "" {
			secret = verifier
		}
		var out []string
		if action == ownRotate {
			// Never kept: dropped and created again, in one transaction. Only
			// what the plugin grants is revoked first, never DROP OWNED BY,
			// which also drops row security policies naming the role and,
			// in cascade, what the role granted on to others: when the role
			// has anything else, REVOKE or DROP ROLE refuses (2BP01) and the
			// transaction is undone, so nothing changes.
			out = append(out, "REVOKE CONNECT ON DATABASE "+pgIdent(p.Database)+" FROM "+role+";")
			for _, s := range pgSchemas(p.published) {
				out = append(out, "REVOKE SELECT ON ALL TABLES IN SCHEMA "+pgIdent(s)+" FROM "+role+";", "REVOKE USAGE ON SCHEMA "+pgIdent(s)+" FROM "+role+";")
			}
			out = append(out, "DROP ROLE "+role+";")
		}
		out = append(out, "CREATE ROLE "+role+" WITH LOGIN REPLICATION PASSWORD "+secret+";")
		if action != ownManual {
			out = append(out, "COMMENT ON ROLE "+role+" IS '"+pgOwnerPrefix+ownerOf(p.ref)+"';")
		}
		if p.grantConnect || action == ownManual {
			out = append(out, "GRANT CONNECT ON DATABASE "+pgIdent(p.Database)+" TO "+role+";")
		}
		for _, s := range pgSchemas(p.published) {
			out = append(out, "GRANT USAGE ON SCHEMA "+pgIdent(s)+" TO "+role+";")
			var tables []string
			for _, t := range p.published {
				if t.schema == s {
					tables = append(tables, t.quoted())
				}
			}
			out = append(out, "GRANT SELECT ON TABLE "+strings.Join(tables, ", ")+" TO "+role+";")
		}
		return out
	}
	acct := "'" + p.Account + "'@'%'"
	var out []string
	switch action {
	case ownRotate:
		out = append(out, "ALTER USER "+acct+" IDENTIFIED BY "+password+";")
	case ownCreate:
		out = append(out, "CREATE USER "+acct+" IDENTIFIED BY "+password+" ATTRIBUTE '"+mysqlOwnerAttribute(p.ref)+"';")
	default:
		out = append(out, "CREATE USER "+acct+" IDENTIFIED BY "+password+";")
	}
	// The web interface's lines (grantBlocks in internal/console/assets/app.js).
	out = append(out, "GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO "+acct+";")
	for _, s := range p.Schemas {
		out = append(out, "GRANT SELECT, SHOW VIEW ON "+mysqlGrantDB(s, p.literalDB)+".* TO "+acct+";")
	}
	if p.Engine == "MariaDB" {
		out = append(out, "GRANT RELOAD, PROCESS ON *.* TO "+acct+";")
	} else {
		out = append(out, "GRANT RELOAD, BACKUP_ADMIN, PROCESS ON *.* TO "+acct+";")
	}
	return out
}

// ownNotes say, in words, what a plan that creates or changes an account does.
func ownNotes(p ownLoginPlan, action string, f ownFacts) []string {
	var n []string
	if p.family == familyPostgres {
		n = append(n, fmt.Sprintf("DBTrail connects as %s now. That role is not changed.", p.CurrentUser))
		if action == ownRotate {
			n = append(n, fmt.Sprintf("The role %s exists already, with this plugin's mark, and DBTrail does not use it now. The plugin does not keep it: it takes back what the plugin gives, drops the role and creates it again, in one transaction, so a membership of the old role or a session logged in as it gains nothing from the new one. If the role has anything else (a grant the plugin did not give, here or in another database, a row security policy naming it, a privilege it passed on to another role), the database refuses and nothing changes.", p.Account))
		}
		n = append(n,
			"Its password is generated by the plugin (28 characters) and sent to DBTrail only. The database gets it as a SCRAM-SHA-256 verifier, so no log of the database holds it, and the plugin keeps no copy.",
			fmt.Sprintf("It gets LOGIN and REPLICATION, USAGE on the schemas of the publication %s, and SELECT on its %d table(s), which the first copy reads. Nothing else.", p.Publication, p.Tables),
			fmt.Sprintf("A table added to the publication later needs GRANT SELECT for %s too. The plugin creates no publication and no slot.", p.Account))
		if !p.grantConnect {
			n = append(n, fmt.Sprintf("Every role may connect to the database %s (PUBLIC has CONNECT), so it needs no GRANT CONNECT.", p.Database))
		}
		if p.forwards {
			n = append(n, fmt.Sprintf("Once DBTrail connects as %s, the plugin lets DBTrail's PostgreSQL port send to the database, as that role, what the copy does not answer: reads only, and only of tables of the copy. Reports through the port need it.", p.Account))
		}
	} else {
		n = append(n, fmt.Sprintf("DBTrail connects as %s now. That account is not changed.", p.CurrentUser))
		if action == ownRotate {
			n = append(n, fmt.Sprintf("The account %s exists already: this plugin created it for this database, and DBTrail does not use it now. Its password is replaced and the grants are given again; a grant it has beyond these stays.", p.Account))
		}
		n = append(n,
			fmt.Sprintf("The account is '%s'@'%%': it may log in from any address, because the address of DBTrail's pod changes when the pod restarts.", p.Account),
			"Its password is generated by the plugin (28 characters) and sent to the database and to DBTrail only. The plugin keeps no copy.",
			"It gets what DBTrail reads: REPLICATION SLAVE and REPLICATION CLIENT for the binary log, SELECT and SHOW VIEW on the databases DBTrail records ("+
				strings.Join(p.Schemas, ", ")+") and on no other, and RELOAD, BACKUP_ADMIN and PROCESS for snapshots.",
			fmt.Sprintf("A database added to DBTrail's list later needs GRANT SELECT, SHOW VIEW for %s too.", p.Account))
		for _, s := range p.Schemas {
			switch t := f.tables[s]; {
			case t < 0:
				n = append(n, fmt.Sprintf("The database %s does not exist yet. The grant covers it once it is created.", s))
			case t == 0:
				n = append(n, fmt.Sprintf("The database %s has no tables yet.", s))
			}
		}
		if !p.literalDB && slices.ContainsFunc(p.Schemas, func(s string) bool { return strings.ContainsAny(s, "_%") }) {
			n = append(n, `In a GRANT, _ and % in a database name match any character, so the grants write them as \_ and \%: each covers the one database it names.`)
		}
	}
	n = append(n, fmt.Sprintf("Before DBTrail is told, the plugin logs in as %s and checks these grants. DBTrail then runs its own checks with it; if one fails, DBTrail keeps %s.", p.Account, p.CurrentUser))
	return n
}

// planHash is the hash of everything a plan shows and does, so a plan that
// changed in any of it does not match.
func planHash(p ownLoginPlan) string {
	b, _ := json.Marshal(struct {
		Ref                                           string
		ServerID, Server, CurrentUser, Account        string
		Action, Engine, Database, Publication, Reason string
		Schemas, Statements                           []string
		Tables                                        []string
	}{
		Ref: ownerOf(p.ref), ServerID: p.serverID, Server: p.Server, CurrentUser: p.CurrentUser, Account: p.Account,
		Action: p.Action, Engine: p.Engine, Database: p.Database, Publication: p.Publication, Reason: p.Reason,
		Schemas: p.Schemas, Statements: p.Statements, Tables: tableNames(p.published),
	})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

func tableNames(ts []pgTable) []string {
	out := make([]string, 0, len(ts))
	for _, t := range ts {
		out = append(out, t.quoted())
	}
	return out
}

// sourceLoginAnswer is DBTrail's 200 to a change of login
// (sourceLoginResponse in internal/console/source_login.go).
type sourceLoginAnswer struct {
	Doctor        doctorReport  `json:"doctor"`
	Login         string        `json:"login"`
	Capturing     bool          `json:"capturing"`
	Monitor       monitorStatus `json:"monitor"`
	ErrorCode     string        `json:"error_code"`
	Error         string        `json:"error"`
	ForwardingOff bool          `json:"forwarding_off"`
}

// sourceLogin changes the login DBTrail captures server id with. The
// registration token may call it on a server whose host is a service name of
// the cluster and whose saved source requires TLS.
func (c *registrationClient) sourceLogin(ctx context.Context, id, user, password string) (sourceLoginAnswer, error) {
	var out sourceLoginAnswer
	if id == "" {
		return out, badGateway("DBTrail listed this database's server without an id, so the plugin cannot change its login")
	}
	path := "/api/servers/" + url.PathEscape(id) + "/source-login"
	body := struct {
		User     string `json:"user"`
		Password string `json:"password"`
	}{user, password}
	if err := c.post(ctx, path, body, password, http.StatusOK, &out); err != nil {
		var se *statusError
		if errors.As(err, &se) && se.upstream >= 500 && !slices.Contains(sourceLoginRefusalCodes, se.code) {
			// An error of DBTrail's that is not one of its refusals: it may
			// have failed after it saved the login.
			log.Printf("dbtrail POST %s: HTTP %d with the code %q, not a refusal the plugin knows", path, se.upstream, se.code)
			return out, fmt.Errorf("%w: %w", errMaybeDone, &statusError{status: http.StatusBadGateway,
				message: fmt.Sprintf("DBTrail answered HTTP %d with an error that does not say whether it changed the login: %s", se.upstream, se.message)})
		}
		return out, err
	}
	switch out.Login {
	case sourceLoginNew, sourceLoginOld, sourceLoginOther:
	default:
		return out, c.unreadable("POST " + path)
	}
	return out, nil
}

// The logins DBTrail's answer names.
const (
	sourceLoginNew   = "new"
	sourceLoginOld   = "old"
	sourceLoginOther = "other"
)

// sourceLoginRefusalCodes are the codes of DBTrail's refusals of a change of
// login (internal/console, POST /api/servers/{id}/source-login), each worded
// by ownRefusal. A 5xx with another code, or none, does not say that nothing
// was changed.
var sourceLoginRefusalCodes = []string{"source_login_busy", "source_login_edited", "source_login_forwarding_is_capture",
	"source_login_forwarding_user", "source_login_not_editable", "source_login_unstorable", "source_login_boot_server",
	"source_login_lock_waiting", "source_login_checks_did_not_run", "source_login_not_saved", "registration_no_source",
	"registration_needs_watch", "registration_source_tls", "registration_source_refused", "registration_fields"}

// ownLoginResult is the answer to a click that reached DBTrail.
type ownLoginResult struct {
	Account string `json:"account"`
	Server  string `json:"server"`
	// Created: this click created the account; else it gave it a new
	// password.
	Created bool `json:"created"`
	// Login, Capturing, State and ErrorCode are DBTrail's: which login is
	// saved now (new, old or other), whether the capture runs with it, its
	// state, and what went wrong ("" when nothing did).
	Login     string `json:"login"`
	Capturing bool   `json:"capturing"`
	State     string `json:"state,omitempty"`
	ErrorCode string `json:"error_code,omitempty"`
	// Message says what happened, in words.
	Message  string        `json:"message"`
	Checks   []failedCheck `json:"checks,omitempty"`
	Warnings []failedCheck `json:"warnings,omitempty"`
	// ForwardingOff: DBTrail's PostgreSQL port stopped forwarding this
	// server's queries as the capture account (it was a yes about the old
	// one), and the plugin did not turn it on again for the new one.
	ForwardingOff bool `json:"forwarding_off,omitempty"`
	// Forward, ForwardNote and ForwardWarning: on PostgreSQL, once DBTrail
	// uses the new login, how letting its port forward as that login went
	// (reportsResult's words); left out when the plugin did not ask.
	Forward        string `json:"forward,omitempty"`
	ForwardNote    string `json:"forward_note,omitempty"`
	ForwardWarning string `json:"forward_warning,omitempty"`
}

// GET /api/own-login?k8sCluster=&namespace=&instance=
//
// The plan of the button. It reads and changes nothing in DBTrail but its
// list, and nothing in the database.
func (s *server) handleOwnLoginPlan(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), statusDeadline)
	defer cancel()
	token, err := userToken(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ref, err := parseInstanceRef(r)
	if err != nil {
		writeError(w, err)
		return
	}
	user := "a user OpenEverest did not confirm"
	plan, _, err := s.ownLogin(ctx, token, ref, &user, "")
	if err != nil {
		log.Printf("own login plan: %s/%s/%s by %q: %v", ref.k8sCluster, ref.namespace, ref.name, user, err)
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, plan)
}

// POST /api/own-login?k8sCluster=&namespace=&instance=, body {"plan": hash}
//
// Does what the plan of that hash says, when the plan is still the same.
func (s *server) handleOwnLoginApply(w http.ResponseWriter, r *http.Request) {
	// Not the request's context: a closed tab must not cut the work off
	// between the database and DBTrail.
	// Longer than the server's WriteTimeout, which this answer alone outlasts.
	_ = http.NewResponseController(w).SetWriteDeadline(time.Now().Add(ownLoginDeadline + 5*time.Second))
	ctx, cancel := context.WithTimeout(context.WithValue(context.WithoutCancel(r.Context()), clickBudgetKey{}, ownLoginDeadline), ownLoginDeadline)
	defer cancel()
	token, err := userToken(r)
	if err != nil {
		writeError(w, err)
		return
	}
	ref, err := parseInstanceRef(r)
	if err != nil {
		writeError(w, err)
		return
	}
	var body struct {
		Plan string `json:"plan"`
	}
	if json.NewDecoder(io.LimitReader(r.Body, 4096)).Decode(&body) != nil || strings.TrimSpace(body.Plan) == "" {
		writeError(w, &statusError{status: http.StatusBadRequest, message: `send {"plan": "<the hash of the plan GET /api/own-login returned>"}`})
		return
	}
	user := "a user OpenEverest did not confirm"
	_, res, err := s.ownLogin(ctx, token, ref, &user, body.Plan)
	where := fmt.Sprintf("own login: %s/%s/%s by %q", ref.k8sCluster, ref.namespace, ref.name, user)
	if err != nil {
		log.Printf("%s: %v", where, err)
		writeError(w, err)
		return
	}
	log.Printf("%s: account %q for server %q, created %t, DBTrail's login %s, capturing %t, error code %q",
		where, res.Account, res.Server, res.Created, res.Login, res.Capturing, res.ErrorCode)
	writeJSON(w, http.StatusOK, res)
}

// ownLogin makes the plan, and with want (a plan's hash) does it.
func (s *server) ownLogin(ctx context.Context, token string, ref instanceRef, user *string, want string) (ownLoginPlan, ownLoginResult, error) {
	var none ownLoginResult
	fail := func(status int, format string, a ...any) (ownLoginPlan, ownLoginResult, error) {
		return ownLoginPlan{}, none, &statusError{status: status, message: fmt.Sprintf(format, a...)}
	}
	t, err := s.clickTarget(ctx, token, ref, user, "create DBTrail's own login for it")
	if err != nil {
		return ownLoginPlan{}, none, err
	}
	conn := t.conn
	if t.family == familyMySQL {
		svc, err := clusterServiceHost(conn.Host, ref.namespace)
		if err != nil {
			svc = conn.Host
		}
		service, _, _ := strings.Cut(svc, ".")
		if proxy := mysqlProxy(t.in, service); proxy != "" {
			return fail(http.StatusUnprocessableEntity, "OpenEverest publishes an address behind %s, which DBTrail does not record through, so the plugin creates no login for it", proxy)
		}
	}
	if strings.TrimSpace(conn.Host) == "" {
		return fail(http.StatusUnprocessableEntity, "OpenEverest publishes no address for this database")
	}
	// db is where the plugin logs in, as the published account and then as
	// the new one; conn stays what OpenEverest publishes, which DBTrail's
	// servers are matched on.
	host, refusal := ownLoginHost(t.provider, t.family, t.in, ref, conn)
	if refusal != "" {
		return fail(http.StatusUnprocessableEntity, "%s", refusal)
	}
	dbConn := *conn
	dbConn.Host = host
	db := &dbConn
	encrypt := s.skipCAVerify
	if !encrypt && conn.CA == "" {
		return fail(http.StatusUnprocessableEntity, "%s", strings.Replace(errNoCA.Error(), "its settings were not read", "the plugin does not log in to it", 1))
	}
	account := ownAccountName(ref.name, t.family)
	if want != "" {
		// Held: an earlier change of login ended without DBTrail's answer,
		// so which login DBTrail uses is not known.
		if refusal, held := s.turnOns.take(ref, clickOwnLogin); refusal != "" {
			return ownLoginPlan{}, none, &statusError{status: http.StatusConflict, message: refusal, unknown: held}
		}
		defer s.turnOns.end(ref)
	}

	if t.family == familyPostgres && publishedDatabase(conn) == "" {
		// OpenEverest publishes no database name: the one DBTrail records
		// was chosen at Turn on and is the saved server's. Every session
		// goes there, not to postgres. This read only picks the database
		// to log in to; the one under the lock below decides, and the plan
		// refuses when the database read differs from it.
		servers, err := s.dbtrail.servers(ctx)
		if err != nil {
			return fail(http.StatusBadGateway, "%s", err.Error())
		}
		saved, err := s.findSavedIn(servers, ref, t.provider, t.family, t.in, conn)
		switch {
		case err != nil:
			return ownLoginPlan{}, none, err
		case saved == nil:
			return fail(http.StatusConflict, "DBTrail does not record this database yet: press Turn on DBTrail first")
		case saved.SourceDatabase == "":
			// Without it the session would go to postgres, and so would
			// the grants, whatever DBTrail connects to.
			return fail(http.StatusConflict, "DBTrail's server %s does not say which database it records, and OpenEverest publishes no database name, so the plugin does not know where to grant and changed nothing. Check the server in DBTrail, or upgrade DBTrail", saved.Name)
		}
		db.Database = saved.SourceDatabase
	}
	admin, err := s.openAdmin(ctx, db, encrypt, t.family)
	if err != nil {
		where, out := "", ""
		if normHost(db.Host, ref.namespace) != normHost(conn.Host, ref.namespace) {
			// An address the user never saw: say where it comes from, and a
			// way that does not need it, since pressing again fails alike.
			where = fmt.Sprintf(" on its primary, %s, which the plugin derives from the address OpenEverest publishes (%s)", db.Host, conn.Host)
			out = ". " + ownByHand
		}
		return fail(http.StatusBadGateway, "the plugin could not log in to the database%s as %s, the account OpenEverest publishes: %s%s", where, conn.Username, ownDBError(err, ctx, conn.Password), out)
	}
	defer admin.close()
	if want != "" {
		// Before anything is read: another pod's click must not act on what
		// this one is about to change.
		got, err := admin.lock(ctx, account)
		switch {
		case err != nil:
			return fail(http.StatusBadGateway, "the plugin could not take its lock in the database: %s", ownDBError(err, ctx, conn.Password))
		case !got:
			return fail(http.StatusConflict, "another plugin pod is creating DBTrail's own login for this database right now. Wait for it to end and read the plan again")
		}
	}

	servers, err := s.dbtrail.servers(ctx)
	if err != nil {
		return fail(http.StatusBadGateway, "%s", err.Error())
	}
	saved, err := s.findSavedIn(servers, ref, t.provider, t.family, t.in, conn)
	if err != nil {
		return ownLoginPlan{}, none, err
	}
	if saved == nil {
		return fail(http.StatusConflict, "DBTrail does not record this database yet: press Turn on DBTrail first")
	}
	if normHost(db.Host, ref.namespace) != normHost(conn.Host, ref.namespace) &&
		len(s.matchInstance([]dbtrailServer{*saved}, ref, t.family, db, "").found) == 0 {
		// Saved with the published address: the role would be checked on the
		// primary while DBTrail logs in somewhere else, maybe a pooler that
		// refuses it.
		return fail(http.StatusConflict, "the DBTrail server %s records this database from %s, the address OpenEverest publishes, and not from its primary, %s, "+
			"where the plugin creates the role and checks it, so the plugin changed nothing. Point the server at the primary with this in the DBTrail pod, then press the button again:%s"+
			"If DBTrail's PostgreSQL port forwards this server's queries with the account DBTrail captures with, the edit turns that off, because the answer was given for the old address: "+
			"give it again when you edit the server in DBTrail's web interface",
			saved.Name, saved.SourceHost, db.Host, commandLine(serverEdit(saved.Name, "--host="+shellWord(db.Host))))
	}
	publication := saved.SourcePublication
	if publication == "" {
		publication = s.publication
	}
	var schemas []string
	if t.family == familyMySQL {
		schemas, _ = recordedSchemas(saved.Schemas)
	}
	facts, err := admin.inspect(ctx, account, schemas, publication)
	if err != nil {
		return fail(http.StatusBadGateway, "the plugin could not read what it needs from the database as %s: %s", conn.Username, ownDBError(err, ctx, conn.Password))
	}
	plan := buildOwnPlan(ownPlanInput{ref: ref, family: t.family, srv: *saved, servers: servers,
		publishedUser: conn.Username, publication: publication, facts: facts})
	if want == "" {
		return plan, none, nil
	}
	if want != plan.Hash {
		return fail(http.StatusConflict, "what the button would do changed since its plan was shown (the login DBTrail uses, the databases it records, or the account in the database). Nothing was changed: read the plan again")
	}
	if plan.Action != ownCreate && plan.Action != ownRotate {
		return fail(http.StatusConflict, "the plan creates no account: %s", strings.TrimSuffix(plan.Reason, "."))
	}
	return s.applyOwnLogin(ctx, ref, db, encrypt, admin, plan, facts, *saved)
}

// ownLoginHost is where the button logs in, as the account OpenEverest
// publishes and then as the new role, or refusal says why it does not. On
// MySQL and MariaDB it is the published host. On PostgreSQL it is the
// primary DBTrail records from (pgPrimaryHost), never a pgBouncer pooler: the
// Percona operator's pgBouncer looks roles up with pgbouncer.get_auth, which
// leaves out every role with REPLICATION but postgres, so the new role could
// not log in through it ("no such user"). Turn on DBTrail refuses the same
// cases (registrationFor).
func ownLoginHost(provider, family string, in *instance, ref instanceRef, conn *connection) (host, refusal string) {
	if family != familyPostgres {
		return conn.Host, ""
	}
	const why = ", so the plugin creates no login for it: it creates the role and checks it on the primary, which DBTrail records from. " + ownByHand
	host = conn.Host
	primary, unknown := pgPrimaryHost(provider, in, ref)
	pooler := in.pgBouncer()
	switch {
	case unknown || pooler == poolerUnknown:
		return "", "the plugin cannot tell this database's primary from a connection pooler" + why
	case primary == "" && pooler == poolerYes && provider == "provider-percona-postgresql":
		return "", fmt.Sprintf("this database runs behind pgBouncer, and the name of its primary's Service, %s-primary, is longer than 63 characters "+
			"or not a valid Service name. The plugin cannot form the primary's address from it and creates no login for it: "+
			"it creates the role and checks it on the primary, which DBTrail records from. %s", ref.name, ownByHand)
	case primary == "" && pooler == poolerYes:
		return "", "this database runs behind pgBouncer, and the plugin knows the address of the primary behind it only on Percona PostgreSQL" + why
	case primary != "":
		host = primary
	}
	// The first label names the Service, whatever follows it: a host that is
	// not <service>.<namespace>.svc is no less a pooler.
	service, _, _ := strings.Cut(strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), "."), ".")
	if svc, err := clusterServiceHost(host, ref.namespace); err == nil {
		service, _, _ = strings.Cut(svc, ".")
	}
	if strings.HasSuffix(service, "-pgbouncer") {
		return "", fmt.Sprintf("OpenEverest publishes the address %q for this database, which looks like a pgBouncer pooler%s", conn.Host, why)
	}
	return host, ""
}

// ownByHand is where a refusal of the button sends a user who wants the
// login anyway: the README section that ends with the steps to do it by hand.
const ownByHand = `To give DBTrail a login of its own by hand, follow "DBTrail's login on a database" in the plugin's README`

// ownDBError is a database error for the tab, without the password.
func ownDBError(err error, ctx context.Context, password string) string {
	if ctx.Err() != nil {
		return errPluginTimeout.Error()
	}
	return redact(err, password)
}

// applyOwnLogin creates or changes the account, checks it, and gives it to
// DBTrail. The admin session holds the lock all along.
func (s *server) applyOwnLogin(ctx context.Context, ref instanceRef, conn *connection, encrypt bool, admin adminSession, plan ownLoginPlan, facts ownFacts, saved dbtrailServer) (ownLoginPlan, ownLoginResult, error) {
	var none ownLoginResult
	pw, err := newPassword()
	if err != nil {
		return plan, none, &statusError{status: http.StatusInternalServerError, message: "the plugin could not make a password"}
	}
	hide := func(v string) string { return redactText(redactText(v, pw), conn.Password) }
	fail := func(status int, format string, a ...any) (ownLoginPlan, ownLoginResult, error) {
		return plan, none, &statusError{status: status, message: hide(fmt.Sprintf(format, a...))}
	}
	secret, err := sqlLiteral(pw)
	verifier := ""
	if err == nil && plan.family == familyPostgres {
		if verifier, err = scramVerifier(pw); err == nil {
			verifier, err = sqlLiteral(verifier)
		}
	}
	if err != nil {
		return fail(http.StatusInternalServerError, "the plugin could not write the password into SQL")
	}
	created := plan.Action == ownCreate
	word := "account"
	if plan.family == familyPostgres {
		word = "role"
	}
	again, changed := "gives it a new password", "given a new password"
	if plan.family == familyPostgres {
		again, changed = "replaces it (drops it and creates it again)", "replaced (dropped and created again)"
	}
	if created {
		changed = "created"
	}
	stays := fmt.Sprintf(" The %s %s stays in the database, marked as this plugin's: pressing the button again %s and tries again.", word, plan.Account, again)
	if err := admin.exec(ctx, ownStatements(plan, plan.Action, secret, verifier)); err != nil {
		return plan, none, ownExecError(err, ctx, plan, conn.Password, hide)
	}
	login := *conn
	login.Username, login.Password = plan.Account, pw
	if err := verifyOwnLogin(ctx, &login, encrypt, plan, facts); err != nil {
		var miss missingGrants
		if errors.As(err, &miss) {
			return fail(http.StatusBadGateway, "the plugin logged in as %s, and it lacks what DBTrail needs: %s. DBTrail was not told and still connects as %s.%s", plan.Account, miss.Error(), plan.CurrentUser, stays)
		}
		return fail(http.StatusBadGateway, "the plugin could not log in as the new %s %s: %s. DBTrail was not told and still connects as %s.%s", word, plan.Account, ownDBError(err, ctx, pw), plan.CurrentUser, stays)
	}

	if dl, ok := ctx.Deadline(); !ok || time.Until(dl) < ownLoginCoreBudget {
		// Not enough of the click left for DBTrail's whole change: sent now,
		// its answer could be cut, and the outcome would be unknown.
		return fail(http.StatusGatewayTimeout, "the database work of this click took too long to leave DBTrail the time it may need, so DBTrail was not told and still connects as %s.%s",
			plan.CurrentUser, stays)
	}
	ans, err := s.registration.sourceLogin(ctx, saved.ID, plan.Account, pw)
	busy := false
	for tries := 1; isCode(err, "source_login_busy"); tries++ {
		busy = true
		// DBTrail is changing this server's login already, maybe with this
		// account's previous password from an earlier click whose answer was
		// lost: that one no longer logs in. The same password again, while a
		// whole change still fits in the click.
		if dl, ok := ctx.Deadline(); !ok || time.Until(dl) < ownLoginCoreBudget+ownLoginBusyPause {
			s.turnOns.hold(ref, ownLoginHold)
			p, r, err := fail(http.StatusConflict, "the %s %s was %s in the database, and DBTrail refused it %d time(s) because it was changing this server's login already, maybe for an earlier click. "+
				"What DBTrail connects with when that ends is not known here. Wait a minute: the tab then shows which login DBTrail uses. Press again if it does not show %s.%s%s",
				word, plan.Account, changed, tries, plan.Account, ownStaleRepair(plan.Server, plan.Account, facts.admin, word, plan.family == familyPostgres), stays)
			return p, r, outcomeUnknown(err)
		}
		select {
		case <-ctx.Done():
		case <-time.After(ownLoginBusyPause):
		}
		ans, err = s.registration.sourceLogin(ctx, saved.ID, plan.Account, pw)
	}
	if errors.Is(err, errMaybeDone) {
		s.turnOns.hold(ref, ownLoginHold)
		return plan, none, outcomeUnknown(wrapStatus(&statusError{status: statusOf(err), message: hide(statusText(err))},
			fmt.Sprintf("The %s %s is ready and was sent to DBTrail, and DBTrail's answer does not say how it ended: ", word, plan.Account),
			fmt.Sprintf(". DBTrail may be using it now. Wait a minute: the tab then shows which login DBTrail uses. Press again only if it still shows %s.", plan.CurrentUser)))
	}
	if err != nil {
		err = ownRefusal(err, plan, busy, stays, s.registration.base, hide)
		if busy {
			// Refused after DBTrail had been changing this server's login:
			// every such answer says which login it uses now is not known.
			err = outcomeUnknown(err)
		}
		return plan, none, err
	}
	clean := func(v string) string { return cutText(hide(v), turnOnMaxCheck) }
	res := ownLoginResult{Account: plan.Account, Server: saved.Name, Created: created, Login: ans.Login,
		Capturing: ans.Capturing, State: ans.Monitor.State, ErrorCode: ans.ErrorCode}
	forwarding := ""
	if plan.forwards && ans.Login == sourceLoginNew {
		// DBTrail uses its own login now: its port may forward as it. Only
		// now, since a change of login takes an earlier yes back.
		res.Forward, res.ForwardNote, res.ForwardWarning = s.allowForward(ctx, saved, clean)
		forwarding = ownForwardText(plan.Account, res)
		if res.Forward == reportsOn {
			// What DBTrail took back with the old login is given again.
			ans.ForwardingOff = false
		}
	}
	res.ForwardingOff = ans.ForwardingOff
	res.Checks, res.Warnings = ans.Doctor.split(clean)
	res.Message = ownLoginMessage(plan, ans, word, stays, clean) + forwarding
	return plan, res, nil
}

// ownForwardText says, after DBTrail took its own login, how letting its
// PostgreSQL port forward as that login went (allowForward). It says what
// happened at the click, never what the port does now: the tab keeps the
// result, under the time of the click, while the card above it is read
// again and says that.
func ownForwardText(account string, r ownLoginResult) string {
	switch r.Forward {
	case reportsOn:
		text := fmt.Sprintf(" The plugin also let DBTrail's PostgreSQL port send to the database, as %s, what the copy does not answer: reads only, and only of tables of the copy.", account)
		if r.ForwardWarning != "" {
			text += " DBTrail warned about that role: " + strings.TrimSuffix(r.ForwardWarning, ".") + "."
		}
		return text
	case reportsOldDBTrail:
		return fmt.Sprintf(" DBTrail did not let the plugin allow its PostgreSQL port to forward as %s, which reports through the port need, so this DBTrail is older than this plugin. "+
			"Upgrade DBTrail and its chart, then press Allow forwarding on this tab.", account)
	case reportsMaybe:
		return fmt.Sprintf(" The plugin asked DBTrail to let its PostgreSQL port forward as %s, which reports through the port need, and DBTrail's answer did not arrive. "+
			"The tab shows whether the port serves this server, and offers Allow forwarding when it does not.", account)
	}
	why := ""
	if r.ForwardNote != "" {
		why = ": " + strings.TrimSuffix(r.ForwardNote, ".")
	}
	return fmt.Sprintf(" DBTrail refused to let its PostgreSQL port forward as %s, which reports through the port need%s. Press Allow forwarding on this tab to try again.", account, why)
}

// ownExecError words a failure of the SQL that creates or changes the
// account. DBTrail was not told in any of them.
func ownExecError(err error, ctx context.Context, plan ownLoginPlan, adminPassword string, hide func(string) string) error {
	fail := func(status int, format string, a ...any) error {
		return &statusError{status: status, message: hide(fmt.Sprintf(format, a...))}
	}
	msg := ownDBError(err, ctx, adminPassword)
	switch {
	case errors.Is(err, errOwnLockBusy):
		return fail(http.StatusConflict, "another session is changing the role %s right now, so nothing was changed. Wait for it to end and read the plan again", plan.Account)
	case errors.Is(err, errOwnChanged):
		return fail(http.StatusConflict, "the role %s changed between the plan and this click, so nothing was changed. Read the plan again", plan.Account)
	}
	var streaming errOwnStreaming
	if errors.As(err, &streaming) {
		// Committed: the role is the new one, DBTrail was not told.
		if streaming.err != nil {
			return fail(http.StatusBadGateway, "the plugin replaced the role %s (it dropped it and created it again), then could not look for replication connections still logged in as the old one: %s. "+
				"DBTrail was not told. %s %s Then press the button again", plan.Account, ownDBError(streaming.err, ctx, adminPassword), pgSendersMaybeDBTrail, pgSendersSQL(plan.Account))
		}
		return fail(http.StatusConflict, "the plugin replaced the role %s (it dropped it and created it again), and DBTrail was not told. Then it found: %s Then press the button again",
			plan.Account, pgSendersText(plan.Account, streaming.senders, "the account OpenEverest publishes", true, true))
	}
	var pgErr *pgconn.PgError
	var myErr *mysql.MySQLError
	switch {
	case plan.family == familyPostgres && plan.Action == ownRotate && errors.As(err, &pgErr) && pgErr.Code == "2BP01":
		// dependent_objects_still_exist: REVOKE or DROP ROLE refused, the
		// transaction is undone.
		return fail(http.StatusConflict, "the database refused to drop the role %s, because it has something this plugin did not give it: %s. The transaction was undone, so nothing changed, and DBTrail was not told. "+
			"It may be a grant in another database, a row security policy naming the role, or a privilege the role passed on to another role. See them with this, in each database listed:\n"+
			"SELECT db.datname, d.deptype, pg_catalog.pg_describe_object(d.classid, d.objid, d.objsubid) FROM pg_catalog.pg_shdepend d LEFT JOIN pg_catalog.pg_database db ON db.oid = d.dbid "+
			"WHERE d.refobjid = '%s'::pg_catalog.regrole;\nDecide what to keep, take the rest from the role, then press again", plan.Account, msg, plan.Account)
	case plan.family == familyPostgres && errors.As(err, &pgErr) && pgErr.Code == "55P03":
		// lock_not_available: the lock_timeout exec sets.
		return fail(http.StatusConflict, "the database waited %s for a lock another transaction holds (on the role %s, a table or the catalog), and the plugin stopped there: "+
			"the transaction was undone, nothing changed, and DBTrail was not told. Find the transaction that holds it with: "+
			"SELECT pid, usename, xact_start, state, query FROM pg_catalog.pg_stat_activity WHERE xact_start < now() - interval '5 seconds' ORDER BY xact_start; then press again",
			pgLockWait, plan.Account)
	case plan.family == familyPostgres && errors.As(err, &pgErr) && pgErr.Code == "57014":
		// query_canceled: the statement_timeout exec sets.
		return fail(http.StatusConflict, "a statement of the change for the role %s ran %s, and the database stopped it there: the transaction was undone, nothing changed, and DBTrail was not told. "+
			"The database may be overloaded; press again once it answers as usual", plan.Account, ownLoginDBTimeout-pgServerMargin)
	case plan.family == familyPostgres && errors.As(err, &pgErr):
		// The database refused a statement: the transaction is undone.
		return fail(http.StatusBadGateway, "the database refused the SQL for the role %s, so the transaction was undone, nothing changed, and DBTrail was not told: %s", plan.Account, msg)
	case plan.family == familyPostgres:
		// Cut off or out of time, maybe while committing: the plugin cannot
		// tell whether the transaction was.
		return outcomeUnknown(fail(http.StatusBadGateway, "the plugin lost its session with the database while it wrote the role %s, and cannot tell whether the database committed it: %s. "+
			"The role may exist now. DBTrail was not told. Read the plan again: it shows whether the role is there", plan.Account, msg))
	case plan.Action == ownCreate && errors.As(err, &myErr) && myErr.Number == 1396:
		// ER_CANNOT_USER: an account of that name appeared since the plan.
		return fail(http.StatusConflict, "an account named %s was created in the database after the plan was read, so the plugin created nothing and DBTrail was not told. "+
			"Read the plan again: it says whose that account is", plan.Account)
	}
	return outcomeUnknown(fail(http.StatusBadGateway, "the database refused the SQL for the account %s, so DBTrail was not told: %s. The account may exist now, without every grant; "+
		"read the plan again, which shows it as this plugin's, and pressing the button then gives it a new password and the grants.", plan.Account, msg))
}

// statusOf is the status of a *statusError, 502 for another error.
func statusOf(err error) int {
	var se *statusError
	if errors.As(err, &se) {
		return se.status
	}
	return http.StatusBadGateway
}

// statusText is the message of a *statusError inside err, without what
// wraps it.
func statusText(err error) string {
	var se *statusError
	if errors.As(err, &se) {
		return se.message
	}
	return err.Error()
}

// ownLoginMessage says what DBTrail's 200 means, from its words only.
func ownLoginMessage(p ownLoginPlan, ans sourceLoginAnswer, word, stays string, clean func(string) string) string {
	msg := ownLoginWords(p, ans, word, stays, clean)
	if ans.Login != sourceLoginNew && !strings.HasSuffix(msg, stays) {
		// DBTrail does not use the account: it is there all the same.
		msg += stays
	}
	return msg
}

// ownLoginWords is ownLoginMessage without the closing word on the account.
func ownLoginWords(p ownLoginPlan, ans sourceLoginAnswer, word, stays string, clean func(string) string) string {
	var uses string
	switch ans.Login {
	case sourceLoginNew:
		uses = "DBTrail now connects as " + p.Account + "."
	case sourceLoginOld:
		uses = "DBTrail still connects as " + p.CurrentUser + "."
	default:
		uses = "Somebody changed this server in DBTrail meanwhile, and DBTrail connects with the login they saved. Check the server in DBTrail."
	}
	capture := ""
	switch {
	case ans.Capturing:
		capture = " Its capture runs and has reached the database."
	case ans.Monitor.State == "stopped":
		capture = " Its capture was stopped, and stays stopped."
	case ans.Monitor.State != "":
		capture = " Its capture is " + ans.Monitor.State + "."
	}
	said := ""
	if e := strings.TrimSpace(clean(ans.Error)); e != "" {
		said = " DBTrail says: " + e
		if !strings.HasSuffix(e, ".") {
			said += "."
		}
	}
	forwarding := ""
	if ans.ForwardingOff {
		forwarding = " DBTrail's PostgreSQL port stopped forwarding this server's queries as the capture account, since that was allowed for the previous login: allow it again in DBTrail if you still want it."
	}
	var what string
	switch ans.ErrorCode {
	case "":
		if ans.Login == sourceLoginNew && !ans.Capturing && ans.Monitor.State != "stopped" {
			// No error, and nothing says the capture runs with the new login.
			capture += " DBTrail's answer does not confirm that its capture runs with " + p.Account + ": the tab shows its state."
		}
		return uses + capture + forwarding
	case "checks_failed":
		what = "DBTrail's checks failed with " + p.Account + ", so it changed nothing."
		return what + " " + uses + forwarding + stays
	case "rolled_back":
		what = fmt.Sprintf("The database refused %s when DBTrail's capture connected with it, so DBTrail went back to the previous login.", p.Account)
		return what + " " + uses + capture + said + forwarding + stays
	case "rollback_failed":
		what = fmt.Sprintf("The database refused %s when DBTrail's capture connected with it, and DBTrail could not go back to the previous login cleanly.", p.Account)
		return what + " " + uses + capture + said + forwarding
	case "restart_failed":
		what = "DBTrail's capture failed after the change, for a reason other than the login."
	case "still_stopping":
		what = "DBTrail's capture was still stopping when DBTrail answered; it starts again by itself with the login saved."
	case "lock_waiting":
		what = "DBTrail's capture waits for its lock on DBTrail's index, which another DBTrail run holds; it starts with the login saved once it has it."
	case "not_reached_yet":
		what = "DBTrail's capture had not reached the database yet when DBTrail answered. The tab shows its state."
	case "wait_cut":
		what = "DBTrail ran out of its time while it waited for the capture. The tab shows its state."
	default:
		what = "DBTrail answered with a result this plugin does not know (" + shellWord(cutText(ans.ErrorCode, 60)) + ")."
	}
	return uses + " " + what + capture + said + forwarding
}

// ownRefusal is a refusal of DBTrail's to a change of login, in words of its
// code: nothing was changed in DBTrail, and the account stays.
func ownRefusal(err error, p ownLoginPlan, afterBusy bool, stays, base string, hide func(string) string) error {
	var se *statusError
	if !errors.As(err, &se) {
		return err
	}
	if se.upstream == 0 {
		// Not DBTrail's refusal: the plugin's own words about the call.
		tab := ""
		if afterBusy {
			tab = " DBTrail was changing this server's login before this press, maybe for an earlier click, so which login it uses now is not known here: the tab shows it."
		}
		return &statusError{status: se.status, message: hide(se.message) + "." + tab + stays}
	}
	nothing := " DBTrail changed nothing and still connects as " + p.CurrentUser + "."
	if afterBusy {
		// Refused after DBTrail had been changing this server's login,
		// maybe for an earlier click: that change may have ended with any
		// login.
		nothing = " DBTrail changed nothing for this press, but it was changing this server's login before it, maybe for an earlier click, so which login it uses now is not known here: the tab shows it."
	}
	var text string
	switch se.code {
	case "source_login_busy":
		text = "DBTrail is changing this server's login already."
	case "source_login_edited":
		text = "The server was edited in DBTrail while DBTrail checked the new login."
	case "source_login_forwarding_is_capture":
		text = "DBTrail's port is set to forward statements for this server with a separate account that is the very account DBTrail captures with: remove or change that forwarding account in DBTrail first."
	case "source_login_forwarding_user":
		text = p.Account + " is the account DBTrail's port forwards statements with for this server."
	case "source_login_not_editable":
		text = "DBTrail cannot change the login of this server's saved source by itself: edit the server in DBTrail."
	case "source_login_unstorable":
		text = "DBTrail cannot save this login as it was written."
	case "source_login_boot_server":
		text = "This is the server given on DBTrail's command line, whose login is the one given there."
	case "source_login_lock_waiting":
		text = "This server's capture waits for its lock on DBTrail's index, which another DBTrail run holds. Press again once it records."
	case "source_login_checks_did_not_run":
		text = "DBTrail's checks of the new login could not run."
	case "source_login_not_saved":
		text = "The new login passed DBTrail's checks and DBTrail could not save it: the server was removed meanwhile, or DBTrail could not write its list of servers. DBTrail's log says why."
	case "registration_no_source":
		text = "DBTrail has no source saved for this server."
	case "registration_needs_watch":
		text = "This DBTrail only reads (bintrail-console serve): changing a login needs the one that records (watch)."
	case "registration_source_tls":
		text = "DBTrail does not require TLS to this database, and does not send a new password to it without TLS. Require TLS for the server in DBTrail first."
	case "registration_source_refused":
		text = "The server's address is not a service name of the cluster, and DBTrail changes the login of such a server only for a person."
	case "registration_fields":
		text = "DBTrail refused the fields the plugin sent: this plugin and this DBTrail do not match. Upgrade the one that is older."
	case "":
		switch {
		case se.upstream == http.StatusForbidden && se.jsonBody:
			// DBTrail's own refusal of the route to this token, which a
			// DBTrail without the route answers.
			return &statusError{status: se.status, message: "This DBTrail does not let the registration token change a server's login, so it is older than this button: upgrade DBTrail and its chart. " +
				"DBTrail's words: " + strings.TrimSuffix(hide(se.message), ".") + "." + nothing + stays}
		case se.upstream == http.StatusNotFound && se.jsonBody:
			text = "DBTrail no longer has this server. Read the plan again."
		case se.upstream == http.StatusForbidden, se.upstream == http.StatusNotFound:
			// Not DBTrail's words: a proxy, a service mesh, or another server.
			return &statusError{status: se.status, message: fmt.Sprintf("Something between the plugin and DBTrail answered HTTP %d, without DBTrail's own words: a proxy, a service mesh, "+
				"or a dbtrail.url that does not point at DBTrail's web interface. Check dbtrail.url (it is %s).", se.upstream, base) + stays}
		case !se.jsonBody:
			// Not DBTrail's words either: what answered is not known, so
			// neither is whether DBTrail saw the call.
			return &statusError{status: se.status, unknown: true, message: fmt.Sprintf("Something answered HTTP %d without DBTrail's own words (%s), so the plugin cannot tell whether DBTrail saw this change: "+
				"a proxy, a service mesh, or a dbtrail.url that does not point at DBTrail's web interface (it is %s). The tab shows which login DBTrail uses.", se.upstream, strings.TrimSuffix(hide(se.message), "."), base) + stays}
		default:
			return &statusError{status: se.status, message: hide(se.message) + "." + nothing + stays}
		}
	default:
		// A code of a newer DBTrail: its own words, which are what is known.
		return &statusError{status: se.status, message: hide(se.message) + "." + nothing + stays}
	}
	return &statusError{status: se.status, message: text + nothing + stays}
}

// ownStaleRepair is for a tab that shows the account while DBTrail does not
// record: an earlier click whose answer was lost saved a password in DBTrail
// that a later click replaced in the database. The button sees the account in
// use and does nothing, so the way back is by hand, to the account OpenEverest
// publishes (admin, user@host on MySQL), then the button again.
func ownStaleRepair(server, account, admin, word string, pg bool) string {
	if !pg {
		if i := strings.LastIndex(admin, "@"); i > 0 {
			admin = admin[:i]
		}
	}
	return fmt.Sprintf(" If the tab shows %s and DBTrail does not record, the password DBTrail saved for the %s is an older one than the database has, from an earlier click. "+
		"To repair it, point DBTrail back at the account OpenEverest publishes with this in the DBTrail pod (it asks for that account's password), then press the button again:%s",
		account, word, commandLine(serverEdit(server, "--user="+shellWord(admin), "-p")))
}

// commandLine sets a command on a line of its own inside a text: two spaces
// in, between blank lines. The tab draws such a line as code to copy, not as
// running text that wraps in the middle of the command (#3774). The text
// after it starts a paragraph of its own.
func commandLine(cmd string) string { return "\n\n  " + cmd + "\n\n" }

// serverEdit is a "dbtrail server edit" line to copy into a shell. The flags
// go before the server's name: serverCommand puts a "--" ahead of a name that
// starts with a dash, and after it the flags would be read as names. A value
// is joined to its flag with "=", so one that starts with a dash is not taken
// for a flag.
func serverEdit(server string, flags ...string) string {
	return serverCommand("server edit "+strings.Join(flags, " "), server)
}

// pgSendersText says what pgStreaming found: sessions logged in as account,
// or as a role dropped since, that stream a role's changes or may, which
// dropping a role does not end (seen on PostgreSQL 16). exists: the role is
// there, so the sessions may be its own; when it is not (a create), they are
// of roles dropped before, whose names are gone. committed: found after the
// change, when the old role is already dropped.
func pgSendersText(account string, s pgSenders, admin string, exists, committed bool) string {
	as := "a role dropped before, whose name is no longer known"
	switch {
	case committed:
		as = "the old role " + account + ", dropped now, or as a role dropped before"
	case exists:
		as = "the role " + account + ", or as a role dropped since"
	}
	var parts []string
	if s.n > 0 {
		parts = append(parts, fmt.Sprintf("%d replication connection(s) are logged in as %s", s.n, as))
	}
	if s.unseen > 0 {
		parts = append(parts, fmt.Sprintf("%d session(s) logged in as %s, could not be checked: %s may not read what kind of session they are (that needs pg_read_all_stats), "+
			"so the plugin takes them for replication connections", s.unseen, as, admin))
	}
	why := ". A replication connection keeps streaming after its role is dropped"
	switch {
	case committed:
		why += "."
	case exists:
		why += ", so the plugin does not replace the role while one is there."
	default:
		why += ", and the plugin cannot tell whose these are, so it does not create the role while one is there."
	}
	return strings.Join(parts, "; and ") + why + " " + pgSendersMaybeDBTrail + " " + pgSendersSQL(account)
}

// pgSendersMaybeDBTrail comes before any advice to end a replication
// connection: DBTrail's own capture is one.
const pgSendersMaybeDBTrail = "One of them may be DBTrail's own capture, from an earlier click of this button: the tab shows which login DBTrail uses, and ending a capture logged in as a dropped role stops DBTrail's recording, since that role cannot log in again."

// pgSendersSQL is the SQL, for a superuser, that shows the sessions
// pgStreaming counts and ends them.
func pgSendersSQL(account string) string {
	where := "FROM pg_catalog.pg_stat_activity a WHERE a.usesysid IS NOT NULL AND (a.usename = '" + account +
		"' OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles r WHERE r.oid = a.usesysid)) AND (a.backend_type = 'walsender' OR a.backend_type IS NULL)"
	return "See them as a superuser, and end the ones that are neither yours nor DBTrail's:\nSELECT a.pid, a.usesysid, a.usename, a.backend_type, a.client_addr, a.backend_start " + where +
		";\nSELECT pg_catalog.pg_terminate_backend(a.pid) " + where + ";\n"
}
