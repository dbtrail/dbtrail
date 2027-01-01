package pgshim

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"unicode/utf8"

	"github.com/jackc/pgx/v5/pgproto3"
)

// The admin login (#3324): the web console's own login, on this port. Its
// password is not one the port knows as text (the console keeps a bcrypt
// hash of it), so SCRAM cannot check it: the port asks for it in clear text
// (AuthenticationCleartextPassword), only over TLS, and the host checks it
// with the console. On a connection without TLS the admin is refused with
// 28000 before any password is asked for, so a client never sends it
// unencrypted.
//
// Asking one username for a clear-text password and every other one for
// SCRAM tells the admin's username apart from the others: a known limit,
// documented, and the reason the host counts failed admin logins per
// address.

// AdminLogin is the port's admin login. A nil AdminLogin, or one missing a
// function, has no admin: every username logs in with SCRAM.
type AdminLogin struct {
	// IsAdmin says whether user, as the client's start-up message names it,
	// is the admin login now. Asked before any password.
	IsAdmin func(user string) bool
	// Login checks password, which the client sent in clear text over TLS,
	// for user from remote, and returns what the connection is bound to, a
	// Binding with Admin set, or the error the client is sent as a FATAL.
	// drop closes the connection. password must never be logged or kept.
	Login func(ctx context.Context, remote net.Addr, user, database, password string, drop func()) (*Binding, *Error)
	// Allow, when set, is asked on a connection with TLS before the password
	// is asked for: an *Error it returns refuses the connection (sent as a
	// FATAL) and no password is asked for. It is how the host keeps the
	// password from a client that could not have checked whom it was sent
	// to (a certificate made up at start, from another machine). Nil: every
	// connection with TLS is asked.
	Allow func(remote net.Addr) *Error
}

// applies says whether user logs in as the admin.
func (a *AdminLogin) applies(user string) bool {
	return a != nil && a.IsAdmin != nil && a.Login != nil && a.IsAdmin(user)
}

// adminNeedsTLS is the admin's refusal on a connection without TLS.
const adminNeedsTLS = "the web console's login connects over TLS only, and this connection is not encrypted: connect with sslmode=require (or verify-ca, verify-full)"

// adminLoginRefusal answers a statement on the admin's connection that it
// does not run.
var adminLoginRefusal = &pgErr{"42501", "this connection logged in with the web console's login, which opens no server and runs no query; connect with the port's password or an application login, and dbname=<server>, to read a server"}

// adminSubscriptionMessage is the admin's answer to a subscription statement
// in this version.
const adminSubscriptionMessage = "CREATE, ALTER and DROP SUBSCRIPTION cannot be run on this port yet"

// adminCatalogStmts are the catalog statements the admin's connection
// answers: ones a client sends on its own as it connects, each answered
// with no row, since the connection opens no server. Matched on the admin's
// connection only: on a server's connection the same text goes to the
// source, which knows its own types.
var adminCatalogStmts = func() []*catalogStmt {
	list := []*catalogStmt{
		// psycopg 3's TypeInfo.fetch, which SQLAlchemy 2 sends at connect for
		// hstore (measured with psycopg 3.3.9 and SQLAlchemy 2.1.10, by the
		// extended protocol, its argument a string). Refused, it fails the
		// connect: SQLAlchemy does not catch it, and the block it runs in
		// cannot be rolled back to its savepoint on a connection with no
		// source. Its argument is matched whatever it is ($w): a typed one is
		// written into the text as a cast, and no row is the answer for any.
		none("psycopg TypeInfo", typeInfoText, typeInfoCols...),
	}
	for _, st := range list {
		compileCatalogStmt(st)
	}
	return list
}()

// typeInfoText is the text psycopg 3's TypeInfo.fetch sends, with the name
// of the type it looks for.
const typeInfoText = "SELECT typname AS name, oid, typarray AS array_oid, oid::regtype::text AS regtype, typdelim AS delimiter FROM pg_type t WHERE t.oid = to_regtype($w) ORDER BY t.oid"

var typeInfoCols = []catCol{{"name", oidName}, {"oid", oidOID}, {"array_oid", oidOID}, {"regtype", oidText}, {"delimiter", oidChar}}

// copyTypeInfo answers it on a connection that reads a copy and cannot ask
// the source (#3958, asksSourceForTypes): the copy has no hstore, nor any other type an
// extension or a user adds, and says so with no row. A type the port does
// announce is refused, not denied.
var copyTypeInfo = func() *catalogStmt {
	st := &catalogStmt{name: "psycopg TypeInfo", text: typeInfoText, cols: typeInfoCols,
		rows: func(_ *catalogView, m []string) ([][]any, *pgErr) {
			name := strings.ToLower(unquote(strings.TrimSpace(m[0])))
			for _, info := range pgTypes {
				if name == info.name || name == info.format || name == "_"+info.name {
					return nil, catalogRefusal
				}
			}
			return nil, nil
		}}
	compileCatalogStmt(st)
	return st
}()

// matchAdminCatalog finds the admin catalog statement canon is.
func matchAdminCatalog(canon string) (*catalogStmt, []string) {
	for _, st := range adminCatalogStmts {
		if m := st.re.FindStringSubmatch(canon); m != nil {
			return st, m[1:]
		}
	}
	return nil, nil
}

// commentsOnly says whether q holds nothing but comments, blanks and
// semicolons, each comment closed: PostgreSQL answers it as an empty query.
// pgx's Ping sends one ("-- ping"). A text that is not valid UTF-8 is not
// one: PostgreSQL refuses it (22021) before reading any comment, so it goes
// the way of any other statement here (#3614).
func commentsOnly(q string) bool {
	if !utf8.ValidString(q) {
		return false
	}
	toks, why := scanSQL(q)
	if why != "" {
		return false
	}
	for _, t := range toks {
		if !t.isOp(";") {
			return false
		}
	}
	return true
}

// emptyQuery says whether qstr is answered as an empty query on this
// connection: a text of blanks, semicolons and closed comments, on every
// connection, as PostgreSQL answers it. A server's connection included: its
// copy has nothing to run, and a connection with no forwarding account has
// no source to send it to, so pgx's Ping ("-- ping", a dashboard's "test
// the connection") would fail there (#3614).
func (s *session) emptyQuery(qstr string) bool {
	return isEmptyQuery(qstr) || commentsOnly(qstr)
}

// asksSourceForTypes reports whether a lookup of a type in pg_type can go to
// the source: not with the capture account (#3967), whose gate lets no
// statement read the system catalog there, nor where nothing is sent to it
// (a server that hides tables or columns).
func (s *session) asksSourceForTypes() bool {
	return s.hasSource() && !s.bound.Forward.CaptureAccount
}

// hasSource reports whether the server has a forwarding account and nothing
// bars it. Unlike forwarding, it does not depend on the statement.
func (s *session) hasSource() bool {
	return s.hasForwardAccount() && s.bound.Forward.barred() == ""
}

// localSavepoint answers SAVEPOINT, RELEASE and ROLLBACK TO on a connection
// with no source to send them to (the monitor's, the admin's, a group's, and
// a server's with no forwarding account or with hidden tables or columns,
// #3967), whose transaction block is the
// port's own. psycopg wraps its type lookup in one inside SQLAlchemy's block,
// as it connects (#3958). It reports false for any other
// statement, which it leaves alone. The codes and words are PostgreSQL's.
func (s *session) localSavepoint(qstr string) bool {
	if s.bound == nil || s.hasCopy() && (s.hasSource() || s.pinned()) {
		return false
	}
	kind, name := savepointStmt(qstr)
	if kind == "" {
		return false
	}
	verb := map[string]string{"savepoint": "SAVEPOINT", "release": "RELEASE SAVEPOINT", "rollback": "ROLLBACK TO SAVEPOINT"}[kind]
	at := -1
	for i := len(s.savepoints) - 1; i >= 0; i-- {
		if s.savepoints[i].name == name {
			at = i
			break
		}
	}
	var perr *pgErr
	tag := ""
	switch {
	case s.txStatus() == 'I':
		perr = &pgErr{"25P01", verb + " can only be used in transaction blocks"}
	case s.txStatus() == 'E' && kind != "rollback":
		perr = &pgErr{"25P02", "current transaction is aborted, commands ignored until end of transaction block"}
	case kind == "savepoint":
		s.savepoints = append(s.savepoints, savepoint{name: name, set: s.set, sessionLevel: s.sessionLevel})
		tag = "SAVEPOINT"
	case at < 0:
		perr = &pgErr{"3B001", fmt.Sprintf("savepoint %q does not exist", name)}
	case kind == "release":
		s.savepoints = s.savepoints[:at]
		tag = "RELEASE"
	default:
		s.set, s.sessionLevel = s.savepoints[at].set, s.savepoints[at].sessionLevel
		s.savepoints = s.savepoints[:at+1]
		s.tx = 'T'
		tag = "ROLLBACK"
	}
	if perr != nil {
		s.fail(perr)
	} else {
		s.be.Send(&pgproto3.CommandComplete{CommandTag: []byte(tag)})
	}
	return true
}

// cleartextExchange asks the client for its password in clear text and
// returns it. Called only on a connection with TLS. A message that is not a
// password ends the connection with the reason; a client that leaves (as
// psql does once, to ask for the password) ends it in silence.
func cleartextExchange(be *pgproto3.Backend) (string, error) {
	// Before anyone is authenticated a message is part of the login and
	// nothing else (scramSteps says why).
	be.SetMaxBodyLen(maxPasswordMessage)
	be.Send(&pgproto3.AuthenticationCleartextPassword{})
	if err := be.Flush(); err != nil {
		return "", err
	}
	if err := be.SetAuthType(pgproto3.AuthTypeCleartextPassword); err != nil {
		return "", err
	}
	msg, err := be.Receive()
	if err != nil {
		var ne net.Error
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, net.ErrClosed) || errors.As(err, &ne) {
			return "", err
		}
		// Not the error's text: it could quote what the client sent.
		sendFatal(be, "08P01", "the password message could not be read")
		return "", fmt.Errorf("the password message could not be read: %w", err)
	}
	pm, ok := msg.(*pgproto3.PasswordMessage)
	if !ok {
		sendFatal(be, "08P01", fmt.Sprintf("expected a password message, got %T", msg))
		return "", fmt.Errorf("expected a password message, got %T", msg)
	}
	return pm.Password, nil
}
