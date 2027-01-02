package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"regexp"
	"runtime/debug"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
)

const defaultK8sCluster = "main"

const (
	familyMySQL    = "mysql"
	familyPostgres = "postgres"
)

// providerFamily maps an OpenEverest provider to the database family DBTrail
// captures from it, "" for one it does not.
func providerFamily(provider string) string {
	switch provider {
	case "percona-xtradb-cluster", "percona-server-mysql", "mariadb":
		return familyMySQL
	case "percona-postgresql", "cloudnative-pg",
		// The names of 2.0.0-alpha.1 and 2.0.0-alpha.2.
		"provider-percona-postgresql", "provider-cloudnative-pg":
		return familyPostgres
	}
	return ""
}

// perconaPostgres says whether a provider is the Percona PostgreSQL one:
// percona-postgresql since OpenEverest 2.0.0, provider-percona-postgresql on
// 2.0.0-alpha.1 and 2.0.0-alpha.2.
func perconaPostgres(provider string) bool {
	return provider == "percona-postgresql" || provider == "provider-percona-postgresql"
}

type server struct {
	everest *everestClient
	dbtrail *dbtrailClient
	// family is the database family the configured DBTrail serves: one
	// installation serves one.
	family    string
	namespace string
	// k8sCluster is the OpenEverest cluster name of the cluster DBTrail runs in.
	k8sCluster  string
	portHost    string
	publication string
	// skipCAVerify: the checks require TLS and do not verify the server
	// (DBTRAIL_DB_TLS=encrypt), for a database that publishes no CA, or one
	// whose published CA does not verify its own server. Off, they verify
	// against the published CA, and without one they do not connect.
	skipCAVerify bool

	// probe functions, replaced in tests.
	probeMySQL    func(ctx context.Context, conn *connection, encrypt bool) (map[string]string, error)
	probePostgres func(ctx context.Context, conn *connection, publication string, encrypt bool) (pgProbe, error)
	// listDatabases reads the databases Turn on DBTrail offers (checks.go).
	listDatabases func(ctx context.Context, conn *connection, encrypt bool, family string) ([]string, error)

	// release is DBTrail's Helm release, for the command that reads its
	// monitoring token.
	release string
	// secretNamespace and secretRelease name DBTrail's Secret in the command
	// that prints the port's password, shown on every healthy tab: the
	// settings, or what dbtrail.url says when it has the shape of a Service
	// (secretNames); "" otherwise, so the command shows placeholders. With
	// no portHost, secretRelease also names the port's Service in the
	// connection line (portLine).
	secretNamespace, secretRelease string

	// history reads change history with DBTrail's history token; nil when
	// the plugin has none, or one it cannot use (historyProblem says why).
	history        *historyClient
	historyProblem string

	// registration adds a database and starts its capture with DBTrail's
	// registration token; nil when the plugin has none, or one it cannot use
	// (registrationProblem says why).
	registration        *registrationClient
	registrationProblem string
	// turnOns lets one click at a time run for an instance.
	turnOns turnOns
	// openAdmin opens a session as the account OpenEverest publishes, for
	// the own-login button (ownlogin.go); replaced in tests.
	openAdmin func(ctx context.Context, conn *connection, encrypt bool, family string) (adminSession, error)

	// copyBudget bounds the reads of a copy's state together (0 for
	// dbtrailRequestTimeout; tests set it), and copyLog keeps what was last
	// logged about each server's copy (copy.go).
	copyBudget time.Duration
	copyLog    copyLogs
	// portLineLog keeps what was last logged about each server's connection
	// line left out (handlers.go), apart from copyLog.
	portLineLog copyLogs
}

type captureView struct {
	// Checked is false when the settings could not be read; Reason says why.
	Checked bool   `json:"checked"`
	Reason  string `json:"reason,omitempty"`
	// Detail is the technical text behind Reason (a TLS verification
	// error), shown folded; the database's password is never in it.
	Detail string `json:"detail,omitempty"`
	// NotAllowed: the settings were not read because the user may not read
	// the connection details. Every other reason is a problem to look at.
	NotAllowed bool   `json:"not_allowed,omitempty"`
	Database   string `json:"database,omitempty"`
	// DatabaseAssumed: OpenEverest publishes no database name, so the
	// PostgreSQL checks used postgres.
	DatabaseAssumed bool `json:"database_assumed,omitempty"`
	// DatabaseUnknown: OpenEverest publishes no database name and DBTrail did
	// not say which of its servers records the instance (its list could not
	// be read, or several may), so the database DBTrail records is not
	// known. The settings of the whole server were checked; the checks
	// that live in one database say they were not (pgDatabaseUnknown).
	DatabaseUnknown bool `json:"database_unknown,omitempty"`
	// DatabaseUnsaidBy, with DatabaseUnknown: the name of the one DBTrail
	// server that records the instance and does not say which database it
	// records (no source_database in DBTrail's list). Left out when the
	// database is unknown because DBTrail did not say which server records
	// the instance.
	DatabaseUnsaidBy string `json:"database_unsaid_by,omitempty"`
	Ready            bool   `json:"ready"`
	// Incomplete: not Ready only because of checks that were not judged
	// (onlyUnchecked), with no judged one failing.
	Incomplete bool    `json:"incomplete,omitempty"`
	Checks     []check `json:"checks"`
}

type serverView struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	State     string `json:"state"`
	LastError string `json:"last_error,omitempty"`
	Since     string `json:"since,omitempty"`
	// Retrying, Phase and PhaseDetail are DBTrail's, passed on as they come.
	Retrying    bool   `json:"retrying,omitempty"`
	Phase       string `json:"phase,omitempty"`
	PhaseDetail string `json:"phase_detail,omitempty"`
	// RecordsEvery, on MySQL and MariaDB: DBTrail saves no list of databases
	// for the server, so it records every one, those created later too.
	// Schemas: the databases it records otherwise, none when the saved list
	// holds a name the plugin cannot read.
	RecordsEvery bool     `json:"records_every,omitempty"`
	Schemas      []string `json:"schemas,omitempty"`

	// SchemasUnread is the name in the saved list the plugin cannot read as
	// a database to record (or, when every name is one it leaves out, the
	// list), quoted, so the card says so instead of nothing.
	SchemasUnread string `json:"schemas_unread,omitempty"`
}

type dbtrailView struct {
	Configured bool   `json:"configured"`
	Family     string `json:"family,omitempty"`
	// OtherFamily: this DBTrail serves the other family of databases.
	OtherFamily bool `json:"other_family,omitempty"`
	// OtherCluster: the instance runs in another Kubernetes cluster than
	// this DBTrail, so it is not matched to a server here.
	OtherCluster bool `json:"other_cluster,omitempty"`
	// InstanceCluster and DBTrailCluster name both clusters when they
	// differ (DBTrailCluster is the plugin's dbtrail.k8sCluster).
	InstanceCluster string `json:"instance_cluster,omitempty"`
	DBTrailCluster  string `json:"dbtrail_cluster,omitempty"`
	Error           string `json:"error,omitempty"`
	// PoolerUnknown: a Percona PostgreSQL instance whose spec.components
	// cannot be read, so whether its published host is a pgBouncer pooler
	// is not known.
	PoolerUnknown bool `json:"pooler_unknown,omitempty"`
	// Database is the PostgreSQL database looked up, the one the instance
	// publishes, and OtherDatabases the databases DBTrail records on the
	// same host and port instead, when no server matched only because of
	// the database. With no published name a server of any database of the
	// instance matches (matchInstance), so both are empty.
	Database       string   `json:"database,omitempty"`
	OtherDatabases []string `json:"other_databases,omitempty"`
	// PrimaryOtherDatabases is the same for PrimaryAddress, the primary
	// behind a published pooler.
	PrimaryOtherDatabases []string `json:"primary_other_databases,omitempty"`
	// Address is the host:port the instance was looked up by.
	Address string `json:"address,omitempty"`
	// PrimaryAddress is the primary's host:port, also looked up, when the
	// published Address is a pgBouncer pooler (pgPrimaryHost).
	PrimaryAddress string      `json:"primary_address,omitempty"`
	Registered     bool        `json:"registered"`
	Server         *serverView `json:"server,omitempty"`
	// SourceUser is the account DBTrail connects to the database with now,
	// as its list of servers says, for the one server that captures this
	// instance. Left out when DBTrail does not say, or with Ambiguous.
	SourceUser string `json:"source_user,omitempty"`
	// Ambiguous: more than one saved server may capture this instance (or
	// one may, by a host whose namespace is unknown). Then Candidates names
	// them, and no state or port line is shown for any.
	Ambiguous  bool     `json:"ambiguous,omitempty"`
	Candidates []string `json:"candidates,omitempty"`
	// Copy is the state of the copy reports read (copy.go), for the one
	// server that records the instance; left out otherwise. PortLine is
	// shown only beside the states showPortLine allows.
	Copy     *copyView `json:"copy,omitempty"`
	PortLine string    `json:"port_line,omitempty"`
	// PortPasswordCommand, beside PortLine, prints the port's password from
	// DBTrail's Secret (portPasswordCommand). The plugin never reads it.
	PortPasswordCommand string `json:"port_password_command,omitempty"`
	// PortLineLeftOut: the line would be shown, but a name in it or in the
	// password command holds a character a terminal does not show as
	// itself, so neither is sent and the tab says why.
	PortLineLeftOut bool `json:"port_line_left_out,omitempty"`
	// Reports is what is left before DBTrail's PostgreSQL port serves that
	// server, and whether the tab offers the Allow forwarding button for it
	// (reports.go); left out when there is nothing to do or to say.
	Reports *reportsView `json:"reports,omitempty"`
	// PortRefused is DBTrail's reason for not serving this server on its
	// PostgreSQL port, in place of a line that would be refused.
	PortRefused string `json:"port_refused,omitempty"`
	// PortOff: DBTrail says its port for SQL clients is set to off, so no
	// line is shown and PortRefused starts with that and the command that
	// turns it on (portOffText).
	PortOff bool `json:"port_off,omitempty"`

	// sourceDatabase is Server's PostgreSQL database (checksConn).
	sourceDatabase string
	// serversUnread: DBTrail's list of servers could not be read (no answer,
	// or an error), as opposed to a list in which no server records the
	// instance (checksConn).
	serversUnread bool
}

type statusResponse struct {
	Provider string `json:"provider"`
	// NoProvider: the instance names no provider (an empty
	// spec.providerRef.name), as opposed to one DBTrail does not record.
	NoProvider bool        `json:"no_provider,omitempty"`
	Family     string      `json:"family"`
	Supported  bool        `json:"supported"`
	Capture    captureView `json:"capture"`
	DBTrail    dbtrailView `json:"dbtrail"`
	// History says whether the history view is set up, apart from the
	// instance: it is the plugin's own setting.
	History historyView `json:"history"`
	// TurnOn is what the tab needs to offer turning DBTrail on.
	TurnOn turnOnView `json:"turn_on"`
}

// userToken is the caller's OpenEverest token, which OpenEverest's server
// passes on to plugin backends: in OpenEverest-Delegated-Token since 2.0.0,
// in X-Everest-User on 2.0.0-alpha.1 and 2.0.0-alpha.2. The server deletes
// both from what a caller sends before it sets its own.
func userToken(r *http.Request) (string, error) {
	for _, name := range []string{"OpenEverest-Delegated-Token", "X-Everest-User"} {
		if v := r.Header.Get(name); v != "" {
			return v, nil
		}
	}
	if token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok && token != "" {
		return token, nil
	}
	return "", &statusError{status: http.StatusUnauthorized, message: "missing auth token"}
}

var (
	dnsLabel     = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?$`)
	dnsSubdomain = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$`)
)

func parseInstanceRef(r *http.Request) (instanceRef, error) {
	q := r.URL.Query()
	ref := instanceRef{k8sCluster: q.Get("k8sCluster"), namespace: q.Get("namespace"), name: q.Get("instance")}
	if ref.k8sCluster == "" {
		ref.k8sCluster = defaultK8sCluster
	}
	bad := func(m string) error { return &statusError{status: http.StatusBadRequest, message: m} }
	switch {
	case len(ref.k8sCluster) > 253 || !dnsSubdomain.MatchString(ref.k8sCluster):
		return ref, bad("invalid k8sCluster")
	case len(ref.namespace) > 63 || !dnsLabel.MatchString(ref.namespace):
		return ref, bad("invalid namespace")
	case len(ref.name) > 253 || !dnsSubdomain.MatchString(ref.name):
		return ref, bad("invalid instance")
	}
	return ref, nil
}

// statusDeadline bounds one status answer, under the server's WriteTimeout.
const statusDeadline = 20 * time.Second

// errPluginTimeout is the plugin running out of the time it gives one answer,
// as opposed to a slow database, Everest API or DBTrail.
var errPluginTimeout = errors.New("the plugin ran out of the time it gives one answer")

// GET /api/status?k8sCluster=&namespace=&instance=
//
// What the DBTrail tab shows for one instance: whether its settings let
// DBTrail capture, and whether the configured DBTrail captures it. The
// instance is read with the caller's token, so a caller sees only instances
// OpenEverest lets them read.
func (s *server) handleStatus(w http.ResponseWriter, r *http.Request) {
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
	in, err := s.everest.getInstance(ctx, token, ref)
	if err != nil {
		log.Printf("instance %s/%s/%s: %v", ref.k8sCluster, ref.namespace, ref.name, err)
		writeError(w, err)
		return
	}

	resp := statusResponse{Provider: strings.TrimSpace(in.Spec.ProviderRef.Name)}
	resp.History = s.historyState()
	resp.TurnOn = s.turnOnState(ctx, token, instanceRef{}, "", "", nil, nil, false)
	resp.Family = providerFamily(resp.Provider)
	resp.Supported = resp.Family != ""
	resp.Capture.Checks = []check{}
	if resp.Provider == "" {
		// Not "unsupported": the instance names no provider at all, which
		// the Everest API should never send.
		log.Printf("instance %s/%s/%s reports no provider (spec.providerRef.name is empty)", ref.k8sCluster, ref.namespace, ref.name)
		resp.NoProvider = true
	}
	if !resp.Supported {
		writeJSON(w, http.StatusOK, resp)
		return
	}

	conn, err := s.everest.getConnection(ctx, token, ref)
	// DBTrail first: the server that records the instance names the database
	// the checks read when OpenEverest publishes none (checksConn).
	primary, poolerUnknown := pgPrimaryHost(resp.Provider, in, ref)
	resp.DBTrail = s.dbtrailState(ctx, ref, resp.Family, conn, primary, poolerUnknown)
	switch {
	case err == nil:
		c, unknown := checksConn(resp.Family, conn, resp.DBTrail)
		resp.Capture = s.capture(ctx, ref, resp.Family, resp.Provider, c, unknown)
		if resp.Capture.DatabaseUnknown && resp.DBTrail.Server != nil {
			// One server, and it does not say its database (checksConn).
			resp.Capture.DatabaseUnsaidBy = resp.DBTrail.Server.Name
		}
	case isStatus(err, http.StatusForbidden):
		// The one reason that is not a problem: the user's own permissions.
		resp.Capture.Reason = "you may not read this database's connection details, so its settings were not checked"
		resp.Capture.NotAllowed = true
	case isStatus(err, http.StatusNotFound):
		log.Printf("connection details of %s/%s/%s: %v", ref.k8sCluster, ref.namespace, ref.name, err)
		resp.Capture.Reason = "the OpenEverest API answered 404 for this database's connection details: the database may publish none yet, " +
			"or this OpenEverest version may not have that endpoint, so its settings were not checked"
	default:
		log.Printf("connection details of %s/%s/%s: %v", ref.k8sCluster, ref.namespace, ref.name, err)
		resp.Capture.Reason = "the connection details could not be read: " + err.Error()
	}
	resp.TurnOn = s.turnOnState(ctx, token, ref, resp.Provider, resp.Family, in, conn, resp.DBTrail.Registered)
	if rp := resp.DBTrail.Reports; rp != nil {
		// The same user and the same token as Turn on DBTrail: with a server
		// to show, turnOnState checked the permission.
		rp.Button = rp.Forward && s.registration != nil && conn != nil && resp.TurnOn.NotAllowed == ""
	}
	writeJSON(w, http.StatusOK, resp)
}

// pgPrimaryHost is the primary's Service of a Percona PostgreSQL instance
// whose published host is its pgBouncer pooler, "" otherwise.
//
// With the proxy on, OpenEverest publishes <name>-pgbouncer.<ns>.svc, but
// DBTrail records from <name>-primary.<ns>.svc: logical replication does not
// go through pgBouncer. The Instance publishes no primary address, so this
// derives it from the Percona operator's Service naming. It is a stopgap
// until OpenEverest publishes the primary endpoint
// (openeverest/openeverest#3493), and it stays this narrow on purpose: one
// provider, one derived name, used to match DBTrail servers, as the address
// Turn on DBTrail adds, and where the own-login button logs in (ownLoginHost).
// The settings check keeps the published host, which works through pgBouncer.
//
// unknown is true when the instance's spec.components cannot be read, so
// whether the published host is a pooler is not known. The primary is
// derived then too: matching on it can only add a server that records this
// database, and the tab warns only when nothing matched.
func pgPrimaryHost(provider string, in *instance, ref instanceRef) (host string, unknown bool) {
	if !perconaPostgres(provider) {
		return "", false
	}
	p := in.pgBouncer()
	if p == poolerNo {
		return "", false
	}
	unknown = p == poolerUnknown
	svc := ref.name + "-primary"
	if len(svc) > 63 || !dnsLabel.MatchString(svc) {
		// Not a Service name: nothing to derive.
		return "", unknown
	}
	return svc + "." + ref.namespace + ".svc", unknown
}

// certFailure says whether err is the server's certificate failing
// verification against the CA the plugin was given.
// Only the verification of the server's certificate counts: a server that
// asks for a client certificate, or any other TLS alert, is not one, and
// turning verification off would not fix it.
func certFailure(err error) bool {
	var (
		verr *tls.CertificateVerificationError
		uerr x509.UnknownAuthorityError
		herr x509.HostnameError
		ierr x509.CertificateInvalidError
	)
	return errors.As(err, &verr) || errors.As(err, &uerr) || errors.As(err, &herr) || errors.As(err, &ierr)
}

// minRedactable is the shortest password replaced inside a driver's message.
// A shorter one could match ordinary words, so the whole message goes.
const minRedactable = 8

// redact keeps the database's password out of a driver's message. A
// password too short to replace safely withholds the whole message, keeping
// only fields that cannot carry it (safeDetail).
func redact(err error, password string) string {
	msg := err.Error()
	if password == "" || !strings.Contains(msg, password) {
		return msg
	}
	if len(password) < minRedactable {
		out := "the driver's message is withheld because it could contain the password"
		if d := safeDetail(err); d != "" {
			out += " (" + d + ")"
		}
		return out
	}
	return strings.ReplaceAll(msg, password, "[password]")
}

// safeDetail is what can be said of err without its text: where it could
// not connect, the server's error number or SQLSTATE, or a TLS alert.
func safeDetail(err error) string {
	var (
		op    *net.OpError
		myErr *mysql.MySQLError
		pgErr *pgconn.PgError
		alert tls.AlertError
	)
	switch {
	case errors.As(err, &myErr):
		return fmt.Sprintf("server error %d", myErr.Number)
	case errors.As(err, &pgErr):
		return "SQLSTATE " + pgErr.Code
	case errors.As(err, &alert):
		return "TLS alert: " + alert.Error()
	case errors.As(err, &op):
		if op.Addr != nil {
			return "could not reach " + op.Addr.String()
		}
		return "could not reach the database"
	}
	return ""
}

// probeFailureJoin puts a sentence and its detail on one line.
func probeFailureJoin(reason, detail string) string {
	if detail == "" {
		return reason
	}
	return reason + " (" + detail + ")"
}

// probeFailureDetail is why the settings could not be read, for the tab: a
// plain sentence, and, apart, a driver's technical text the tab folds away
// ("" when the sentence says it all). The database's password never appears
// in either, whatever a driver put in err.
func probeFailureDetail(err error, verifying bool, password string) (reason, detail string) {
	msg := redact(err, password)
	switch {
	case errors.Is(err, errBadCA), errors.Is(err, errNoCA):
		return msg, ""
	case errors.Is(err, context.DeadlineExceeded):
		return fmt.Sprintf("the database did not answer within %s, so its settings were not read", probeTimeout), ""
	case verifying && certFailure(err):
		return "the plugin could not confirm this database's identity: the CA certificate it publishes does not verify the certificate its server presents. " +
			"Set databaseTLS: encrypt in the plugin's values to read its settings over TLS without checking the server's identity.", msg
	}
	return probeFailureText(err, verifying, msg), ""
}

// probeFailureText is the rest of probeFailureDetail's sentences.
func probeFailureText(err error, verifying bool, msg string) string {
	if r := authRemedy(err, verifying); r != "" {
		return r
	}
	return "its settings could not be read: " + msg
}

// authRemedy is what to change when the database's authentication refused
// databaseTLS: encrypt, "" for another error. The settings checks and the
// list of databases say it alike.
func authRemedy(err error, verifying bool) string {
	switch {
	case !verifying && strings.Contains(err.Error(), "server requested md5 authentication"),
		!verifying && strings.Contains(err.Error(), "server requested password authentication"):
		// pgx's require_auth refusal: encrypt does not send a password, or
		// its replayable md5 hash, to a server it has not verified.
		return "the database asks for password or md5 authentication, which databaseTLS: encrypt does not send to an unverified server. " +
			"Publish a CA for it and use databaseTLS: verify, or move the role to SCRAM (password_encryption = scram-sha-256, then set its password again)."
	case !verifying && strings.Contains(err.Error(), "channel binding required"):
		return "the database (or a pooler in front of it, such as pgBouncer) does not offer SCRAM with channel binding, which databaseTLS: encrypt requires. " +
			"Publish a CA for it and use databaseTLS: verify."
	}
	return ""
}

func isStatus(err error, status int) bool {
	var se *statusError
	return errors.As(err, &se) && se.status == status
}

// checksConn is the connection the settings checks use: conn, but on
// PostgreSQL with no published database name and one server that records
// the instance, that server's database (the one Turn on DBTrail added), as
// the own-login button does. postgres is assumed when DBTrail's list says no
// server records the instance. When the list could not be read, more than
// one server may record the instance (Ambiguous: several, or one matched by a
// guess), or the one server that records it does not say its database
// (source_database is optional in DBTrail's list), which database DBTrail
// records is not known: unknown is true, and the checks that live in one
// database are not judged (pgDatabaseUnknown).
func checksConn(family string, conn *connection, d dbtrailView) (c *connection, unknown bool) {
	if conn == nil || family != familyPostgres || publishedDatabase(conn) != "" {
		return conn, false
	}
	if d.serversUnread || d.Ambiguous {
		return conn, true
	}
	if d.Server == nil {
		return conn, false
	}
	if strings.TrimSpace(d.sourceDatabase) == "" {
		// Not postgres by default: the publication would be judged, and its
		// CREATE advised, in a database DBTrail may not record.
		return conn, true
	}
	cc := *conn
	cc.Database = d.sourceDatabase
	return &cc, false
}

// capture runs the read-only checks of the instance's settings. With
// databaseUnknown (checksConn), on PostgreSQL only the settings of the whole
// server are judged.
func (s *server) capture(ctx context.Context, ref instanceRef, family, provider string, conn *connection, databaseUnknown bool) captureView {
	v := captureView{Checks: []check{}}
	if conn.Host == "" {
		v.Reason = "the database publishes no host to connect to"
		return v
	}
	encrypt := s.skipCAVerify
	if !encrypt && conn.CA == "" {
		// Never in plain text, and nothing to verify against: no connection.
		v.Reason = errNoCA.Error()
		return v
	}
	var err error
	switch family {
	case familyMySQL:
		var vars map[string]string
		if vars, err = s.probeMySQL(ctx, conn, encrypt); err == nil {
			v.Checks = evalMySQL(vars, provider)
		}
	case familyPostgres:
		if databaseUnknown {
			// The server's settings are read in postgres, the same in every
			// database; no database is named as the one checked.
			v.DatabaseUnknown = true
		} else {
			v.Database, v.DatabaseAssumed = pgDatabase(conn), publishedDatabase(conn) == ""
		}
		var p pgProbe
		if p, err = s.probePostgres(ctx, conn, s.publication, encrypt); err == nil {
			if databaseUnknown {
				v.Checks = pgDatabaseUnknown(p, s.publication)
			} else {
				v.Checks = evalPostgres(p, s.publication)
			}
		}
	}
	if err != nil {
		v.Reason, v.Detail = probeFailureDetail(err, !encrypt, conn.Password)
		if ctx.Err() != nil {
			v.Reason, v.Detail = errPluginTimeout.Error()+" (reading the database's settings)", ""
		}
		log.Printf("settings of %s/%s/%s: %s", ref.k8sCluster, ref.namespace, ref.name, probeFailureJoin(v.Reason, v.Detail))
		return v
	}
	v.Checked = true
	v.Ready = ready(v.Checks)
	v.Incomplete = !v.Ready && onlyUnchecked(v.Checks)
	return v
}

// dbtrailState says whether the configured DBTrail captures the instance.
// conn is nil when its connection details could not be read: then the
// instance cannot be matched to a saved server. primaryHost, when not "", is
// the primary behind a published pooler (pgPrimaryHost): a server saved with
// it matches too. poolerUnknown is pgPrimaryHost's: it is warned about only
// when no server matched.
func (s *server) dbtrailState(ctx context.Context, ref instanceRef, family string, conn *connection, primaryHost string, poolerUnknown bool) dbtrailView {
	v := dbtrailView{Configured: s.dbtrail != nil, Family: s.family}
	if s.dbtrail == nil {
		return v
	}
	if s.family != "" && s.family != family {
		v.OtherFamily = true
		return v
	}
	if ref.k8sCluster != s.k8sCluster {
		// DBTrail resolves Service names in its own cluster only.
		v.OtherCluster = true
		v.InstanceCluster, v.DBTrailCluster = ref.k8sCluster, s.k8sCluster
		return v
	}
	if conn == nil || conn.Host == "" {
		v.Error = "without the database's address, it cannot be matched to a DBTrail server"
		return v
	}
	port := conn.Port
	if port == "" {
		port = defaultPort(family)
	}
	v.Address = net.JoinHostPort(conn.Host, port)
	servers, portOff, err := s.dbtrail.serversAndPort(ctx)
	if err != nil {
		log.Printf("dbtrail servers: %v", err)
		v.Error = err.Error()
		v.serversUnread = true
		return v
	}
	m := s.matchInstance(servers, ref, family, conn, primaryHost)
	found, unsure, target := m.found, m.unsure, m.target
	v.PrimaryAddress = m.primaryAddress
	if len(found) == 0 {
		if family == familyPostgres {
			// Recorded on this host and port, but for other databases: say
			// which, rather than that nothing records the address.
			// Each address apart, so the tab names the one they were
			// found on: the published address, or the primary behind it.
			// With no published name every database matches, so none is
			// another one.
			v.Database = target.database
			target.host = conn.Host
			v.OtherDatabases = otherDatabases(servers, target)
			if v.PrimaryAddress != "" {
				target.host = primaryHost
				v.PrimaryOtherDatabases = otherDatabases(servers, target)
			}
		}
		if poolerUnknown {
			// Only when nothing matched: a server found on the published
			// host or the derived primary needs no warning.
			v.PoolerUnknown = true
		}
		return v
	}
	v.Registered = true
	if len(found) > 1 || unsure {
		// Which one captures this instance is not known: name them, and
		// show no one's state or port line as if it were this instance's.
		v.Ambiguous = true
		for _, f := range found {
			v.Candidates = append(v.Candidates, f.Name)
		}
		return v
	}
	only := found[0]
	v.Server = &serverView{ID: only.ID, Name: only.Name}
	v.sourceDatabase = only.SourceDatabase
	if family == familyMySQL {
		v.Server.RecordsEvery = strings.TrimSpace(only.Schemas) == ""
		schemas, bad := recordedSchemas(only.Schemas)
		v.Server.Schemas = schemas
		if bad == "" && len(schemas) == 0 && strings.Trim(only.Schemas, " ,\r\n\t") != "" {
			bad = strings.TrimSpace(only.Schemas)
		}
		if bad != "" {
			v.Server.SchemasUnread = fmt.Sprintf("%q", bad)
			log.Printf("dbtrail server %s: its saved list of databases holds %s, which the plugin cannot read as a database", only.Name, v.Server.SchemasUnread)
		}
	}
	v.SourceUser = strings.TrimSpace(only.SourceUser)
	// The copy is read beside the capture state, not after it, so the
	// answer waits for DBTrail no longer than it did before. Each goroutine
	// writes only its own variable, and both are read after Wait.
	var cp copyView
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		// A panic here would take the whole plugin down, not one answer.
		defer func() {
			if r := recover(); r != nil {
				log.Printf("dbtrail copy of server %s: the plugin failed reading it: %v\n%s", only.ID, r, debug.Stack())
				cp = copyView{State: copyUnknown, Reason: "The plugin failed while reading whether a copy exists; its log says why."}
			}
		}()
		cp = s.readCopy(ctx, only.ID, only.Name)
	}()
	st, err := s.dbtrail.monitor(ctx, only.ID)
	wg.Wait()
	v.Copy = &cp
	if needs := reportsNeeds(family, ref.name, only, conn); needs != (reportsView{}) {
		v.Reports = &needs
	}
	if err != nil {
		log.Printf("dbtrail monitor %s: %v", only.ID, err)
		v.Server.State = "unknown"
		v.Error = err.Error()
	} else {
		v.Server.State, v.Server.LastError, v.Server.Since = st.State, st.LastError, st.Since
		v.Server.Retrying, v.Server.Phase, v.Server.PhaseDetail = st.Retrying, st.Phase, st.PhaseDetail
	}
	if portOff {
		// The port is off for every server: a line would be refused, ready
		// copy or not. What DBTrail says of this server's own forwarding
		// stays, after it.
		v.PortOff = true
		v.PortRefused = strings.TrimSpace(portOffText(family) + " " + only.PGPortRefused)
		return v
	}
	if only.PGPortRefused != "" {
		v.PortRefused = only.PGPortRefused
		return v
	}
	if showPortLine(cp) {
		// Neither command when a name in them holds a character a terminal
		// does not show as itself (firstUnshown): the tab says why instead,
		// and the log names which, once per change.
		field := firstUnshown(namedValue{"the plugin's namespace setting", s.namespace}, namedValue{"the port's host (dbtrail.portHost)", s.portHost},
			namedValue{"DBTrail's namespace", s.secretNamespace}, namedValue{"DBTrail's release", s.secretRelease}, namedValue{"the server's name", only.Name})
		line := ""
		if field != "" {
			line = "left out: " + field + " holds a character the tab does not put in a command"
		}
		s.portLineLog.noteAbout("connection line", only.ID, line)
		if field != "" {
			v.PortLineLeftOut = true
			return v
		}
		v.PortLine = portLine(family, s.namespace, s.portHost, s.secretRelease, only.Name)
		v.PortPasswordCommand = portPasswordCommand(s.secretNamespace, s.secretRelease)
	}
	return v
}

// instanceMatch is what matchInstance found for one instance.
type instanceMatch struct {
	found []dbtrailServer
	// unsure: a saved host names no namespace and DBTrail's is unknown, so
	// a match is a guess.
	unsure bool
	// target is the instance as compared, with its published host.
	target matchTarget
	// primaryAddress is the primary's host:port, also compared, when the
	// published host is a pgBouncer pooler ("" otherwise).
	primaryAddress string
}

// matchInstance finds the saved servers that record the instance: those
// that capture from its published host and port, and, when primaryHost is
// set (pgPrimaryHost), those that capture from the primary behind it. The
// status card and the history view both decide with it, so they can never
// name different servers for one database. On PostgreSQL a server records
// the instance when it captures the database the instance publishes. When it
// publishes none, that is a server of postgres, the database the checks use,
// and when there is none, a server of any of its databases: the one Turn on
// DBTrail added, chosen in the tab. conn.Host must not be "".
func (s *server) matchInstance(servers []dbtrailServer, ref instanceRef, family string, conn *connection, primaryHost string) instanceMatch {
	database := publishedDatabase(conn)
	if family == familyPostgres && database == "" {
		if m := s.matchDatabase(servers, ref, family, conn, primaryHost, pgDatabase(conn)); len(m.found) > 0 {
			return m
		}
	}
	return s.matchDatabase(servers, ref, family, conn, primaryHost, database)
}

// matchDatabase is matchInstance on one PostgreSQL database, every one for "".
func (s *server) matchDatabase(servers []dbtrailServer, ref instanceRef, family string, conn *connection, primaryHost, database string) instanceMatch {
	port := conn.Port
	if port == "" {
		port = defaultPort(family)
	}
	m := instanceMatch{target: matchTarget{
		host: conn.Host, port: conn.Port, family: family,
		instanceNS: ref.namespace, dbtrailNS: s.namespace, database: database,
	}}
	m.found, m.unsure = matchServers(servers, m.target)
	if primaryHost != "" && normHost(primaryHost, ref.namespace) != normHost(conn.Host, ref.namespace) {
		// The published host is a pooler: a server that records from the
		// primary behind it records this database too.
		m.primaryAddress = net.JoinHostPort(primaryHost, port)
		primary := m.target
		primary.host = primaryHost
		more, moreUnsure := matchServers(servers, primary)
		for _, f := range more {
			if !slices.ContainsFunc(m.found, func(g dbtrailServer) bool { return g.ID == f.ID }) {
				m.found = append(m.found, f)
			}
		}
		m.unsure = m.unsure || moreUnsure
	}
	return m
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// errorAnswer is the body of every answer that is not a 2xx.
type errorAnswer struct {
	Error string `json:"error"`
	// OutcomeUnknown: the plugin cannot say what the click left behind, in
	// the database or in DBTrail (statusError.unknown). Left out otherwise.
	OutcomeUnknown bool `json:"outcome_unknown,omitempty"`
}

func writeError(w http.ResponseWriter, err error) {
	var se *statusError
	if errors.As(err, &se) {
		writeJSON(w, se.status, errorAnswer{Error: se.message, OutcomeUnknown: se.unknown})
		return
	}
	log.Printf("internal error: %v", err)
	writeJSON(w, http.StatusInternalServerError, errorAnswer{Error: "internal error"})
}
