package main

// Turn on DBTrail: one click adds the database being viewed to DBTrail and
// starts recording it, with DBTrail's registration token.
//
// DBTrail connects with the account OpenEverest publishes in the instance's
// connection details, and stores its password. The plugin reads those with
// the user's own OpenEverest token, sends them to DBTrail once and keeps
// nothing. The user must be allowed to update the instance in OpenEverest
// (permission.go). The browser names the instance and nothing else: the request to
// DBTrail is built here from what OpenEverest publishes.
//
// Pressing twice makes one server. The plugin looks for the database in
// DBTrail's list first (matchInstance, as the status card does), lets one
// click per instance run at a time (turnOns), and adds it under a name made
// from the instance, so a second plugin pod's add is refused by DBTrail's
// own check for a repeated name, under DBTrail's own lock.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

// turnOnDeadline bounds one click. DBTrail connects to the database and runs
// its checks inside it, so it is longer than statusDeadline, and it stays
// under writeTimeout so the tab gets an answer. A var for tests.
var turnOnDeadline = 25 * time.Second

const (
	// turnOnMaxAnswer bounds an answer of DBTrail's. A start names the
	// tables without a key, so a server with very many makes a large one.
	turnOnMaxAnswer = 8 << 20
	// turnOnMaxMessage and turnOnMaxCheck bound, in bytes, an error of
	// DBTrail's and one text of a check. DBTrail's refusals carry the GRANT
	// to run, so they are longer than consoleMessage's.
	turnOnMaxMessage = 1500
	turnOnMaxCheck   = 4000
	// turnOnMaxRequest bounds the body of a click: the names of the
	// databases to record. DBTrail takes a body of up to 1 MiB.
	turnOnMaxRequest = 1 << 20
)

// turnOnAgain ends every message after which the click can be repeated.
const turnOnAgain = "It is safe to press Turn on DBTrail again: it looks for the database in DBTrail first, and adds it only when it is not there."

// turnOnNotSetUp is the answer without a registration token.
const turnOnNotSetUp = "Turn on DBTrail is not set up: the plugin has no DBTrail registration token (dbtrail.registrationTokenSecret)"

// turnOnView is what the status answer says about the button.
type turnOnView struct {
	// Configured: the plugin has a registration token.
	Configured bool `json:"configured"`
	// Problem says why a registration token that was given is not used.
	Problem string `json:"problem,omitempty"`
	// NotAllowed says why this user may not turn DBTrail on for this
	// database: OpenEverest does not let them update it, or that could not
	// be checked. It covers starting a server DBTrail has, too.
	NotAllowed string `json:"not_allowed,omitempty"`
	// Refusal says why this database cannot be added from the tab. A
	// server DBTrail already has can still be started.
	Refusal string `json:"refusal,omitempty"`
	// Account and Address are what DBTrail would connect with and to, shown
	// before the click. The password is never here.
	Account string `json:"account,omitempty"`
	Address string `json:"address,omitempty"`
	// Slot and Publication, on PostgreSQL: the replication slot DBTrail
	// creates there, and the publication it needs to find.
	Slot        string `json:"slot,omitempty"`
	Publication string `json:"publication,omitempty"`
	// Databases are the databases the tab offers to record (databaseOffer):
	// on MySQL and MariaDB the ones the click names in DBTrail's list, on
	// PostgreSQL, when OpenEverest publishes no database name, the ones to
	// choose one from. LeftOut are databases of the instance whose names
	// DBTrail's list cannot hold, each with why, sent with a Refusal too when
	// they are all the instance has. Both are read only for a database
	// DBTrail does not have yet.
	Databases []offeredDatabase `json:"databases,omitempty"`
	LeftOut   []leftOutDatabase `json:"databases_left_out,omitempty"`
}

// offeredDatabase is one database the tab offers, and on PostgreSQL the
// replication slot DBTrail creates for it.
type offeredDatabase struct {
	Name string `json:"name"`
	Slot string `json:"slot,omitempty"`
}

// leftOutDatabase is a database the tab does not offer, and why: one of the
// unlisted* words. A name that is not valid UTF-8 reaches the tab with
// U+FFFD in place of its bad bytes.
type leftOutDatabase struct {
	Name   string `json:"name"`
	Reason string `json:"reason"`
}

// Why a name is left out (unlistedReason).
const (
	unlistedNotUTF8   = "not_utf8"
	unlistedEmpty     = "empty"
	unlistedLineBreak = "line_break"
	unlistedComma     = "comma"
	unlistedControl   = "control"
	unlistedEdgeSpace = "edge_space"
	unlistedTooLong   = "too_long"
)

// turnOnState is the button's part of the status answer. conn is nil when
// the user may not read the connection details, or they could not be read.
// registered: DBTrail has a server for the instance, which the button starts
// with its saved settings, so no database is listed.
func (s *server) turnOnState(ctx context.Context, token string, ref instanceRef, provider, family string, in *instance, conn *connection, registered bool) turnOnView {
	v := turnOnView{Configured: s.registration != nil, Problem: s.registrationProblem}
	if s.registration == nil || s.dbtrail == nil || conn == nil || ref.k8sCluster != s.k8sCluster || (s.family != "" && s.family != family) {
		return v
	}
	if err := s.mayTurnOn(ctx, token, ref); err != nil {
		v.NotAllowed = refusalText(err)
		return v
	}
	reg, refusal := s.registrationFor(ref, provider, family, in, conn)
	if refusal != "" {
		v.Refusal = refusal
		return v
	}
	if !registered {
		offered, leftOut, refusal, unread := s.databaseOffer(ctx, family, conn)
		if unread != nil {
			log.Printf("databases of %s/%s/%s: %s", ref.k8sCluster, ref.namespace, ref.name, redact(unread, conn.Password))
		}
		if refusal != "" {
			v.Refusal, v.LeftOut = refusal, leftOut
			return v
		}
		for _, name := range offered {
			d := offeredDatabase{Name: name}
			if family == familyPostgres {
				d.Slot = slotName(name)
			}
			v.Databases = append(v.Databases, d)
		}
		v.LeftOut = leftOut
	}
	v.Account, v.Address = reg.User, net.JoinHostPort(reg.Host, reg.Port)
	v.Slot, v.Publication = reg.Slot, reg.Publication
	return v
}

// unlistedReason says why DBTrail's list of databases, comma-separated and
// trimmed on both sides (splitSchemas in internal/console, recordedSchemas
// here), cannot hold the name as it is: one of the unlisted* words, "" when
// it can. On PostgreSQL the name is one value, and is left out by the same
// rule, so the two families offer alike. A name that is not valid UTF-8
// (a SQL_ASCII PostgreSQL database can have one) comes back from the
// browser changed and could never match. MySQL and MariaDB names are at most
// 64 characters, PostgreSQL's 63 bytes.
func unlistedReason(family, name string) string {
	switch {
	case !utf8.ValidString(name):
		return unlistedNotUTF8
	case name == "":
		return unlistedEmpty
	case strings.ContainsAny(name, "\n\r"):
		return unlistedLineBreak
	case strings.Contains(name, ","):
		return unlistedComma
	case strings.ContainsFunc(name, func(r rune) bool { return r < ' ' || r == 0x7f }):
		return unlistedControl
	case name != strings.TrimSpace(name):
		return unlistedEdgeSpace
	case family == familyPostgres && len(name) > 63, family != familyPostgres && utf8.RuneCountInString(name) > 64:
		return unlistedTooLong
	}
	return ""
}

// databaseOffer is which databases the button offers for an instance DBTrail
// does not have, read from the instance now: the status answer and the click
// both use it. It offers none, and refuses nothing, on PostgreSQL when
// OpenEverest publishes a database name: that one is recorded. Else a list
// that cannot be read, or that has nothing to offer, is a refusal: on MySQL
// and MariaDB a server added with no list records every database, and
// DBTrail's own login could then not be created from the tab. unread is why
// the list could not be read, for the log; refusal already says it.
func (s *server) databaseOffer(ctx context.Context, family string, conn *connection) (offered []string, leftOut []leftOutDatabase, refusal string, unread error) {
	if family == familyPostgres && publishedDatabase(conn) != "" {
		return nil, nil, "", nil
	}
	have, err := s.listDatabases(ctx, conn, s.skipCAVerify, family)
	if err != nil {
		return nil, nil, "the plugin could not read which databases this instance has, which it needs to offer them here: " +
			databasesUnread(ctx, err, !s.skipCAVerify, conn.Password, family), err
	}
	for _, name := range have {
		if why := unlistedReason(family, name); why != "" {
			leftOut = append(leftOut, leftOutDatabase{Name: name, Reason: why})
		} else if !slices.Contains(offered, name) {
			offered = append(offered, name)
		}
	}
	switch {
	case len(offered) > 0:
		return offered, leftOut, "", nil
	case len(leftOut) > 0:
		return nil, leftOut, "none of the databases of this instance has a name DBTrail's list of databases can hold as it is, so none is offered. " +
			"Rename one, or add it in the DBTrail pod with dbtrail server add" + addDatabaseFlag(family), nil
	case family == familyPostgres:
		return nil, nil, "OpenEverest publishes no database name for this instance, and DBTrail records one PostgreSQL database per server, " +
			"but the account OpenEverest publishes may connect to no database here that the plugin can offer. Add it with dbtrail server add -d <database>", nil
	}
	return nil, nil, "this instance has no database of its own yet (the system schemas are not recorded). Create one, and the tab offers it", nil
}

// addDatabaseFlag is what dbtrail server add needs to name the database, on
// PostgreSQL.
func addDatabaseFlag(family string) string {
	if family == familyPostgres {
		return " -d <database>"
	}
	return ""
}

// databasesUnread is why the list of databases could not be read, without
// the password, and the other way to add the database.
func databasesUnread(ctx context.Context, err error, verifying bool, password, family string) string {
	var why string
	switch {
	case ctx.Err() != nil:
		why = errPluginTimeout.Error() + " (it was reading the list of databases)"
	case errors.Is(err, context.DeadlineExceeded):
		why = fmt.Sprintf("the database did not answer within %s, the time the plugin gives it to list its databases", probeTimeout)
	case errors.Is(err, errNoCA), errors.Is(err, errBadCA):
		why = strings.Replace(err.Error(), "so its settings were not read", "so the plugin does not read its databases", 1)
	case verifying && certFailure(err):
		why = "the CA certificate OpenEverest publishes does not verify the certificate its server presents. " +
			"Set databaseTLS: encrypt in the plugin's values to read it over TLS without checking the server's identity"
	default:
		why = strings.TrimSuffix(authRemedy(err, verifying), ".")
		if why == "" {
			why = redact(err, password)
		}
	}
	return why + ". Or add it in the DBTrail pod with dbtrail server add" + addDatabaseFlag(family)
}

// quoteFew quotes the first names, and counts the rest: a refusal and its
// log line stay short however many names a request sends.
func quoteFew(names []string) string {
	const few = 5
	quoted := make([]string, 0, min(len(names), few))
	for _, n := range names[:min(len(names), few)] {
		quoted = append(quoted, strconv.Quote(n))
	}
	s := strings.Join(quoted, ", ")
	if len(names) > few {
		s += fmt.Sprintf(" and %d more", len(names)-few)
	}
	return s
}

// chosenDatabases checks the databases a click names against offered, what
// databaseOffer read from the instance at the click: the browser's list is
// never trusted. Names match exactly, as DBTrail's capture compares them;
// a name sent twice counts once. picked is in offered's order. MySQL and
// MariaDB need at least one, PostgreSQL exactly one. status is the refusal's:
// 409 for a name the instance does not offer now, 400 for a wrong count.
func chosenDatabases(family string, offered, chosen []string) (picked []string, status int, refusal string) {
	var missing []string
	for _, name := range chosen {
		if !slices.Contains(offered, name) && !slices.Contains(missing, name) {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		what := "the database " + quoteFew(missing) + " is not one"
		if len(missing) > 1 {
			what = "the databases " + quoteFew(missing) + " are not ones"
		}
		return nil, http.StatusConflict, what + " this instance has now that the plugin can offer, so nothing was added. " +
			"The tab reads the list again: choose again from it"
	}
	for _, name := range offered {
		if slices.Contains(chosen, name) {
			picked = append(picked, name)
		}
	}
	switch {
	case family == familyPostgres && len(picked) != 1:
		return nil, http.StatusBadRequest, "choose the one database DBTrail records: it records one PostgreSQL database per server"
	case len(picked) == 0:
		return nil, http.StatusBadRequest, "choose at least one database for DBTrail to record"
	}
	return picked, 0, ""
}

// registrationToken checks the registration token the plugin was given, as
// historyToken does the history token. history is the history token's value,
// used or not.
func registrationToken(value string, present bool, monitoring, history string) (token, problem string) {
	if !present {
		return "", ""
	}
	t := strings.TrimSpace(value)
	if t == "" {
		return "", "the registration token in the plugin's Secret (dbtrail.registrationTokenSecret) is empty"
	}
	for _, r := range t {
		if r <= ' ' || r >= utf8.RuneSelf || r == 0x7f {
			return "", "the registration token has a space, a line break or a character other than printable ASCII inside it; " +
				"DBTrail's registration token is one word of letters and digits"
		}
	}
	for _, o := range []struct{ name, value string }{{"monitoring", monitoring}, {"history", strings.TrimSpace(history)}} {
		if t == o.value {
			return "", "the registration token is the same as the " + o.name + " token, which may not add a database. " +
				"Copy the key registration-token of DBTrail's Secret, not " + o.name + "-token"
		}
	}
	return t, ""
}

// turnOns holds the instances a click is running for. The mutex guards the
// map only and is never held over a request. A second click is refused, not
// queued: waiting would use up its own time. The zero value is ready.
//
// held keeps an instance busy for a while after a click ended: a change of
// login whose answer from DBTrail was lost may still be running there
// (ownlogin.go), and a second click must not replace the password it sent.
type turnOns struct {
	mu sync.Mutex
	// running names the button each running click is of.
	running map[instanceRef]string
	held    map[instanceRef]time.Time
}

// The buttons that share turnOns.
const (
	clickTurnOn   = "turn on"
	clickOwnLogin = "own login"
	clickReports  = "reports"
)

// take takes ref for a click of button. When ref is taken it changes
// nothing and returns the refusal to answer with, and held: the refusal is
// the hold of a click that ended without DBTrail's answer, so which login
// DBTrail uses is not known. Both are read under the lock that refused, so
// they are about the click that was in the way, not about what came after
// it.
func (t *turnOns) take(ref instanceRef, button string) (refusal string, held bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	switch t.running[ref] {
	case "":
	case clickOwnLogin:
		return "a login of DBTrail's own is being created for this database. Wait for that to end: the tab then shows which login DBTrail uses", false
	case clickReports:
		return "reports are being prepared for this database. Wait for that to end: the tab then shows the state of the copy", false
	default:
		return "DBTrail is already being turned on for this database. Wait for that to end: the tab then shows whether it is being recorded", false
	}
	if time.Now().Before(t.held[ref]) {
		return heldText, true
	}
	delete(t.held, ref)
	if t.running == nil {
		t.running = map[instanceRef]string{}
	}
	t.running[ref] = button
	return "", false
}

func (t *turnOns) end(ref instanceRef) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.running, ref)
}

// hold keeps ref busy for d after its running click ends.
func (t *turnOns) hold(ref instanceRef, d time.Duration) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.held == nil {
		t.held = map[instanceRef]time.Time{}
	}
	t.held[ref] = time.Now().Add(d)
}

// heldText is the refusal of a click while ref is held.
const heldText = "a change of the login DBTrail uses for this database ended a moment ago without DBTrail's answer, and may still be running in DBTrail. " +
	"Wait a minute: the tab then shows which login DBTrail uses"

// clusterServiceHost turns a host OpenEverest publishes into the one form
// the plugin registers, <service>.<namespace>.svc, in lower case. DBTrail
// takes that form and the one ending in .cluster.local, and refuses the rest.
// A bare name is a Service of the instance's namespace, and so is
// <service>.<that namespace>; two labels with any other second one can be a
// domain (example.com), so they are refused. An IP address is refused too: it
// has four parts, or a colon.
func clusterServiceHost(host, instanceNS string) (string, error) {
	bad := errors.New("not a service name inside the cluster")
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if h == "" {
		return "", bad
	}
	labels := strings.Split(strings.TrimSuffix(h, ".svc.cluster.local"), ".")
	full := strings.HasSuffix(h, ".svc.cluster.local")
	switch {
	case full && len(labels) == 2:
	case !full && len(labels) == 3 && labels[2] == "svc":
		labels = labels[:2]
	case !full && len(labels) == 2 && labels[1] == instanceNS:
	case !full && len(labels) == 1:
		labels = append(labels, instanceNS)
	default:
		return "", bad
	}
	for _, l := range labels {
		if len(l) > 63 || !dnsLabel.MatchString(l) {
			return "", bad
		}
	}
	return labels[0] + "." + labels[1] + ".svc", nil
}

// slotName is the replication slot DBTrail records a PostgreSQL database
// from: the name `dbtrail server add` gives it (pgDefaultSlot in
// consoleapp/server_cmd.go). DBTrail's API takes no default.
func slotName(database string) string {
	var b strings.Builder
	b.WriteString("bintrail_")
	for _, c := range strings.ToLower(database) {
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' {
			b.WriteRune(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()[:min(b.Len(), 63)]
}

// mysqlProxy names what stands between host and MySQL when it is not known
// to pass replication, "" for HAProxy (what DBTrail's docs register for an
// XtraDB Cluster) or no proxy. The published name decides first, since it is
// what gets registered; else the instance's spec.components.proxy.
func mysqlProxy(in *instance, service string) string {
	switch {
	case strings.HasSuffix(service, "-haproxy"):
		return ""
	case strings.HasSuffix(service, "-proxysql"):
		return "ProxySQL"
	case strings.HasSuffix(service, "-router"):
		return "a router"
	}
	const unknown = "a proxy the plugin could not identify (spec.components.proxy)"
	raw := in.Spec.Components
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var c struct {
		Proxy *struct {
			Type     string `json:"type"`
			Replicas *int64 `json:"replicas"`
		} `json:"proxy"`
	}
	if err := json.Unmarshal(raw, &c); err != nil {
		return unknown
	}
	if c.Proxy == nil || (c.Proxy.Replicas != nil && *c.Proxy.Replicas == 0) {
		return ""
	}
	switch typ := strings.TrimSpace(c.Proxy.Type); {
	case strings.EqualFold(typ, "haproxy"):
		return ""
	case strings.EqualFold(typ, "proxysql"):
		return "ProxySQL"
	}
	return unknown
}

// registration is the body of DBTrail's POST /api/servers. These are the only
// fields the plugin sets, all of them in the registration token's list
// (registrationFields in internal/console/registration_token.go). It holds a
// password: never log it.
type registration struct {
	Name        string `json:"name"`
	Flavor      string `json:"flavor"`
	Host        string `json:"source_host"`
	Port        string `json:"source_port"`
	User        string `json:"source_user"`
	Password    string `json:"source_password"`
	Database    string `json:"source_database,omitempty"`
	Slot        string `json:"source_slot,omitempty"`
	Publication string `json:"source_publication,omitempty"`
	SSLMode     string `json:"ssl_mode,omitempty"`
	// Schemas are the MySQL or MariaDB databases DBTrail records, comma
	// separated; never sent empty, which DBTrail reads as every database.
	Schemas string `json:"schemas,omitempty"`
}

// registrationFor is what the plugin adds to DBTrail for an instance, or why
// it adds nothing. The status answer and the click both use it, so the tab
// never offers what the click refuses.
func (s *server) registrationFor(ref instanceRef, provider, family string, in *instance, conn *connection) (registration, string) {
	refuse := func(format string, a ...any) (registration, string) {
		return registration{}, fmt.Sprintf(format, a...)
	}
	if s.family == "" {
		return refuse("the plugin does not know which kind of database this DBTrail records: set dbtrail.family")
	}
	if strings.TrimSpace(conn.Host) == "" {
		return refuse("OpenEverest publishes no address for this database")
	}
	host := conn.Host
	if family == familyPostgres {
		// DBTrail records from the primary, never through a pooler.
		primary, unknown := pgPrimaryHost(provider, in, ref)
		switch {
		case unknown, primary == "" && in.pgBouncer() != poolerNo:
			return refuse("the plugin cannot tell this database's primary from a connection pooler, and DBTrail does not record through a pooler. " +
				"Add it with dbtrail server add and the primary's address")
		case primary != "":
			host = primary
		}
	}
	svc, err := clusterServiceHost(host, ref.namespace)
	if err != nil {
		return refuse("OpenEverest publishes the address %q for this database, which is not a service name inside the cluster, such as <service>.%s.svc. "+
			"The plugin adds only those. Add it with dbtrail server add", conn.Host, ref.namespace)
	}
	service, _, _ := strings.Cut(svc, ".")
	r := registration{
		// Two labels cannot hold the instance's name when it has dots, but
		// the namespace has none, so the last part is always it: two
		// instances never share a name.
		Name: ref.name + "." + ref.namespace,
		Host: svc, Port: conn.Port, User: conn.Username, Password: conn.Password,
	}
	switch family {
	case familyPostgres:
		if strings.HasSuffix(service, "-pgbouncer") {
			return refuse("OpenEverest publishes the address %q for this database, which looks like a pgBouncer pooler, and DBTrail does not record through a pooler. "+
				"Add it with dbtrail server add and the primary's address", conn.Host)
		}
		// No ssl_mode: DBTrail refuses it for PostgreSQL, and requires TLS
		// for every PostgreSQL source its registration token adds.
		r.Flavor, r.Publication = "postgres", s.publication
		if d := publishedDatabase(conn); d != "" {
			r.Database, r.Slot = d, slotName(d)
		}
		// Else the click names the database (chosenDatabases).
	default:
		if proxy := mysqlProxy(in, service); proxy != "" {
			return refuse("OpenEverest publishes an address behind %s. DBTrail records a cluster through HAProxy or from the server itself; "+
				"recording through another proxy is not tested, so the plugin does not add it", proxy)
		}
		r.Flavor = "mysql"
		if provider == "mariadb" {
			r.Flavor = "mariadb"
		}
		// Never preferred, DBTrail's default: it goes on in plain text when
		// the server offers no TLS.
		r.SSLMode = "required"
	}
	if r.Port == "" {
		r.Port = defaultPort(family)
	}
	if n, err := strconv.ParseUint(r.Port, 10, 16); err != nil || n == 0 {
		return refuse("OpenEverest publishes the port %q for this database, which is not a port number", conn.Port)
	}
	if strings.TrimSpace(r.User) == "" {
		return refuse("OpenEverest publishes no user for this database, and DBTrail needs one to connect")
	}
	if r.Password == "" {
		return refuse("OpenEverest publishes no password for this database, and DBTrail needs one to connect")
	}
	return r, ""
}

// withheldText replaces a text that could carry a password too short to
// find and replace safely.
const withheldText = "(DBTrail's message is withheld because it could contain the database's password)"

// redactText is redact for DBTrail's texts, which can also carry the
// password as a PostgreSQL URL writes it.
func redactText(msg, password string) string {
	if password == "" {
		return msg
	}
	inURL := strings.TrimPrefix(url.UserPassword("", password).String(), ":")
	for _, p := range []string{password, inURL, url.PathEscape(password), url.QueryEscape(password)} {
		if !strings.Contains(msg, p) {
			continue
		}
		if len(password) < minRedactable {
			return withheldText
		}
		msg = redact(errors.New(msg), p)
	}
	return msg
}

// cutText cuts s to max bytes, on a whole character.
func cutText(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return strings.ToValidUTF8(s[:max], "") + "..."
}

// registrationClient calls DBTrail's web interface with the registration
// token. It has five calls, add, start, sourceLogin (ownlogin.go), firstRead
// and captureAccount (reports.go), and no way to send another route.
// Its fields are set once by config and only read afterwards.
type registrationClient struct {
	base  string
	token string
	// namespace and release name DBTrail's installation, for the command
	// that reads its token in the 401 message ("" when unknown).
	namespace, release string
	http               *http.Client
}

func newRegistrationClient(base, token string) *registrationClient {
	return &registrationClient{
		base:  strings.TrimRight(base, "/"),
		token: token,
		// No timeout of its own: each call carries the click's deadline.
		http: &http.Client{
			// A redirect is answered, not followed: the token and the
			// database's password go only to dbtrail.url.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (c *registrationClient) tokenRefused() error {
	ns, rel := c.namespace, c.release
	if ns == "" {
		ns = "<namespace>"
	}
	if rel == "" {
		rel = "<release>"
	}
	return badGateway("DBTrail's web interface refused the plugin's registration token (HTTP 401). Either the token in the plugin's Secret "+
		"(dbtrail.registrationTokenSecret) is not DBTrail's registration token, or this DBTrail has none: 0.173.0 and earlier do not, so upgrade DBTrail and its chart. "+
		"Read DBTrail's registration token with: kubectl -n %s get secret %s -o jsonpath='{.data.registration-token}' | base64 -d "+
		"(the Secret is named after DBTrail's release unless its chart sets existingSecret). "+
		"If it prints nothing, DBTrail's Secret has no registration-token; if it prints a value, DBTrail's log says why its registration token is off. "+
		"Put the value in the plugin's Secret and restart the plugin.",
		shellWord(ns), shellWord(rel))
}

// errMaybeDone marks a call whose answer did not arrive, or does not say how
// it ended: DBTrail may have done what it was asked.
var errMaybeDone = errors.New("no answer")

// post sends body to path and decodes an answer of status want into out.
// Every error is worded for the tab, without password.
func (c *registrationClient) post(ctx context.Context, path string, body any, password string, want int, out any) error {
	return c.send(ctx, http.MethodPost, path, body, password, want, out)
}

// send is post with the method named: PUT for the one route that takes it
// (reports.go).
func (c *registrationClient) send(ctx context.Context, method, path string, body any, password string, want int, out any) error {
	what := method + " " + path
	b, err := json.Marshal(body)
	if err != nil {
		return &statusError{status: http.StatusInternalServerError, message: "the plugin could not write its request to DBTrail"}
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, bytes.NewReader(b))
	if err != nil {
		return &statusError{status: http.StatusInternalServerError, message: "the plugin could not make its request to DBTrail"}
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	noAnswer := func(err error) error {
		// The error is the transport's: it names the URL, never a header or
		// the body.
		log.Printf("dbtrail %s: %v", what, err)
		if ctx.Err() != nil {
			return fmt.Errorf("%w: %w", errMaybeDone, &statusError{status: http.StatusGatewayTimeout,
				message: fmt.Sprintf("DBTrail did not answer within the %s the plugin gives one click", clickBudget(ctx))})
		}
		return fmt.Errorf("%w: %w", errMaybeDone, badGateway("the connection to DBTrail's web interface at %s failed before its answer arrived", c.base))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if certFailure(err) {
			log.Printf("dbtrail %s: %v", what, err)
			return badGateway("DBTrail's web interface at %s presents a certificate the plugin does not trust, so the plugin did not send it the token or the password", c.base)
		}
		var op *net.OpError
		if errors.As(err, &op) && op.Op == "dial" && ctx.Err() == nil {
			// It never connected, so nothing was sent.
			log.Printf("dbtrail %s: %v", what, err)
			return badGateway("DBTrail's web interface does not answer at %s, so nothing was sent", c.base)
		}
		return noAnswer(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, turnOnMaxAnswer+1))
	if err != nil {
		return noAnswer(err)
	}
	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		if resp.StatusCode != want || len(data) > turnOnMaxAnswer || json.Unmarshal(data, out) != nil {
			log.Printf("dbtrail %s: the answer (HTTP %d, %d bytes) does not decode", what, resp.StatusCode, len(data))
			return c.unreadable(what)
		}
		return nil
	case resp.StatusCode == http.StatusUnauthorized:
		return c.tokenRefused()
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		return badGateway("DBTrail's web interface at %s answered %s with a redirect (HTTP %d). The plugin does not follow redirects, "+
			"so its token and the database's password go only to dbtrail.url: set dbtrail.url to DBTrail's web interface itself", c.base, what, resp.StatusCode)
	}
	var e struct {
		Error string `json:"error"`
		Code  string `json:"code"`
	}
	jsonBody := json.Unmarshal(data, &e) == nil && strings.TrimSpace(e.Error) != "" // else the status says it
	if resp.StatusCode >= 500 && !jsonBody {
		// Not DBTrail's refusal: a proxy's, or a DBTrail that broke halfway.
		log.Printf("dbtrail %s: HTTP %d without DBTrail's error", what, resp.StatusCode)
		return fmt.Errorf("%w: %w", errMaybeDone, badGateway("DBTrail's web interface at %s answered HTTP %d to %s and did not say why", c.base, resp.StatusCode, what))
	}
	// The password goes before the spaces and the end are cut, which could
	// leave a part of it.
	msg := cutText(strings.Join(strings.Fields(redactText(e.Error, password)), " "), turnOnMaxMessage)
	status, text := http.StatusBadGateway, fmt.Sprintf("DBTrail's web interface answered %d to %s", resp.StatusCode, what)
	switch resp.StatusCode {
	case http.StatusBadRequest, http.StatusConflict:
		status, text = resp.StatusCode, "DBTrail did not accept it"
	case http.StatusForbidden:
		text = "DBTrail refused it (HTTP 403)"
	}
	if msg != "" {
		text += ": " + msg
	}
	// The code is a word of DBTrail's list, and a word of another list is
	// only compared, never shown.
	return &statusError{status: status, message: text, upstream: resp.StatusCode, code: e.Code, jsonBody: jsonBody}
}

// unreadable is an answer that says it went well and cannot be read.
func (c *registrationClient) unreadable(what string) error {
	return fmt.Errorf("%w: %w", errMaybeDone, badGateway("DBTrail's web interface at %s answered %s with something the plugin cannot read (check that dbtrail.url names it)", c.base, what))
}

// add adds a server and returns it as DBTrail saved it.
func (c *registrationClient) add(ctx context.Context, r registration) (dbtrailServer, error) {
	var out dbtrailServer
	if err := c.post(ctx, "/api/servers", r, r.Password, http.StatusCreated, &out); err != nil {
		return out, err
	}
	if out.ID == "" {
		return out, c.unreadable("POST /api/servers")
	}
	return out, nil
}

// failedCheck is one of DBTrail's checks that keeps the capture from
// starting, or warns (DoctorCheck in internal/console/monitor.go).
type failedCheck struct {
	Name        string `json:"name"`
	Detail      string `json:"detail,omitempty"`
	Remediation string `json:"remediation,omitempty"`
}

// startAnswer is DBTrail's answer to a start (monitorStartResponse in
// internal/console/servers_api.go). DBTrail answers 200 with started:false
// when a check failed.
type startAnswer struct {
	Started *bool         `json:"started"`
	Doctor  doctorReport  `json:"doctor"`
	Monitor monitorStatus `json:"monitor"`
}

// doctorReport is DBTrail's report of its checks (DoctorReport in
// internal/console/monitor.go), as a start and a change of login return it.
type doctorReport struct {
	Checks []struct {
		failedCheck
		Status   string `json:"status"`
		Optional bool   `json:"optional"`
	} `json:"checks"`
	FixBlock string   `json:"fix_block"`
	FixNotes []string `json:"fix_notes"`
}

// split returns the failed checks and the warnings that are not optional,
// each text passed through clean.
func (d doctorReport) split(clean func(string) string) (failed, warnings []failedCheck) {
	for _, c := range d.Checks {
		check := failedCheck{Name: clean(c.Name), Detail: clean(c.Detail), Remediation: clean(c.Remediation)}
		switch {
		case c.Status == "fail":
			failed = append(failed, check)
		case c.Status == "warn" && !c.Optional:
			warnings = append(warnings, check)
		}
	}
	return failed, warnings
}

// start starts a server's capture, after DBTrail's own checks.
func (c *registrationClient) start(ctx context.Context, id, password string) (startAnswer, error) {
	var out startAnswer
	if id == "" {
		return out, badGateway("DBTrail listed this database's server without an id, so the plugin cannot start it")
	}
	path := "/api/servers/" + url.PathEscape(id) + "/monitor/start"
	if err := c.post(ctx, path, struct{}{}, password, http.StatusOK, &out); err != nil {
		return out, err
	}
	if out.Started == nil {
		return out, c.unreadable("POST " + path)
	}
	return out, nil
}

// turnOnResponse is the answer to a click that reached DBTrail's checks.
type turnOnResponse struct {
	// Started: DBTrail's checks passed and the capture was launched.
	Started bool `json:"started"`
	// AlreadyOn: it was running, or DBTrail was retrying it by itself.
	AlreadyOn bool `json:"already_on,omitempty"`
	// ChoiceUnused: the click named databases, but DBTrail had the server
	// already (another click, or someone, added it), so it records the
	// ones saved in it.
	ChoiceUnused bool `json:"choice_unused,omitempty"`
	// Added: this click added the server.
	Added  bool   `json:"added"`
	Server string `json:"server"`
	State  string `json:"state,omitempty"`
	// SnapshotCommand takes the first full read of the copy, which a start
	// does not: a command to paste in the DBTrail pod.
	SnapshotCommand string `json:"snapshot_command,omitempty"`
	// Checks are the failed ones when it did not start; FixBlock is, on
	// PostgreSQL, DBTrail's one block of SQL to paste, and FixNotes what the
	// block leaves out. Nothing here was run.
	Checks   []failedCheck `json:"checks,omitempty"`
	FixBlock string        `json:"fix_block,omitempty"`
	FixNotes []string      `json:"fix_notes,omitempty"`
	// Warnings are what the checks warned about, started or not: a table
	// without a primary key, for one. The optional ones are left out.
	Warnings []failedCheck `json:"warnings,omitempty"`
	// Reports is how preparing reports went, when the click asked for it and
	// the capture is on (reports.go); left out otherwise.
	Reports *reportsResult `json:"reports,omitempty"`
}

// POST /api/turn-on?k8sCluster=&namespace=&instance=
//
// Adds the instance to DBTrail when it is not there, and starts its capture.
// The body may name the databases to record, {"databases": [...]}, checked
// against the instance (chosenDatabases), and ask for reports to be prepared
// once the capture is on, {"prepare_reports": true} (reports.go); nothing
// else in it is read.
func (s *server) handleTurnOn(w http.ResponseWriter, r *http.Request) {
	// Not the request's context: a closed browser tab must not cut DBTrail's
	// work off between the add and the start.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), turnOnDeadline)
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
		Databases      []string `json:"databases"`
		PrepareReports bool     `json:"prepare_reports"`
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, turnOnMaxRequest)).Decode(&body); err != nil && !errors.Is(err, io.EOF) {
		writeError(w, &statusError{status: http.StatusBadRequest, message: "the request body is not the plugin's: reload the tab and press again"})
		return
	}
	user := "a user OpenEverest did not confirm"
	resp, err := s.turnOn(ctx, token, ref, body.Databases, body.PrepareReports, &user)
	where := fmt.Sprintf("turn on: %s/%s/%s by %q", ref.k8sCluster, ref.namespace, ref.name, user)
	if err != nil {
		// Worded for the tab, without the password.
		log.Printf("%s: %v", where, err)
		writeError(w, err)
		return
	}
	log.Printf("%s: server %q, added %t, started %t, already on %t, failed checks %d, warnings %d",
		where, resp.Server, resp.Added, resp.Started, resp.AlreadyOn, len(resp.Checks), len(resp.Warnings))
	// Quoted: DBTrail's texts have line breaks. The password is out already.
	for _, c := range resp.Checks {
		log.Printf("%s: failed check %q: %q", where, c.Name, c.Detail)
	}
	for _, c := range resp.Warnings {
		log.Printf("%s: warning %q: %q", where, c.Name, c.Detail)
	}
	if resp.Reports != nil {
		log.Printf("%s: reports: %s", where, resp.Reports.logLine())
	}
	writeJSON(w, http.StatusOK, resp)
}

// turnOn runs one click. chosen are the databases the browser names, used
// only for a database DBTrail does not have yet. reports: once the capture is
// on, also prepare reports (startReports). It sets user once OpenEverest
// accepted the token.
func (s *server) turnOn(ctx context.Context, token string, ref instanceRef, chosen []string, reports bool, user *string) (turnOnResponse, error) {
	var none turnOnResponse
	fail := func(status int, format string, a ...any) (turnOnResponse, error) {
		return none, &statusError{status: status, message: fmt.Sprintf(format, a...)}
	}
	t, err := s.clickTarget(ctx, token, ref, user, clickTurnOnDoing)
	if err != nil {
		return none, err
	}
	in, provider, family, conn := t.in, t.provider, t.family, t.conn
	// Only a user who may turn it on gets this far, so no
	// one else can hold an instance's turn.
	if refusal, _ := s.turnOns.take(ref, clickTurnOn); refusal != "" {
		return fail(http.StatusConflict, "%s", refusal)
	}
	defer s.turnOns.end(ref)

	saved, err := s.findSaved(ctx, ref, provider, family, in, conn)
	if err != nil {
		return none, err
	}
	added := false
	if saved == nil {
		reg, refusal := s.registrationFor(ref, provider, family, in, conn)
		if refusal != "" {
			return fail(http.StatusUnprocessableEntity, "%s", refusal)
		}
		// Read again under the instance's turn: what the tab offered may
		// have changed since.
		offered, _, refusal, _ := s.databaseOffer(ctx, family, conn)
		if refusal != "" {
			return fail(http.StatusUnprocessableEntity, "%s", refusal)
		}
		if offered != nil {
			picked, status, refusal := chosenDatabases(family, offered, chosen)
			if refusal != "" {
				return fail(status, "%s", refusal)
			}
			if family == familyPostgres {
				reg.Database, reg.Slot = picked[0], slotName(picked[0])
			} else {
				reg.Schemas = strings.Join(picked, ",")
			}
		}
		created, err := s.registration.add(ctx, reg)
		switch {
		case err == nil:
			// What DBTrail saved must be what the status card finds, or the
			// next click would add it again.
			m := s.matchInstance([]dbtrailServer{created}, ref, family, conn, primaryOf(provider, in, ref))
			if len(m.found) != 1 || m.unsure {
				return fail(http.StatusBadGateway, "DBTrail added the server %s with another address than this database's, so the plugin did not start it. Check it in DBTrail's server list", created.Name)
			}
			// DBTrail's answer to an add does not repeat the account.
			created.SourceUser = reg.User
			saved, added = &created, true
		case isStatus(err, http.StatusConflict):
			// The name may be another plugin pod's add of this very
			// database, a moment ago.
			again, findErr := s.findSaved(ctx, ref, provider, family, in, conn)
			if findErr != nil {
				return none, findErr
			}
			if again == nil {
				return none, wrapStatus(err, "", " (the plugin adds this database under the name "+reg.Name+")")
			}
			saved = again
		case errors.Is(err, errMaybeDone):
			after := ". The database may have been added to DBTrail. " + turnOnAgain
			if isStatus(err, http.StatusGatewayTimeout) {
				after += " If it takes this long every time, add it with dbtrail server add in the DBTrail pod."
			}
			return none, wrapStatus(err, "", after)
		default:
			return none, err
		}
	}

	resp := turnOnResponse{Added: added, Server: saved.Name}
	// A server DBTrail had already keeps its own list: the choice is not used.
	resp.ChoiceUnused = !added && len(chosen) > 0
	if !added {
		st, err := s.dbtrail.monitor(ctx, saved.ID)
		if err != nil {
			return none, badGateway("DBTrail has this database as %s, and its capture state could not be read, so the plugin did not start it: %s", saved.Name, err)
		}
		switch {
		case st.State == "stopped", st.State == "failed" && !st.Retrying:
		case st.State == "running", st.State == "pending", st.State == "stalled", st.State == "lost_position", st.State == "failed":
			resp.AlreadyOn, resp.State = true, st.State
			if reports && (st.State == "running" || st.State == "pending") {
				r := s.startReports(ctx, ref, family, *saved, false, conn.Password)
				resp.Reports = &r
			}
			return resp, nil
		default:
			return fail(http.StatusBadGateway, "DBTrail has this database as %s, in a state this plugin does not know (%q), so it did not start it", saved.Name, st.State)
		}
	}

	had := "DBTrail has this database as " + saved.Name
	if added {
		had = "The database was added to DBTrail as " + saved.Name
	}
	ans, err := s.registration.start(ctx, saved.ID, conn.Password)
	if errors.Is(err, errMaybeDone) {
		after := ", so its recording may or may not have started. " + turnOnAgain
		if isStatus(err, http.StatusGatewayTimeout) {
			after += " If it takes this long every time, run this in the DBTrail pod:" + strings.TrimRight(commandLine(serverCommand("server start", saved.Name)), "\n")
		}
		return none, wrapStatus(err, had+". ", after)
	}
	if err != nil {
		return none, wrapStatus(err, had+", but it is not being recorded. ", ". Pressing Turn on DBTrail again tries again")
	}
	resp.Started, resp.State = *ans.Started, ans.Monitor.State
	clean := func(v string) string { return cutText(redactText(v, conn.Password), turnOnMaxCheck) }
	resp.Checks, resp.Warnings = ans.Doctor.split(clean)
	if resp.Started {
		resp.SnapshotCommand = serverCommand("snapshot run", saved.Name)
		if reports {
			r := s.startReports(ctx, ref, family, *saved, added, conn.Password)
			resp.Reports = &r
		}
		return resp, nil
	}
	if len(resp.Checks) == 0 {
		return fail(http.StatusBadGateway, "%s, but it is not being recorded: DBTrail did not start it and did not say why. DBTrail's log may", had)
	}
	// The block is whole or not there: SQL with a part cut or replaced must
	// not be pasted.
	if redactText(ans.Doctor.FixBlock, conn.Password) == ans.Doctor.FixBlock {
		resp.FixBlock = ans.Doctor.FixBlock
	} else {
		resp.FixNotes = append(resp.FixNotes, "DBTrail wrote commands that fix this, not shown here because they could contain the database's password.")
	}
	for _, n := range ans.Doctor.FixNotes {
		resp.FixNotes = append(resp.FixNotes, clean(n))
	}
	return resp, nil
}

// serverCommand is a dbtrail command on a saved server, to paste in a shell.
// The name is quoted, and one that starts with a dash is not read as a flag.
func serverCommand(verb, name string) string {
	if strings.HasPrefix(name, "-") {
		verb += " --"
	}
	return "dbtrail " + verb + " " + shellWord(name)
}

// primaryOf is pgPrimaryHost's host, "" off PostgreSQL behind a pooler.
func primaryOf(provider string, in *instance, ref instanceRef) string {
	host, _ := pgPrimaryHost(provider, in, ref)
	return host
}

// clicked is the instance a click is for, as clickTarget read it.
type clicked struct {
	in               *instance
	provider, family string
	conn             *connection
}

// clickTarget reads what a click that changes something needs, as the user,
// and refuses one this DBTrail cannot serve or this user may not make: the
// same permission for every button (mayTurnOn), checked before DBTrail is
// called at all. doing words the refusal of a user who may not read the
// connection details. It sets user once OpenEverest accepted the token.
func (s *server) clickTarget(ctx context.Context, token string, ref instanceRef, user *string, doing string) (clicked, error) {
	var none clicked
	fail := func(status int, format string, a ...any) (clicked, error) {
		return none, &statusError{status: status, message: fmt.Sprintf(format, a...)}
	}
	switch {
	case s.dbtrail == nil:
		return fail(http.StatusServiceUnavailable, "no DBTrail is set for this plugin (dbtrail.url)")
	case s.registration == nil:
		if s.registrationProblem != "" {
			return fail(http.StatusServiceUnavailable, "%s. The plugin was given one it cannot use: %s", turnOnNotSetUp, s.registrationProblem)
		}
		return fail(http.StatusServiceUnavailable, "%s", turnOnNotSetUp)
	}
	in, err := s.everest.getInstance(ctx, token, ref)
	if err != nil {
		return none, err
	}
	*user = tokenSubject(token)
	provider := strings.TrimSpace(in.Spec.ProviderRef.Name)
	family := providerFamily(provider)
	switch {
	case family == "":
		return fail(http.StatusNotFound, "DBTrail does not record this kind of database")
	case s.family != "" && s.family != family:
		return fail(http.StatusNotFound, "this DBTrail installation records a different kind of database")
	case ref.k8sCluster != s.k8sCluster:
		return fail(http.StatusNotFound, "this database runs in the OpenEverest cluster %s and DBTrail in %s, and DBTrail reaches databases of its own cluster only", ref.k8sCluster, s.k8sCluster)
	}
	conn, err := s.everest.getConnection(ctx, token, ref)
	if isStatus(err, http.StatusForbidden) {
		return fail(http.StatusForbidden, "you may not read this database's connection details in OpenEverest, so you cannot %s: DBTrail connects with them", doing)
	}
	if err != nil {
		return none, err
	}
	if err := s.mayTurnOn(ctx, token, ref); err != nil {
		return none, permissionRefusal(err, doing)
	}
	return clicked{in: in, provider: provider, family: family, conn: conn}, nil
}

// clickTurnOnDoing is what Turn on DBTrail's refusals say the user does.
const clickTurnOnDoing = "turn on DBTrail for it"

// permissionRefusal words mayTurnOn's refusal for the button pressed:
// mayTurnOn's own texts are Turn on DBTrail's, which the status answer shows
// too.
func permissionRefusal(err error, doing string) error {
	var se *statusError
	if doing == clickTurnOnDoing || !errors.As(err, &se) {
		return err
	}
	if se.message == notAllowedText {
		return &statusError{status: se.status, message: "you may not update this database in OpenEverest (action update on instances), so you cannot " + doing}
	}
	const prefix = "whether you may turn on DBTrail for this database could not be checked"
	if rest, ok := strings.CutPrefix(se.message, prefix); ok {
		return &statusError{status: se.status, message: "whether you may " + strings.TrimSuffix(doing, " for it") + " for this database could not be checked" + rest,
			upstream: se.upstream, code: se.code, jsonBody: se.jsonBody}
	}
	return err
}

// findSaved reads DBTrail's list and returns the one server that records the
// instance, nil when there is none, and an error when the plugin cannot tell.
func (s *server) findSaved(ctx context.Context, ref instanceRef, provider, family string, in *instance, conn *connection) (*dbtrailServer, error) {
	servers, err := s.dbtrail.servers(ctx)
	if err != nil {
		return nil, badGateway("%s", err.Error())
	}
	return s.findSavedIn(servers, ref, provider, family, in, conn)
}

// findSavedIn is findSaved on a list already read.
func (s *server) findSavedIn(servers []dbtrailServer, ref instanceRef, provider, family string, in *instance, conn *connection) (*dbtrailServer, error) {
	m := s.matchInstance(servers, ref, family, conn, primaryOf(provider, in, ref))
	conflict := func(format string, a ...any) (*dbtrailServer, error) {
		return nil, &statusError{status: http.StatusConflict, message: fmt.Sprintf(format, a...)}
	}
	switch {
	case len(m.found) == 0:
		return nil, nil
	case len(m.found) > 1:
		names := make([]string, 0, len(m.found))
		for _, f := range m.found {
			names = append(names, f.Name)
		}
		return conflict("more than one DBTrail server may record this database (%s), so the plugin changed nothing. Check them in DBTrail's server list", strings.Join(names, ", "))
	case m.unsure:
		return conflict("the DBTrail server %s may record this database, but it was saved with a host name that names no namespace "+
			"and the plugin does not know DBTrail's (dbtrail.namespace), so the plugin changed nothing", m.found[0].Name)
	case m.found[0].ID == "":
		return nil, badGateway("DBTrail listed the server that records this database without an id, so the plugin changed nothing")
	}
	return &m.found[0], nil
}

// wrapStatus puts before and after around the message of a *statusError and
// keeps the rest of it: its status, what DBTrail answered, and its mark.
func wrapStatus(err error, before, after string) error {
	var se *statusError
	if !errors.As(err, &se) {
		return err
	}
	return &statusError{status: se.status, message: before + strings.TrimSuffix(se.message, ".") + after,
		upstream: se.upstream, code: se.code, jsonBody: se.jsonBody, unknown: se.unknown}
}

// clickBudgetKey carries the time a click is given, for the words of a
// call that ran out of it; without it, Turn on DBTrail's.
type clickBudgetKey struct{}

func clickBudget(ctx context.Context) time.Duration {
	if d, ok := ctx.Value(clickBudgetKey{}).(time.Duration); ok {
		return d
	}
	return turnOnDeadline
}
