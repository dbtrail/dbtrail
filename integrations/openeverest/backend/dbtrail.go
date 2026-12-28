package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"
)

const dbtrailRequestTimeout = 5 * time.Second

// dbtrailServer is the part of a saved server (GET /api/servers) the plugin
// reads. The web interface never sends passwords there.
type dbtrailServer struct {
	ID         string `json:"id"`
	Name       string `json:"name"`
	Flavor     string `json:"flavor"`
	HasSource  bool   `json:"has_source"`
	SourceHost string `json:"source_host"`
	SourcePort string `json:"source_port"`
	// SourceDatabase is the database a PostgreSQL server captures from.
	SourceDatabase string `json:"source_database"`
	// PGPortRefused is why DBTrail's PostgreSQL port does not serve the
	// server ("" when it does): one added with the registration token has no
	// answer yet to whether the port may forward to it.
	PGPortRefused string `json:"pg_port_refused"`

	// The fields below are in the monitoring token's full view only (the
	// history and registration tokens get a shorter one), and are read by
	// the own-login button (ownlogin.go). SourceUser is the account DBTrail
	// connects with now; Schemas the comma-separated databases a MySQL or
	// MariaDB server records ("" for every one); SSLMode the TLS it requires
	// of a MySQL or MariaDB source ("" for the default, preferred).
	SourceUser string `json:"source_user,omitempty"`
	Schemas    string `json:"schemas,omitempty"`
	SSLMode    string `json:"ssl_mode,omitempty"`
	// RouteUser is the separate account DBTrail's port forwards with, and
	// RouteIsCapture says that account is the capture account itself.
	RouteUser      string `json:"route_user,omitempty"`
	RouteIsCapture bool   `json:"route_is_capture,omitempty"`
	// SourcePublication is the publication a PostgreSQL server reads.
	SourcePublication string `json:"source_publication,omitempty"`
}

// monitorStatus is a server's capture state (GET /api/servers/{id}/monitor).
// The fields are DBTrail's MonitorStatus (internal/console/monitor.go).
type monitorStatus struct {
	State     string `json:"state"`
	LastError string `json:"last_error,omitempty"`
	Since     string `json:"since,omitempty"`
	// Retrying: a failed capture DBTrail retries by itself. False on a
	// failed one, it gave up or never started: it waits for a manual start.
	Retrying bool `json:"retrying,omitempty"`
	// Phase names the startup step a pending capture is in, PhaseDetail
	// qualifies it.
	Phase       string `json:"phase,omitempty"`
	PhaseDetail string `json:"phase_detail,omitempty"`
}

// dbtrailClient reads DBTrail's web interface with its read-only monitoring
// token, sent as Authorization: Bearer on every request. The token holds
// servers:read and status:read and only GET requests, which is all the
// plugin sends. There is no login and no session.
type dbtrailClient struct {
	base  string
	token string
	// namespace and release name DBTrail's installation, for the command
	// that reads its token in the 401 message ("" when unknown).
	namespace, release string
	http               *http.Client
}

func newDBTrailClient(base, token string) *dbtrailClient {
	return &dbtrailClient{
		base:  strings.TrimRight(base, "/"),
		token: token,
		http: &http.Client{
			Timeout: dbtrailRequestTimeout,
			// A redirect is answered, not followed: the token goes only to
			// dbtrail.url, and the tab says where DBTrail pointed instead.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

// notAPI is a 200 that is not DBTrail's web interface answering: another
// service behind dbtrail.url, or a proxy's page.
func (c *dbtrailClient) notAPI(path string) error {
	return &notAPIError{text: fmt.Sprintf("DBTrail's web interface at %s answered something that is not its API to GET %s: check that dbtrail.url names DBTrail's web interface", c.base, path)}
}

// notAPIError is notAPI's error, so a caller can tell it apart.
type notAPIError struct{ text string }

func (e *notAPIError) Error() string { return e.text }

// errDBTrailToken is the web interface refusing the token (HTTP 401).
var errDBTrailToken = errors.New("DBTrail's web interface refused the plugin's monitoring token")

// monitoringToken checks the token the plugin was given and returns it
// without the spaces and line breaks around it: a value read from a file
// usually ends in a line break, and DBTrail trims its own copy the same way.
// A token with a space, a control character or a non-ASCII character inside
// it could never be sent as an HTTP header, or never match.
func monitoringToken(value string) (string, error) {
	t := strings.TrimSpace(value)
	if t == "" {
		return "", errors.New("DBTRAIL_URL is set and DBTRAIL_TOKEN is empty: the plugin needs DBTrail's monitoring token " +
			"(the key monitoring-token of the Secret of DBTrail's chart, copied into the plugin's Secret dbtrail.tokenSecret)")
	}
	for _, r := range t {
		if r <= ' ' || r >= utf8.RuneSelf || r == 0x7f {
			return "", errors.New("DBTRAIL_TOKEN has a space, a line break or a character other than printable ASCII inside it; " +
				"DBTrail's monitoring token is one word of letters and digits")
		}
	}
	return t, nil
}

// readTokenCommand is the command that prints DBTrail's monitoring token,
// with placeholders for what the plugin does not know.
func (c *dbtrailClient) readTokenCommand() string {
	return secretKeyCommand(c.namespace, c.release, "monitoring-token")
}

// secretKeyCommand is the command that prints key of DBTrail's Secret, which
// DBTrail's charts name after the release unless existingSecret names one,
// with placeholders for what the plugin does not know.
func secretKeyCommand(namespace, release, key string) string {
	if namespace == "" {
		namespace = "<namespace>"
	}
	if release == "" {
		release = "<release>"
	}
	return fmt.Sprintf("kubectl -n %s get secret %s -o jsonpath='{.data.%s}' | base64 -d", shellWord(namespace), shellWord(release), key)
}

// portPasswordCommand prints the password of DBTrail's port on its charts,
// the key port-password, and a line break after it.
func portPasswordCommand(namespace, release string) string {
	return secretKeyCommand(namespace, release, "port-password") + "; echo"
}

// tokenRefused is the 401 message. A wrong token and a DBTrail too old to
// know the monitoring token answer the same 401, so it names both.
func (c *dbtrailClient) tokenRefused() error {
	return fmt.Errorf("%w (HTTP 401). Either the token in the plugin's Secret (dbtrail.tokenSecret) is not DBTrail's, "+
		"or this DBTrail does not support the monitoring token yet: 0.171.0 and earlier do not, so upgrade DBTrail. "+
		"Read DBTrail's token with: %s "+
		"(the Secret is named after DBTrail's release unless its chart sets existingSecret). "+
		"If it prints nothing, DBTrail's Secret has no monitoring token: upgrade DBTrail's chart, or add the key to your own Secret. "+
		"Put the value in the plugin's Secret and restart the plugin.",
		errDBTrailToken, c.readTokenCommand())
}

// consoleMessage is the "error" field of a web interface's JSON error,
// cut to one line of a few hundred characters; "" when there is none.
func consoleMessage(body io.Reader) string {
	var e struct {
		Error string `json:"error"`
	}
	if json.NewDecoder(io.LimitReader(body, 1<<14)).Decode(&e) != nil {
		return ""
	}
	msg := strings.Join(strings.Fields(e.Error), " ")
	if len(msg) > 300 {
		msg = strings.ToValidUTF8(msg[:300], "") + "..."
	}
	return msg
}

// get reads path with the token. A 401 is final: the token does not change
// while the plugin runs, so asking again would only be refused again.
func (c *dbtrailClient) get(ctx context.Context, path string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		// The URL is the configured one; the error is the transport's and
		// carries no header, so the token never reaches the log.
		log.Printf("dbtrail GET %s: %v", path, err)
		switch {
		case ctx.Err() != nil:
			return fmt.Errorf("%w, waiting for DBTrail's web interface", errPluginTimeout)
		case certFailure(err):
			return fmt.Errorf("DBTrail's web interface at %s presents a certificate the plugin does not trust, so the plugin did not send it the token", c.base)
		}
		return fmt.Errorf("DBTrail's web interface does not answer at %s", c.base)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusOK:
		if err := json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out); err != nil {
			log.Printf("dbtrail GET %s: the answer does not decode: %v", path, err)
			return c.notAPI(path)
		}
		return nil
	case resp.StatusCode == http.StatusUnauthorized:
		return c.tokenRefused()
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		where := strings.Join(strings.Fields(resp.Header.Get("Location")), "")
		if len(where) > 200 {
			where = strings.ToValidUTF8(where[:200], "") + "..."
		}
		text := fmt.Sprintf("DBTrail's web interface at %s answered GET %s with a redirect (HTTP %d)", c.base, path, resp.StatusCode)
		if where != "" {
			text += " to " + where
		}
		return errors.New(text + ". The plugin does not follow redirects, so its token goes only to dbtrail.url: set dbtrail.url to DBTrail's web interface itself")
	}
	msg := consoleMessage(resp.Body)
	text := fmt.Sprintf("DBTrail's web interface answered %d to GET %s", resp.StatusCode, path)
	if msg != "" {
		text += ": " + msg
	}
	if resp.StatusCode == http.StatusNotFound && path == "/api/servers" {
		text += ". Check that dbtrail.url names DBTrail's web interface"
	}
	return &answerError{status: resp.StatusCode, text: text}
}

// answerError is DBTrail's web interface answering a status other than 200,
// 401 or a redirect, so a caller can tell a route this DBTrail does not have
// (404) from one it refuses. Its text is what get always said.
type answerError struct {
	status int
	text   string
}

func (e *answerError) Error() string { return e.text }

// answeredStatus is the HTTP status of DBTrail's answer behind err, 0 when
// err is not one (DBTrail did not answer, or the token was refused).
func answeredStatus(err error) int {
	var a *answerError
	if errors.As(err, &a) {
		return a.status
	}
	return 0
}

func (c *dbtrailClient) servers(ctx context.Context) ([]dbtrailServer, error) {
	servers, _, err := c.serversAndPort(ctx)
	return servers, err
}

// serversAndPort is servers with what the same answer says of DBTrail's
// port for SQL clients (sql_port_on): portOff is true only when DBTrail
// says the port is set to off. A DBTrail that does not say (0.175.0 and
// earlier, or one that cannot tell) and a value that is no true or false
// read as not off, so the tab shows what it showed before.
func (c *dbtrailClient) serversAndPort(ctx context.Context) (servers []dbtrailServer, portOff bool, err error) {
	// An answer without "servers" is not DBTrail's list, and must not read
	// as a DBTrail that records nothing.
	var raw map[string]json.RawMessage
	if err := c.get(ctx, "/api/servers", &raw); err != nil {
		return nil, false, err
	}
	list, ok := raw["servers"]
	if !ok {
		return nil, false, c.notAPI("/api/servers")
	}
	if err := json.Unmarshal(list, &servers); err != nil {
		log.Printf("dbtrail GET /api/servers: %v", err)
		return nil, false, c.notAPI("/api/servers")
	}
	if word, ok := raw["sql_port_on"]; ok {
		var on *bool
		if json.Unmarshal(word, &on) == nil && on != nil {
			portOff = !*on
		}
	}
	return servers, portOff, nil
}

// portOffText is what the tab says in place of the connection line when
// DBTrail's port for SQL clients is set to off: nothing answers on it, for
// any server. The plugin does not turn it on.
func portOffText(family string) string {
	port := "DBTrail's MySQL port"
	if family == familyPostgres {
		port = "DBTrail's PostgreSQL port"
	}
	return port + " is turned off, so a connection to it is refused. " +
		"To turn it on, run dbtrail port on in the DBTrail pod. The plugin does not turn it on."
}

func (c *dbtrailClient) monitor(ctx context.Context, id string) (monitorStatus, error) {
	path := "/api/servers/" + url.PathEscape(id) + "/monitor"
	var out struct {
		Monitor *monitorStatus `json:"monitor"`
	}
	if err := c.get(ctx, path, &out); err != nil {
		return monitorStatus{}, err
	}
	if out.Monitor == nil {
		return monitorStatus{}, c.notAPI(path)
	}
	return *out.Monitor, nil
}

// baselineState is the part of DBTrail's GET /api/servers/{id}/baseline the
// plugin reads (BaselineStatus, internal/console/baseline_trigger.go): the
// last full read this DBTrail process ran for the server. last_error,
// failure.summary, left_out_tables and the other lists are not read at all,
// because they can carry table names (copy.go).
type baselineState struct {
	State string `json:"state"`
	// Published: the run left a complete copy, even when it then failed to
	// send it on to S3.
	Published   bool         `json:"published"`
	DiskRefused bool         `json:"disk_refused"`
	Failure     *copyFailure `json:"failure"`
	Progress    *struct {
		Line string `json:"line"`
	} `json:"progress"`
	// LeftOutTables is decoded into empty structs: only how many there are
	// is kept, never their names. LeftOutOmitted counts the ones DBTrail did
	// not list.
	LeftOutTables  []struct{} `json:"left_out_tables"`
	LeftOutOmitted int        `json:"left_out_tables_omitted"`
}

// copyFailure is the part of DBTrail's SnapshotFailure the plugin reads: the
// two causes DBTrail names as data.
type copyFailure struct {
	Kind       string `json:"kind"`
	Grant      string `json:"grant"`
	MinVersion string `json:"min_version"`
}

// firstRunReport is the part of DBTrail's GET /api/servers/{id}/first-run
// the plugin reads (FirstRunReport, internal/console/firstrun.go). Its
// snapshot step survives a restart of DBTrail, which the baseline state does
// not: DBTrail reads its snapshot folders for it.
type firstRunReport struct {
	Steps      []firstRunStep `json:"steps"`
	CheckError string         `json:"check_error"`
}

type firstRunStep struct {
	Name  string `json:"name"`
	State string `json:"state"`
	// Detail and Note are read only to find DBTrail's "Could not check for
	// an existing snapshot", never passed on: a failed step's Detail is the
	// error of the read.
	Detail  string       `json:"detail"`
	Note    string       `json:"note"`
	Failure *copyFailure `json:"failure"`
	// SnapshotExists is on the snapshot step alone: whether DBTrail's
	// snapshot folders hold a copy now, whatever the step's state. Nil when
	// DBTrail could not read them, and from a DBTrail that does not send it
	// (0.175.0 and earlier).
	SnapshotExists *bool `json:"snapshot_exists"`
}

func (c *dbtrailClient) baseline(ctx context.Context, id string) (baselineState, error) {
	path := "/api/servers/" + url.PathEscape(id) + "/baseline"
	var out struct {
		Baseline *baselineState `json:"baseline"`
	}
	if err := c.get(ctx, path, &out); err != nil {
		return baselineState{}, err
	}
	if out.Baseline == nil {
		return baselineState{}, c.notAPI(path)
	}
	return *out.Baseline, nil
}

func (c *dbtrailClient) firstRun(ctx context.Context, id string) (firstRunReport, error) {
	path := "/api/servers/" + url.PathEscape(id) + "/first-run"
	// DBTrail always sends "steps" (null beside check_error): an answer
	// without it is not DBTrail's report.
	var out struct {
		Steps      *[]firstRunStep `json:"steps"`
		CheckError string          `json:"check_error"`
		Complete   *bool           `json:"complete"`
	}
	if err := c.get(ctx, path, &out); err != nil {
		return firstRunReport{}, err
	}
	if out.Complete == nil {
		return firstRunReport{}, c.notAPI(path)
	}
	r := firstRunReport{CheckError: out.CheckError}
	if out.Steps != nil {
		r.Steps = *out.Steps
	}
	return r, nil
}

// earlierCopy says whether DBTrail's copy-job history for the server (GET
// /api/servers/{id}/copy-jobs, copyJobDTO in internal/console/copy_jobs_api.go)
// names a run that once left a copy. It is read only when the first-run
// list's snapshot step does not say whether a copy exists (readCopy): from a
// DBTrail that does not send snapshot_exists, or one that could not read its
// snapshot folders. Any run that published counts, whatever its
// kind: a full read, an update of the copy, a restore. DBTrail keeps
// the history in a file that outlives a restart, and keeps in it the newest
// full read that worked whatever its cap (capRecords,
// internal/console/baseline_history.go); its retention never removes the
// newest snapshot. Even so the history only says a run once left a copy: it
// does not see a copy made outside DBTrail's jobs (from the command line), a
// snapshot folder that was changed, or files removed by hand. So the tab says
// reports read that copy while it is in the snapshot folder, and says the
// same as a possibility when the history names none. Only "published" is
// decoded; error, summary, why and skip_reason can name tables.
func (c *dbtrailClient) earlierCopy(ctx context.Context, id string) (bool, error) {
	path := "/api/servers/" + url.PathEscape(id) + "/copy-jobs"
	var out struct {
		Jobs *[]struct {
			Published bool `json:"published"`
		} `json:"jobs"`
	}
	if err := c.get(ctx, path, &out); err != nil {
		return false, err
	}
	if out.Jobs == nil {
		return false, c.notAPI(path)
	}
	for _, j := range *out.Jobs {
		if j.Published {
			return true, nil
		}
	}
	return false, nil
}

// normHost reduces a host to compare it: lower case, no trailing dot, and a
// Service name without the cluster suffix, so the forms one Service is
// reached by compare equal. A name with no dot is taken as a Service in ns.
func normHost(host, ns string) string {
	h := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
	if h == "" || net.ParseIP(strings.Trim(h, "[]")) != nil {
		return h
	}
	h = strings.TrimSuffix(h, ".cluster.local")
	h = strings.TrimSuffix(h, ".svc")
	if !strings.Contains(h, ".") && ns != "" {
		h += "." + strings.ToLower(ns)
	}
	return h
}

func defaultPort(family string) string {
	if family == familyPostgres {
		return "5432"
	}
	return "3306"
}

// qualified says whether a host names its namespace (or is an address).
func qualified(host string) bool {
	h := strings.TrimSuffix(strings.TrimSpace(host), ".")
	return strings.Contains(h, ".") || net.ParseIP(strings.Trim(h, "[]")) != nil
}

// matchTarget is the instance a saved server is compared with.
type matchTarget struct {
	host, port, family string
	// instanceNS is the instance's namespace, which completes an unqualified
	// host OpenEverest publishes for it.
	instanceNS string
	// dbtrailNS is DBTrail's namespace, which completes an unqualified host
	// saved in DBTrail (DBTrail's pods resolve it there). "" when unknown.
	dbtrailNS string
	// database narrows PostgreSQL servers: capture is per database.
	database string
}

// matchServers returns the saved servers that capture from the target's
// host:port. unsure is true when a saved host has no namespace and DBTrail's
// is unknown, so the match is a guess.
func matchServers(servers []dbtrailServer, t matchTarget) (out []dbtrailServer, unsure bool) {
	want := normHost(t.host, t.instanceNS)
	if want == "" {
		return nil, false
	}
	port := t.port
	if port == "" {
		port = defaultPort(t.family)
	}
	for _, s := range servers {
		if !s.HasSource {
			continue
		}
		guess := false
		got := normHost(s.SourceHost, t.dbtrailNS)
		if !qualified(s.SourceHost) && t.dbtrailNS == "" {
			// Its namespace is DBTrail's, which is unknown: compare names.
			got = normHost(s.SourceHost, "")
			guess = got != "" && strings.SplitN(want, ".", 2)[0] == got
			if !guess {
				continue
			}
		} else if got != want {
			continue
		}
		sp := s.SourcePort
		if sp == "" {
			sp = defaultPort(t.family)
		}
		if sp != port {
			continue
		}
		// A server that captures another database of the same PostgreSQL
		// instance does not capture this one, however many there are.
		if t.family == familyPostgres && t.database != "" && s.SourceDatabase != "" && s.SourceDatabase != t.database {
			continue
		}
		out = append(out, s)
		unsure = unsure || guess
	}
	return out, unsure
}

// otherDatabases are the databases of the saved PostgreSQL servers that
// capture from the target's host and port but another database, sorted and
// without repeats: the ones matchServers leaves out only for the database.
func otherDatabases(servers []dbtrailServer, t matchTarget) []string {
	if t.family != familyPostgres || t.database == "" {
		return nil
	}
	everyDB := t
	everyDB.database = ""
	var out []string
	for _, s := range servers {
		// One server at a time: a match that is only a guess (a host with no
		// namespace while DBTrail's is unknown) is not said as a fact.
		found, unsure := matchServers([]dbtrailServer{s}, everyDB)
		if len(found) == 1 && !unsure && s.SourceDatabase != "" && s.SourceDatabase != t.database && !slices.Contains(out, s.SourceDatabase) {
			out = append(out, s.SourceDatabase)
		}
	}
	slices.Sort(out)
	return out
}

var plainWord = regexp.MustCompile(`^[A-Za-z0-9_.-]+$`)

// shellWord quotes s for a POSIX shell when it needs it.
func shellWord(s string) string {
	if plainWord.MatchString(s) {
		return s
	}
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// conninfoValue quotes a libpq connection string value when it needs it.
func conninfoValue(s string) string {
	if plainWord.MatchString(s) {
		return s
	}
	return "'" + strings.ReplaceAll(strings.ReplaceAll(s, `\`, `\\`), "'", `\'`) + "'"
}

// The suffixes DBTrail's charts give the Service of the port after the
// release name (deploy/helm/dbtrail-postgres and deploy/helm/dbtrail,
// templates/services.yaml; TestPortServiceMatchesCharts).
const (
	pgPortServiceSuffix    = "-postgres"
	mysqlPortServiceSuffix = "-mysql"
)

// dbtrailPodSuffix makes the name of DBTrail's pod from its release: both
// charts run DBTrail in a StatefulSet named after the release with one
// replica, whose default container has the dbtrail command
// (TestPodCommandMatchesCharts).
const dbtrailPodSuffix = "-0"

// podCommand is cmd run in DBTrail's pod with kubectl exec, written as
// DBTrail's docs and its charts' notes write it. namespace and release are
// the pair secretNames trusts; one it does not know is a placeholder.
func podCommand(namespace, release, cmd string) string {
	if namespace == "" {
		namespace = "<namespace>"
	}
	if release == "" {
		release = "<release>"
	}
	return fmt.Sprintf("kubectl -n %s exec %s -- %s", shellWord(namespace), shellWord(release+dbtrailPodSuffix), cmd)
}

// portLine is the client command that reaches DBTrail's port for server,
// from a pod of the cluster, as the DBTrail docs print it for Kubernetes,
// with --quiet.
// The host is portHost (dbtrail.portHost), which always wins; else the
// port's Service of release, the release secretNames trusts; else a
// placeholder. --quiet: without it kubectl prints "If you don't see a
// command prompt, try pressing enter.", and an Enter pressed then is sent to
// the client as an empty password, which ends the session (tried with
// kubectl 1.34.2, psql 17 and mysql 8.4.9; with it kubectl prints nothing,
// and the line connects as before).
func portLine(family, namespace, portHost, release, server string) string {
	if namespace == "" {
		namespace = "<namespace>"
	}
	if release == "" {
		release = "<release>"
	}
	switch family {
	case familyPostgres:
		if portHost == "" {
			portHost = release + pgPortServiceSuffix
		}
		conninfo := fmt.Sprintf("host=%s port=5433 dbname=%s user=dbtrail_connect sslmode=require", conninfoValue(portHost), conninfoValue(server))
		return fmt.Sprintf("kubectl -n %s run psql --rm -it --quiet --image=postgres:17 -- psql %s", shellWord(namespace), shellWord(conninfo))
	case familyMySQL:
		if portHost == "" {
			portHost = release + mysqlPortServiceSuffix
		}
		return fmt.Sprintf("kubectl -n %s run client --rm -it --quiet --image=mysql:8.4.9 -- mysql -h %s -P 3309 -u %s -p",
			shellWord(namespace), shellWord(portHost), shellWord(server))
	}
	return ""
}
