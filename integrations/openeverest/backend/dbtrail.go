package main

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
	"regexp"
	"strings"
	"sync"
	"time"
)

const dbtrailRequestTimeout = 5 * time.Second

// sessionCookie is the session cookie of DBTrail's web interface. It is
// named bintrail_session, or bintrail_session_<port> off its default port.
const sessionCookie = "bintrail_session"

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
}

// monitorStatus is a server's capture state (GET /api/servers/{id}/monitor).
type monitorStatus struct {
	State     string `json:"state"`
	LastError string `json:"last_error,omitempty"`
	Since     string `json:"since,omitempty"`
}

// dbtrailClient logs in to DBTrail's web interface with its admin login and
// keeps the session. Only reads are sent.
type dbtrailClient struct {
	base     string
	user     string
	password string
	http     *http.Client

	mu     sync.Mutex
	cookie *http.Cookie
	// logging is the login in flight, which every caller that needs a
	// session waits for (single flight): one login at a time, outside mu.
	logging *loginCall
}

type loginCall struct {
	done   chan struct{}
	cookie *http.Cookie
	err    error
}

func newDBTrailClient(base, user, password string) *dbtrailClient {
	return &dbtrailClient{
		base:     strings.TrimRight(base, "/"),
		user:     user,
		password: password,
		http:     &http.Client{Timeout: dbtrailRequestTimeout},
	}
}

// errDBTrailLogin is a login the web interface refused.
var errDBTrailLogin = errors.New("DBTrail's web interface refused the plugin's login")

// errDBTrailSession is a fresh session the web interface still refused.
var errDBTrailSession = errors.New("DBTrail's web interface refused the plugin's session right after logging in")

// session returns the kept session, or logs in. Concurrent callers share
// one login, which runs with a deadline of its own so that one caller
// giving up does not fail the others; each waits only as long as its ctx.
func (c *dbtrailClient) session(ctx context.Context) (*http.Cookie, error) {
	c.mu.Lock()
	if c.cookie != nil {
		ck := c.cookie
		c.mu.Unlock()
		return ck, nil
	}
	call := c.logging
	if call == nil {
		call = &loginCall{done: make(chan struct{})}
		c.logging = call
		go func() {
			lctx, cancel := context.WithTimeout(context.Background(), dbtrailRequestTimeout)
			defer cancel()
			ck, err := c.login(lctx)
			c.mu.Lock()
			call.cookie, call.err = ck, err
			if err == nil {
				c.cookie = ck
			}
			c.logging = nil
			c.mu.Unlock()
			close(call.done)
		}()
	}
	c.mu.Unlock()
	select {
	case <-call.done:
		return call.cookie, call.err
	case <-ctx.Done():
		return nil, fmt.Errorf("%w, waiting for the login to DBTrail's web interface", errPluginTimeout)
	}
}

// drop forgets ck when it is still the kept session.
func (c *dbtrailClient) drop(ck *http.Cookie) {
	c.mu.Lock()
	if c.cookie == ck {
		c.cookie = nil
	}
	c.mu.Unlock()
}

func (c *dbtrailClient) login(ctx context.Context) (*http.Cookie, error) {
	body, err := json.Marshal(map[string]string{"username": c.user, "password": c.password})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/api/auth/login", bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		log.Printf("dbtrail login: %v", err)
		return nil, fmt.Errorf("DBTrail's web interface does not answer at %s", c.base)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("%w (HTTP %d)", errDBTrailLogin, resp.StatusCode)
	}
	for _, ck := range resp.Cookies() {
		if (ck.Name == sessionCookie || strings.HasPrefix(ck.Name, sessionCookie+"_")) && ck.Value != "" {
			return &http.Cookie{Name: ck.Name, Value: ck.Value}, nil
		}
	}
	return nil, fmt.Errorf("%w: it opened no session", errDBTrailLogin)
}

// get reads path, logging in first, and again once if the session expired.
func (c *dbtrailClient) get(ctx context.Context, path string, out any) error {
	for attempt := 0; attempt < 2; attempt++ {
		ck, err := c.session(ctx)
		if err != nil {
			return err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base+path, nil)
		if err != nil {
			return err
		}
		req.AddCookie(ck)
		resp, err := c.http.Do(req)
		if err != nil {
			log.Printf("dbtrail GET %s: %v", path, err)
			if ctx.Err() != nil {
				return fmt.Errorf("%w, waiting for DBTrail's web interface", errPluginTimeout)
			}
			return fmt.Errorf("DBTrail's web interface does not answer at %s", c.base)
		}
		if resp.StatusCode == http.StatusUnauthorized {
			resp.Body.Close()
			c.drop(ck)
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("DBTrail's web interface answered %d to %s", resp.StatusCode, path)
		}
		return json.NewDecoder(io.LimitReader(resp.Body, 8<<20)).Decode(out)
	}
	return errDBTrailSession
}

func (c *dbtrailClient) servers(ctx context.Context) ([]dbtrailServer, error) {
	var out struct {
		Servers []dbtrailServer `json:"servers"`
	}
	if err := c.get(ctx, "/api/servers", &out); err != nil {
		return nil, err
	}
	return out.Servers, nil
}

func (c *dbtrailClient) monitor(ctx context.Context, id string) (monitorStatus, error) {
	var out struct {
		Monitor monitorStatus `json:"monitor"`
	}
	err := c.get(ctx, "/api/servers/"+url.PathEscape(id)+"/monitor", &out)
	return out.Monitor, err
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

// portLine is the client command that reaches DBTrail's port for server,
// from a pod of the cluster, as the DBTrail docs print it for Kubernetes.
func portLine(family, namespace, portHost, server string) string {
	if namespace == "" {
		namespace = "<namespace>"
	}
	switch family {
	case familyPostgres:
		if portHost == "" {
			portHost = "<release>-postgres"
		}
		conninfo := fmt.Sprintf("host=%s port=5433 dbname=%s user=dbtrail_connect sslmode=require", conninfoValue(portHost), conninfoValue(server))
		return fmt.Sprintf("kubectl -n %s run psql --rm -it --image=postgres:17 -- psql %s", shellWord(namespace), shellWord(conninfo))
	case familyMySQL:
		if portHost == "" {
			portHost = "<release>-mysql"
		}
		return fmt.Sprintf("kubectl -n %s run client --rm -it --image=mysql:8.4.9 -- mysql -h %s -P 3309 -u %s -p",
			shellWord(namespace), shellWord(portHost), shellWord(server))
	}
	return ""
}
