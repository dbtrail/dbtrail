package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"regexp"
	"strings"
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
	case "provider-percona-postgresql", "provider-cloudnative-pg":
		return familyPostgres
	}
	return ""
}

type server struct {
	everest *everestClient
	dbtrail *dbtrailClient
	// family is the database family the configured DBTrail serves: one
	// installation serves one.
	family      string
	namespace   string
	portHost    string
	publication string
	// skipCAVerify: the checks connect over TLS without verifying the
	// server against the CA the database publishes (DBTRAIL_DB_TLS=encrypt),
	// for a provider whose published CA does not verify its own server.
	skipCAVerify bool

	// probe functions, replaced in tests.
	probeMySQL    func(context.Context, *connection) (map[string]string, error)
	probePostgres func(context.Context, *connection, string) (map[string]string, bool, []string, error)
}

type captureView struct {
	// Checked is false when the settings could not be read; Reason says why.
	Checked  bool    `json:"checked"`
	Reason   string  `json:"reason,omitempty"`
	Database string  `json:"database,omitempty"`
	Ready    bool    `json:"ready"`
	Checks   []check `json:"checks"`
}

type serverView struct {
	ID        string `json:"id"`
	Name      string `json:"name"`
	State     string `json:"state"`
	LastError string `json:"last_error,omitempty"`
	Since     string `json:"since,omitempty"`
}

type dbtrailView struct {
	Configured bool   `json:"configured"`
	Family     string `json:"family,omitempty"`
	// OtherFamily: this DBTrail serves the other family of databases.
	OtherFamily bool        `json:"other_family,omitempty"`
	Error       string      `json:"error,omitempty"`
	Registered  bool        `json:"registered"`
	Server      *serverView `json:"server,omitempty"`
	// Others is how many more saved servers capture from the same address.
	Others   int    `json:"others,omitempty"`
	PortLine string `json:"port_line,omitempty"`
}

type statusResponse struct {
	Provider  string      `json:"provider"`
	Family    string      `json:"family"`
	Supported bool        `json:"supported"`
	Capture   captureView `json:"capture"`
	DBTrail   dbtrailView `json:"dbtrail"`
}

// userToken is the caller's OpenEverest token, which everest-server passes
// on to plugin backends.
func userToken(r *http.Request) (string, error) {
	if v := r.Header.Get("X-Everest-User"); v != "" {
		return v, nil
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

// GET /api/status?k8sCluster=&namespace=&instance=
//
// What the DBTrail tab shows for one instance: whether its settings let
// DBTrail capture, and whether the configured DBTrail captures it. The
// instance is read with the caller's token, so a caller sees only instances
// OpenEverest lets them read.
func (s *server) handleStatus(w http.ResponseWriter, r *http.Request) {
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
	in, err := s.everest.getInstance(r.Context(), token, ref)
	if err != nil {
		writeError(w, err)
		return
	}

	resp := statusResponse{Provider: in.Spec.ProviderRef.Name}
	resp.Family = providerFamily(resp.Provider)
	resp.Supported = resp.Family != ""
	resp.Capture.Checks = []check{}
	if !resp.Supported {
		writeJSON(w, http.StatusOK, resp)
		return
	}

	conn, err := s.everest.getConnection(r.Context(), token, ref)
	switch {
	case err == nil:
		resp.Capture = s.capture(r.Context(), resp.Family, resp.Provider, conn)
	case isStatus(err, http.StatusForbidden):
		resp.Capture.Reason = "you may not read this database's connection details, so its settings were not checked"
	case isStatus(err, http.StatusNotFound):
		resp.Capture.Reason = "the database publishes no connection details yet"
	default:
		log.Printf("connection details of %s/%s: %v", ref.namespace, ref.name, err)
		resp.Capture.Reason = "the connection details could not be read: " + err.Error()
	}
	resp.DBTrail = s.dbtrailState(r.Context(), resp.Family, ref.namespace, conn)
	writeJSON(w, http.StatusOK, resp)
}

// certFailure says whether err is the server's certificate failing
// verification against the CA the plugin was given.
func certFailure(err error) bool {
	var verr *tls.CertificateVerificationError
	if errors.As(err, &verr) {
		return true
	}
	m := err.Error()
	return strings.Contains(m, "x509:") || strings.Contains(m, "certificate") || strings.Contains(m, "verification error")
}

// probeFailure is why the settings could not be read, for the tab.
func probeFailure(err error, withCA bool) string {
	if withCA && certFailure(err) {
		return "the CA certificate this database publishes does not verify the certificate its server presents (" +
			err.Error() + "). Set databaseTLS: encrypt in the plugin's values to read its settings over TLS without verifying the server."
	}
	return "its settings could not be read: " + err.Error()
}

func isStatus(err error, status int) bool {
	var se *statusError
	return errors.As(err, &se) && se.status == status
}

// capture runs the read-only checks of the instance's settings.
func (s *server) capture(ctx context.Context, family, provider string, conn *connection) captureView {
	v := captureView{Checks: []check{}}
	if conn.Host == "" {
		v.Reason = "the database publishes no host to connect to"
		return v
	}
	probe := *conn
	if s.skipCAVerify {
		probe.CA = ""
	}
	switch family {
	case familyMySQL:
		vars, err := s.probeMySQL(ctx, &probe)
		if err != nil {
			v.Reason = probeFailure(err, probe.CA != "")
			return v
		}
		v.Checks = evalMySQL(vars, provider)
	case familyPostgres:
		v.Database = pgDatabase(&probe)
		vars, exists, notFull, err := s.probePostgres(ctx, &probe, s.publication)
		if err != nil {
			v.Reason = probeFailure(err, probe.CA != "")
			return v
		}
		v.Checks = evalPostgres(vars, s.publication, exists, notFull)
	}
	v.Checked = true
	v.Ready = ready(v.Checks)
	return v
}

// dbtrailState says whether the configured DBTrail captures the instance.
// conn is nil when its connection details could not be read: then the
// instance cannot be matched to a saved server.
func (s *server) dbtrailState(ctx context.Context, family, ns string, conn *connection) dbtrailView {
	v := dbtrailView{Configured: s.dbtrail != nil, Family: s.family}
	if s.dbtrail == nil {
		return v
	}
	if s.family != "" && s.family != family {
		v.OtherFamily = true
		return v
	}
	if conn == nil || conn.Host == "" {
		v.Error = "without the database's address, it cannot be matched to a DBTrail server"
		return v
	}
	servers, err := s.dbtrail.servers(ctx)
	if err != nil {
		log.Printf("dbtrail servers: %v", err)
		v.Error = err.Error()
		return v
	}
	found := matchServers(servers, conn.Host, conn.Port, family, ns)
	if len(found) == 0 {
		return v
	}
	first := found[0]
	v.Registered = true
	v.Others = len(found) - 1
	v.Server = &serverView{ID: first.ID, Name: first.Name}
	st, err := s.dbtrail.monitor(ctx, first.ID)
	if err != nil {
		log.Printf("dbtrail monitor %s: %v", first.ID, err)
		v.Server.State = "unknown"
		v.Error = err.Error()
	} else {
		v.Server.State, v.Server.LastError, v.Server.Since = st.State, st.LastError, st.Since
	}
	v.PortLine = portLine(family, s.namespace, s.portHost, first.Name)
	return v
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, err error) {
	var se *statusError
	if errors.As(err, &se) {
		writeJSON(w, se.status, map[string]string{"error": se.message})
		return
	}
	log.Printf("internal error: %v", err)
	writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
}
