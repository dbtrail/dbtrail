// Command plugin-dbtrail is the backend of the DBTrail plugin for
// OpenEverest: it serves the plugin's UI bundle and, for one database
// OpenEverest runs, whether DBTrail can capture it and whether it does. With
// DBTrail's history token it also serves its recent changes and the SQL that
// undoes some of them, and with DBTrail's registration token it adds the
// database to DBTrail and starts recording it when a user asks (turnon.go).
//
// It reads the database's settings, DBTrail's capture state with its
// read-only monitoring token, and, when a history token is set, the change
// history and generated undo SQL. Adding a database, starting its capture and
// changing the login DBTrail captures it with are all it changes in DBTrail,
// and only with a registration token. In the database itself it changes one
// thing, on a user's click: Create DBTrail's own login creates an account for
// DBTrail there (ownlogin.go). Otherwise it changes nothing in the database
// (on PostgreSQL, DBTrail then creates its replication slot there), stores no
// password, and holds no Kubernetes credentials.
package main

import (
	"context"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

// dist holds main.js, the UI bundle the build copies in (and .gitkeep, so
// the package builds before that).
//
//go:embed all:dist
var distFS embed.FS

var (
	bundleOnce sync.Once
	bundle     []byte
	bundleETag string
)

// GET /main.js: a stable URL, revalidated by a content ETag.
func handleBundle(w http.ResponseWriter, r *http.Request) {
	bundleOnce.Do(func() {
		if b, err := distFS.ReadFile("dist/main.js"); err == nil {
			sum := sha256.Sum256(b)
			bundle, bundleETag = b, `"`+hex.EncodeToString(sum[:])+`"`
		}
	})
	if bundle == nil {
		http.Error(w, "bundle not built", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/javascript")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("ETag", bundleETag)
	if r.Header.Get("If-None-Match") == bundleETag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	_, _ = w.Write(bundle)
}

func newMux(s *server) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /main.js", handleBundle)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.HandleFunc("GET /api/status", s.handleStatus)
	mux.HandleFunc("GET /api/history/events", s.handleHistoryEvents)
	mux.HandleFunc("POST /api/history/undo", s.handleHistoryUndo)
	mux.HandleFunc("POST /api/turn-on", s.handleTurnOn)
	mux.HandleFunc("POST /api/allow-forwarding", s.handleAllowForwarding)
	mux.HandleFunc("GET /api/own-login", s.handleOwnLoginPlan)
	mux.HandleFunc("POST /api/own-login", s.handleOwnLoginApply)
	return mux
}

// serviceName is a Service reached by name.namespace, with or without
// .svc and .svc.cluster.local.
var serviceName = regexp.MustCompile(`^[a-z0-9]([-a-z0-9]*[a-z0-9])?\.([a-z0-9]([-a-z0-9]*[a-z0-9])?)(\.svc(\.cluster\.local)?)?\.?$`)

// serviceNamespace is the namespace in a Service host name, "" when the host
// does not say (a bare name, an IP address, another domain).
func serviceNamespace(host string) string {
	m := serviceName.FindStringSubmatch(strings.ToLower(host))
	if m == nil {
		return ""
	}
	return m[2]
}

// secretNames are the namespace and release that name DBTrail's Secret in the
// command that prints the port's password (namespace and release are the
// settings, which always win). Else they are read from the host of
// dbtrail.url only when it has the shape of a Service: name.namespace.svc,
// with or without .cluster.local, or a bare name, which resolves in the
// plugin's own namespace (podNamespace). Any other host names nothing for
// certain: an IP address, another domain (dbtrail.acme.io), or name.namespace
// with no .svc, which is also the shape of a host on a private domain
// (dbtrail.corp). Then they stay "", and the command shows placeholders.
func secretNames(host, namespace, release, podNamespace string) (string, string) {
	h := strings.ToLower(host)
	service := false
	if m := serviceName.FindStringSubmatch(h); m != nil && m[4] != "" {
		service = true
		if namespace == "" {
			namespace = m[2]
		}
	} else if h != "" && !strings.Contains(h, ".") && net.ParseIP(h) == nil {
		service = true
		if namespace == "" {
			namespace = podNamespace
		}
	}
	if service && release == "" {
		// DBTrail's charts name its web interface's Service after the release.
		release = strings.SplitN(h, ".", 2)[0]
	}
	return namespace, release
}

// config reads the environment the chart sets.
func config() (*server, error) {
	s := &server{
		everest:       newEverestClient(everestAPIURL()),
		family:        strings.TrimSpace(os.Getenv("DBTRAIL_FAMILY")),
		namespace:     strings.TrimSpace(os.Getenv("DBTRAIL_NAMESPACE")),
		portHost:      strings.TrimSpace(os.Getenv("DBTRAIL_PORT_HOST")),
		publication:   strings.TrimSpace(os.Getenv("DBTRAIL_PUBLICATION")),
		k8sCluster:    strings.TrimSpace(os.Getenv("DBTRAIL_K8S_CLUSTER")),
		release:       strings.TrimSpace(os.Getenv("DBTRAIL_RELEASE")),
		probeMySQL:    probeMySQL,
		probePostgres: probePostgres,
		listDatabases: listDatabases,
		openAdmin:     openAdmin,
	}
	if s.k8sCluster == "" {
		s.k8sCluster = defaultK8sCluster
	}
	if s.publication == "" {
		s.publication = "bintrail_pub"
	}
	if !publicationName.MatchString(s.publication) {
		return nil, fmt.Errorf("DBTRAIL_PUBLICATION %q is not a plain lower-case name", s.publication)
	}
	switch tlsMode := strings.TrimSpace(os.Getenv("DBTRAIL_DB_TLS")); tlsMode {
	case "", "verify":
	case "encrypt":
		s.skipCAVerify = true
	default:
		return nil, fmt.Errorf("DBTRAIL_DB_TLS must be verify or encrypt, not %q", tlsMode)
	}
	switch s.family {
	case "", familyMySQL, familyPostgres:
	default:
		return nil, fmt.Errorf("DBTRAIL_FAMILY must be %s or %s, not %q", familyMySQL, familyPostgres, s.family)
	}
	if base := strings.TrimSpace(os.Getenv("DBTRAIL_URL")); base != "" {
		u, err := url.Parse(base)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, errors.New("DBTRAIL_URL must be an http or https URL of DBTrail's web interface")
		}
		if u.User != nil {
			// It would be logged and shown in errors.
			return nil, errors.New("DBTRAIL_URL must not carry a login; the plugin reads DBTrail with the monitoring token in DBTRAIL_TOKEN")
		}
		// Before either is read from the URL: a setting always wins.
		s.secretNamespace, s.secretRelease = secretNames(u.Hostname(), s.namespace, s.release, strings.TrimSpace(os.Getenv("POD_NAMESPACE")))
		if s.namespace == "" {
			s.namespace = serviceNamespace(u.Hostname())
		}
		if s.namespace == "" && !strings.Contains(u.Hostname(), ".") && net.ParseIP(u.Hostname()) == nil {
			// A bare Service name resolves in the plugin's own namespace
			// (POD_NAMESPACE, from the downward API).
			s.namespace = strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
		}
		token, err := monitoringToken(os.Getenv("DBTRAIL_TOKEN"))
		if err != nil {
			return nil, err
		}
		if os.Getenv("DBTRAIL_PASSWORD") != "" {
			// An older chart's admin password: never used, and said so,
			// so nobody believes the plugin still logs in with it.
			log.Print("DBTRAIL_PASSWORD is set and ignored: the plugin reads DBTrail with the monitoring token only")
		}
		if s.release == "" && net.ParseIP(u.Hostname()) == nil {
			// DBTrail's charts name its web interface's Service after the
			// release. An IP address names no Service, so no release.
			s.release = strings.SplitN(strings.ToLower(u.Hostname()), ".", 2)[0]
		}
		s.dbtrail = newDBTrailClient(base, token)
		s.dbtrail.namespace, s.dbtrail.release = s.namespace, s.release
		value, present := os.LookupEnv("DBTRAIL_HISTORY_TOKEN")
		if history, problem := historyToken(value, present, token); history != "" {
			s.history = newHistoryClient(base, history)
			s.history.namespace, s.history.release = s.namespace, s.release
		} else if problem != "" {
			// The status card keeps working; the history view says why.
			log.Printf("history view off: %s", problem)
			s.historyProblem = problem
		}
		if value, present := os.LookupEnv("DBTRAIL_REGISTRATION_TOKEN"); present {
			registration, problem := registrationToken(value, present, token, os.Getenv("DBTRAIL_HISTORY_TOKEN"))
			if problem != "" {
				// Everything else keeps working; the tab says why.
				log.Printf("turn on DBTrail off: %s", problem)
				s.registrationProblem = problem
			} else {
				s.registration = newRegistrationClient(base, registration)
				s.registration.namespace, s.registration.release = s.namespace, s.release
			}
		}
	} else {
		if _, present := os.LookupEnv("DBTRAIL_HISTORY_TOKEN"); present {
			log.Printf("history view off: %s", errHistoryOff)
			s.historyProblem = errHistoryOff.Error()
		}
		if _, present := os.LookupEnv("DBTRAIL_REGISTRATION_TOKEN"); present {
			s.registrationProblem = "the plugin has a registration token and no DBTrail to use it with: set dbtrail.url"
			log.Printf("turn on DBTrail off: %s", s.registrationProblem)
		}
	}
	return s, nil
}

func main() {
	s, err := config()
	if err != nil {
		log.Fatal(err)
	}
	addr := ":8080"
	if p := os.Getenv("PORT"); p != "" {
		addr = ":" + p
	}
	srv := &http.Server{
		Addr:              addr,
		Handler:           newMux(s),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      writeTimeout,
		IdleTimeout:       120 * time.Second,
	}
	dbtrailURL := "none"
	if s.dbtrail != nil {
		dbtrailURL = s.dbtrail.base
	}
	log.Printf("plugin-dbtrail listening on %s (everest API: %s, DBTrail: %s)", addr, s.everest.baseURL, dbtrailURL)
	// On SIGTERM, let the reads that are running finish.
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	select {
	case err := <-errc:
		log.Fatal(err)
	case <-ctx.Done():
	}
	log.Printf("plugin-dbtrail stopping: waiting up to %s for running requests", shutdownGrace)
	sctx, cancel := context.WithTimeout(context.Background(), shutdownGrace)
	defer cancel()
	if err := srv.Shutdown(sctx); err != nil {
		log.Printf("plugin-dbtrail: requests still running at shutdown: %v", err)
	}
}

// writeTimeout is how long the server has to write one answer; every handler's
// own deadline is under it.
const writeTimeout = 30 * time.Second

// shutdownGrace outlasts the longest request, one click of "Create DBTrail's
// own login" (ownLoginDeadline, 100s), so a pod stopped mid-click still
// gives its answer; the chart's terminationGracePeriodSeconds (120) outlasts
// it, since Kubernetes' default 30 would kill the pod first.
const shutdownGrace = 110 * time.Second
