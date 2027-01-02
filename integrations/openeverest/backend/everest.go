package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// everestRequestTimeout bounds each call to the Everest API (a var for tests).
var everestRequestTimeout = 5 * time.Second

// everestAPIURL is the Everest API the backend calls with the user's token.
// In order:
//
//   - OPENEVEREST_URL, the name OpenEverest's contract gives the API's
//     address (the chart's openeverest.url), then EVEREST_API_URL, the
//     plugin's own earlier name for it (the chart's everestAPIURL);
//   - OPENEVEREST_NAMESPACE (the chart's openeverest.namespace), when it
//     names another namespace than the plugin's: the Service
//     openeverest-server there, the name OpenEverest's chart gives it since
//     2.0.0;
//   - the Service "everest" of the plugin's own namespace, the name of
//     2.0.0-alpha.1 and 2.0.0-alpha.2, which Kubernetes announces to the pod
//     as EVEREST_SERVICE_HOST;
//   - the Service openeverest-server of the plugin's own namespace
//     (POD_NAMESPACE).
//
// No namespace is assumed: the hub installs a plugin into the namespace
// OpenEverest runs in, which is not the same on every installation. With
// none of the above the address is the one before that rule, "everest" in
// everest-system.
func everestAPIURL() string {
	for _, name := range []string{"OPENEVEREST_URL", "EVEREST_API_URL"} {
		if v := strings.TrimSpace(os.Getenv(name)); v != "" {
			return strings.TrimRight(v, "/")
		}
	}
	own := strings.TrimSpace(os.Getenv("POD_NAMESPACE"))
	if ns := strings.TrimSpace(os.Getenv("OPENEVEREST_NAMESPACE")); ns != "" && ns != own {
		return serverServiceURL(ns)
	}
	if host := os.Getenv("EVEREST_SERVICE_HOST"); host != "" {
		port := os.Getenv("EVEREST_SERVICE_PORT")
		if port == "" {
			port = "8080"
		}
		return "http://" + host + ":" + port
	}
	if own != "" {
		return serverServiceURL(own)
	}
	return "http://everest.everest-system.svc.cluster.local:8080"
}

// serverServiceURL is the default Service of OpenEverest's API in a
// namespace, as its chart names it since 2.0.0. Without the cluster's
// domain, which is not cluster.local everywhere.
func serverServiceURL(namespace string) string {
	return "http://openeverest-server." + namespace + ".svc:8080"
}

// statusError is an error with the HTTP status to answer with.
type statusError struct {
	status  int
	message string
	// For a refusal of DBTrail's (registrationClient.post): the status
	// DBTrail answered, the code of its JSON error ("" without one), and
	// whether the answer was a JSON error at all.
	upstream int
	code     string
	jsonBody bool
	// unknown: the plugin cannot say what this answer left behind, in the
	// database or in DBTrail (the own-login button). The answer carries it
	// as "outcome_unknown", so the tab does not offer the same plan again
	// beside it.
	unknown bool
}

func (e *statusError) Error() string { return e.message }

type instanceRef struct {
	k8sCluster string
	namespace  string
	name       string
}

// instance is the part of an OpenEverest Instance the plugin reads.
type instance struct {
	Spec struct {
		ProviderRef struct {
			Name string `json:"name"`
		} `json:"providerRef"`
		// Components is kept raw and read by pgBouncerOn: a shape this
		// plugin does not know must not fail the whole instance.
		Components json.RawMessage `json:"components"`
	} `json:"spec"`
}

// pooler is whether an instance runs a pgBouncer proxy.
type pooler int

const (
	poolerNo pooler = iota
	poolerYes
	// poolerUnknown: spec.components has a shape the plugin cannot read, so
	// it cannot tell whether the published host is a pooler.
	poolerUnknown
)

// pgBouncer says whether the instance runs a pgBouncer proxy with at least
// one replica (spec.components.proxy). No components or no proxy is "no", as
// is a pgBouncer with zero replicas; a proxy of another type, or a field it
// cannot read, is "unknown", and logged: guessing "no" would show a DBTrail
// that records from the primary as not recording, with nothing to say why.
func (in *instance) pgBouncer() pooler {
	if in == nil {
		return poolerNo
	}
	raw := in.Spec.Components
	if len(raw) == 0 || string(raw) == "null" {
		return poolerNo
	}
	unknown := func(why string) pooler {
		log.Printf("instance spec.components not read (%s), so the plugin cannot tell whether its published host is a pgBouncer pooler", why)
		return poolerUnknown
	}
	var c map[string]json.RawMessage
	if err := json.Unmarshal(raw, &c); err != nil {
		return unknown("not an object")
	}
	proxy, ok := c["proxy"]
	if !ok || string(proxy) == "null" {
		return poolerNo
	}
	var p map[string]json.RawMessage
	if err := json.Unmarshal(proxy, &p); err != nil {
		return unknown("proxy is not an object")
	}
	var typ string
	if err := json.Unmarshal(p["type"], &typ); err != nil {
		return unknown("proxy.type is not a string")
	}
	if !strings.EqualFold(strings.TrimSpace(typ), "pgbouncer") {
		return unknown(fmt.Sprintf("proxy.type is %q, not pgbouncer", typ))
	}
	var replicas *int64
	if err := json.Unmarshal(p["replicas"], &replicas); err != nil || replicas == nil {
		return unknown("proxy.replicas is missing or not a whole number")
	}
	if *replicas >= 1 {
		return poolerYes
	}
	return poolerNo
}

// connection is what the Everest API publishes to connect to an instance.
// It holds a password: never log it, never send it to the browser.
type connection struct {
	Host     string `json:"host"`
	Port     string `json:"port"`
	Username string `json:"username"`
	Password string `json:"password"`
	Database string `json:"database"`
	Type     string `json:"type"`
	CA       string `json:"ca.crt"`
}

type everestClient struct {
	baseURL string
	http    *http.Client
}

func newEverestClient(baseURL string) *everestClient {
	// Each call carries its own deadline (get), read when it is made.
	return &everestClient{baseURL: baseURL, http: &http.Client{}}
}

func (c *everestClient) instancePath(ref instanceRef) string {
	return fmt.Sprintf("%s/v1/clusters/%s/namespaces/%s/instances/%s",
		c.baseURL, url.PathEscape(ref.k8sCluster), url.PathEscape(ref.namespace), url.PathEscape(ref.name))
}

// get calls the Everest API as the user, so the user's own permissions
// decide what the plugin may read. step names what is read, for the error.
func (c *everestClient) get(parent context.Context, token, apiURL, step string, out any) error {
	return c.do(parent, http.MethodGet, token, apiURL, step, nil, out)
}

// do is get with a method and, when body is not nil, a JSON body. A POST
// here asks a question and changes nothing in OpenEverest.
func (c *everestClient) do(parent context.Context, method, token, apiURL, step string, body []byte, out any) error {
	ctx, cancel := context.WithTimeout(parent, everestRequestTimeout)
	defer cancel()
	var sent io.Reader
	if body != nil {
		sent = bytes.NewReader(body)
	}
	req, err := http.NewRequestWithContext(ctx, method, apiURL, sent)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		// The token travels in a header, never in the URL this error names.
		log.Printf("everest API, %s: %v", step, err)
		if parent.Err() != nil {
			// The answer's own time ran out, not this call's.
			return &statusError{status: http.StatusGatewayTimeout, message: errPluginTimeout.Error() + ", reading " + step + " from the OpenEverest API"}
		}
		if errors.Is(err, context.DeadlineExceeded) || os.IsTimeout(err) {
			return &statusError{status: http.StatusGatewayTimeout,
				message: fmt.Sprintf("the OpenEverest API did not answer within %s while reading %s", everestRequestTimeout, step)}
		}
		return &statusError{status: http.StatusBadGateway, message: "the OpenEverest API does not answer (reading " + step + ")"}
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		_, _ = io.Copy(io.Discard, resp.Body)
		// Named as the OpenEverest API's answer, so it is not taken for
		// DBTrail refusing the plugin's monitoring token.
		var msg string
		switch resp.StatusCode {
		case http.StatusUnauthorized:
			msg = "the OpenEverest API did not accept your session (HTTP 401) while reading " + step + ": sign in to OpenEverest again"
		case http.StatusForbidden:
			msg = "the OpenEverest API does not let you read " + step + " (HTTP 403)"
		default:
			msg = "the OpenEverest API found no " + strings.TrimPrefix(strings.TrimPrefix(step, "the "), "its ") + " (HTTP 404)"
		}
		return &statusError{status: resp.StatusCode, message: msg}
	default:
		_, _ = io.Copy(io.Discard, resp.Body)
		log.Printf("everest API, %s: HTTP %d", step, resp.StatusCode)
		return &statusError{status: http.StatusBadGateway, message: fmt.Sprintf("the OpenEverest API answered %d while reading %s", resp.StatusCode, step)}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out); err != nil {
		log.Printf("everest API, %s: %v", step, err)
		return &statusError{status: http.StatusBadGateway, message: "the OpenEverest API sent an answer that does not decode (reading " + step + ")"}
	}
	return nil
}

func (c *everestClient) getInstance(ctx context.Context, token string, ref instanceRef) (*instance, error) {
	var in instance
	if err := c.get(ctx, token, c.instancePath(ref), "the instance", &in); err != nil {
		return nil, err
	}
	return &in, nil
}

func (c *everestClient) getConnection(ctx context.Context, token string, ref instanceRef) (*connection, error) {
	var conn connection
	if err := c.get(ctx, token, c.instancePath(ref)+"/connection", "its connection details", &conn); err != nil {
		return nil, err
	}
	return &conn, nil
}
