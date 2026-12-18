package main

import (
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
func everestAPIURL() string {
	if v := os.Getenv("EVEREST_API_URL"); v != "" {
		return strings.TrimRight(v, "/")
	}
	// Set by Kubernetes when the plugin runs in the namespace of the "everest" Service.
	if host := os.Getenv("EVEREST_SERVICE_HOST"); host != "" {
		port := os.Getenv("EVEREST_SERVICE_PORT")
		if port == "" {
			port = "8080"
		}
		return "http://" + host + ":" + port
	}
	return "http://everest.everest-system.svc.cluster.local:8080"
}

// statusError is an error with the HTTP status to answer with.
type statusError struct {
	status  int
	message string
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

// pgBouncerOn says whether the instance runs a pgBouncer proxy with at least
// one replica (spec.components.proxy). Anything it cannot read is "no".
func (in *instance) pgBouncerOn() bool {
	if in == nil || len(in.Spec.Components) == 0 {
		return false
	}
	var c struct {
		Proxy *struct {
			Type     string `json:"type"`
			Replicas *int64 `json:"replicas"`
		} `json:"proxy"`
	}
	if err := json.Unmarshal(in.Spec.Components, &c); err != nil {
		// Said in the log: otherwise a DBTrail that records from the primary
		// shows as not recording, with nothing to say why.
		log.Printf("instance spec.components not read, so no primary is derived behind a pooler: %v", err)
		return false
	}
	if c.Proxy == nil || c.Proxy.Replicas == nil {
		return false
	}
	return strings.EqualFold(strings.TrimSpace(c.Proxy.Type), "pgbouncer") && *c.Proxy.Replicas >= 1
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
	ctx, cancel := context.WithTimeout(parent, everestRequestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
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
		return &statusError{status: resp.StatusCode, message: http.StatusText(resp.StatusCode)}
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
