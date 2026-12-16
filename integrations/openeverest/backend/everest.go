package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const everestRequestTimeout = 10 * time.Second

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
	} `json:"spec"`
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
	return &everestClient{baseURL: baseURL, http: &http.Client{Timeout: everestRequestTimeout}}
}

func (c *everestClient) instancePath(ref instanceRef) string {
	return fmt.Sprintf("%s/v1/clusters/%s/namespaces/%s/instances/%s",
		c.baseURL, url.PathEscape(ref.k8sCluster), url.PathEscape(ref.namespace), url.PathEscape(ref.name))
}

// get calls the Everest API as the user, so the user's own permissions
// decide what the plugin may read.
func (c *everestClient) get(ctx context.Context, token, apiURL string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := c.http.Do(req)
	if err != nil {
		// The token travels in a header, never in the URL this error names.
		log.Printf("everest API: %v", err)
		return &statusError{status: http.StatusBadGateway, message: "the OpenEverest API does not answer"}
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		_, _ = io.Copy(io.Discard, resp.Body)
		return &statusError{status: resp.StatusCode, message: http.StatusText(resp.StatusCode)}
	default:
		_, _ = io.Copy(io.Discard, resp.Body)
		return &statusError{status: http.StatusBadGateway, message: fmt.Sprintf("the OpenEverest API answered %d", resp.StatusCode)}
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(out); err != nil {
		return &statusError{status: http.StatusBadGateway, message: "the OpenEverest API sent an answer that does not decode"}
	}
	return nil
}

func (c *everestClient) getInstance(ctx context.Context, token string, ref instanceRef) (*instance, error) {
	var in instance
	if err := c.get(ctx, token, c.instancePath(ref), &in); err != nil {
		return nil, err
	}
	return &in, nil
}

func (c *everestClient) getConnection(ctx context.Context, token string, ref instanceRef) (*connection, error) {
	var conn connection
	if err := c.get(ctx, token, c.instancePath(ref)+"/connection", &conn); err != nil {
		return nil, err
	}
	return &conn, nil
}
