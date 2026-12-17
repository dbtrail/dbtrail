package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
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

// The plugin's own Kubernetes access: get and patch of one Secret, the one
// DBTrail's chart makes empty for it (openeverest.logins.enabled). Nothing
// else: no list, no create, no other Secret (see the chart's Role).

const (
	saDir          = "/var/run/secrets/kubernetes.io/serviceaccount"
	k8sCallTimeout = 5 * time.Second
)

// secretStore reads and writes keys of one Secret.
type secretStore interface {
	// get returns the Secret's data and its resourceVersion;
	// errSecretMissing when it does not exist.
	get(ctx context.Context) (map[string][]byte, string, error)
	// set writes one key (value nil removes it), leaving the others, only
	// if the Secret is still at resourceVersion rv: errSecretConflict when
	// someone changed it since it was read.
	set(ctx context.Context, rv, key string, value []byte) error
	// where names the Secret, for messages.
	where() string
}

var (
	// errSecretMissing: DBTrail's chart has not made the Secret.
	errSecretMissing = errors.New("secret missing")
	// errSecretForbidden: the plugin may not read or change it.
	errSecretForbidden = errors.New("secret forbidden")
	// errK8sNoAnswer: the request got no answer; a write may still land.
	errK8sNoAnswer = errors.New("the Kubernetes API does not answer")
	// errSecretConflict: it changed since it was read.
	errSecretConflict = errors.New("secret changed meanwhile")
)

// k8sSecrets is a secretStore on the Kubernetes API, with the pod's
// ServiceAccount token.
type k8sSecrets struct {
	apiURL    string // https://host:port
	namespace string
	name      string
	tokenFile string
	http      *http.Client
}

// newK8sSecrets uses the in-cluster API server and the mounted token.
func newK8sSecrets(namespace, name string) (*k8sSecrets, error) {
	host, port := os.Getenv("KUBERNETES_SERVICE_HOST"), os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, errors.New("not running in a Kubernetes pod")
	}
	ca, err := os.ReadFile(saDir + "/ca.crt")
	if err != nil {
		return nil, fmt.Errorf("no ServiceAccount token mounted (dbtrail.logins.enabled in the plugin's chart mounts it): %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(ca) {
		return nil, errors.New("the ServiceAccount CA does not parse")
	}
	return &k8sSecrets{
		apiURL:    "https://" + strings.Trim(host, "[]") + ":" + port,
		namespace: namespace,
		name:      name,
		tokenFile: saDir + "/token",
		http: &http.Client{Timeout: k8sCallTimeout, Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		}},
	}, nil
}

func (k *k8sSecrets) where() string { return k.namespace + "/" + k.name }

func (k *k8sSecrets) path() string {
	return k.apiURL + "/api/v1/namespaces/" + url.PathEscape(k.namespace) + "/secrets/" + url.PathEscape(k.name)
}

func (k *k8sSecrets) do(ctx context.Context, method, contentType string, body []byte) ([]byte, error) {
	// The token is read per call: the kubelet rotates it.
	tok, err := os.ReadFile(k.tokenFile)
	if err != nil {
		return nil, fmt.Errorf("the ServiceAccount token cannot be read: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, method, k.path(), bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+strings.TrimSpace(string(tok)))
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := k.http.Do(req)
	if err != nil {
		log.Printf("kubernetes %s %s: %v", method, k.where(), err)
		return nil, fmt.Errorf("%w: %w", errK8sNoAnswer, err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	switch resp.StatusCode {
	case http.StatusOK:
		return data, nil
	case http.StatusNotFound:
		return nil, errSecretMissing
	case http.StatusConflict:
		return nil, errSecretConflict
	case http.StatusUnauthorized, http.StatusForbidden:
		return nil, errSecretForbidden
	}
	// The body of an error says what failed, never the Secret's data.
	log.Printf("kubernetes %s %s: HTTP %d", method, k.where(), resp.StatusCode)
	return nil, fmt.Errorf("the Kubernetes API answered %d for the Secret %s", resp.StatusCode, k.where())
}

func (k *k8sSecrets) get(ctx context.Context) (map[string][]byte, string, error) {
	body, err := k.do(ctx, http.MethodGet, "", nil)
	if err != nil {
		return nil, "", err
	}
	var s struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
		Data map[string][]byte `json:"data"`
	}
	if err := json.Unmarshal(body, &s); err != nil {
		return nil, "", errors.New("the Kubernetes API sent a Secret that does not decode")
	}
	if s.Data == nil {
		s.Data = map[string][]byte{}
	}
	return s.Data, s.Metadata.ResourceVersion, nil
}

// set patches one key with the Secret's resourceVersion as a precondition:
// the API refuses it (409) when the Secret changed since rv was read.
func (k *k8sSecrets) set(ctx context.Context, rv, key string, value []byte) error {
	if rv == "" {
		return errors.New("no resourceVersion to write the Secret against")
	}
	var v any // JSON null removes the key in a merge patch
	if value != nil {
		v = base64.StdEncoding.EncodeToString(value)
	}
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"resourceVersion": rv},
		"data":     map[string]any{key: v},
	})
	if err != nil {
		return err
	}
	_, err = k.do(ctx, http.MethodPatch, "application/merge-patch+json", patch)
	return err
}
