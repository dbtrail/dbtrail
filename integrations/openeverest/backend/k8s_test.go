package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

// fakeAPI is the Kubernetes API for one Secret.
func fakeAPI(t *testing.T, status int, data map[string]string) (*k8sSecrets, *[]string) {
	t.Helper()
	var seen []string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seen = append(seen, r.Method+" "+r.URL.Path+" "+r.Header.Get("Content-Type")+" "+r.Header.Get("Authorization")+" "+string(body))
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
		enc := map[string]string{}
		for k, v := range data {
			enc[k] = base64.StdEncoding.EncodeToString([]byte(v))
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"data": enc})
	}))
	t.Cleanup(srv.Close)
	tok := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tok, []byte("sa-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return &k8sSecrets{apiURL: srv.URL, namespace: "dbtrail", name: "dbtrail-openeverest-logins", tokenFile: tok, http: srv.Client()}, &seen
}

func TestK8sSecretsGet(t *testing.T) {
	k, seen := fakeAPI(t, http.StatusOK, map[string]string{"ns.db": "[client]"})
	data, err := k.get(context.Background())
	if err != nil || string(data["ns.db"]) != "[client]" {
		t.Fatalf("%v %v", data, err)
	}
	if want := "GET /api/v1/namespaces/dbtrail/secrets/dbtrail-openeverest-logins  Bearer sa-token "; (*seen)[0] != want {
		t.Errorf("request %q, want %q", (*seen)[0], want)
	}
	// An empty Secret, as DBTrail's chart makes it.
	k, _ = fakeAPI(t, http.StatusOK, nil)
	if data, err := k.get(context.Background()); err != nil || data == nil || len(data) != 0 {
		t.Fatalf("empty: %v %v", data, err)
	}
}

func TestK8sSecretsSet(t *testing.T) {
	k, seen := fakeAPI(t, http.StatusOK, nil)
	if err := k.set(context.Background(), "ns.db", []byte("pw")); err != nil {
		t.Fatal(err)
	}
	want := `PATCH /api/v1/namespaces/dbtrail/secrets/dbtrail-openeverest-logins application/merge-patch+json Bearer sa-token {"data":{"ns.db":"cHc="}}`
	if (*seen)[0] != want {
		t.Errorf("patch\n got %s\nwant %s", (*seen)[0], want)
	}
	if err := k.set(context.Background(), "ns.db", nil); err != nil {
		t.Fatal(err)
	}
	if want := `{"data":{"ns.db":null}}`; (*seen)[1][len((*seen)[1])-len(want):] != want {
		t.Errorf("removal: %s", (*seen)[1])
	}
}

func TestK8sSecretsErrors(t *testing.T) {
	for status, want := range map[int]error{http.StatusNotFound: errSecretMissing, http.StatusForbidden: errSecretForbidden, http.StatusUnauthorized: errSecretForbidden} {
		k, _ := fakeAPI(t, status, nil)
		if _, err := k.get(context.Background()); !errors.Is(err, want) {
			t.Errorf("%d: %v", status, err)
		}
		if err := k.set(context.Background(), "k", []byte("v")); !errors.Is(err, want) {
			t.Errorf("%d set: %v", status, err)
		}
	}
	k, _ := fakeAPI(t, http.StatusInternalServerError, nil)
	if _, err := k.get(context.Background()); err == nil || errors.Is(err, errSecretMissing) {
		t.Errorf("500: %v", err)
	}
	// No token file: a clear error, no request.
	k.tokenFile = filepath.Join(t.TempDir(), "none")
	if _, err := k.get(context.Background()); err == nil {
		t.Error("no token accepted")
	}
}
