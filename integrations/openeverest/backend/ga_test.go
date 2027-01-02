package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// OpenEverest 2.0.0 passes the user's token in OpenEverest-Delegated-Token.
// It wins over the header of 2.0.0-alpha.1 and 2.0.0-alpha.2 and over an
// Authorization header.
func TestStatusReadsDelegatedTokenHeader(t *testing.T) {
	h := newHarness(t, "percona-xtradb-cluster")
	req := httptest.NewRequest(http.MethodGet, "/api/status?namespace=ns&instance=db", nil)
	req.Header.Set("OpenEverest-Delegated-Token", "tok")
	req.Header.Set("X-Everest-User", "older")
	req.Header.Set("Authorization", "Bearer other")
	rec := httptest.NewRecorder()
	newMux(h.srv).ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("code %d: %s", rec.Code, rec.Body)
	}
	if seen, _ := h.ev.seen.Load().(string); seen != "Bearer tok" {
		t.Fatalf("the Everest API got %q", seen)
	}
}

// The PostgreSQL providers lost the "provider-" in front of their names in
// OpenEverest 2.0.0. Both names are the same provider to the plugin.
func TestProviderNamesOf200(t *testing.T) {
	for _, tc := range []struct {
		provider string
		family   string
		percona  bool
	}{
		{"percona-postgresql", familyPostgres, true},
		{"provider-percona-postgresql", familyPostgres, true},
		{"cloudnative-pg", familyPostgres, false},
		{"provider-cloudnative-pg", familyPostgres, false},
		{"percona-xtradb-cluster", familyMySQL, false},
		{"percona-server-mysql", familyMySQL, false},
		{"mariadb", familyMySQL, false},
		{"percona-server-mongodb", "", false},
		{"postgresql", "", false},
	} {
		if got := providerFamily(tc.provider); got != tc.family {
			t.Errorf("providerFamily(%q) = %q, want %q", tc.provider, got, tc.family)
		}
		if got := perconaPostgres(tc.provider); got != tc.percona {
			t.Errorf("perconaPostgres(%q) = %v, want %v", tc.provider, got, tc.percona)
		}
	}
}

// The primary's Service is derived for the 2.0.0 name of the Percona
// PostgreSQL provider as it is for the alpha name.
func TestPGPrimaryHostNameOf200(t *testing.T) {
	ref := instanceRef{k8sCluster: "main", namespace: "ns", name: "shop-pg"}
	in := instanceFrom(t, "percona-postgresql", `{"proxy":{"type":"pgbouncer","replicas":1}}`)
	host, unknown := pgPrimaryHost("percona-postgresql", in, ref)
	if host != "shop-pg-primary.ns.svc" || unknown {
		t.Fatalf("got %q, unknown %v", host, unknown)
	}
	if host, _ := pgPrimaryHost("cloudnative-pg", in, ref); host != "" {
		t.Fatalf("CloudNativePG got a primary: %q", host)
	}
}
