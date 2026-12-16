package main

import (
	"strings"
	"testing"
)

func TestNormHost(t *testing.T) {
	same := [][2]string{
		{"db-haproxy.ns.svc.cluster.local", "db-haproxy.ns"},
		{"DB-HAProxy.NS.svc.cluster.local.", "db-haproxy.ns.svc"},
		{"db-haproxy", "db-haproxy.ns"},
		{" db-primary.ns.svc ", "db-primary.ns"},
	}
	for _, p := range same {
		if a, b := normHost(p[0], "ns"), normHost(p[1], "ns"); a != b {
			t.Errorf("%q -> %q, %q -> %q: want equal", p[0], a, p[1], b)
		}
	}
	differ := [][2]string{
		{"db-haproxy.ns", "db-haproxy.other"},
		{"db-haproxy", "db-haproxy.other"},
		{"db-haproxy.ns", "db-haproxy-replicas.ns"},
		{"10.0.0.1", "10.0.0.2"},
	}
	for _, p := range differ {
		if a, b := normHost(p[0], "ns"), normHost(p[1], "ns"); a == b {
			t.Errorf("%q and %q both -> %q: want different", p[0], p[1], a)
		}
	}
	if got := normHost("10.0.0.1", "ns"); got != "10.0.0.1" {
		t.Errorf("IP: %q", got)
	}
	if got := normHost("", "ns"); got != "" {
		t.Errorf("empty: %q", got)
	}
}

func TestMatchServers(t *testing.T) {
	servers := []dbtrailServer{
		{ID: "1", Name: "shop", HasSource: true, SourceHost: "db-haproxy.ns.svc.cluster.local"},
		{ID: "2", Name: "other-port", HasSource: true, SourceHost: "db-haproxy.ns", SourcePort: "3307"},
		{ID: "3", Name: "index-only", HasSource: false, SourceHost: "db-haproxy.ns"},
		{ID: "4", Name: "other-ns", HasSource: true, SourceHost: "db-haproxy.ns2"},
		{ID: "5", Name: "shop-again", HasSource: true, SourceHost: "DB-HAPROXY.ns", SourcePort: "3306"},
	}
	got := matchServers(servers, "db-haproxy.ns.svc", "", familyMySQL, "ns")
	var names []string
	for _, s := range got {
		names = append(names, s.Name)
	}
	if strings.Join(names, ",") != "shop,shop-again" {
		t.Errorf("matched %v", names)
	}
	if got := matchServers(servers, "db-haproxy.ns.svc", "3307", familyMySQL, "ns"); len(got) != 1 || got[0].ID != "2" {
		t.Errorf("port 3307: %+v", got)
	}
	if got := matchServers(servers, "", "", familyMySQL, "ns"); got != nil {
		t.Errorf("no host: %+v", got)
	}
	pg := []dbtrailServer{{ID: "p", Name: "pg", HasSource: true, SourceHost: "pg-primary.ns.svc"}}
	if got := matchServers(pg, "pg-primary.ns.svc.cluster.local", "5432", familyPostgres, "ns"); len(got) != 1 {
		t.Errorf("postgres default port: %+v", got)
	}
	if got := matchServers(pg, "pg-primary.ns.svc.cluster.local", "6432", familyPostgres, "ns"); len(got) != 0 {
		t.Errorf("postgres other port: %+v", got)
	}
}

func TestPortLine(t *testing.T) {
	cases := []struct {
		family, ns, host, server, want string
	}{
		{familyPostgres, "dbtrail", "dbtrail-postgres.dbtrail.svc.cluster.local", "shop",
			`kubectl -n dbtrail run psql --rm -it --image=postgres:17 -- psql 'host=dbtrail-postgres.dbtrail.svc.cluster.local port=5433 dbname=shop user=dbtrail_connect sslmode=require'`},
		{familyPostgres, "", "", "my shop",
			`kubectl -n '<namespace>' run psql --rm -it --image=postgres:17 -- psql 'host='\''<release>-postgres'\'' port=5433 dbname='\''my shop'\'' user=dbtrail_connect sslmode=require'`},
		{familyMySQL, "dbtrail", "dbtrail-mysql", "shop",
			`kubectl -n dbtrail run client --rm -it --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u shop -p`},
		{familyMySQL, "dbtrail", "dbtrail-mysql", "it's",
			`kubectl -n dbtrail run client --rm -it --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u 'it'\''s' -p`},
		{"", "dbtrail", "x", "shop", ""},
	}
	for _, tc := range cases {
		if got := portLine(tc.family, tc.ns, tc.host, tc.server); got != tc.want {
			t.Errorf("portLine(%q, %q, %q, %q)\n got %s\nwant %s", tc.family, tc.ns, tc.host, tc.server, got, tc.want)
		}
	}
}
