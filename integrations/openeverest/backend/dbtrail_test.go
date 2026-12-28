package main

import (
	"strings"
	"testing"
)

func TestNormHost(t *testing.T) {
	same := [][2]string{
		{"db-haproxy.ns.svc.cluster.local", "db-haproxy.ns"},
		{"DB-HAProxy.NS.svc.cluster.local.", "db-haproxy.ns.svc"},
		{" db-primary.ns.svc ", "db-primary.ns"},
	}
	for _, p := range same {
		if a, b := normHost(p[0], "ns"), normHost(p[1], "ns"); a != b {
			t.Errorf("%q -> %q, %q -> %q: want equal", p[0], a, p[1], b)
		}
	}
	// A name with no namespace is completed with the namespace it is
	// resolved in, which the caller passes.
	if got := normHost("db-haproxy", "dbtrail"); got != "db-haproxy.dbtrail" {
		t.Errorf("unqualified: %q", got)
	}
	if normHost("db-haproxy", "dbtrail") == normHost("db-haproxy.ns.svc", "ns") {
		t.Error("a name resolved in DBTrail's namespace compared equal to the instance's Service")
	}
	differ := [][2]string{
		{"db-haproxy.ns", "db-haproxy.other"},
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

func names(s []dbtrailServer) string {
	var out []string
	for _, x := range s {
		out = append(out, x.Name)
	}
	return strings.Join(out, ",")
}

func TestMatchServers(t *testing.T) {
	servers := []dbtrailServer{
		{ID: "1", Name: "shop", HasSource: true, SourceHost: "db-haproxy.ns.svc.cluster.local"},
		{ID: "2", Name: "other-port", HasSource: true, SourceHost: "db-haproxy.ns", SourcePort: "3307"},
		{ID: "3", Name: "index-only", HasSource: false, SourceHost: "db-haproxy.ns"},
		{ID: "4", Name: "other-ns", HasSource: true, SourceHost: "db-haproxy.ns2"},
		{ID: "5", Name: "shop-again", HasSource: true, SourceHost: "DB-HAPROXY.ns", SourcePort: "3306"},
		{ID: "6", Name: "bare", HasSource: true, SourceHost: "db-haproxy"},
	}
	target := matchTarget{host: "db-haproxy.ns.svc", family: familyMySQL, instanceNS: "ns", dbtrailNS: "dbtrail"}
	got, unsure := matchServers(servers, target)
	if names(got) != "shop,shop-again" || unsure {
		t.Errorf("matched %s, unsure %v", names(got), unsure)
	}

	// DBTrail in the instance's namespace: the bare name is the same Service.
	target.dbtrailNS = "ns"
	if got, unsure := matchServers(servers, target); names(got) != "shop,shop-again,bare" || unsure {
		t.Errorf("DBTrail in ns: %s %v", names(got), unsure)
	}

	// DBTrail's namespace unknown: the bare name is a guess.
	target.dbtrailNS = ""
	if got, unsure := matchServers(servers, target); names(got) != "shop,shop-again,bare" || !unsure {
		t.Errorf("DBTrail's namespace unknown: %s %v", names(got), unsure)
	}

	target.dbtrailNS = "dbtrail"
	target.port = "3307"
	if got, _ := matchServers(servers, target); names(got) != "other-port" {
		t.Errorf("port 3307: %s", names(got))
	}
	if got, _ := matchServers(servers, matchTarget{family: familyMySQL, instanceNS: "ns"}); got != nil {
		t.Errorf("no host: %s", names(got))
	}

	pg := []dbtrailServer{
		{ID: "p", Name: "pg", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "shop"},
		{ID: "q", Name: "pg-billing", HasSource: true, SourceHost: "pg-primary.ns.svc", SourceDatabase: "billing"},
	}
	pt := matchTarget{host: "pg-primary.ns.svc.cluster.local", port: "5432", family: familyPostgres, instanceNS: "ns", dbtrailNS: "dbtrail"}
	if got, _ := matchServers(pg, pt); names(got) != "pg,pg-billing" {
		t.Errorf("postgres, no database: %s", names(got))
	}
	pt.database = "shop"
	if got, _ := matchServers(pg, pt); names(got) != "pg" {
		t.Errorf("postgres, database shop: %s", names(got))
	}
	pt.database = "nowhere"
	if got, _ := matchServers(pg, pt); len(got) != 0 {
		t.Errorf("postgres, a database none captures: %s", names(got))
	}
	pt.port = "6432"
	if got, _ := matchServers(pg, pt); len(got) != 0 {
		t.Errorf("postgres other port: %s", names(got))
	}
}

func TestPortLine(t *testing.T) {
	cases := []struct {
		family, ns, host, release, server, want string
	}{
		{familyPostgres, "dbtrail", "dbtrail-postgres.dbtrail.svc.cluster.local", "", "shop",
			`kubectl -n dbtrail run psql --rm -it --quiet --image=postgres:17 -- psql 'host=dbtrail-postgres.dbtrail.svc.cluster.local port=5433 dbname=shop user=dbtrail_connect sslmode=require'`},
		{familyPostgres, "", "", "", "my shop",
			`kubectl -n '<namespace>' run psql --rm -it --quiet --image=postgres:17 -- psql 'host='\''<release>-postgres'\'' port=5433 dbname='\''my shop'\'' user=dbtrail_connect sslmode=require'`},
		{familyMySQL, "dbtrail", "dbtrail-mysql", "", "shop",
			`kubectl -n dbtrail run client --rm -it --quiet --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u shop -p`},
		{familyMySQL, "dbtrail", "dbtrail-mysql", "", "it's",
			`kubectl -n dbtrail run client --rm -it --quiet --image=mysql:8.4.9 -- mysql -h dbtrail-mysql -P 3309 -u 'it'\''s' -p`},
		{familyMySQL, "dbtrail", "", "", "shop",
			`kubectl -n dbtrail run client --rm -it --quiet --image=mysql:8.4.9 -- mysql -h '<release>-mysql' -P 3309 -u shop -p`},
		// No portHost: the port's Service of the release.
		{familyPostgres, "tools", "", "dbt", "shop",
			`kubectl -n tools run psql --rm -it --quiet --image=postgres:17 -- psql 'host=dbt-postgres port=5433 dbname=shop user=dbtrail_connect sslmode=require'`},
		{familyMySQL, "tools", "", "dbt", "shop",
			`kubectl -n tools run client --rm -it --quiet --image=mysql:8.4.9 -- mysql -h dbt-mysql -P 3309 -u shop -p`},
		// portHost wins over the release.
		{familyPostgres, "tools", "port.tools.svc", "dbt", "shop",
			`kubectl -n tools run psql --rm -it --quiet --image=postgres:17 -- psql 'host=port.tools.svc port=5433 dbname=shop user=dbtrail_connect sslmode=require'`},
		{familyMySQL, "tools", "port.tools.svc", "dbt", "shop",
			`kubectl -n tools run client --rm -it --quiet --image=mysql:8.4.9 -- mysql -h port.tools.svc -P 3309 -u shop -p`},
		{"", "dbtrail", "x", "dbt", "shop", ""},
	}
	for _, tc := range cases {
		if got := portLine(tc.family, tc.ns, tc.host, tc.release, tc.server); got != tc.want {
			t.Errorf("portLine(%q, %q, %q, %q, %q)\n got %s\nwant %s", tc.family, tc.ns, tc.host, tc.release, tc.server, got, tc.want)
		}
	}
}
