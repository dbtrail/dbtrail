package main

import (
	"strings"
	"testing"
)

func byName(t *testing.T, checks []check, name string) check {
	t.Helper()
	for _, c := range checks {
		if c.Name == name {
			return c
		}
	}
	t.Fatalf("no check %q in %+v", name, checks)
	return check{}
}

func goodMySQL() map[string]string {
	return map[string]string{
		"log_bin": "ON", "binlog_format": "ROW", "binlog_row_image": "FULL",
		"gtid_mode": "ON", "enforce_gtid_consistency": "ON", "binlog_expire_logs_seconds": "604800",
	}
}

func TestEvalMySQLReady(t *testing.T) {
	checks := evalMySQL(goodMySQL(), "percona-xtradb-cluster")
	for _, c := range checks {
		if !c.OK {
			t.Errorf("%s: want ok, got %+v", c.Name, c)
		}
	}
	if !ready(checks) {
		t.Fatal("want ready")
	}
}

func TestEvalMySQLValues(t *testing.T) {
	cases := []struct {
		name     string
		variable string
		value    string // "" removes it
		provider string
		ok       bool
		ready    bool
	}{
		{"lower case row", "binlog_format", "row", "percona-xtradb-cluster", true, true},
		{"spaces", "binlog_row_image", " full ", "percona-xtradb-cluster", true, true},
		{"statement format", "binlog_format", "STATEMENT", "percona-xtradb-cluster", false, false},
		{"minimal image", "binlog_row_image", "MINIMAL", "percona-xtradb-cluster", false, false},
		{"log_bin as 1", "log_bin", "1", "percona-xtradb-cluster", true, true},
		{"log_bin off", "log_bin", "OFF", "percona-xtradb-cluster", false, false},
		{"log_bin missing", "log_bin", "", "percona-xtradb-cluster", false, false},
		{"gtid permissive on PXC", "gtid_mode", "ON_PERMISSIVE", "percona-xtradb-cluster", false, false},
		{"gtid off elsewhere is a warning", "gtid_mode", "OFF", "percona-server-mysql", false, true},
		{"expire never", "binlog_expire_logs_seconds", "0", "percona-xtradb-cluster", true, true},
		{"expire one day", "binlog_expire_logs_seconds", "86400", "percona-xtradb-cluster", false, true},
		{"expire exactly two days", "binlog_expire_logs_seconds", "172800", "percona-xtradb-cluster", true, true},
		{"expire not a number", "binlog_expire_logs_seconds", "soon", "percona-xtradb-cluster", false, true},
		{"expire missing", "binlog_expire_logs_seconds", "", "percona-xtradb-cluster", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vars := goodMySQL()
			if tc.value == "" {
				delete(vars, tc.variable)
			} else {
				vars[tc.variable] = tc.value
			}
			checks := evalMySQL(vars, tc.provider)
			c := byName(t, checks, tc.variable)
			if c.OK != tc.ok {
				t.Errorf("ok = %v, want %v (%+v)", c.OK, tc.ok, c)
			}
			if got := ready(checks); got != tc.ready {
				t.Errorf("ready = %v, want %v", got, tc.ready)
			}
			if tc.value == "" && c.Have != notReported {
				t.Errorf("have = %q, want %q", c.Have, notReported)
			}
			if !c.OK && c.Fix == "" {
				t.Errorf("a failed check says no fix: %+v", c)
			}
		})
	}
}

func goodPG() map[string]string {
	return map[string]string{
		"wal_level": "logical", "max_replication_slots": "10", "max_wal_senders": "10", "max_slot_wal_keep_size": "10240",
	}
}

func TestEvalPostgresReady(t *testing.T) {
	checks := evalPostgres(goodPG(), "bintrail_pub", true, nil)
	for _, c := range checks {
		if !c.OK {
			t.Errorf("%s: want ok, got %+v", c.Name, c)
		}
	}
	if !ready(checks) {
		t.Fatal("want ready")
	}
}

func TestEvalPostgresValues(t *testing.T) {
	cases := []struct {
		name    string
		setting string
		value   string // "" removes it
		ok      bool
		ready   bool
	}{
		{"replica wal", "wal_level", "replica", false, false},
		{"upper case logical", "wal_level", "LOGICAL", true, true},
		{"no slots", "max_replication_slots", "0", false, false},
		{"slots not a number", "max_replication_slots", "many", false, false},
		{"no senders", "max_wal_senders", "0", false, false},
		{"unbounded slot WAL is a warning", "max_slot_wal_keep_size", "-1", false, true},
		{"zero slot WAL", "max_slot_wal_keep_size", "0", true, true},
		{"no such setting before 13", "max_slot_wal_keep_size", "", false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			vars := goodPG()
			if tc.value == "" {
				delete(vars, tc.setting)
			} else {
				vars[tc.setting] = tc.value
			}
			checks := evalPostgres(vars, "bintrail_pub", true, nil)
			c := byName(t, checks, tc.setting)
			if c.OK != tc.ok {
				t.Errorf("ok = %v, want %v (%+v)", c.OK, tc.ok, c)
			}
			if got := ready(checks); got != tc.ready {
				t.Errorf("ready = %v, want %v", got, tc.ready)
			}
		})
	}
}

func TestEvalPostgresPublication(t *testing.T) {
	checks := evalPostgres(goodPG(), "bintrail_pub", false, []string{"public.orders"})
	pub := byName(t, checks, "publication bintrail_pub")
	if pub.OK || pub.Have != "missing" || !strings.Contains(pub.Fix, `CREATE PUBLICATION "bintrail_pub"`) {
		t.Fatalf("missing publication: %+v", pub)
	}
	for _, c := range checks {
		if c.Name == "REPLICA IDENTITY FULL" {
			t.Fatal("REPLICA IDENTITY judged with no publication")
		}
	}
	if ready(checks) {
		t.Fatal("ready with no publication")
	}
}

func TestEvalPostgresReplicaIdentity(t *testing.T) {
	notFull := []string{"public.a", "public.b", "public.c", "public.d", "public.e", "public.f", `public."Mixed Case"`}
	checks := evalPostgres(goodPG(), "bintrail_pub", true, notFull)
	ri := byName(t, checks, "REPLICA IDENTITY FULL")
	if ri.OK || ready(checks) {
		t.Fatalf("want not ok: %+v", ri)
	}
	if !strings.Contains(ri.Have, "public.e") || strings.Contains(ri.Have, "public.f") || !strings.HasSuffix(ri.Have, "and 2 more") {
		t.Errorf("have = %q", ri.Have)
	}
	if ri.Fix != "ALTER TABLE public.a REPLICA IDENTITY FULL;" {
		t.Errorf("fix = %q", ri.Fix)
	}

	one := byName(t, evalPostgres(goodPG(), "bintrail_pub", true, []string{"public.a"}), "REPLICA IDENTITY FULL")
	if one.Have != "not on public.a" {
		t.Errorf("one table: have = %q", one.Have)
	}
}

func TestPublicationName(t *testing.T) {
	for _, name := range []string{"bintrail_pub", "_p", "dbtrail2"} {
		if !publicationName.MatchString(name) {
			t.Errorf("%q refused", name)
		}
	}
	for _, name := range []string{"", "Bintrail", "pub;drop", "2pub", `a"b`, "a b", strings.Repeat("a", 64)} {
		if publicationName.MatchString(name) {
			t.Errorf("%q accepted", name)
		}
	}
}

func TestPGDatabase(t *testing.T) {
	if got := pgDatabase(&connection{}); got != "postgres" {
		t.Errorf("no database: %q", got)
	}
	if got := pgDatabase(&connection{Database: "shop"}); got != "shop" {
		t.Errorf("shop: %q", got)
	}
}

func TestPGURLKeepsSecretsEncoded(t *testing.T) {
	u := pgURL(&connection{Host: "db-primary.ns.svc", Username: "u@x", Password: "p/a:s?s#"}, "my db")
	for _, want := range []string{"postgres://u%40x:p%2Fa%3As%3Fs%23@db-primary.ns.svc:5432/my%20db?", "sslmode=prefer"} {
		if !strings.Contains(u, want) {
			t.Errorf("%s: want %q", u, want)
		}
	}
}

func TestMySQLDSN(t *testing.T) {
	dsn, name, err := mysqlDSN(&connection{Host: "db-haproxy.ns.svc", Username: "root", Password: "p@ss/word"})
	if err != nil || name != "" {
		t.Fatalf("dsn: %v %q", err, name)
	}
	if !strings.Contains(dsn, "tcp(db-haproxy.ns.svc:3306)") || !strings.Contains(dsn, "tls=preferred") {
		t.Errorf("dsn = %s", dsn)
	}
	if _, _, err := mysqlDSN(&connection{Host: "h", CA: "not a pem"}); err == nil {
		t.Error("a CA that does not parse was accepted")
	}
}
