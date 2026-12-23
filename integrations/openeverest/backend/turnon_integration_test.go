//go:build integration

package main

// The databases Turn on DBTrail offers, read from real servers (the variables
// of ownlogin_integration_test.go), and checked again at the click.

import (
	"slices"
	"strings"
	"testing"
)

// itOffer is what the button offers for conn, as the status answer and the
// click read it.
func itOffer(t *testing.T, conn *connection, family string) (offered, leftOut []string) {
	t.Helper()
	s := &server{listDatabases: listDatabases, skipCAVerify: true}
	offered, out, refusal, _ := s.databaseOffer(itContext(t), family, conn)
	if refusal != "" {
		t.Fatalf("refused: %s", refusal)
	}
	for _, d := range out {
		leftOut = append(leftOut, d.Name)
	}
	return offered, leftOut
}

func itTurnOnMySQL(t *testing.T, env string) {
	root := itServer(t, env, "root", "OE_TEST_MYSQL_PASSWORD", "")
	drop := []string{"DROP DATABASE IF EXISTS oe_app", "DROP DATABASE IF EXISTS `OE_App`", "DROP DATABASE IF EXISTS `oe_we``ird_%`",
		"DROP DATABASE IF EXISTS `oe_o'brien`", "DROP DATABASE IF EXISTS `oe my db`", "DROP DATABASE IF EXISTS `oe_a,b`", "DROP DATABASE IF EXISTS ` oe_lead`"}
	itMySQL(t, root, drop...)
	t.Cleanup(func() { itMySQL(t, root, drop...) })
	itMySQL(t, root, "CREATE DATABASE oe_app", "CREATE DATABASE `oe_we``ird_%`", "CREATE DATABASE `oe_o'brien`", "CREATE DATABASE `oe my db`",
		"CREATE DATABASE `oe_a,b`", "CREATE DATABASE ` oe_lead`")
	// A second name that differs only by case, where the server keeps case.
	var lower int
	db, _, err := openMySQL(root, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow("SELECT @@lower_case_table_names").Scan(&lower); err != nil {
		t.Fatal(err)
	}
	db.Close()
	if lower == 0 {
		itMySQL(t, root, "CREATE DATABASE `OE_App`")
	}

	offered, leftOut := itOffer(t, root, familyMySQL)
	t.Logf("offered %q, left out %q", offered, leftOut)
	for _, want := range []string{"oe_app", "oe_we`ird_%", "oe_o'brien", "oe my db"} {
		if !slices.Contains(offered, want) {
			t.Errorf("%q not offered", want)
		}
	}
	if lower == 0 && !slices.Contains(offered, "OE_App") {
		t.Error("OE_App not offered")
	}
	for _, sys := range mysqlSystemSchemas {
		if slices.ContainsFunc(offered, func(n string) bool { return strings.EqualFold(n, sys) }) {
			t.Errorf("system schema %s offered", sys)
		}
	}
	if !slices.Contains(leftOut, "oe_a,b") || !slices.Contains(leftOut, " oe_lead") || slices.Contains(offered, "oe_a,b") {
		t.Errorf("left out %q", leftOut)
	}

	// The click: the names as DBTrail saves them, read back as the own-login
	// button reads them.
	picked, _, refusal := chosenDatabases(familyMySQL, offered, []string{"oe_we`ird_%", "oe my db", "oe_app"})
	if refusal != "" {
		t.Fatal(refusal)
	}
	back, bad := recordedSchemas(strings.Join(picked, ","))
	if bad != "" || !slices.Equal(back, picked) {
		t.Errorf("read back %q %q, sent %q", back, bad, picked)
	}
	// Dropped between the status and the click.
	itMySQL(t, root, "DROP DATABASE oe_app")
	offered, _ = itOffer(t, root, familyMySQL)
	if _, status, refusal := chosenDatabases(familyMySQL, offered, []string{"oe_app"}); status != 409 || !strings.Contains(refusal, `"oe_app"`) {
		t.Errorf("dropped: %d %q", status, refusal)
	}
}

func TestIntegrationTurnOnDatabasesMySQL(t *testing.T)   { itTurnOnMySQL(t, "OE_TEST_MYSQL") }
func TestIntegrationTurnOnDatabasesMariaDB(t *testing.T) { itTurnOnMySQL(t, "OE_TEST_MARIADB") }

func TestIntegrationTurnOnDatabasesPostgres(t *testing.T) {
	// No database name published: the list is read in postgres.
	root := itServer(t, "OE_TEST_PG", "postgres", "OE_TEST_PG_PASSWORD", "")
	clean := []string{`DROP DATABASE IF EXISTS oe_app`, `DROP DATABASE IF EXISTS "OE-Shop"`, `DROP DATABASE IF EXISTS " oe two"`,
		`DROP DATABASE IF EXISTS oe_tmpl`, `DROP DATABASE IF EXISTS oe_noconn`, `DROP DATABASE IF EXISTS oe_closed`, `DROP ROLE IF EXISTS oe_weak`}
	itPGTry(t, root, `ALTER DATABASE oe_tmpl IS_TEMPLATE false`)
	itPGTry(t, root, clean...)
	t.Cleanup(func() {
		itPGTry(t, root, `ALTER DATABASE oe_tmpl IS_TEMPLATE false`)
		itPGTry(t, root, clean...)
	})
	itPG(t, root, `CREATE DATABASE oe_app`, `CREATE DATABASE "OE-Shop"`, `CREATE DATABASE " oe two"`,
		`CREATE DATABASE oe_tmpl IS_TEMPLATE true`, `CREATE DATABASE oe_noconn ALLOW_CONNECTIONS false`,
		`CREATE DATABASE oe_closed`, `REVOKE CONNECT ON DATABASE oe_closed FROM PUBLIC`,
		`CREATE ROLE oe_weak LOGIN PASSWORD 'oe-weak-pw-1'`)

	offered, leftOut := itOffer(t, root, familyPostgres)
	t.Logf("offered %q, left out %q", offered, leftOut)
	for _, want := range []string{"postgres", "shop", "oe_app", "OE-Shop", "oe_closed"} {
		if !slices.Contains(offered, want) {
			t.Errorf("%q not offered", want)
		}
	}
	for _, not := range []string{"template0", "template1", "oe_tmpl", "oe_noconn", " oe two"} {
		if slices.Contains(offered, not) {
			t.Errorf("%q offered", not)
		}
	}
	if !slices.Contains(leftOut, " oe two") {
		t.Errorf("left out %q", leftOut)
	}
	// An account that may not connect to a database is not offered it.
	weak := *root
	weak.Username, weak.Password = "oe_weak", "oe-weak-pw-1"
	if offered, _ := itOffer(t, &weak, familyPostgres); slices.Contains(offered, "oe_closed") || !slices.Contains(offered, "oe_app") {
		t.Errorf("weak: %q", offered)
	}
	// The click names one, with its slot.
	picked, _, refusal := chosenDatabases(familyPostgres, offered, []string{"OE-Shop"})
	if refusal != "" || slotName(picked[0]) != "bintrail_oe_shop" {
		t.Errorf("%q %q", picked, refusal)
	}
	// Dropped between the status and the click.
	itPG(t, root, `DROP DATABASE oe_app`)
	offered, _ = itOffer(t, root, familyPostgres)
	if _, status, refusal := chosenDatabases(familyPostgres, offered, []string{"oe_app"}); status != 409 || strings.Contains(refusal, "MySQL") {
		t.Errorf("dropped: %d %q", status, refusal)
	}
}
