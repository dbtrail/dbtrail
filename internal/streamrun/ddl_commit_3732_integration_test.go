//go:build integration

package streamrun

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"testing"
	"time"

	gomysql "github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/testutil"
)

// slowCommits returns a function that makes the next statement on the test
// server commit about a second after it is in the binary log: semi-synchronous
// replication with no replica to answer waits there until its timeout, then
// turns itself off. It is the only delay a stock server offers between the
// two, and the one a source with a slow replica has.
func slowCommits(t *testing.T, db *sql.DB) (arm func()) {
	t.Helper()
	// Installed already (1125) is fine: another run left it.
	var me *mysql.MySQLError
	_, err := db.Exec("INSTALL PLUGIN rpl_semi_sync_source SONAME 'semisync_source.so'")
	if err != nil && !(errors.As(err, &me) && (me.Number == 1125 || me.Number == 1968)) {
		t.Fatalf("install the semi-sync plugin: %v", err)
	}
	t.Cleanup(func() {
		for _, s := range []string{
			"SET GLOBAL rpl_semi_sync_source_enabled = OFF",
			"SET GLOBAL rpl_semi_sync_source_timeout = DEFAULT",
			"UNINSTALL PLUGIN rpl_semi_sync_source",
		} {
			if _, err := db.Exec(s); err != nil {
				t.Logf("%s: %v", s, err)
			}
		}
	})
	testutil.MustExec(t, db, "SET GLOBAL rpl_semi_sync_source_timeout = 1200")
	return func() {
		testutil.MustExec(t, db, "SET GLOBAL rpl_semi_sync_source_enabled = OFF")
		testutil.MustExec(t, db, "SET GLOBAL rpl_semi_sync_source_enabled = ON")
	}
}

// #3732 through One(): a DDL statement that reaches capture before the source
// has committed it. Every row written after it is in the index.
func TestIntegrationDDLReadBeforeItsCommit_3732(t *testing.T) {
	indexDB, indexName := testutil.CreateTestDB(t)
	testutil.InitIndexTables(t, indexDB)
	sourceDB, sourceName := testutil.CreateTestDB(t)
	var logBin string
	if err := sourceDB.QueryRow("SELECT @@log_bin").Scan(&logBin); err != nil || logBin != "1" {
		t.Skip("skipping: binary logging not enabled on test MySQL")
	}
	testutil.MustExec(t, sourceDB, `CREATE TABLE altered (id INT PRIMARY KEY)`)
	testutil.MustExec(t, sourceDB, `CREATE TABLE old_name (id INT PRIMARY KEY)`)
	arm := slowCommits(t, sourceDB)

	// The index is on the same server: its own writes stay out of the binary
	// log, so none of them takes the delay meant for the statement.
	indexCfg, err := mysql.ParseDSN(testutil.IntegrationDSN(indexName))
	if err != nil {
		t.Fatal(err)
	}
	if indexCfg.Params == nil {
		indexCfg.Params = map[string]string{}
	}
	indexCfg.Params["sql_log_bin"] = "0"

	cfg := Config{
		IndexDSN:   indexCfg.FormatDSN(),
		SourceDSN:  testutil.IntegrationDSN(sourceName),
		Flavor:     gomysql.MySQLFlavor,
		ServerID:   93732,
		BatchSize:  1,
		Schemas:    sourceName,
		Checkpoint: 1,
		GapTimeout: 30,
		Format:     "text",
		SSLMode:    "preferred",
		Deps:       testStreamDeps(),
	}
	count := func(q string, args ...any) (n int) {
		t.Helper()
		if err := indexDB.QueryRow(q, args...).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	slow := func(ddl string) {
		t.Helper()
		arm()
		start := time.Now()
		testutil.MustExec(t, sourceDB, ddl)
		if d := time.Since(start); d < time.Second {
			t.Logf("%s committed in %s: this run did not hold it back", ddl, d)
		}
	}
	writes := func() {
		slow(`CREATE TABLE created (id INT PRIMARY KEY, b VARCHAR(20))`)
		testutil.MustExec(t, sourceDB, `INSERT INTO created VALUES (1,'one'),(2,'two')`)
		slow(`ALTER TABLE altered ADD COLUMN n INT`)
		testutil.MustExec(t, sourceDB, `INSERT INTO altered VALUES (1,10),(2,20)`)
		slow(`RENAME TABLE old_name TO new_name`)
		testutil.MustExec(t, sourceDB, `INSERT INTO new_name VALUES (1),(2)`)
		slow(`CREATE TABLE nokey (a INT, b VARCHAR(20))`)
		testutil.MustExec(t, sourceDB, `INSERT INTO nokey VALUES (1,'one')`)
		testutil.MustExec(t, sourceDB, `INSERT INTO created VALUES (99,'last')`)
	}
	done := func() bool {
		return count(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'created' AND pk_values = '99'`, sourceName) > 0 ||
			count(`SELECT COUNT(*) FROM schema_changes WHERE schema_name = ? AND table_name = 'nokey'`, sourceName) > 0
	}
	if err := runOneUntil(t, cfg, true, writes, done); err != nil {
		t.Fatalf("the stream stopped: %v", err)
	}
	for _, table := range []string{"created", "altered", "new_name"} {
		if n := count(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = ? AND pk_values IN ('1','2')`, sourceName, table); n != 2 {
			t.Errorf("%s: %d of its 2 rows are in the index", table, n)
		}
	}
	if n := count(`SELECT COUNT(*) FROM binlog_events WHERE schema_name = ? AND table_name = 'altered' AND JSON_EXTRACT(row_after, '$.n') IN (10, 20)`, sourceName); n != 2 {
		t.Errorf("altered: %d of 2 rows carry the added column", n)
	}
	if n := count(`SELECT COUNT(*) FROM snapshot_exclusions e JOIN schema_changes c USING (snapshot_id)
		WHERE c.schema_name = ? AND c.table_name = 'nokey' AND e.schema_name = c.schema_name AND e.table_name = 'nokey'`, sourceName); n != 1 {
		t.Errorf("nokey is recorded as left out %d times in its own snapshot, want 1", n)
	}
}

// The real lock: held from before the statement is in the binary log until
// it has committed, and information_schema has the table once it is free.
func TestIntegrationWaitForDDLCommit_3732(t *testing.T) {
	sourceDB, sourceName := testutil.CreateTestDB(t)
	arm := slowCommits(t, sourceDB)
	arm()
	ddl := make(chan error, 1)
	go func() {
		_, err := sourceDB.Exec("CREATE TABLE made (id INT PRIMARY KEY)")
		ddl <- err
	}()
	visible := func() (n int) {
		t.Helper()
		if err := sourceDB.QueryRow(`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = 'made'`, sourceName).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	// In its semi-sync wait: past the binary log, before the commit.
	for deadline := time.Now().Add(time.Second); ; time.Sleep(10 * time.Millisecond) {
		var state sql.NullString
		err := sourceDB.QueryRow(`SELECT STATE FROM information_schema.PROCESSLIST WHERE INFO LIKE 'CREATE TABLE made%'`).Scan(&state)
		if err == nil && strings.Contains(strings.ToLower(state.String), "semi-sync") {
			break
		}
		if time.Now().After(deadline) {
			t.Skipf("the statement was not held back in this run (state %q, %v)", state.String, err)
		}
	}
	if visible() != 0 {
		t.Skip("the statement committed before it could be looked at")
	}
	if err := waitForDDLCommit(context.Background(), sourceDB, sourceName, "made"); err != nil {
		t.Fatal(err)
	}
	if visible() != 1 {
		t.Error("the wait ended and information_schema does not have the table")
	}
	if err := <-ddl; err != nil {
		t.Fatal(err)
	}
}
