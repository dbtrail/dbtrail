//go:build integration

package consoleapp

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The fix block of `server add --flavor postgres` on a real PostgreSQL set
// up wrong in every way the checks know of that has a fix: no publication,
// tables below REPLICA IDENTITY FULL (more than 20, with capitals, spaces
// and quotes in their names), a partitioned table with a partition in
// another schema, a role without USAGE or SELECT, and on PostgreSQL 18 a
// STORED generated column that another publication leaves out. The add
// fails, prints the block, and changes nothing on the source. The block,
// pasted exactly as printed in an interactive bash and zsh on a terminal of
// their own, with the guide's variables set for the superuser (and PGDATABASE
// set to another database, which the block must not use), fixes it: the add
// passes, and on 18 the application still updates the table with the
// generated column. No name of the database is run by the shell, whatever is
// in it.
func TestIntegrationServerAddPostgresFixBlock(t *testing.T) {
	t.Run("bash", func(t *testing.T) { testServerAddPostgresFixBlock(t, "bash", "bash --norc --noprofile -i", false) })
	t.Run("zsh", func(t *testing.T) { testServerAddPostgresFixBlock(t, "zsh", "zsh -f -i", false) })
	// A publication that is there, publishes inserts alone, and holds tables
	// of every kind with a fix.
	t.Run("existing_publication", func(t *testing.T) { testServerAddPostgresFixBlock(t, "bash", "bash --norc --noprofile -i", true) })
}

// pasteIn runs block as if pasted in shell on a terminal of its own, as a
// person does: script(1) gives it one.
func pasteIn(ctx context.Context, shell, block string, env []string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	run := exec.CommandContext(ctx, "script", "-qefc", shell, "/dev/null")
	run.WaitDelay = time.Second
	run.Stdin = strings.NewReader(block + "\nexit\n")
	run.Env = append(append(os.Environ(), "HISTFILE=/dev/null", "TERM=dumb"), env...)
	return run.CombinedOutput()
}

func testServerAddPostgresFixBlock(t *testing.T, shellName, shell string, existing bool) {
	if runtime.GOOS != "linux" {
		t.Skip("script(1) is called as Linux has it")
	}
	if _, err := exec.LookPath(shellName); err != nil {
		if os.Getenv("BINTRAIL_REQUIRE_ZSH") != "" {
			t.Fatal(err)
		}
		t.Skip(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	baseDSN := testutil.SkipIfNoPostgres(t)
	psql, err := exec.LookPath("psql")
	if err != nil {
		if os.Getenv("BINTRAIL_REQUIRE_PSQL") != "" {
			t.Fatal("psql is not installed and BINTRAIL_REQUIRE_PSQL is set")
		}
		t.Skip("psql is not installed: the block is run by it")
	}
	t.Logf("psql: %s", psql)

	const (
		sales, other  = "fx Sales", "fx Other"
		pub, otherPub = "fx Pub", "fx other pub"
		slot          = "fx_slot"
		role, rolePW  = "fx_cap", `pw 'with' "quotes" $x`
	)
	source, err := pgconn.Connect(ctx, baseDSN)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { source.Close(context.Background()) })
	exec1 := func(stmt string) {
		t.Helper()
		if _, _, err := pgText(t, source, stmt); err != nil {
			t.Fatalf("source: %s: %v", stmt, err)
		}
	}
	quietly := func(stmt string) { _, _ = source.Exec(context.Background(), stmt).ReadAll() }
	cleanup := func() {
		quietly(`DROP PUBLICATION IF EXISTS "` + pub + `"`)
		quietly(`DROP PUBLICATION IF EXISTS "` + otherPub + `"`)
		quietly(`DROP SCHEMA IF EXISTS "` + sales + `" CASCADE`)
		quietly(`DROP SCHEMA IF EXISTS "` + other + `" CASCADE`)
		quietly(`DO $$ BEGIN IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '` + role + `') THEN EXECUTE 'DROP OWNED BY ` + role + `'; END IF; END $$`)
		quietly("DROP ROLE IF EXISTS " + role)
		for range 50 {
			quietly("SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name = '" + slot + "' AND NOT active")
			_, rows, err := pgText(t, source, "SELECT 1 FROM pg_replication_slots WHERE slot_name = '"+slot+"'")
			if err != nil || len(rows) == 0 {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}
	cleanup()
	t.Cleanup(cleanup)
	_, rows, err := pgText(t, source, "SELECT current_setting('server_version_num')")
	if err != nil {
		t.Fatal(err)
	}
	var version int
	fmt.Sscan(rows[0][0], &version)
	pg18 := version >= 180000
	t.Logf("PostgreSQL %d", version)

	exec1(`CREATE ROLE ` + role + ` LOGIN REPLICATION PASSWORD '` + strings.ReplaceAll(rolePW, "'", "''") + `'`)
	exec1(`CREATE SCHEMA "` + sales + `"`)
	exec1(`CREATE SCHEMA "` + other + `"`)
	exec1(`CREATE TABLE "` + sales + `"."Orders" (id int PRIMARY KEY, total numeric)`)
	exec1(`CREATE TABLE "` + sales + `"."order ""items"" it's" (n int, sku text)`)
	const pwned = "/tmp/fx_pwned"
	_ = os.Remove(pwned)
	hostile := []string{"a$(touch " + pwned + ")", "a`touch " + pwned + "`", "a;touch " + pwned, "x' ; touch " + pwned + " ; '",
		`b\"s'q $HOME :pw \q`, "DBTRAIL_FIX", "# x", "ev!touch", "nl\nDBTRAIL_FIX\ntouch " + pwned}
	qi := func(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
	for _, h := range hostile {
		exec1(`CREATE TABLE "` + sales + `".` + qi(h) + ` (id int, ` + qi(h) + ` int, PRIMARY KEY (id))`)
		exec1(`CREATE TABLE "` + sales + `".` + qi("def "+h) + ` (id int CONSTRAINT ` + qi("k"+h) + ` PRIMARY KEY DEFERRABLE)`)
	}
	for i := range 22 {
		exec1(fmt.Sprintf(`CREATE TABLE "%s".t%02d (id int PRIMARY KEY, v text)`, sales, i))
	}
	exec1(`CREATE TABLE "` + sales + `".ev (id int, at date, PRIMARY KEY (id, at)) PARTITION BY RANGE (at)`)
	exec1(`CREATE TABLE "` + other + `"."ev 2026" PARTITION OF "` + sales + `".ev FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')`)
	exec1(`CREATE TABLE "` + sales + `".ev2025 PARTITION OF "` + sales + `".ev FOR VALUES FROM ('2025-01-01') TO ('2026-01-01')`)
	if pg18 {
		exec1(`CREATE TABLE "` + sales + `".gen_sto (id int PRIMARY KEY, a int, b int GENERATED ALWAYS AS (a * 2) STORED)`)
		exec1(`CREATE PUBLICATION "` + otherPub + `" FOR TABLE "` + sales + `".gen_sto`)
	}
	exec1(`INSERT INTO "` + sales + `"."Orders" VALUES (1, 10)`)
	if pg18 {
		for _, h := range hostile {
			exec1(`CREATE TABLE "` + sales + `".` + qi("vir "+h) + ` (id int PRIMARY KEY, ` + qi(h) + ` int GENERATED ALWAYS AS (id * 2) VIRTUAL)`)
		}
	}

	if existing {
		list := []string{`"Orders"`, `"order ""items"" it's"`, "ev", "t21"}
		if pg18 {
			list = append(list, "gen_sto")
		}
		for _, h := range hostile {
			if !strings.ContainsAny(h, "!\n") {
				list = append(list, qi(h))
			}
		}
		exec1(`CREATE PUBLICATION "` + pub + `" FOR TABLE "` + sales + `".` + strings.Join(list, `, "`+sales+`".`) + ` WITH (publish = 'insert')`)
	}

	// What the add could change on the source, read as the superuser.
	snapshot := func() string {
		t.Helper()
		_, rows, err := pgText(t, source, `SELECT string_agg(x, E'\n' ORDER BY x) FROM (
			SELECT 'pub ' || pubname || ' ' || concat_ws(',', puballtables, pubinsert, pubupdate, pubdelete, pubtruncate) FROM pg_publication
			UNION ALL SELECT 'rel ' || prpubid::text || ' ' || prrelid::text FROM pg_publication_rel
			UNION ALL SELECT 'cls ' || c.oid::text || ' ' || c.relreplident::text || ' ' || COALESCE(c.relacl::text, '') FROM pg_class c
			  JOIN pg_namespace n ON n.oid = c.relnamespace WHERE n.nspname LIKE 'fx %'
			UNION ALL SELECT 'nsp ' || nspname || ' ' || COALESCE(nspacl::text, '') FROM pg_namespace
			UNION ALL SELECT 'slot ' || slot_name FROM pg_replication_slots
			UNION ALL SELECT 'conf ' || name || '=' || COALESCE(setting, '') FROM pg_file_settings
			UNION ALL SELECT 'role ' || rolname || ' ' || concat_ws(',', rolsuper, rolreplication) FROM pg_roles) s(x)`)
		if err != nil || len(rows) != 1 {
			t.Fatalf("snapshot: %v", err)
		}
		return rows[0][0]
	}

	mon, bootDSN := pgTestMonitor(t, ctx, time.Second)
	reg, err := console.LoadRegistry(filepath.Join(t.TempDir(), "console-servers.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	srv, err := console.New(console.Config{Listen: "127.0.0.1:0", Token: "tok", Registry: reg, MonitorCtrl: mon})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	t.Cleanup(ts.Close)
	c := &ctlClient{base: ts.URL, token: "tok", hc: ts.Client()}
	t.Cleanup(func() {
		for _, e := range reg.List() {
			_ = mon.Stop(context.Background(), e.ID)
			if db, err := sql.Open("mysql", bootDSN); err == nil {
				_, _ = db.Exec("DROP DATABASE IF EXISTS bintrail_idx_" + e.ID)
				_ = db.Close()
			}
		}
	})

	base, err := url.Parse(baseDSN)
	if err != nil {
		t.Fatal(err)
	}
	dbName := strings.TrimPrefix(base.Path, "/")
	in := addInput{Host: base.Hostname(), Port: base.Port(), User: role, Password: rolePW, Name: "fx",
		Flavor: console.FlavorPostgres, Database: dbName, Slot: slot, Publication: pub, Schemas: sales + "," + other}

	before := snapshot()
	var out bytes.Buffer
	err = runServerAdd(ctx, c, in, false, &out)
	t.Logf("server add, on a source set up wrong:\n%s\nerror: %v", out.String(), err)
	if !errors.Is(err, errNotAdded) || !strings.Contains(err.Error(), "Run the block above, then run this command again") {
		t.Fatalf("err = %v, want the add refused with the block", err)
	}
	if after := snapshot(); after != before {
		t.Fatalf("the add changed the source:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	text := out.String()
	for _, no := range []string{rolePW, "MySQL", "The same statement applies"} {
		if strings.Contains(text, no) {
			t.Errorf("the output has %q", no)
		}
	}
	at := strings.Index(text, pgFixBlockIntro+"\n\n")
	if at < 0 {
		t.Fatalf("no block in the output")
	}
	block, _, _ := strings.Cut(text[at+len(pgFixBlockIntro)+2:], "\n\nThen:\n")
	for l := range strings.SplitSeq(block, "\n") {
		if strings.HasPrefix(l, "#") {
			t.Errorf("a shell comment in the block: %s", l)
		}
	}
	made := `CREATE PUBLICATION "fx Pub" FOR TABLE`
	if existing {
		made = `ALTER PUBLICATION "fx Pub" SET (publish = 'insert, update, delete, truncate');`
	}
	for _, w := range []string{
		made,
		`GRANT USAGE ON SCHEMA "fx Other" TO "fx_cap";`,
		`ALTER TABLE "fx Other"."ev 2026" REPLICA IDENTITY FULL;`,
		`ALTER TABLE "fx Sales"."order ""items"" it's" REPLICA IDENTITY FULL;`,
		`ALTER TABLE "fx Sales"."t21" REPLICA IDENTITY FULL;`,
	} {
		if !strings.Contains(block, w) {
			t.Errorf("the block lacks %s", w)
		}
	}
	if pg18 != strings.Contains(block, `ALTER PUBLICATION "fx other pub" SET (publish_generated_columns = stored);`) {
		t.Errorf("PostgreSQL 18 = %v, and the block does not say the same about the other publication", pg18)
	}

	// Run it as printed. PGDATABASE names another database: the block
	// names its own.
	pw, _ := base.User.Password()
	ran, err := pasteIn(ctx, shell, block, []string{"PGHOST=" + base.Hostname(), "PGPORT=" + base.Port(), "PGUSER=" + base.User.Username(),
		"PGPASSWORD=" + pw, "PGDATABASE=postgres", "PGSSLMODE=disable"})
	t.Logf("the block, run:\n%s", ran)
	if err != nil {
		t.Fatalf("the block failed: %v", err)
	}
	if _, err := os.Stat(pwned); err == nil {
		t.Fatal("a name of the database was run by the shell")
	}

	out.Reset()
	err = runServerAdd(ctx, c, in, false, &out)
	t.Logf("server add after the block:\n%s\nerror: %v", out.String(), err)
	if err != nil {
		t.Fatalf("the add after the block: %v", err)
	}
	for _, no := range []string{"FAIL", "DBTRAIL_FIX", "warn  Read access"} {
		if strings.Contains(out.String(), no) {
			t.Errorf("the second add still says %q:\n%s", no, out.String())
		}
	}
	if pg18 {
		// The application's UPDATE of a table at FULL with a STORED
		// generated column, published by two publications.
		exec1(`INSERT INTO "` + sales + `".gen_sto (id, a) VALUES (1, 1)`)
		exec1(`UPDATE "` + sales + `".gen_sto SET a = 2 WHERE id = 1`)
	}

	// wal_level below logical, on one's own server: the block sets it with
	// ALTER SYSTEM and leaves the restart, an outage, to the person. Needs a
	// PostgreSQL at wal_level=replica (BINTRAIL_TEST_PG_WAL_DSN, superuser)
	// and the command that restarts it (BINTRAIL_TEST_PG_WAL_RESTART), which
	// CI has not: there it skips.
	t.Run("wal_level_off", func(t *testing.T) {
		walDSN, restart := os.Getenv("BINTRAIL_TEST_PG_WAL_DSN"), os.Getenv("BINTRAIL_TEST_PG_WAL_RESTART")
		if shellName != "bash" || existing {
			t.Skip("the restart is tried once")
		}
		if walDSN == "" || restart == "" {
			t.Skip("BINTRAIL_TEST_PG_WAL_DSN and BINTRAIL_TEST_PG_WAL_RESTART not set")
		}
		wu, err := url.Parse(walDSN)
		if err != nil {
			t.Fatal(err)
		}
		wconn, err := pgconn.Connect(ctx, walDSN)
		if err != nil {
			t.Fatalf("connect: %v", err)
		}
		wexec := func(stmt string) {
			t.Helper()
			if _, _, err := pgText(t, wconn, stmt); err != nil {
				t.Fatalf("%s: %v", stmt, err)
			}
		}
		_, rows, err := pgText(t, wconn, "SHOW wal_level")
		if err != nil || rows[0][0] == "logical" {
			t.Fatalf("wal_level = %v (%v): this case needs a server below logical", rows, err)
		}
		wexec(`DROP PUBLICATION IF EXISTS wal_pub`)
		wexec(`DROP SCHEMA IF EXISTS walfx CASCADE`)
		wexec(`DROP ROLE IF EXISTS walfx_cap`)
		wexec(`CREATE ROLE walfx_cap LOGIN REPLICATION PASSWORD 'walpw'`)
		wexec(`CREATE SCHEMA walfx`)
		wexec(`CREATE TABLE walfx.orders (id int PRIMARY KEY)`)
		wconn.Close(ctx)

		win := addInput{Host: wu.Hostname(), Port: wu.Port(), User: "walfx_cap", Password: "walpw", Name: "walfx",
			Flavor: console.FlavorPostgres, Database: strings.TrimPrefix(wu.Path, "/"), Slot: "walfx_slot", Publication: "wal_pub", Schemas: "walfx"}
		var wout bytes.Buffer
		err = runServerAdd(ctx, c, win, false, &wout)
		t.Logf("server add, wal_level below logical:\n%s\nerror: %v", wout.String(), err)
		if !errors.Is(err, errNotAdded) || !strings.Contains(err.Error(), "Run the block above, do what it says below it, then run this command again") {
			t.Fatalf("err = %v", err)
		}
		text := wout.String()
		at := strings.Index(text, pgFixBlockIntro+"\n\n")
		if at < 0 {
			t.Fatal("no block")
		}
		block, after, _ := strings.Cut(text[at+len(pgFixBlockIntro)+2:], "\n\nThen:\n")
		if !strings.Contains(after, "sudo systemctl restart postgresql") {
			t.Errorf("after the block: %q", after)
		}
		for _, w := range []string{`-c "ALTER SYSTEM SET wal_level = 'logical'"`, `CREATE PUBLICATION "wal_pub" FOR TABLE`} {
			if !strings.Contains(block, w) {
				t.Errorf("the block lacks %s", w)
			}
		}
		wpw, _ := wu.User.Password()
		ran, err := pasteIn(ctx, shell, block, []string{"PGHOST=" + wu.Hostname(), "PGPORT=" + wu.Port(), "PGUSER=" + wu.User.Username(),
			"PGPASSWORD=" + wpw, "PGDATABASE=postgres", "PGSSLMODE=disable"})
		t.Logf("the block, run:\n%s", ran)
		if err != nil {
			t.Fatalf("the block: %v", err)
		}
		// The restart the block leaves to the person.
		if out, err := exec.CommandContext(ctx, "bash", "-c", restart).CombinedOutput(); err != nil {
			t.Fatalf("restart: %v\n%s", err, out)
		}
		pgTestWait(t, "the server back", 60*time.Second, func() (bool, string) {
			cn, err := pgconn.Connect(ctx, walDSN)
			if err != nil {
				return false, err.Error()
			}
			defer cn.Close(ctx)
			_, rows, err := pgText(t, cn, "SHOW wal_level")
			if err != nil {
				return false, err.Error()
			}
			return rows[0][0] == "logical", rows[0][0]
		})
		wout.Reset()
		err = runServerAdd(ctx, c, win, false, &wout)
		t.Logf("server add after the block and the restart:\n%s\nerror: %v", wout.String(), err)
		if err != nil {
			t.Fatalf("the add after the block: %v", err)
		}
	})
}
