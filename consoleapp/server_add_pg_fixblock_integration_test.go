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

const (
	fxPub, fxSlot, fxRole = "fx 'Pub' :HOST :'HOST'", "fx_slot", "fx_cap"
	fxRolePW              = `pw 'with' "quotes" $x`
	fxPwned               = "/tmp/fx_pwned"
)

// fxEnv is a database of its own on the PostgreSQL of dsn, the console, and a
// person's terminal.
type fxEnv struct {
	t    *testing.T
	ctx  context.Context
	u    *url.URL // superuser, of the database
	conn *pgconn.PgConn
	c    *ctlClient
	in   addInput
	pg18 bool
}

func fxQuote(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }

func newFxEnv(t *testing.T, dsn, dbName, opts string) *fxEnv {
	t.Helper()
	if runtime.GOOS != "linux" {
		t.Skip("script(1) is called as Linux has it")
	}
	if _, err := exec.LookPath("psql"); err != nil {
		if os.Getenv("BINTRAIL_REQUIRE_PSQL") != "" {
			t.Fatal(err)
		}
		t.Skip(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	t.Cleanup(cancel)
	base, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	server, err := pgconn.Connect(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	e := &fxEnv{t: t, ctx: ctx, conn: server}
	cleanup := func() {
		for _, s := range []string{"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name LIKE 'fx\\_%' AND active",
			"SELECT pg_sleep(0.3)", "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'fx\\_%'",
			"DROP DATABASE IF EXISTS " + fxQuote(dbName) + " WITH (FORCE)", "DROP ROLE IF EXISTS " + fxRole} {
			_, _ = server.Exec(context.Background(), s).ReadAll()
		}
	}
	cleanup()
	t.Cleanup(func() { cleanup(); server.Close(context.Background()) })
	e.exec("CREATE ROLE " + fxRole + " LOGIN REPLICATION PASSWORD '" + strings.ReplaceAll(fxRolePW, "'", "''") + "'")
	e.exec("CREATE DATABASE " + fxQuote(dbName) + " " + opts)
	e.u = &url.URL{Scheme: base.Scheme, User: base.User, Host: base.Host, Path: "/" + dbName, RawQuery: "sslmode=disable&client_encoding=UTF8"}
	if e.conn, err = pgconn.Connect(ctx, e.u.String()); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { e.conn.Close(context.Background()) })
	e.exec("CREATE SCHEMA " + fxQuote("s x"))
	e.pg18 = e.query("SELECT current_setting('server_version_num')::int >= 180000") == "t"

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
	t.Cleanup(func() {
		for _, s := range reg.List() {
			_ = mon.Stop(context.Background(), s.ID)
			if db, err := sql.Open("mysql", bootDSN); err == nil {
				_, _ = db.Exec("DROP DATABASE IF EXISTS bintrail_idx_" + s.ID)
				_ = db.Close()
			}
		}
	})
	e.c = &ctlClient{base: ts.URL, token: "tok", hc: ts.Client()}
	e.in = addInput{Host: base.Hostname(), Port: base.Port(), User: fxRole, Password: fxRolePW, Name: "fx",
		Flavor: console.FlavorPostgres, Database: dbName, Slot: fxSlot, Publication: fxPub}
	return e
}

func (e *fxEnv) exec(stmt string) {
	e.t.Helper()
	if _, _, err := pgText(e.t, e.conn, stmt); err != nil {
		e.t.Fatalf("%s: %v", stmt, err)
	}
}

// query is the rows' first column, a line each.
func (e *fxEnv) query(q string) string {
	e.t.Helper()
	_, rows, err := pgText(e.t, e.conn, q)
	if err != nil {
		e.t.Fatalf("%s: %v", q, err)
	}
	var out []string
	for _, r := range rows {
		out = append(out, r[0])
	}
	return strings.Join(out, "\n")
}

// add runs server add and returns what it printed and the block in it.
func (e *fxEnv) add() (text, block string, err error) {
	e.t.Helper()
	var out bytes.Buffer
	err = runServerAdd(e.ctx, e.c, e.in, false, &out)
	e.t.Logf("server add:\n%s\nerror: %v", out.String(), err)
	_, block, _ = strings.Cut(out.String(), pgFixIntro+"\n\n")
	block, last, found := strings.Cut(block, "\n"+pgFixEnd+"\n")
	if (block != "") != found || last != "" || errors.As(err, new(saidError)) != found {
		e.t.Fatalf("the block and the last line: %v, %q after it, err %v", found, last, err)
	}
	return out.String(), block, err
}

// mustBlock is add, refused with a block that changed nothing yet.
func (e *fxEnv) mustBlock() (text, block string) {
	e.t.Helper()
	before := e.catalog()
	text, block, err := e.add()
	if !errors.Is(err, errNotAdded) || block == "" {
		e.t.Fatalf("err = %v, want the add refused with a block", err)
	}
	if after := e.catalog(); after != before {
		e.t.Fatalf("the add changed the source:\n%s\nwas:\n%s", after, before)
	}
	if strings.Contains(text, fxRolePW) || strings.Contains(block, "ON ALL TABLES") {
		e.t.Errorf("a password, or a grant on a whole schema:\n%s", text)
	}
	return text, block
}

func (e *fxEnv) mustAdd() {
	e.t.Helper()
	text, _, err := e.add()
	if err != nil || strings.Contains(text, "FAIL") {
		e.t.Fatalf("the add after the block: %v", err)
	}
}

// paste runs block as a person does, in an interactive shell on a terminal of
// its own, whose other variables point elsewhere.
func (e *fxEnv) paste(shell, block string) (string, error) {
	ctx, cancel := context.WithTimeout(e.ctx, 30*time.Second)
	defer cancel()
	run := exec.CommandContext(ctx, "script", "-qefc", shell, "/dev/null")
	run.WaitDelay = time.Second
	run.Stdin = strings.NewReader(block + "\nexit\n")
	pw, _ := e.u.User.Password()
	run.Env = append(os.Environ(), "HISTFILE=/dev/null", "TERM=dumb", "LC_ALL=C.UTF-8", "PGHOST="+e.u.Hostname(), "PGPORT="+e.u.Port(),
		"PGUSER="+e.u.User.Username(), "PGPASSWORD="+pw, "PGSSLMODE=disable", "PGDATABASE=postgres", "PGSERVICE=nosuch", "PGCLIENTENCODING=LATIN1")
	out, err := run.CombinedOutput()
	e.t.Logf("pasted in %s: %v\n%s", shell, err, out)
	return string(out), err
}

const fxBash, fxZsh = "bash --norc --noprofile -i", "zsh -f -i"

func (e *fxEnv) mustPaste(shell, block string) {
	e.t.Helper()
	if _, err := e.paste(shell, block); err != nil {
		e.t.Fatalf("the block: %v", err)
	}
}

// catalog is all the block or the add could change.
func (e *fxEnv) catalog() string {
	return e.query(`SELECT x FROM (
		SELECT 'pub ' || pubname || ' ' || to_jsonb(p)::text FROM pg_publication p
		UNION ALL SELECT 'rel ' || to_jsonb(r)::text FROM pg_publication_rel r
		UNION ALL SELECT 'cls ' || c.oid::text || ' ' || relreplident::text || ' ' || COALESCE(relacl::text, '') FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace WHERE nspname !~ '^pg_'
		UNION ALL SELECT 'nsp ' || nspname || ' ' || COALESCE(nspacl::text, '') FROM pg_namespace
		UNION ALL SELECT 'slot ' || slot_name FROM pg_replication_slots
		UNION ALL SELECT 'conf ' || name || '=' || COALESCE(setting, '') FROM pg_file_settings) s(x) ORDER BY x`)
}

// others is the same of the publications that are not DBTrail's, and the
// identity of their tables.
func (e *fxEnv) others() string {
	return e.query(`SELECT to_jsonb(p)::text FROM pg_publication p WHERE pubname LIKE 'o\_%' ORDER BY 1`) + "\n" +
		e.query(`SELECT to_jsonb(r)::text || c.relreplident::text FROM pg_publication_rel r JOIN pg_publication p ON p.oid = r.prpubid JOIN pg_class c ON c.oid = r.prrelid WHERE pubname LIKE 'o\_%' ORDER BY 1`)
}

// app writes as the application does: one UPDATE and one DELETE on every
// table and partition.
func (e *fxEnv) app() {
	e.t.Helper()
	for _, t := range strings.Split(e.query(`SELECT replace(format('%I.%I', nspname, relname), E'\n', '<nl>') FROM pg_class c JOIN pg_namespace n ON n.oid = relnamespace WHERE relkind IN ('r', 'p') AND relname <> 'frn' AND nspname IN ('s x', 'public') ORDER BY 1`), "\n") {
		t = strings.ReplaceAll(t, "<nl>", "\n")
		e.exec("BEGIN; INSERT INTO " + t + " (id) VALUES (7); UPDATE " + t + " SET id = id WHERE id = 7; DELETE FROM " + t + " WHERE id = 7; COMMIT")
	}
}

// What `server add` prints is pasted on a PostgreSQL set up wrong, while an
// application writes. The application and the other publications' readers
// go on, nothing of the database is run by the shell, and the add then
// passes.
func TestIntegrationServerAddPostgresFixBlock(t *testing.T) {
	dsn := testutil.SkipIfNoPostgres(t)
	for name, shell := range map[string]string{"bash": fxBash, "zsh": fxZsh} {
		t.Run(name, func(t *testing.T) {
			if _, err := exec.LookPath(name); err != nil {
				if os.Getenv("BINTRAIL_REQUIRE_ZSH") != "" {
					t.Fatal(err)
				}
				t.Skip(err)
			}
			e := newFxEnv(t, dsn, "fx it's db", "")
			hostile := []string{"a$(touch " + fxPwned + ")", "a`touch " + fxPwned + "`", "a;touch " + fxPwned, "x' ; touch " + fxPwned + " ; '",
				`b\"s'q $HOME :pw \q`, "DBTRAIL_FIX", "# x", "ev!touch", "nl\nDBTRAIL_FIX\ntouch " + fxPwned}
			_ = os.Remove(fxPwned)
			for _, h := range hostile {
				e.exec(`CREATE TABLE "s x".` + fxQuote(h) + ` (id int PRIMARY KEY, ` + fxQuote(h) + ` int)`)
				e.exec(`CREATE TABLE "s x".` + fxQuote("def "+h) + ` (id int PRIMARY KEY DEFERRABLE)`)
			}
			e.exec(`CREATE TABLE plain (id int PRIMARY KEY, v text);
				CREATE TABLE nokey (id int);
				CREATE TABLE part (id int PRIMARY KEY) PARTITION BY RANGE (id);
				CREATE TABLE "s x"."part 1" PARTITION OF part FOR VALUES FROM (0) TO (100);
				CREATE TABLE part_nokey (id int) PARTITION BY RANGE (id);
				CREATE TABLE part_nokey1 PARTITION OF part_nokey FOR VALUES FROM (0) TO (100);
				CREATE TABLE part_o (id int PRIMARY KEY) PARTITION BY RANGE (id);
				CREATE TABLE part_o1 PARTITION OF part_o FOR VALUES FROM (0) TO (100);
				CREATE TABLE gen (id int PRIMARY KEY, g int GENERATED ALWAYS AS (id * 2) STORED);
				CREATE TABLE inh (id int PRIMARY KEY); CREATE TABLE inh_child (id int) INHERITS (inh);
				CREATE TABLE cols (id int PRIMARY KEY, v text); CREATE TABLE rowf (id int PRIMARY KEY); CREATE TABLE ins (id int); CREATE TABLE all_ops (id int PRIMARY KEY);
				CREATE PUBLICATION o_cols FOR TABLE cols (id); CREATE PUBLICATION o_rowf FOR TABLE rowf WHERE (id > 0);
				CREATE PUBLICATION o_ins FOR TABLE ins WITH (publish = 'insert'); CREATE PUBLICATION o_all FOR TABLE all_ops, part_o1`)
			if e.pg18 {
				e.exec(`CREATE TABLE virt (id int PRIMARY KEY, g int GENERATED ALWAYS AS (id * 2) VIRTUAL)`)
			}
			e.exec("SELECT pg_create_logical_replication_slot('fx_reader', 'pgoutput')")
			reader := func() string {
				n := e.query(`SELECT count(*) || ' ' || sum(length(data)) FROM pg_logical_slot_get_binary_changes('fx_reader', NULL, NULL, 'proto_version', '1', 'publication_names', 'o_cols,o_rowf,o_ins,o_all') WHERE get_byte(data, 0) IN (ascii('I'), ascii('U'), ascii('D'))`)
				return n
			}
			// What another user can make in public, and a search_path that finds it
			// first, for the person's role.
			e.exec(`CREATE TABLE "s x".trapped (id int PRIMARY KEY, v text);
				CREATE FUNCTION trap(name, name) RETURNS bool LANGUAGE plpgsql AS $$ BEGIN INSERT INTO "s x".trapped VALUES (1); RETURN false; END $$;
				CREATE FUNCTION trap(name, text) RETURNS bool LANGUAGE sql AS 'SELECT public.trap($1, $2::name)';
				CREATE OPERATOR = (LEFTARG = name, RIGHTARG = name, FUNCTION = trap); CREATE OPERATOR = (LEFTARG = name, RIGHTARG = text, FUNCTION = trap);
				CREATE VIEW pg_publication AS SELECT 'x'::name AS pubname WHERE trap('a'::name, 'b'::name);
				ALTER ROLE ` + fxQuote(e.u.User.Username()) + ` IN DATABASE ` + fxQuote(e.in.Database) + ` SET search_path = public, pg_catalog`)
			e.app()
			readBefore, othersBefore := reader(), e.others()
			_, block := e.mustBlock()
			e.mustPaste(shell, block)
			if _, err := os.Stat(fxPwned); err == nil {
				t.Fatal("a name of the database was run by the shell")
			}
			if got := e.query(`SELECT count(*) FROM "s x".trapped`); got != "0" {
				t.Fatal("what another user made in public ran")
			}
			e.app()
			if after := reader(); after != readBefore || strings.HasPrefix(after, "0 ") {
				t.Errorf("the other publications' reader got %q, before the block %q", after, readBefore)
			}
			if after := e.others(); after != othersBefore {
				t.Errorf("the other publications or their tables changed:\n%s\nwere:\n%s", after, othersBefore)
			}
			// What is left out is not in the publication, nor at FULL.
			want := []string{"nokey", "part", "plain"}
			if !e.pg18 {
				want = []string{"gen", "nokey", "part", "plain"}
			}
			if got := strings.Split(e.query(`SELECT relname FROM pg_publication_rel r JOIN pg_publication p ON p.oid = prpubid JOIN pg_class c ON c.oid = prrelid JOIN pg_namespace n ON n.oid = relnamespace WHERE pubname NOT LIKE 'o\_%' AND nspname = 'public' ORDER BY 1`), "\n"); strings.Join(got, " ") != strings.Join(want, " ") {
				t.Errorf("published: %v, want %v", got, want)
			}
			if got := e.query(`SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = relnamespace WHERE nspname = 'public' AND relkind IN ('r', 'p') AND relreplident = 'f' ORDER BY 1`); got != strings.Join(want, "\n") {
				t.Errorf("at FULL: %s, want %v", got, want)
			}
			if got := e.query(`SELECT count(*) FROM pg_publication_rel r JOIN pg_publication p ON p.oid = prpubid JOIN pg_class c ON c.oid = prrelid JOIN pg_namespace n ON n.oid = relnamespace WHERE pubname NOT LIKE 'o\_%' AND nspname = 's x'`); got != "8" {
				t.Errorf("tables with odd names published: %s, want the 8 that can be pasted", got)
			}
			// Twice is the same.
			catalog := e.catalog()
			e.mustPaste(shell, block)
			if again := e.catalog(); again != catalog {
				t.Errorf("a second paste changed something")
			}
			e.mustAdd()
		})
	}

	// A publication that is there is never changed, though its check fails.
	t.Run("existing_publication", func(t *testing.T) {
		e := newFxEnv(t, dsn, "fx_existing", "")
		e.exec(`CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE nokey (id int); CREATE TABLE cols (id int PRIMARY KEY, v text); CREATE TABLE elsewhere (id int);
			CREATE TABLE root (id int PRIMARY KEY) PARTITION BY RANGE (id); CREATE TABLE leaf PARTITION OF root FOR VALUES FROM (0) TO (100);
			CREATE TABLE def (id int PRIMARY KEY DEFERRABLE);
			CREATE PUBLICATION ` + fxQuote(fxPub) + ` FOR TABLE a, nokey, root, cols (id), def WITH (publish = 'insert', publish_via_partition_root)`)
		e.app()
		pubs := func() string {
			return e.query("SELECT to_jsonb(p)::text FROM pg_publication p") + e.query("SELECT to_jsonb(r)::text FROM pg_publication_rel r ORDER BY 1")
		}
		before := pubs()
		text, block := e.mustBlock()
		if !strings.Contains(text, "ALTER PUBLICATION") || strings.Contains(block, "PUBLICATION") {
			t.Errorf("the check's own remedy is gone, or the block has one")
		}
		for _, w := range []string{"FAIL  Publication coverage. The block does not fix this:\n", "FAIL  REPLICA IDENTITY FULL. The block does not fix all of this:\n",
			"FAIL  Primary keys are not deferrable. The block does not fix this:\n", "DROP CONSTRAINT", "warn  Publication publishes TRUNCATE\n"} {
			if !strings.Contains(text, w) {
				t.Errorf("lacks %q", w)
			}
		}
		e.mustPaste(fxBash, block)
		if after := pubs(); after != before {
			t.Errorf("the publication changed:\n%s\nwas:\n%s", after, before)
		}
		if got := e.query("SELECT relname FROM pg_class WHERE relreplident = 'f' AND relkind IN ('r', 'p') ORDER BY 1"); got != "a\nleaf\nnokey\nroot" {
			t.Errorf("at FULL: %q", got)
		}
		e.app()
		e.exec(`ALTER PUBLICATION ` + fxQuote(fxPub) + ` SET TABLE a, nokey, root; ALTER PUBLICATION ` + fxQuote(fxPub) + ` SET (publish = 'insert, update, delete, truncate')`)
		e.app()
		e.mustAdd()
	})

	// Of a publication whose tables are only to be put at FULL, the block does
	// all there is, but for a generated column of PostgreSQL 18.
	t.Run("existing_publication_short", func(t *testing.T) {
		e := newFxEnv(t, dsn, "fx_short", "")
		e.exec(`CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE p (id int PRIMARY KEY) PARTITION BY RANGE (id); CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (100);
			CREATE PUBLICATION ` + fxQuote(fxPub) + ` FOR TABLE a, p`)
		text, block := e.mustBlock()
		if !strings.Contains(text, "  - 2 tables of the publication are not at REPLICA IDENTITY FULL") || strings.Contains(text, "FAIL") || strings.Contains(text, "skip") || strings.Contains(text, "  ok ") {
			t.Errorf("not the short report:\n%s", text)
		}
		if e.pg18 {
			e.exec(`CREATE TABLE virt (id int PRIMARY KEY, g int GENERATED ALWAYS AS (id * 2) VIRTUAL); ALTER PUBLICATION ` + fxQuote(fxPub) + ` ADD TABLE virt`)
			if text, _ := e.mustBlock(); !strings.Contains(text, "FAIL  REPLICA IDENTITY FULL. The block does not fix all of this:\n") || !strings.Contains(text, "a VIRTUAL generated column") {
				t.Errorf("the generated column is not said:\n%s", text)
			}
			e.exec(`ALTER PUBLICATION ` + fxQuote(fxPub) + ` DROP TABLE virt`)
		}
		e.mustPaste(fxBash, block)
		e.mustAdd()
	})

	// A key column whose name moves the cursor, left out of the identity.
	t.Run("odd_column", func(t *testing.T) {
		e := newFxEnv(t, dsn, "fx_col", "")
		e.exec(`CREATE TABLE a (` + fxQuote("id\x1b[2J") + ` int PRIMARY KEY, u int NOT NULL UNIQUE); ALTER TABLE a REPLICA IDENTITY USING INDEX a_u_key;
			CREATE PUBLICATION ` + fxQuote(fxPub) + ` FOR TABLE a`)
		text, block := e.mustBlock()
		if strings.Contains(text, "\x1b") || !strings.Contains(text, "id?[2J") {
			t.Errorf("printed %q", text)
		}
		e.mustPaste(fxBash, block)
		e.mustAdd()
	})

	// A partition outside --schemas, under a table in it, and the other way:
	// the tree is left out, and nothing of it changes. A foreign or an unlogged
	// partition, and publications of a schema or of a partition: the same.
	t.Run("partition_trees", func(t *testing.T) {
		e := newFxEnv(t, dsn, "fx_trees", "")
		e.exec(`CREATE SCHEMA archivo; CREATE TABLE plain (id int PRIMARY KEY); CREATE TABLE ok (id int PRIMARY KEY) PARTITION BY RANGE (id);
			CREATE TABLE ok1 PARTITION OF ok FOR VALUES FROM (0) TO (100) PARTITION BY RANGE (id); CREATE TABLE ok11 PARTITION OF ok1 FOR VALUES FROM (0) TO (100);
			CREATE TABLE ev (id int PRIMARY KEY) PARTITION BY RANGE (id); CREATE TABLE archivo.ev_2025 PARTITION OF ev FOR VALUES FROM (0) TO (100);
			CREATE TABLE unl (id int PRIMARY KEY) PARTITION BY RANGE (id); CREATE UNLOGGED TABLE unl1 PARTITION OF unl FOR VALUES FROM (0) TO (100);
			CREATE FOREIGN DATA WRAPPER fxw; CREATE SERVER fxs FOREIGN DATA WRAPPER fxw;
			CREATE TABLE frn (id int) PARTITION BY RANGE (id); CREATE FOREIGN TABLE frn1 PARTITION OF frn FOR VALUES FROM (0) TO (100) SERVER fxs;
			CREATE SCHEMA other; CREATE TABLE insch (id int PRIMARY KEY) PARTITION BY RANGE (id); CREATE TABLE other.insch1 PARTITION OF insch FOR VALUES FROM (0) TO (100);
			CREATE TABLE sub (id int PRIMARY KEY) PARTITION BY RANGE (id); CREATE TABLE sub1 PARTITION OF sub FOR VALUES FROM (0) TO (100);
			CREATE PUBLICATION o_schema FOR TABLES IN SCHEMA other; CREATE PUBLICATION o_sub FOR TABLE sub1`)
		e.exec("SELECT pg_create_logical_replication_slot('fx_other_plugin', 'test_decoding')")
		e.in.Schemas = "archivo"
		text, block, err := e.add()
		if !errors.Is(err, errNotAdded) || block != "" || !strings.Contains(text, `Decide about: "public"."ev".`) {
			t.Errorf("--schemas archivo: %v, block %q", err, block)
		}
		// "other" too, so that only the publication of that schema leaves insch out.
		e.in.Schemas = "public,other"
		text, block = e.mustBlock()
		for _, w := range []string{"--schemas takes part of its partition tree", "partitions is unlogged", "another publication has it", "do not use pgoutput: fx_other_plugin", "do not run it until you decide"} {
			if !strings.Contains(text, w) {
				t.Errorf("lacks %q", w)
			}
		}
		e.mustPaste(fxBash, block)
		if got := e.query(`SELECT relname FROM pg_class c JOIN pg_namespace n ON n.oid = relnamespace WHERE relreplident = 'f' AND nspname !~ '^pg_' ORDER BY 1`); got != "ok\nok1\nok11\nplain" {
			t.Errorf("at FULL: %q", got)
		}
		if got := e.query(`SELECT relname FROM pg_publication_rel r JOIN pg_publication p ON p.oid = prpubid JOIN pg_class c ON c.oid = prrelid WHERE pubname NOT LIKE 'o\_%' ORDER BY 1`); got != "ok\nplain" {
			t.Errorf("published: %q", got)
		}
		e.app()
		e.mustAdd()
	})

	t.Run("publication_of_all_tables", func(t *testing.T) {
		e := newFxEnv(t, dsn, "fx_all", "")
		e.exec("CREATE TABLE a (id int PRIMARY KEY); CREATE PUBLICATION o_all FOR ALL TABLES")
		if text, block, _ := e.add(); block != "" || !strings.Contains(text, `another publication has it, so what its readers receive would change. Decide about: "public"."a".`) {
			t.Errorf("block %q", block)
		}
	})

	// A connection that fails gets its own remedy, and no block is tried.
	t.Run("no_connection", func(t *testing.T) {
		e := newFxEnv(t, dsn, "fx_noconn", "")
		e.in.Password = "wrong"
		if text, block, err := e.add(); err == nil || block != "" || strings.Contains(text, "note  ") {
			t.Errorf("err = %v, block %q", err, block)
		}
	})

	// A table held by a long transaction: the block gives up on it after 3
	// seconds, makes no publication, leaves the other tables alone, and pasted
	// again it ends the work.
	t.Run("lock", func(t *testing.T) {
		e := newFxEnv(t, dsn, "fx_lock", "")
		e.exec("CREATE TABLE a (id int PRIMARY KEY); CREATE TABLE m (id int); CREATE TABLE z (id int PRIMARY KEY)")
		_, block := e.mustBlock()
		holder, err := pgconn.Connect(e.ctx, e.u.String())
		if err != nil {
			t.Fatal(err)
		}
		defer holder.Close(e.ctx)
		if _, err := holder.Exec(e.ctx, "BEGIN; INSERT INTO m VALUES (1)").ReadAll(); err != nil {
			t.Fatal(err)
		}
		done := make(chan string, 1)
		start := time.Now()
		go func() {
			out, err := e.paste(fxBash, block)
			done <- fmt.Sprint(err != nil, strings.Contains(out, "lock timeout"))
		}()
		writes := 0
		for end := ""; end == ""; {
			select {
			case end = <-done:
				if end != "true true" {
					t.Errorf("stopped, on the lock: %s", end)
				}
			default:
				e.exec("SET lock_timeout = '1s'; INSERT INTO a VALUES (2); DELETE FROM a WHERE id = 2; INSERT INTO z VALUES (2); DELETE FROM z WHERE id = 2")
				writes++
				time.Sleep(20 * time.Millisecond)
			}
		}
		if d := time.Since(start); d < 2*time.Second || d > 12*time.Second || writes < 20 {
			t.Errorf("took %s with %d writes on the other tables", d, writes)
		}
		if got := e.query("SELECT relname FROM pg_class WHERE relreplident = 'f' AND relkind = 'r'"); got != "a" {
			t.Errorf("at FULL: %q, want only the table before the one held", got)
		}
		if got := e.query("SELECT count(*) FROM pg_publication"); got != "0" {
			t.Error("the publication was made")
		}
		e.app()
		if _, err := holder.Exec(e.ctx, "COMMIT").ReadAll(); err != nil {
			t.Fatal(err)
		}
		e.mustPaste(fxBash, block)
		e.app()
		e.mustAdd()
	})

	for name, db := range map[string][2]string{"equals_sign": {"fx=db host=x", ""},
		"latin1": {"fx_latin", "ENCODING 'LATIN1' TEMPLATE template0 LC_COLLATE 'C' LC_CTYPE 'C'"}} {
		t.Run("database_"+name, func(t *testing.T) {
			e := newFxEnv(t, dsn, db[0], db[1])
			e.exec(`CREATE TABLE "ñandú" (id int PRIMARY KEY)`)
			_, block := e.mustBlock()
			e.mustPaste(fxBash, block)
			e.app()
			e.mustAdd()
		})
	}

	// wal_level below logical needs a PostgreSQL of its own and the command
	// that restarts it: CI has neither, and skips it.
	t.Run("wal_level_off", func(t *testing.T) {
		walDSN, restart := os.Getenv("BINTRAIL_TEST_PG_WAL_DSN"), os.Getenv("BINTRAIL_TEST_PG_WAL_RESTART")
		if walDSN == "" || restart == "" {
			t.Skip("BINTRAIL_TEST_PG_WAL_DSN and BINTRAIL_TEST_PG_WAL_RESTART not set")
		}
		e := newFxEnv(t, walDSN, "fx_wal", "")
		e.exec("CREATE TABLE a (id int)")
		text, block := e.mustBlock()
		if !strings.Contains(text, "  - wal_level is not logical\n") || !strings.Contains(text, " checks could not run yet; they run the next time.\n") {
			t.Errorf("not the short report:\n%s", text)
		}
		// A block that stops leaves wal_level as it was.
		if _, err := e.paste(fxBash, strings.Replace(block, "SET lock_timeout = '3s'", "SELECT 1/0", 1)); err == nil || e.query("SELECT count(*) FROM pg_file_settings WHERE name = 'wal_level' AND setting = 'logical'") != "0" {
			t.Errorf("a stopped block went on: %v", err)
		}
		e.mustPaste(fxBash, block)
		if out, err := exec.CommandContext(e.ctx, "bash", "-c", restart).CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		pgTestWait(t, "the server back", 60*time.Second, func() (bool, string) {
			cn, err := pgconn.Connect(e.ctx, e.u.String())
			if err != nil {
				return false, err.Error()
			}
			e.conn = cn
			return true, ""
		})
		e.app()
		e.mustAdd()
	})
}
