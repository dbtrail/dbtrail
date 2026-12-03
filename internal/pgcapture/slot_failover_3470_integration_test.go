//go:build integration

package pgcapture_test

import (
	"context"
	"fmt"
	"log/slog"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// failover3470 is a source the slots of these tests are made on. capDSN is a
// role with LOGIN and REPLICATION and nothing else.
type failover3470 struct {
	t           *testing.T
	ctx         context.Context
	dsn, capDSN string
	conn        *pgx.Conn
	version     int
}

func newFailover3470(t *testing.T, dsn string) *failover3470 {
	t.Helper()
	f := &failover3470{t: t, ctx: context.Background(), dsn: dsn}
	var err error
	if f.conn, err = pgx.Connect(f.ctx, dsn); err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { f.conn.Close(context.Background()) })
	if err := f.conn.QueryRow(f.ctx, "SELECT current_setting('server_version_num')::int").Scan(&f.version); err != nil {
		t.Fatal(err)
	}
	u, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	u.User = url.UserPassword("cap3470", "cap3470")
	f.capDSN = u.String()
	return f
}

// prepare makes the role, the table and the publication.
func (f *failover3470) prepare() {
	f.t.Helper()
	f.cleanup()
	f.t.Cleanup(f.cleanup)
	for _, s := range []string{
		"CREATE ROLE cap3470 LOGIN REPLICATION PASSWORD 'cap3470'",
		"CREATE TABLE t3470 (id int PRIMARY KEY, v text)",
		"ALTER TABLE t3470 REPLICA IDENTITY FULL",
		"CREATE PUBLICATION pub3470 FOR TABLE t3470",
	} {
		if _, err := f.conn.Exec(f.ctx, s); err != nil {
			f.t.Fatalf("%s: %v", s, err)
		}
	}
}

func (f *failover3470) cleanup() {
	bg := context.Background()
	f.dropSlots()
	for _, s := range []string{"DROP PUBLICATION IF EXISTS pub3470", "DROP TABLE IF EXISTS t3470", "DROP ROLE IF EXISTS cap3470"} {
		_, _ = f.conn.Exec(bg, s)
	}
}

func (f *failover3470) dropSlots() {
	bg := context.Background()
	for range 50 {
		_, _ = f.conn.Exec(bg, "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots WHERE slot_name LIKE 'f3470%' AND NOT active")
		var n int
		if err := f.conn.QueryRow(bg, "SELECT count(*) FROM pg_replication_slots WHERE slot_name LIKE 'f3470%'").Scan(&n); err == nil && n == 0 {
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// bySnapshot makes the slot the way a snapshot does (bintrail-pg baseline and
// the console).
func (f *failover3470) bySnapshot(slot string) pgcapture.SlotAnchor {
	f.t.Helper()
	ctx, cancel := context.WithTimeout(f.ctx, 60*time.Second)
	defer cancel()
	a, err := pgcapture.AnchorOnSlot(ctx, f.conn, slot, func(ctx context.Context) (*pgconn.PgConn, error) {
		return pgconn.Connect(ctx, replDSN(f.capDSN))
	}, time.Minute, slog.Default())
	if err != nil {
		f.t.Fatalf("snapshot's slot: %v", err)
	}
	return a
}

// byCapture makes the slot the way capture does.
func (f *failover3470) byCapture(slot string) {
	f.t.Helper()
	ctx, cancel := context.WithCancel(f.ctx)
	started := make(chan struct{})
	ended := make(chan error, 1)
	c := pgcapture.New(pgcapture.Config{ReplDSN: replDSN(f.capDSN), QueryDSN: f.capDSN, SlotName: slot,
		Publication: "pub3470", OnStarted: func() { close(started) }})
	go func() { ended <- c.Run(ctx, make(chan event.Event, 100)) }()
	select {
	case <-started:
	case err := <-ended:
		f.t.Fatalf("capture ended: %v", err)
	case <-time.After(60 * time.Second):
		f.t.Fatal("capture did not start")
	}
	cancel()
	<-ended
}

// flag is pg_replication_slots.failover of the slot; "none" on a server
// without that column.
func (f *failover3470) flag(slot string) string {
	f.t.Helper()
	if f.version < 170000 {
		var n int
		if err := f.conn.QueryRow(f.ctx, "SELECT count(*) FROM pg_attribute WHERE attrelid = 'pg_replication_slots'::regclass AND attname = 'failover'").Scan(&n); err != nil || n != 0 {
			f.t.Fatalf("version %d: failover column found %d times, %v", f.version, n, err)
		}
		return "none"
	}
	var b bool
	if err := f.conn.QueryRow(f.ctx, "SELECT failover FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&b); err != nil {
		f.t.Fatalf("read slot %s: %v", slot, err)
	}
	return fmt.Sprint(b)
}

// position is where the slot stands and what it retains.
func (f *failover3470) position(slot string) string {
	f.t.Helper()
	var s string
	if err := f.conn.QueryRow(f.ctx, "SELECT restart_lsn::text || ' ' || confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1", slot).Scan(&s); err != nil {
		f.t.Fatal(err)
	}
	return s
}

// A server that does not say which standbys a capture must wait for: the slot
// is the one it has always been, on every version.
func TestSlotFailover_serverWithoutSynchronizedStandbys_3470(t *testing.T) {
	f := newFailover3470(t, testutil.SkipIfNoPostgres(t))
	f.prepare()
	want := "false"
	if f.version < 170000 {
		want = "none"
	}
	if a := f.bySnapshot("f3470_snap"); !a.Created {
		t.Fatal("the snapshot did not create the slot")
	}
	if got := f.flag("f3470_snap"); got != want {
		t.Errorf("version %d: the snapshot's slot has failover = %s, want %s", f.version, got, want)
	}
	f.byCapture("f3470_cap")
	if got := f.flag("f3470_cap"); got != want {
		t.Errorf("version %d: the capture's slot has failover = %s, want %s", f.version, got, want)
	}
}

// failoverPair3470 is the pair scripts/start-pg-failover-pair.sh starts.
func failoverPair3470(t *testing.T) (primary, standby string) {
	t.Helper()
	primary, standby = os.Getenv("BINTRAIL_TEST_PG_PRIMARY_DSN"), os.Getenv("BINTRAIL_TEST_PG_STANDBY_DSN")
	if primary == "" || standby == "" {
		t.Skip("skipping: BINTRAIL_TEST_PG_PRIMARY_DSN and BINTRAIL_TEST_PG_STANDBY_DSN not set (scripts/start-pg-failover-pair.sh)")
	}
	return primary, standby
}

func TestSlotFailover_pair_3470(t *testing.T) {
	primary, standby := failoverPair3470(t)
	f := newFailover3470(t, primary)
	f.prepare()

	t.Run("both that create a slot make a failover slot", func(t *testing.T) {
		f.bySnapshot("f3470_snap")
		f.byCapture("f3470_cap")
		for _, slot := range []string{"f3470_snap", "f3470_cap"} {
			if got := f.flag(slot); got != "true" {
				t.Errorf("%s has failover = %s, want true", slot, got)
			}
		}
	})

	t.Run("a setting of spaces is not set", func(t *testing.T) {
		f.setStandbys("   ")
		defer f.setStandbys("standby1")
		f.bySnapshot("f3470_blank")
		if got := f.flag("f3470_blank"); got != "false" {
			t.Errorf("failover = %s, want false", got)
		}
	})

	t.Run("a slot that is there is left as it is", func(t *testing.T) {
		if _, err := f.conn.Exec(f.ctx, "SELECT pg_create_logical_replication_slot('f3470_old', 'pgoutput')"); err != nil {
			t.Fatal(err)
		}
		before := f.position("f3470_old")
		if a := f.bySnapshot("f3470_old"); a.Created {
			t.Error("the snapshot says it created a slot that was there")
		}
		f.byCapture("f3470_old")
		if got := f.flag("f3470_old"); got != "false" {
			t.Errorf("failover = %s, want false", got)
		}
		if after := f.position("f3470_old"); after != before {
			t.Errorf("the slot moved from %s to %s", before, after)
		}
	})

	// The way the docs give to change it: the slot keeps where it stands.
	t.Run("a slot that is there is turned into one by hand without moving", func(t *testing.T) {
		before := f.position("f3470_old")
		rc, err := pgconn.Connect(f.ctx, replDSN(f.capDSN))
		if err != nil {
			t.Fatal(err)
		}
		defer rc.Close(context.Background())
		if _, err := rc.Exec(f.ctx, "ALTER_REPLICATION_SLOT f3470_old (FAILOVER true)").ReadAll(); err != nil {
			t.Fatal(err)
		}
		if got := f.flag("f3470_old"); got != "true" {
			t.Errorf("failover = %s, want true", got)
		}
		if after := f.position("f3470_old"); after != before {
			t.Errorf("the slot moved from %s to %s", before, after)
		}
	})

	t.Run("a slot someone else created meanwhile is taken", func(t *testing.T) {
		rc, err := pgconn.Connect(f.ctx, replDSN(f.capDSN))
		if err != nil {
			t.Fatal(err)
		}
		defer rc.Close(context.Background())
		_, err = pgcapture.CreatePermanentSlotForTest(f.ctx, rc, "f3470_snap", slog.Default())
		if err == nil || !strings.Contains(err.Error(), "42710") {
			t.Fatalf("creating a slot that is there: %v, want SQLSTATE 42710", err)
		}
	})

	t.Run("a standby creates the slot it has always created", func(t *testing.T) {
		s := newFailover3470(t, standby)
		t.Cleanup(s.dropSlots)
		// A slot made on a standby waits for the primary to log its running
		// transactions.
		stop := make(chan struct{})
		done := make(chan struct{})
		go func() {
			defer close(done)
			pg, err := pgx.Connect(context.Background(), primary)
			if err != nil {
				return
			}
			defer pg.Close(context.Background())
			for {
				select {
				case <-stop:
					return
				case <-time.After(200 * time.Millisecond):
					_, _ = pg.Exec(context.Background(), "SELECT pg_log_standby_snapshot()")
				}
			}
		}()
		defer func() { close(stop); <-done }()
		waitUntil(t, 30*time.Second, "the role reaches the standby", func() bool {
			var n int
			return s.conn.QueryRow(s.ctx, "SELECT count(*) FROM pg_roles WHERE rolname = 'cap3470'").Scan(&n) == nil && n == 1
		})
		s.bySnapshot("f3470_stby")
		if got := s.flag("f3470_stby"); got != "false" {
			t.Errorf("failover = %s, want false", got)
		}
	})
}

// A read of the setting that fails leaves the slot as it has always been: a
// connection that takes no plain statement still gets its slot.
func TestSlotFailover_settingNotRead_3470(t *testing.T) {
	f := newFailover3470(t, testutil.SkipIfNoPostgres(t))
	f.prepare()
	rc, err := pgconn.Connect(f.ctx, replDSN(f.capDSN))
	if err != nil {
		t.Fatal(err)
	}
	defer rc.Close(context.Background())
	// btrim is looked up on the search path: this one fails.
	for _, s := range []string{
		"CREATE SCHEMA sh3470",
		"CREATE FUNCTION sh3470.btrim(text) RETURNS text LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'no'; END $$",
		"GRANT USAGE ON SCHEMA sh3470 TO cap3470",
	} {
		if _, err := f.conn.Exec(f.ctx, s); err != nil {
			t.Fatal(err)
		}
	}
	defer f.conn.Exec(context.Background(), "DROP SCHEMA sh3470 CASCADE")
	if _, err := rc.Exec(f.ctx, "SET search_path = sh3470, pg_catalog").ReadAll(); err != nil {
		t.Fatal(err)
	}
	var log strings.Builder
	res, err := pgcapture.CreatePermanentSlotForTest(f.ctx, rc, "f3470_unread", slog.New(slog.NewTextHandler(&log, nil)))
	if err != nil {
		t.Fatalf("the slot was not created: %v", err)
	}
	if lsn, err := pglogrepl.ParseLSN(res.ConsistentPoint); err != nil || lsn == 0 {
		t.Errorf("consistent point %q, %v", res.ConsistentPoint, err)
	}
	if !strings.Contains(log.String(), "could not read whether the server keeps a replication slot") {
		t.Errorf("nothing was said: %s", log.String())
	}
}

func (f *failover3470) setStandbys(v string) {
	f.t.Helper()
	for _, s := range []string{"ALTER SYSTEM SET synchronized_standby_slots = '" + v + "'", "SELECT pg_reload_conf()"} {
		if _, err := f.conn.Exec(f.ctx, s); err != nil {
			f.t.Fatalf("%s: %v", s, err)
		}
	}
	waitUntil(f.t, 10*time.Second, "the setting is read", func() bool {
		c, err := pgx.Connect(f.ctx, f.dsn)
		if err != nil {
			return false
		}
		defer c.Close(context.Background())
		var got string
		return c.QueryRow(f.ctx, "SELECT current_setting('synchronized_standby_slots')").Scan(&got) == nil && got == v
	})
}

func waitUntil(t *testing.T, limit time.Duration, what string, ok func() bool) {
	t.Helper()
	for end := time.Now().Add(limit); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if ok() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}
