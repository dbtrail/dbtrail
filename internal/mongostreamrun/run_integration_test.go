//go:build integration

package mongostreamrun

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/fieldorder"
	"github.com/dbtrail/dbtrail/internal/mongocapture"
	"github.com/dbtrail/dbtrail/internal/mongoundo"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/recovery"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// These run against a MongoDB replica set and the usual test MySQL:
//
//	docker run -d --name bintrail-test-mongo -p 37017:27017 mongo:8.0 --replSet rs0 --bind_ip_all
//	docker exec bintrail-test-mongo mongosh --quiet --eval 'rs.initiate({_id:"rs0",members:[{_id:0,host:"localhost:27017"}]})'
//
// They skip without one, and fail instead under BINTRAIL_REQUIRE_MONGO=1.
func mongoURI() string {
	if v := os.Getenv("BINTRAIL_TEST_MONGO_URI"); v != "" {
		return v
	}
	return "mongodb://127.0.0.1:37017/?directConnection=true"
}

type rig struct {
	*testing.T
	mongo *mongo.Client
	src   string // a database of this test's own in MongoDB
	db    *sql.DB
	dsn   string
}

func newRig(t *testing.T) *rig {
	t.Helper()
	testutil.SkipIfNoMySQL(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	client, err := mongo.Connect(options.Client().ApplyURI(mongoURI()).SetServerSelectionTimeout(5 * time.Second))
	if err == nil {
		err = client.Ping(ctx, nil)
	}
	if err != nil {
		if os.Getenv("BINTRAIL_REQUIRE_MONGO") == "1" {
			t.Fatalf("MongoDB not reachable: %v", err)
		}
		t.Skipf("skipping: MongoDB not reachable: %v", err)
	}
	db, name := testutil.CreateTestDB(t)
	r := &rig{T: t, mongo: client, db: db, dsn: testutil.IntegrationDSN(name), src: fmt.Sprintf("t%d", time.Now().UnixNano())}
	t.Cleanup(func() {
		_ = client.Database(r.src).Drop(context.Background())
		_ = client.Disconnect(context.Background())
	})
	return r
}

func (r *rig) must(err error) {
	r.Helper()
	if err != nil {
		r.Fatal(err)
	}
}

// coll creates a collection with its images on.
func (r *rig) coll(name string) *mongo.Collection {
	r.Helper()
	r.must(r.mongo.Database(r.src).CreateCollection(context.Background(), name,
		options.CreateCollection().SetChangeStreamPreAndPostImages(bson.D{{Key: "enabled", Value: true}})))
	return r.mongo.Database(r.src).Collection(name)
}

func (r *rig) config() Config {
	return Config{IndexDSN: r.dsn, SourceURI: mongoURI(), ServerID: 7, Filters: cliutil.BuildIndexFilters(r.src, ""),
		BatchSize: 100, Checkpoint: time.Second, Partitions: 4, Logger: slog.New(slog.NewTextHandler(r.Output(), nil))}
}

// capture runs until stop is called; stop returns Run's error.
func (r *rig) capture(cfg Config) (stop func() error) {
	r.Helper()
	before := r.scalar("SELECT COALESCE(MAX(claimed_at), '') FROM capture_owner")
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- Run(ctx, cfg) }()
	var once sync.Once
	var err error
	stop = func() error {
		once.Do(func() { cancel(); err = <-done })
		return err
	}
	r.Cleanup(func() { _ = stop() })
	r.wait("capture to start", func() bool {
		return r.scalar("SELECT COALESCE(MAX(claimed_at), '') FROM capture_owner") != before && r.scalar("SELECT COUNT(*) FROM stream_state") == "1"
	})
	return stop
}

func (r *rig) wait(what string, ok func() bool) {
	r.Helper()
	for end := time.Now().Add(40 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if ok() {
			return
		}
	}
	r.Fatalf("timed out waiting for %s", what)
}

// scalar reads one value, "" when the table is not there yet.
func (r *rig) scalar(q string, args ...any) string {
	r.Helper()
	var v sql.NullString
	if err := r.db.QueryRow(q, args...).Scan(&v); err != nil && !errors.Is(err, sql.ErrNoRows) && !strings.Contains(err.Error(), "1146") {
		r.Fatalf("%s: %v", q, err)
	}
	return v.String
}

func (r *rig) waitEvents(n int) {
	r.Helper()
	r.wait(fmt.Sprintf("%d events, have %s", n, r.scalar("SELECT COUNT(*) FROM binlog_events")), func() bool {
		return r.scalar("SELECT COUNT(*) FROM binlog_events") == fmt.Sprint(n)
	})
}

// TestKilledCaptureLosesAndRepeatsNothing kills the real binary with SIGKILL,
// again and again, under a workload, and then compares the index with every
// change that was made.
func TestKilledCaptureLosesAndRepeatsNothing(t *testing.T) {
	r := newRig(t)
	bin := filepath.Join(t.TempDir(), "bintrail-mongo")
	if out, err := exec.Command("go", "build", "-o", bin, "../../cmd/bintrail-mongo").CombinedOutput(); err != nil {
		t.Fatalf("build: %v\n%s", err, out)
	}
	const docs, workers = 40, 4
	coll := r.coll("c")
	start := func() *exec.Cmd {
		cmd := exec.Command(bin, "stream", "--index-dsn", r.dsn, "--source-uri", mongoURI(), "--server-id", "7",
			"--schemas", r.src, "--batch-size", "20", "--checkpoint", "1", "--partitions", "4", "--telemetry", "off")
		cmd.Stderr = t.Output()
		r.must(cmd.Start())
		return cmd
	}
	cmd := start()
	defer func() { _ = cmd.Process.Kill() }()
	r.wait("the first position", func() bool { return r.scalar("SELECT COUNT(*) FROM stream_state") == "1" })

	// Each worker owns its documents and every change adds one to v, so the
	// index has to hold v = 1, 2, 3... of each document, once each.
	made := make([]map[int]int, workers)
	end := time.Now().Add(20 * time.Second)
	var wg sync.WaitGroup
	errs := make(chan error, workers)
	for w := range workers {
		made[w] = map[int]int{}
		wg.Go(func() {
			ctx := context.Background()
			for time.Now().Before(end) {
				id := w*docs + rand.IntN(docs)
				inc := func(ctx context.Context, id int) error {
					_, err := coll.UpdateOne(ctx, bson.D{{Key: "_id", Value: id}}, bson.D{{Key: "$inc", Value: bson.D{{Key: "v", Value: 1}}}},
						options.UpdateOne().SetUpsert(true))
					return err
				}
				ids := []int{id}
				var err error
				if rand.IntN(10) > 0 {
					err = inc(ctx, id)
				} else { // a transaction over more documents than a batch holds
					ids = nil
					for i := range docs {
						ids = append(ids, w*docs+i)
					}
					var s *mongo.Session
					if s, err = r.mongo.StartSession(); err == nil {
						_, err = s.WithTransaction(ctx, func(ctx context.Context) (any, error) {
							for _, id := range ids {
								if err := inc(ctx, id); err != nil {
									return nil, err
								}
							}
							return nil, nil
						})
						s.EndSession(ctx)
					}
				}
				if err != nil {
					errs <- err
					return
				}
				for _, id := range ids {
					made[w][id]++
				}
			}
		})
	}
	kills := 0
	for time.Now().Before(end) {
		time.Sleep(time.Duration(300+rand.IntN(1200)) * time.Millisecond)
		// No transaction is ever seen in part, whenever it is looked at.
		if n := r.scalar(`SELECT COUNT(*) FROM (SELECT gtid FROM binlog_events WHERE gtid IS NOT NULL GROUP BY gtid HAVING COUNT(*) <> ?) x`, docs); n != "0" {
			t.Errorf("%s transactions in part", n)
		}
		r.must(cmd.Process.Kill())
		_ = cmd.Wait()
		kills++
		cmd = start()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	total := 0
	for _, m := range made {
		for _, n := range m {
			total += n
		}
	}
	r.waitEvents(total)
	time.Sleep(2 * time.Second) // room for a repeat to show
	r.waitEvents(total)
	t.Logf("%d changes, %d kills", total, kills)
	if kills < 8 {
		t.Errorf("only %d kills", kills)
	}
	for _, m := range made {
		for id, n := range m {
			var rows, distinct, lo, hi, chained int
			r.must(r.db.QueryRow(`SELECT COUNT(*), COUNT(DISTINCT v), MIN(v), MAX(v), COALESCE(SUM(b = v - 1), 0) FROM (
				SELECT CAST(row_after->>'$.v' AS SIGNED) v, CAST(COALESCE(row_before->>'$.v', '0') AS SIGNED) b
				FROM binlog_events WHERE pk_hash = SHA2(?, 256)) x`, fmt.Sprint(id)).Scan(&rows, &distinct, &lo, &hi, &chained))
			if rows != n || distinct != n || lo != 1 || hi != n || chained != n {
				t.Errorf("document %d: made %d changes; index has %d rows, %d distinct, from %d to %d, %d following the one before", id, n, rows, distinct, lo, hi, chained)
			}
		}
	}
	if got := r.scalar("SELECT events_indexed FROM stream_state"); got != fmt.Sprint(total) {
		t.Errorf("events_indexed %s, want %d", got, total)
	}
}

func TestDocumentsAndDDL(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	c := r.coll("docs")
	stop := r.capture(r.config())

	dec, err := bson.ParseDecimal128("1.10")
	r.must(err)
	doc := bson.D{
		{Key: "_id", Value: "one"}, {Key: "int", Value: int32(5)}, {Key: "double", Value: 5.0}, {Key: "frac", Value: 0.1}, {Key: "huge", Value: 1e300},
		{Key: "long", Value: int64(9007199254740993)}, {Key: "dec", Value: dec}, {Key: "oid", Value: bson.ObjectID{1}},
		{Key: "date", Value: bson.DateTime(1767187800123)}, {Key: "bin", Value: bson.Binary{Data: []byte{0, 255}}},
		{Key: "nil", Value: nil}, {Key: "text", Value: "añ|\\\"€\n"}, {Key: "with.dot $and space", Value: true},
		{Key: "arr", Value: bson.A{int32(1), bson.D{{Key: "k", Value: 2.0}}}},
	}
	_, err = c.InsertOne(ctx, doc)
	r.must(err)

	// 100 levels is the most MySQL takes: this row has to go in, not stop capture.
	deep := func(levels int) (d bson.D) {
		d = bson.D{{Key: "x", Value: int32(1)}}
		for range levels - 2 {
			d = bson.D{{Key: "x", Value: d}}
		}
		return bson.D{{Key: "_id", Value: levels}, {Key: "x", Value: d}}
	}
	_, err = c.InsertMany(ctx, []any{deep(100), deep(101)})
	r.must(err)

	// Two documents of 10 MB make an event over MongoDB's 16 MB limit.
	big := strings.Repeat("a", 10<<20)
	_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: "big"}, {Key: "s", Value: big}})
	r.must(err)
	_, err = c.UpdateByID(ctx, "big", bson.D{{Key: "$set", Value: bson.D{{Key: "s", Value: big[1:] + "b"}}}})
	r.must(err)
	_, err = c.DeleteOne(ctx, bson.D{{Key: "_id", Value: "one"}})
	r.must(err)
	r.must(r.mongo.Database("admin").RunCommand(ctx, bson.D{{Key: "renameCollection", Value: r.src + ".docs"}, {Key: "to", Value: r.src + ".renamed"}}).Err())
	r.must(r.mongo.Database(r.src).Collection("renamed").Drop(ctx))
	r.wait("the drop", func() bool { return r.scalar("SELECT COUNT(*) FROM schema_changes") == "3" })
	r.waitEvents(5)

	read := func(col, pk string, typ int) map[string]json.RawMessage {
		var m map[string]json.RawMessage
		text := r.scalar("SELECT "+col+" FROM binlog_events WHERE pk_hash = SHA2(?, 256) AND event_type = ?", pk, typ)
		if err := json.Unmarshal([]byte(text), &m); err != nil {
			t.Fatalf("%s of %s: %v", col, pk, err)
		}
		return m
	}
	deleted := read("row_before", "one", 3)
	if order := string(deleted[fieldorder.Key]); order == "" {
		t.Error("the order of the fields of the deleted document was not kept")
	}
	delete(deleted, fieldorder.Key)
	for _, m := range []map[string]json.RawMessage{read("row_after", "one", 1), deleted} {
		if len(m) != len(doc) {
			t.Errorf("%d fields, want %d", len(m), len(doc))
		}
		raw, err := bson.Marshal(doc)
		r.must(err)
		for _, e := range doc {
			// Back to BSON through what MySQL stored: same value, same type.
			var back bson.Raw
			r.must(bson.UnmarshalExtJSON([]byte(`{"v":`+string(m[e.Key])+`}`), false, &back))
			if want := bson.Raw(raw).Lookup(e.Key); !back.Lookup("v").Equal(want) {
				t.Errorf("%s: index holds %s, which is %v; want %v", e.Key, m[e.Key], back.Lookup("v"), want)
			}
		}
	}
	if m := read("row_after", "big", 2); len(m["s"]) != len(big)+2 || !strings.HasSuffix(string(m["s"]), `ab"`) {
		t.Errorf("large document after: %d bytes", len(m["s"]))
	}
	if got := r.scalar("SELECT GROUP_CONCAT(ddl_type, ' ', table_name ORDER BY id SEPARATOR '; ') FROM schema_changes"); got != "RENAME TABLE docs; RENAME TABLE renamed; DROP TABLE renamed" {
		t.Errorf("schema changes: %s", got)
	}
	if got := r.scalar("SELECT capture_skips->>'$.document_not_storable.count' FROM stream_state"); got != "1" {
		t.Errorf("not storable: %q, want the document of 101 levels", got)
	}

	// Dropping the database ends the change stream; capture opens another.
	r.must(r.mongo.Database(r.src).Drop(ctx))
	c = r.coll("again")
	_, err = c.InsertOne(ctx, bson.D{{Key: "_id", Value: 1}})
	r.must(err)
	r.waitEvents(6)
	r.must(stop())

	// The history is not handed out as SQL.
	var buf strings.Builder
	rows, err := query.New(r.db).Fetch(ctx, query.Options{Schema: r.src, Table: "docs", Limit: 10})
	r.must(err)
	if _, err := recovery.NewForDialect(r.db, nil, recovery.DialectForIndex(r.db)).GenerateSQLFromRows(rows, &buf); err == nil || buf.Len() != 0 {
		t.Errorf("recover wrote %q, %v", buf.String(), err)
	}
}

func TestImagesOff(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	c := r.mongo.Database(r.src).Collection("plain")
	stop := r.capture(r.config())
	_, err := c.InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "v", Value: 1}})
	r.must(err)
	set := func(v int) {
		_, err := c.UpdateByID(ctx, 1, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: v}}}})
		r.must(err)
	}
	set(2)
	r.waitEvents(1)
	r.wait("the skip", func() bool {
		return r.scalar("SELECT capture_skips->>'$.document_images_unavailable.count' FROM stream_state") == "1"
	})
	if got := r.scalar("SELECT capture_skips->>'$.document_images_unavailable.tables[0]' FROM stream_state"); got != r.src+".plain" {
		t.Errorf("skip names %q", got)
	}
	// The command the log gives, run by the operator while capture runs.
	r.must(r.mongo.Database(r.src).RunCommand(ctx, bson.D{{Key: "collMod", Value: "plain"},
		{Key: "changeStreamPreAndPostImages", Value: bson.D{{Key: "enabled", Value: true}}}}).Err())
	set(3)
	r.waitEvents(2)
	r.must(stop())
	// A restart keeps the record.
	stop = r.capture(r.config())
	r.must(stop())
	if got := r.scalar("SELECT capture_skips->>'$.document_images_unavailable.count' FROM stream_state"); got != "1" {
		t.Errorf("after a restart the skip count is %q", got)
	}
}

// A stop that arrives while capture is starting ends it without an error
// (#3977), whatever the start was doing.
func TestStoppedWhileStarting_3977(t *testing.T) {
	r := newRig(t)
	r.coll("a")
	t.Run("before anything", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		if err := Run(ctx, r.config()); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
	t.Run("once the index is ready", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		cfg := r.config()
		cfg.OnIndexReady = cancel
		if err := Run(ctx, cfg); err != nil {
			t.Errorf("Run = %v", err)
		}
	})
	// The steps after it, a little further into the start each time.
	t.Run("along the start", func(t *testing.T) {
		for after := time.Duration(0); after < 20*time.Millisecond; after += 250 * time.Microsecond {
			ctx, cancel := context.WithCancel(context.Background())
			cfg := r.config()
			cfg.OnIndexReady = func() { time.AfterFunc(after, cancel) }
			if err := Run(ctx, cfg); err != nil {
				t.Errorf("stopped %s after the index was ready: Run = %v", after, err)
			}
			cancel()
		}
	})
}

func TestResume(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	a, b := r.coll("a"), r.coll("b")
	n := 0
	insert := func(c *mongo.Collection) (at uint64) { // its cluster position
		n++
		r.must(r.mongo.UseSession(ctx, func(ctx context.Context) error {
			if _, err := c.InsertOne(ctx, bson.D{{Key: "_id", Value: n}}); err != nil {
				return err
			}
			ts := mongo.SessionFromContext(ctx).OperationTime()
			at = uint64(ts.T)<<32 | uint64(ts.I)
			return nil
		}))
		return at
	}
	ids := func() (out []string) {
		rows, err := r.db.Query("SELECT pk_values FROM binlog_events ORDER BY event_id")
		r.must(err)
		defer rows.Close()
		for rows.Next() {
			var s string
			r.must(rows.Scan(&s))
			out = append(out, s)
		}
		return out
	}
	check := func(what string, want ...string) {
		r.Helper()
		if got := ids(); !reflect.DeepEqual(got, want) {
			t.Errorf("%s: index holds %v, want %v", what, got, want)
		}
	}

	onlyA := r.config()
	onlyA.Filters = cliutil.BuildIndexFilters("", r.src+".a")
	r.must(r.capture(onlyA)())
	// Stopped before it saw a change: what comes while it is down is not lost.
	insert(a)           // 1
	second := insert(b) // 2, not captured now
	stop := r.capture(onlyA)
	r.waitEvents(1)
	r.must(stop())
	insert(a) // 3
	insert(b) // 4

	// More collections: the token of the old scope is not used and nothing
	// repeats. The new one's changes come from the saved position on. Is 2 after
	// it? Yes while nobody else writes to this MongoDB; a write to any other
	// database, as another package's tests do, can move the position past 2.
	saved, err := strconv.ParseUint(r.scalar("SELECT binlog_position FROM stream_state"), 10, 64)
	r.must(err)
	want := []string{"1"}
	if second > saved {
		want = append(want, "2")
	}
	want = append(want, "3", "4")
	stop = r.capture(r.config())
	r.waitEvents(len(want))
	insert(b) // 5
	want = append(want, "5")
	r.waitEvents(len(want))
	r.must(stop())
	check("after adding a collection", want...)

	// Fewer again.
	insert(a) // 6
	insert(b) // 7
	insert(a) // 8
	stop = r.capture(onlyA)
	want = append(want, "6", "8")
	r.waitEvents(len(want))
	r.must(stop())
	check("after removing one", want...)

	// --reset skips what came while it was down, and says so.
	insert(a) // 9
	reset := onlyA
	reset.Reset = true
	time.Sleep(1100 * time.Millisecond)
	stop = r.capture(reset)
	insert(a) // 10
	want = append(want, "10")
	r.waitEvents(len(want))
	r.must(stop())
	check("after --reset", want...)
	if got := r.scalar("SELECT gap_lost_detail FROM stream_state WHERE gap_lost_at IS NOT NULL AND gap_acked_at IS NULL"); !strings.Contains(got, "--reset") {
		t.Errorf("loss on record: %q", got)
	}

	// The index of another replica set, and of another kind of source.
	testutil.MustExec(t, r.db, "UPDATE stream_state SET source_identity = 'rs:other'")
	if err := Run(ctx, onlyA); err == nil || !strings.Contains(err.Error(), "rs:other") {
		t.Errorf("another replica set: %v", err)
	}
	testutil.MustExec(t, r.db, "UPDATE stream_state SET flavor = 'mysql'")
	if err := Run(ctx, reset); err == nil || !strings.Contains(err.Error(), "mysql source") {
		t.Errorf("a MySQL index: %v", err)
	}
}

func TestSecondCaptureTakesOver(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	c := r.coll("c")
	first := make(chan error, 1)
	go func() { first <- Run(ctx, r.config()) }()
	r.wait("the first run", func() bool { return r.scalar("SELECT COUNT(*) FROM stream_state") == "1" })
	insert := func(from, to int) {
		for i := from; i < to; i++ {
			_, err := c.InsertOne(ctx, bson.D{{Key: "_id", Value: i}})
			r.must(err)
		}
	}
	insert(0, 50)
	stop := r.capture(r.config())
	insert(50, 100)
	select {
	case err := <-first:
		if !errors.Is(err, errTakenOver) {
			t.Errorf("the first run ended with %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the first run did not stop")
	}
	r.waitEvents(100)
	r.must(stop())
	if got := r.scalar("SELECT COUNT(DISTINCT pk_values) FROM binlog_events"); got != "100" {
		t.Errorf("%s distinct, want 100", got)
	}
}

// TestServerGoesAway stops MongoDB during capture for longer than the driver's
// own attempt to go on.
func TestServerGoesAway(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	docker := func(args ...string) error {
		return exec.Command("docker", append(args, "bintrail-test-mongo")...).Run()
	}
	if err := docker("inspect"); err != nil {
		if os.Getenv("BINTRAIL_REQUIRE_MONGO") == "1" {
			t.Fatal(err)
		}
		t.Skipf("skipping: container bintrail-test-mongo: %v", err)
	}
	c := r.coll("c")
	stop := r.capture(r.config())
	for i := range 100 {
		if i == 50 {
			r.must(docker("stop"))
			time.Sleep(5 * time.Second)
			r.must(docker("start"))
			r.wait("MongoDB", func() bool {
				ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
				defer cancel()
				var h struct{ IsWritablePrimary bool }
				return r.mongo.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&h) == nil && h.IsWritablePrimary
			})
		}
		_, err := c.InsertOne(ctx, bson.D{{Key: "_id", Value: i}})
		r.must(err)
	}
	r.waitEvents(100)
	r.must(stop())
	if got := r.scalar("SELECT COUNT(DISTINCT pk_values) FROM binlog_events"); got != "100" {
		t.Errorf("%s distinct, want 100", got)
	}
}

// TestPositionLost needs a replica set whose oplog is a few megabytes
// and that writes a checkpoint every second (--oplogSize 5 --syncdelay 1):
// MongoDB drops no oplog newer than its last checkpoint.
func TestPositionLost(t *testing.T) {
	uri := os.Getenv("BINTRAIL_TEST_MONGO_SMALL_OPLOG_URI")
	if uri == "" {
		t.Skip("skipping: BINTRAIL_TEST_MONGO_SMALL_OPLOG_URI not set")
	}
	t.Setenv("BINTRAIL_TEST_MONGO_URI", uri)
	r := newRig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c := r.coll("c")
	r.must(r.capture(r.config())())
	position := r.scalar("SELECT binlog_file FROM stream_state")

	oplog := r.mongo.Database("local").Collection("oplog.rs")
	first := func() bson.Raw {
		raw, err := oplog.FindOne(ctx, bson.D{}, options.FindOne().SetSort(bson.D{{Key: "$natural", Value: 1}}).SetProjection(bson.D{{Key: "ts", Value: 1}})).Raw()
		r.must(err)
		return raw
	}
	before := first()
	fill := bson.D{{Key: "$set", Value: bson.D{{Key: "s", Value: strings.Repeat("x", 1<<20)}}}}
	r.wait("the oplog to drop the position", func() bool {
		_, err := c.UpdateByID(ctx, 1, bson.D{{Key: "$unset", Value: bson.D{{Key: "s", Value: ""}}}}, options.UpdateOne().SetUpsert(true))
		r.must(err)
		_, err = c.UpdateByID(ctx, 1, fill)
		r.must(err)
		now, _ := first().Lookup("ts").Timestamp()
		then, _ := before.Lookup("ts").Timestamp()
		return now > then+1
	})
	for range 2 { // it says so every time, until --reset
		err := Run(ctx, r.config())
		if !errors.Is(err, mongocapture.ErrHistoryLost) || !strings.Contains(err.Error(), "--reset") || !strings.Contains(err.Error(), position) {
			t.Errorf("lost position: %v", err)
		}
	}
	if got := r.scalar("SELECT gap_lost_detail FROM stream_state WHERE gap_lost_at IS NOT NULL"); got == "" {
		t.Error("the loss is not on record")
	}
	reset := r.config()
	reset.Reset = true
	stop := r.capture(reset)
	_, err := c.InsertOne(ctx, bson.D{{Key: "_id", Value: 2}})
	r.must(err)
	r.waitEvents(1)
	r.must(stop())
}

func TestStandaloneRefused(t *testing.T) {
	uri := os.Getenv("BINTRAIL_TEST_MONGO_STANDALONE_URI")
	if uri == "" {
		t.Skip("skipping: BINTRAIL_TEST_MONGO_STANDALONE_URI not set")
	}
	_, err := mongocapture.Connect(context.Background(), mongocapture.Config{URI: uri, Logger: slog.Default()})
	if err == nil || !strings.Contains(err.Error(), "--replSet") {
		t.Errorf("standalone: %v", err)
	}
}

// TestUndo runs the script of recover in mongosh, from the image of the test server,
// and compares every document with the bytes it had.
func TestUndo(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	container := "bintrail-test-mongo"
	if err := exec.Command("docker", "exec", container, "mongosh", "--version").Run(); err != nil {
		if os.Getenv("BINTRAIL_REQUIRE_MONGO") == "1" {
			t.Fatalf("mongosh in %s: %v", container, err)
		}
		t.Skipf("skipping: mongosh in %s: %v", container, err)
	}
	mongosh := func(script string) (string, error) {
		cp := exec.Command("docker", "exec", "-i", container, "sh", "-c", "cat > /tmp/undo.js && mongosh --quiet 'mongodb://127.0.0.1:27017/?directConnection=true' /tmp/undo.js")
		cp.Stdin = strings.NewReader(script)
		out, err := cp.CombinedOutput()
		return string(out), err
	}
	c := r.coll("docs")
	stop := r.capture(r.config())

	d := func(kv ...any) bson.D {
		var out bson.D
		for i := 0; i < len(kv); i += 2 {
			out = append(out, bson.E{Key: kv[i].(string), Value: kv[i+1]})
		}
		return out
	}
	dec, err := bson.ParseDecimal128("1.10")
	r.must(err)
	every := d("z", int32(5), "double", 5.0, "a", math.Inf(1), "long", int64(1)<<60, "dec", dec, "oid", bson.ObjectID{1}, "date", bson.DateTime(1767187800123),
		"old", bson.DateTime(-5), "bin", bson.Binary{Data: []byte{0, 255}}, "nil", nil, "text", "añ|\\\"€\n\u2028</script>`${1}`", "re", bson.Regex{Pattern: "a+", Options: "ix"},
		"arr", bson.A{int32(1), d("k", 2.0, "b", bson.A{})}, "ts", bson.Timestamp{T: 5, I: 6})
	compound := d("b", int32(1), "a", d("2", int32(1), "1", int32(2)))
	docs := []bson.D{
		append(d("_id", "deleted"), every...),
		d("_id", compound, "n", int32(1), "x", every),
		// Names that JavaScript or $set would read as something else, and orders it changes.
		d("_id", int32(3), "a.b", int32(1), "$c", int32(2), "10", "x", "2", "y", "__proto__", bson.A{d("q", int32(1))}, "constructor", bson.A{d("q", int32(1))}),
		d("_id", int32(4), "keep", int32(1), "swap", d("b", int32(1), "10", int32(2), "a", int32(3), "2", int32(4))),
	}
	for _, doc := range docs {
		_, err := c.InsertOne(ctx, doc)
		r.must(err)
	}
	r.waitEvents(len(docs))
	all := func() map[string]bson.Raw {
		cur, err := c.Find(ctx, bson.D{})
		r.must(err)
		var rows []bson.Raw
		r.must(cur.All(ctx, &rows))
		m := map[string]bson.Raw{}
		for _, row := range rows {
			m[row.Lookup("_id").String()] = row
		}
		return m
	}
	before := all()

	set := func(id any, change any) {
		res, err := c.UpdateOne(ctx, bson.D{{Key: "_id", Value: id}}, change)
		r.must(err)
		if res.MatchedCount != 1 {
			t.Fatalf("no document %v", id)
		}
	}
	field := func(name string, v any) bson.D {
		return bson.D{{Key: "$replaceWith", Value: bson.D{{Key: "$setField", Value: bson.D{{Key: "field", Value: bson.D{{Key: "$literal", Value: name}}}, {Key: "input", Value: "$$ROOT"}, {Key: "value", Value: v}}}}}}
	}
	_, err = c.DeleteOne(ctx, bson.D{{Key: "_id", Value: "deleted"}})
	r.must(err)
	set(compound, d("$set", d("x", d("only", int32(1)), "new", int32(1))))
	set(compound, d("$inc", d("n", int32(1))))
	set(int32(3), mongo.Pipeline{field("a.b", int32(7)), field("$c", int32(8)), field("$new", int32(9)), field("constructor", int32(1)), field("__proto__", int32(1))})
	set(int32(4), d("$set", d("swap.a", 3.0)))
	set(int32(4), d("$set", d("swap", nil)))
	_, err = c.InsertOne(ctx, append(d("_id", "deleted"), every[:4]...))
	r.must(err)
	_, err = c.InsertOne(ctx, d("_id", "new", "constructor", bson.A{d("q", 1.0)}))
	r.must(err)
	r.waitEvents(len(docs) + 8)

	rows, err := query.New(r.db).Fetch(ctx, query.Options{Schema: r.src, Table: "docs", Limit: 8, Order: "DESC"})
	r.must(err)
	var script strings.Builder
	r.must(mongoundo.Write(&script, rows))

	// A document changed later stops it, and nothing is undone.
	set("new", d("$set", d("later", int32(1))))
	changed := all()
	if out, err := mongosh(script.String()); err == nil || !strings.Contains(out, `its field "later" was added later`) || !strings.Contains(out, "0 of 8 changes are undone") {
		t.Fatalf("over a later change: %v\n%s", err, out)
	}
	if !reflect.DeepEqual(all(), changed) {
		t.Error("a script that stopped changed something")
	}
	set("new", d("$unset", d("later", "")))

	if out, err := mongosh(script.String()); err != nil || !strings.Contains(out, "8 of 8 changes are undone") {
		t.Fatalf("%v\n%s", err, out)
	}
	after := all()
	if len(after) != len(before) {
		t.Errorf("%d documents, want %d", len(after), len(before))
	}
	for id, want := range before {
		if !bytes.Equal(after[id], want) {
			t.Errorf("%s:\n got %s\nwant %s", id, after[id], want)
		}
	}
	r.must(stop())
}
