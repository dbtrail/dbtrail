//go:build integration

package mongobaseline

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"maps"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/duckdb/duckdb-go/v2"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/mongocapture"
	"github.com/dbtrail/dbtrail/internal/mongostreamrun"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The servers are the ones of internal/mongostreamrun/run_integration_test.go.
type rig struct {
	*testing.T
	uri  string
	db   *mongo.Database
	idx  *sql.DB
	duck *sql.DB
	dsn  string
}

func newRig(t *testing.T) *rig {
	t.Helper()
	testutil.SkipIfNoMySQL(t)
	uri := os.Getenv("BINTRAIL_TEST_MONGO_URI")
	if uri == "" {
		uri = "mongodb://127.0.0.1:37017/?directConnection=true"
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetServerSelectionTimeout(5 * time.Second))
	if err == nil {
		err = client.Ping(context.Background(), nil)
	}
	if err != nil {
		if os.Getenv("BINTRAIL_REQUIRE_MONGO") == "1" {
			t.Fatalf("MongoDB not reachable: %v", err)
		}
		t.Skipf("skipping: MongoDB not reachable: %v", err)
	}
	idx, name := testutil.CreateTestDB(t)
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	r := &rig{T: t, uri: uri, db: client.Database(fmt.Sprintf("b%d", time.Now().UnixNano())), idx: idx, duck: duck, dsn: testutil.IntegrationDSN(name)}
	t.Cleanup(func() {
		_ = r.db.Drop(context.Background())
		_ = client.Disconnect(context.Background())
		_ = duck.Close()
	})
	return r
}

func (r *rig) must(err error) {
	r.Helper()
	if err != nil {
		r.Fatal(err)
	}
}

func (r *rig) log() *slog.Logger { return slog.New(slog.NewTextHandler(r.Output(), nil)) }

func (r *rig) wait(what string, ok func() bool) {
	r.Helper()
	for end := time.Now().Add(40 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if ok() {
			return
		}
	}
	r.Fatalf("timed out waiting for %s", what)
}

func (r *rig) capture() {
	r.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- mongostreamrun.Run(ctx, mongostreamrun.Config{IndexDSN: r.dsn, SourceURI: r.uri, ServerID: 7,
			Filters: cliutil.BuildIndexFilters(r.db.Name(), ""), BatchSize: 500, Checkpoint: time.Second, Partitions: 4, Logger: r.log()})
	}()
	r.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			r.Errorf("capture: %v", err)
		}
	})
	r.wait("capture to start", func() bool { _, err := mongostreamrun.ReadState(context.Background(), r.idx); return err == nil })
}

// proxy forwards to MongoDB. Once armed it breaks three connections, each in the
// middle of what it is sending: after 2 MB of it.
func (r *rig) proxy(armed <-chan struct{}) (uri string) {
	r.Helper()
	u, err := url.Parse(r.uri)
	r.must(err)
	target := u.Host
	l, err := net.Listen("tcp", "127.0.0.1:0")
	r.must(err)
	r.Cleanup(func() { l.Close() })
	var left atomic.Int64
	left.Store(3)
	send := func(in, out net.Conn) {
		defer in.Close()
		defer out.Close()
		sent, buf := 0, make([]byte, 32<<10)
		for {
			n, err := out.Read(buf)
			if _, werr := in.Write(buf[:n]); err != nil || werr != nil {
				return
			}
			select {
			case <-armed:
				sent += n
			default:
			}
			if sent > 2<<20 {
				if left.Add(-1) >= 0 {
					return
				}
				sent = 0
			}
		}
	}
	go func() {
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.Dial("tcp", target)
			if err != nil {
				in.Close()
				continue
			}
			go send(in, out)
			go func() { _, _ = io.Copy(out, in); out.Close() }()
		}
	}()
	u.Host = l.Addr().String()
	return u.String()
}

// watchLog says when the copy starts reading, and counts the reads cut off.
type watchLog struct {
	slog.Handler
	reading chan struct{}
	cutOff  *atomic.Int64
}

func (h watchLog) Handle(ctx context.Context, rec slog.Record) error {
	if strings.HasPrefix(rec.Message, "copying a collection") {
		close(h.reading)
	}
	rec.Attrs(func(a slog.Attr) bool {
		if a.Key == "doing" && strings.HasPrefix(a.Value.String(), "read ") {
			h.cutOff.Add(1)
		}
		return true
	})
	return h.Handler.Handle(ctx, rec)
}

func (r *rig) copy(parallel int) (Stats, error) {
	return Run(context.Background(), Config{IndexDSN: r.dsn, SourceURI: r.uri, OutputDir: r.TempDir(), Parallelism: parallel, Logger: r.log()})
}

func (r *rig) file(s Stats, coll string) string {
	return "'" + filepath.Join(s.Dir, r.db.Name(), coll+".parquet") + "'"
}

func (r *rig) footer(file string) map[string]string {
	r.Helper()
	rows, err := r.duck.Query("SELECT decode(key), decode(value) FROM parquet_kv_metadata(" + file + ")")
	r.must(err)
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var k, v string
		r.must(rows.Scan(&k, &v))
		out[k] = v
	}
	r.must(rows.Err())
	return out
}

// TestCopyWhileWritten copies a collection whose documents are inserted, changed
// and deleted all along, with the reads cut off again and again, and checks that
// the file with the index's changes applied is the collection.
func TestCopyWhileWritten(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	defer func(n int64) { rangeRows = n }(rangeRows)
	rangeRows = 3000
	r.must(r.db.CreateCollection(ctx, "c", options.CreateCollection().SetChangeStreamPreAndPostImages(bson.D{{Key: "enabled", Value: true}})))
	c := r.db.Collection("c")

	// _id values of every kind of order MongoDB has between types.
	id := func(i int) any {
		switch i % 6 {
		case 0:
			return i
		case 1:
			return "k" + strconv.Itoa(i)
		case 2:
			return bson.ObjectID{0: 1, 8: byte(i >> 24), 9: byte(i >> 16), 10: byte(i >> 8), 11: byte(i)}
		case 3:
			return float64(i) + 0.5
		case 4:
			return bson.D{{Key: "a", Value: i}, {Key: "b", Value: "x"}}
		}
		return bson.DateTime(i)
	}
	const docs = 30_000
	pad := strings.Repeat("x", 1500)
	var all []any
	for i := range docs {
		all = append(all, bson.D{{Key: "_id", Value: id(i)}, {Key: "v", Value: 0}, {Key: "pad", Value: pad}})
	}
	_, err := c.InsertMany(ctx, all)
	r.must(err)
	r.capture()

	var stop atomic.Bool
	var writes atomic.Int64
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for n := 1; !stop.Load(); n++ {
				i := rand.IntN(docs*5/4/4)*4 + w // a worker's own documents, a fifth of them new
				key := bson.D{{Key: "_id", Value: id(i)}}
				var err error
				if rand.IntN(4) == 0 {
					_, err = c.DeleteOne(ctx, key)
				} else {
					_, err = c.UpdateOne(ctx, key, bson.D{{Key: "$set", Value: bson.D{{Key: "v", Value: n}}}}, options.UpdateOne().SetUpsert(true))
				}
				if err != nil {
					r.Error(err)
					return
				}
				writes.Add(1)
			}
		})
	}
	// The copy reads through a proxy that breaks its connections.
	var cutOff atomic.Int64
	reading := make(chan struct{})
	proxy := r.proxy(reading)
	time.Sleep(200 * time.Millisecond)
	before := writes.Load()
	stats, err := Run(ctx, Config{IndexDSN: r.dsn, SourceURI: proxy, OutputDir: t.TempDir(), Parallelism: 3,
		Logger: slog.New(watchLog{r.log().Handler(), reading, &cutOff})})
	during := writes.Load() - before
	time.Sleep(200 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	r.must(err)

	f := r.footer(r.file(stats, "c"))
	from, err := strconv.ParseUint(f[FromKey], 10, 64)
	r.must(err)
	complete, err := strconv.ParseUint(f[CompleteKey], 10, 64)
	r.must(err)
	if from >= complete || complete != stats.Complete || f[baseline.MetaKeyRowCount] != strconv.FormatInt(stats.Documents, 10) {
		t.Errorf("footer %v against %+v", f, stats)
	}
	var h struct {
		Op bson.Timestamp `bson:"operationTime"`
	}
	r.must(r.db.RunCommand(ctx, bson.D{{Key: "ping", Value: 1}}).Decode(&h))
	r.wait("capture to pass the last write", func() bool {
		s, err := mongostreamrun.ReadState(ctx, r.idx)
		return err == nil && s.Position >= uint64(h.Op.T)<<32|uint64(h.Op.I)
	})

	got, dup := map[string]string{}, 0
	rows, err := r.duck.Query("SELECT _pk, v FROM " + r.file(stats, "c"))
	r.must(err)
	for rows.Next() {
		var pk, v string
		r.must(rows.Scan(&pk, &v))
		if _, ok := got[pk]; ok {
			dup++
		}
		got[pk] = v
	}
	r.must(rows.Err())
	if dup > 0 {
		t.Errorf("%d documents are twice in the copy", dup)
	}
	copied := maps.Clone(got)
	rows, err = r.idx.Query(`SELECT pk_values, event_type, JSON_UNQUOTE(row_after->'$.v') FROM binlog_events
		WHERE end_pos > ? ORDER BY event_id`, from)
	r.must(err)
	applied := 0
	for rows.Next() {
		var pk string
		var typ int
		var v sql.NullString
		r.must(rows.Scan(&pk, &typ, &v))
		if v.Valid {
			got[pk] = v.String
		} else {
			delete(got, pk)
		}
		applied++
	}
	r.must(rows.Err())

	want := map[string]string{}
	cur, err := c.Find(ctx, bson.D{}, options.Find().SetProjection(bson.D{{Key: "v", Value: 1}}))
	r.must(err)
	for cur.Next(ctx) {
		pk, err := mongocapture.PKValue(cur.Current.Lookup("_id"))
		r.must(err)
		want[pk] = strconv.FormatInt(cur.Current.Lookup("v").AsInt64(), 10)
	}
	r.must(cur.Err())
	t.Logf("%d documents copied, %d writes during it, %d changes applied, %d reads cut off", stats.Documents, during, applied, cutOff.Load())
	if !reflect.DeepEqual(got, want) {
		bad := 0
		for k, v := range want {
			if got[k] != v {
				bad++
			}
		}
		t.Errorf("the copy with its changes has %d documents and the collection %d; %d are missing or wrong", len(got), len(want), bad)
	}
	if reflect.DeepEqual(copied, want) || during == 0 || cutOff.Load() == 0 {
		t.Error("nothing was put to the test: the collection did not change, or no read was cut off")
	}
}

// TestCopyValues checks what a report reads back.
func TestCopyValues(t *testing.T) {
	r := newRig(t)
	ctx := context.Background()
	r.must(r.db.CreateCollection(ctx, "a.b"))
	r.must(r.db.CreateCollection(ctx, "empty"))
	r.must(r.db.CreateCollection(ctx, "sl/ash"))
	r.must(r.db.CreateCollection(ctx, "clustered", options.CreateCollection().SetClusteredIndex(bson.D{{Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}, {Key: "unique", Value: true}})))
	r.must(r.db.CreateCollection(ctx, "collated", options.CreateCollection().SetCollation(&options.Collation{Locale: "en", Strength: 2})))
	dec := func(s string) bson.Decimal128 { d, err := bson.ParseDecimal128(s); r.must(err); return d }
	_, err := r.db.Collection("a.b").InsertMany(ctx, []any{
		bson.D{{Key: "_id", Value: 1}, {Key: "z", Value: "ñ"}, {Key: "n", Value: 7}, {Key: "f", Value: 1.5}, {Key: "yes", Value: true}, {Key: "price", Value: dec("-12.30")},
			{Key: "at", Value: bson.DateTime(1_700_000_000_123)}, {Key: "bin", Value: bson.Binary{Data: []byte{0, 255}}},
			{Key: "who", Value: bson.D{{Key: "name", Value: "ana"}, {Key: "age", Value: 30}}},
			{Key: "tags", Value: bson.A{"x", nil, "y"}}, {Key: "items", Value: bson.A{bson.D{{Key: "q", Value: bson.A{1, 2}}}, bson.D{{Key: "q", Value: bson.A{}}}, bson.D{}}}},
		bson.D{{Key: "_id", Value: 2}, {Key: "who", Value: bson.D{{Key: "age", Value: "old"}}}, {Key: "tags", Value: bson.A{}}, {Key: "items", Value: bson.A{}}, {Key: "price", Value: dec("5")}, {Key: "_pk", Value: "mine"}},
		bson.D{{Key: "_id", Value: 3}, {Key: "who", Value: bson.D{{Key: "age", Value: 31}}}, {Key: "tags", Value: nil}},
	})
	r.must(err)
	for _, name := range []string{"clustered", "collated"} {
		var docs []any
		for i := range 400 {
			docs = append(docs, bson.D{{Key: "_id", Value: fmt.Sprintf("%c%d", "aBcD"[i%4], i)}})
		}
		_, err := r.db.Collection(name).InsertMany(ctx, docs)
		r.must(err)
	}
	defer func(n int64) { rangeRows = n }(rangeRows)
	rangeRows = 100

	if _, err := r.copy(2); !errors.Is(err, mongostreamrun.ErrNotCaptured) {
		t.Errorf("a copy with no capture: %v", err)
	}
	r.capture()
	stats, err := r.copy(2)
	r.must(err)
	if stats.Collections != 4 || stats.Documents != 803 || len(stats.LeftOut) != 1 {
		t.Errorf("%+v", stats)
	}
	if ok, err := os.Stat(filepath.Join(stats.Dir, baseline.SuccessMarker)); err != nil {
		t.Error(ok, err)
	}
	if _, err := os.Stat(filepath.Join(stats.Dir, baseline.SnapshotViewsName)); err == nil {
		t.Error("a views.sql was published over files that are not complete by themselves")
	}
	query := func(q string) (out []string) {
		t.Helper()
		rows, err := r.duck.Query(q)
		r.must(err)
		defer rows.Close()
		for rows.Next() {
			var s sql.NullString
			r.must(rows.Scan(&s))
			out = append(out, s.String)
		}
		r.must(rows.Err())
		return out
	}
	file := r.file(stats, "a.b")
	want := []string{
		`{"_pk":"1","_id":1,"at":"2023-11-14 22:13:20.123","bin":"00FF","f":1.5,"items":[{"q":[1,2]},{"q":[]},{"q":null}],"n":7,"price":-12.30,"tags":["x",null,"y"],"who":{"age":30,"name":"ana"},"yes":true,"z":"ñ","_rest":null}`,
		`{"_pk":"2","_id":2,"at":null,"bin":null,"f":null,"items":[],"n":null,"price":5.00,"tags":[],"who":{"age":null,"name":null},"yes":null,"z":null,"_rest":"{\"who\":{\"age\":\"old\"},\"_pk\":\"mine\"}"}`,
		`{"_pk":"3","_id":3,"at":null,"bin":null,"f":null,"items":null,"n":null,"price":null,"tags":null,"who":{"age":31,"name":null},"yes":null,"z":null,"_rest":null}`,
	}
	got := query("SELECT to_json(t)::VARCHAR FROM (SELECT * REPLACE (hex(bin) AS bin) FROM " + file + " ORDER BY _pk) t")
	for i := range want {
		var g, w map[string]any
		if i >= len(got) || json.Unmarshal([]byte(got[i]), &g) != nil || json.Unmarshal([]byte(want[i]), &w) != nil || !reflect.DeepEqual(g, w) {
			t.Errorf("document %d:\n got %v\nwant %s", i, got, want[i])
		}
	}
	var cols Columns
	r.must(json.Unmarshal([]byte(r.footer(file)[ColumnsKey]), &cols))
	if cols.Rest != 1 || !reflect.DeepEqual(cols.Misfits, map[string]int64{"who.age": 1}) {
		t.Errorf("%+v", cols)
	}
	// The file has the types the footer says.
	for i, d := range query("SELECT column_type FROM (DESCRIBE SELECT * EXCLUDE (_pk, _rest) FROM " + file + ")") {
		if strings.ReplaceAll(d, `"`, "") != strings.ReplaceAll(cols.Types[i].Type, `"`, "") {
			t.Errorf("column %s is %s and the footer says %s", cols.Types[i].Name, d, cols.Types[i].Type)
		}
	}
	for _, name := range []string{"clustered", "collated"} {
		if n := query("SELECT count(DISTINCT _pk) || '/' || count(*) FROM " + r.file(stats, name)); n[0] != "400/400" {
			t.Errorf("%s: %s", name, n[0])
		}
	}
}
