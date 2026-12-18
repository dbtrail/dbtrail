package parquetquery

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/bloom"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"

	"github.com/dbtrail/dbtrail/internal/archive"
	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/query"
)

// ─── #3672 skip S3 downloads the pk_values bloom filter rules out ───────────

// fakeS3 serves objects from memory the way S3 answers GetObject: a Range of
// "bytes=a-b" or "bytes=-n" gets a 206-shaped answer with Content-Range, an
// If-Match that does not match gets a 412. It counts whole-object GETs (the
// download) apart from ranged ones (the probe).
type fakeS3 struct {
	mu      sync.Mutex
	objects map[string][]byte // "bucket/key"
	etags   map[string]string
	full    map[string]int // whole-object GETs per "bucket/key"
	ranged  int
	// rangedBytes records the length of every ranged GET after the first
	// (the footer) of each object, i.e. the filter reads.
	rangedBytes []int64
	// rangedErr, when set, answers every ranged GET with an error.
	rangedErr error
	// ignoreRange answers a ranged GET with the whole object and no
	// Content-Range, as a store that does not implement Range would.
	ignoreRange bool
	// afterRanged runs after each ranged GET, under the lock.
	afterRanged func(f *fakeS3, key string)
	// panicAtRanged panics on the ranged GET of that number (1: the
	// footer, 2 and up: the filters).
	panicAtRanged int
	// panicAtOffsets panics on a ranged GET starting at one of these.
	panicAtOffsets map[int64]bool
}

func newFakeS3() *fakeS3 {
	return &fakeS3{objects: map[string][]byte{}, etags: map[string]string{}, full: map[string]int{}}
}

func (f *fakeS3) put(bucketKey string, b []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.objects[bucketKey] = b
	f.etags[bucketKey] = fmt.Sprintf(`"etag-%d"`, len(f.objects))
}

func (f *fakeS3) fullCount(bucketKey string) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.full[bucketKey]
}

func (f *fakeS3) totals() (full, ranged int) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, n := range f.full {
		full += n
	}
	return full, f.ranged
}

func (f *fakeS3) GetObject(ctx context.Context, in *s3.GetObjectInput, _ ...func(*s3.Options)) (*s3.GetObjectOutput, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	k := aws.ToString(in.Bucket) + "/" + aws.ToString(in.Key)
	obj, ok := f.objects[k]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	etag := f.etags[k]
	whole := func() *s3.GetObjectOutput {
		return &s3.GetObjectOutput{Body: io.NopCloser(bytes.NewReader(obj)), ContentLength: aws.Int64(int64(len(obj))), ETag: aws.String(etag)}
	}
	if in.Range == nil {
		f.full[k]++
		return whole(), nil
	}
	f.ranged++
	if f.ranged == f.panicAtRanged {
		f.mu.Unlock()
		defer f.mu.Lock()
		panic("fake S3 panic")
	}
	if f.panicAtOffsets != nil {
		if a, _, ok := strings.Cut(strings.TrimPrefix(*in.Range, "bytes="), "-"); ok {
			if off, err := strconv.ParseInt(a, 10, 64); err == nil && f.panicAtOffsets[off] {
				f.mu.Unlock()
				defer f.mu.Lock()
				panic("fake S3 panic")
			}
		}
	}
	if f.afterRanged != nil {
		defer f.afterRanged(f, k)
	}
	if f.rangedErr != nil {
		return nil, f.rangedErr
	}
	if in.IfMatch != nil && *in.IfMatch != etag {
		return nil, &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: http.StatusPreconditionFailed}}, Err: errors.New("PreconditionFailed")}
	}
	if f.ignoreRange {
		return whole(), nil
	}
	rng := strings.TrimPrefix(*in.Range, "bytes=")
	var first, last int64
	total := int64(len(obj))
	if n, ok := strings.CutPrefix(rng, "-"); ok {
		v, _ := strconv.ParseInt(n, 10, 64)
		first, last = max(total-v, 0), total-1
	} else {
		a, b, _ := strings.Cut(rng, "-")
		first, _ = strconv.ParseInt(a, 10, 64)
		last, _ = strconv.ParseInt(b, 10, 64)
		last = min(last, total-1)
	}
	if !strings.HasPrefix(rng, "-") {
		f.rangedBytes = append(f.rangedBytes, last-first+1)
	}
	return &s3.GetObjectOutput{
		Body:         io.NopCloser(bytes.NewReader(obj[first : last+1])),
		ContentRange: aws.String(fmt.Sprintf("bytes %d-%d/%d", first, last, total)),
		ETag:         aws.String(etag),
	}, nil
}

// keyHourOpts shapes one test hour file.
type keyHourOpts struct {
	bloom         bool
	rowGroupSize  int  // 0: baseline.DefaultRowGroupSize
	noQueryHash   bool // a file without the query_hash column
	dropFilterRGs []int
}

// writeKeyHour writes one archive hour file under dir holding one event per
// entry of keys (in order, one second apart from HH:00:00) and returns its
// path relative to dir.
func writeKeyHour(t *testing.T, dir, hour string, firstID int, keys []string, o keyHourOpts) string {
	t.Helper()
	rel := filepath.Join("bintrail_id=u", "event_date=2026-12-16", "event_hour="+hour, "events.parquet")
	path := filepath.Join(dir, rel)
	cols := archive.BinlogEventColumns
	qh := slices.IndexFunc(cols, func(c baseline.Column) bool { return c.Name == "query_hash" })
	if o.noQueryHash {
		cols = slices.Delete(slices.Clone(cols), qh, qh+1)
	}
	cfg := baseline.WriterConfig{Compression: "zstd", RowGroupSize: baseline.DefaultRowGroupSize}
	if o.rowGroupSize > 0 {
		cfg.RowGroupSize = o.rowGroupSize
	}
	if o.bloom {
		cfg.BloomFilters = archive.ArchiveBloomColumns
	}
	w, err := baseline.NewWriter(path, cols, cfg)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}
	for i, k := range keys {
		ts := fmt.Sprintf("2026-12-16 %s:%02d:%02d", hour, (i/60)%60, i%60)
		vals := []string{strconv.Itoa(firstID + i), "binlog.000001", "100", "200", ts, "", "", "mydb", "orders", "2", k, "", "", `{"id":1}`, "1", "", "", ""}
		nulls := []bool{false, false, false, false, false, true, true, false, false, false, false, true, true, false, false, true, true, true}
		if o.noQueryHash {
			vals = slices.Delete(vals, qh, qh+1)
			nulls = slices.Delete(nulls, qh, qh+1)
		}
		if err := w.WriteRow(vals, nulls); err != nil {
			t.Fatalf("WriteRow: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if len(o.dropFilterRGs) > 0 {
		dropBloomFilters(t, path, o.dropFilterRGs)
	}
	return rel
}

// dropBloomFilters rewrites the footer of the file at path so that the
// pk_values chunks of the given row groups no longer point at a filter: a
// file where only some row groups carry one.
func dropBloomFilters(t *testing.T, path string, rgs []int) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	n := int64(binary.LittleEndian.Uint32(b[len(b)-8:]))
	start := int64(len(b)) - 8 - n
	var md format.FileMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, b[start:int64(len(b))-8], &md); err != nil {
		t.Fatal(err)
	}
	if len(md.RowGroups) < 2 {
		t.Fatalf("want several row groups, got %d", len(md.RowGroups))
	}
	for _, i := range rgs {
		for j := range md.RowGroups[i].Columns {
			md.RowGroups[i].Columns[j].MetaData.BloomFilterOffset = 0
		}
	}
	footer, err := thrift.Marshal(&thrift.CompactProtocol{}, &md)
	if err != nil {
		t.Fatal(err)
	}
	out := append(slices.Clone(b[:start]), footer...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(footer)))
	out = append(out, "PAR1"...)
	if err := os.WriteFile(path, out, 0o644); err != nil {
		t.Fatal(err)
	}
}

// s3Fixture uploads the files written under dir to a fakeS3 bucket and
// returns their s3:// URLs in hour order.
func s3Fixture(t *testing.T, f *fakeS3, dir string, rels ...string) []string {
	t.Helper()
	var urls []string
	for _, rel := range rels {
		b, err := os.ReadFile(filepath.Join(dir, rel))
		if err != nil {
			t.Fatal(err)
		}
		key := "arch/" + filepath.ToSlash(rel)
		f.put("bkt/"+key, b)
		urls = append(urls, "s3://bkt/"+key)
	}
	return sortFilesByHour(urls)
}

func fetchFromFake(t *testing.T, f *fakeS3, files []string, opts query.Options) []uint64 {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	opts.Schema, opts.Table = "mydb", "orders"
	if opts.Limit == 0 {
		opts.Limit = 10_000
	}
	rows, err := fetchS3Downloaded(context.Background(), db, f, files, opts)
	if err != nil {
		t.Fatalf("fetchS3Downloaded %+v: %v", opts, err)
	}
	return eventIDs(rows)
}

func fetchLocalIDs(t *testing.T, dir string, opts query.Options) []uint64 {
	t.Helper()
	opts.Schema, opts.Table = "mydb", "orders"
	if opts.Limit == 0 {
		opts.Limit = 10_000
	}
	rows, err := Fetch(context.Background(), opts, dir)
	if err != nil {
		t.Fatalf("Fetch %+v: %v", opts, err)
	}
	return eventIDs(rows)
}

// bigKeys returns "1".."n": enough events that the file outgrows the
// footer read, so the probe has to make filter reads of its own.
func bigKeys(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = strconv.Itoa(i + 1)
	}
	return keys
}

func skipWithoutCGO(t *testing.T) {
	if os.Getenv("CGO_ENABLED") == "0" {
		t.Skip("DuckDB requires CGO")
	}
}

// The probe's answer agrees with parquet-go's own reader of the same filter,
// for the keys the #3657 fixture holds (escaped pipe and backslash, newline,
// spaces, case, non-ASCII, the empty string) and for near misses of them. A
// probe that hashed differently from the writer would skip files holding the
// key.
func TestProbeBloomSkip_agreesWithParquetGo(t *testing.T) {
	dir := t.TempDir()
	keys := append(slices.Clone(bloomTestKeys), "")
	rel := writeKeyHour(t, dir, "10", 1, slices.Repeat(keys, 3), keyHourOpts{bloom: true, rowGroupSize: 7})
	f := newFakeS3()
	urls := s3Fixture(t, f, dir, rel)

	file, err := os.Open(filepath.Join(dir, rel))
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	st, _ := file.Stat()
	pf, err := parquet.OpenFile(file, st.Size())
	if err != nil {
		t.Fatal(err)
	}
	leaf, ok := pf.Schema().Lookup("pk_values")
	if !ok {
		t.Fatal("no pk_values column")
	}
	if len(pf.RowGroups()) < 3 {
		t.Fatalf("want several row groups, got %d", len(pf.RowGroups()))
	}
	parquetGoExcludes := func(k string) bool {
		for _, rg := range pf.RowGroups() {
			bf := rg.ColumnChunks()[leaf.ColumnIndex].BloomFilter()
			if bf == nil {
				return false
			}
			if in, err := bf.Check(parquet.ValueOf(k)); err != nil || in {
				return false
			}
		}
		return true
	}

	probes := append(slices.Clone(keys), "43", "ab", "AB", "x", " x", "1|a|b", `1|a\\|b`, "line1", "ñandu|2", "Ñandú|2", "42 ", "7\x00")
	excludedSome := false
	for _, k := range probes {
		skip, err := probeBloomSkip(context.Background(), f, urls[0], []string{k}, false)
		if err != nil {
			t.Fatalf("probe %q: %v", k, err)
		}
		if want := parquetGoExcludes(k); skip != want {
			t.Errorf("probe %q: skip = %v, parquet-go says excluded = %v", k, skip, want)
		}
		if slices.Contains(keys, k) && skip {
			t.Errorf("probe %q: a key the file holds was ruled out", k)
		}
		excludedSome = excludedSome || skip
	}
	if !excludedSome {
		t.Error("no absent key was ruled out: the probe never skips")
	}
}

// The wiring: over a window of filtered and unfiltered hour files, a read by
// key downloads only the files that may hold it, and returns exactly the rows
// the local read of the same files returns.
func TestFetchS3Downloaded_skipsFilesTheFilterRulesOut(t *testing.T) {
	skipWithoutCGO(t)
	dir := t.TempDir()
	rels := []string{
		writeKeyHour(t, dir, "10", 1, []string{"7", "x", "1|a\\|b", "7"}, keyHourOpts{bloom: true}),
		writeKeyHour(t, dir, "11", 100, []string{"8", "ñandú|2"}, keyHourOpts{bloom: true}),
		writeKeyHour(t, dir, "12", 200, []string{"9", "7"}, keyHourOpts{}), // written before #3657
		writeKeyHour(t, dir, "13", 300, []string{"7", "Ab"}, keyHourOpts{bloom: true}),
	}
	h := func(hour string) string {
		return "bkt/arch/bintrail_id=u/event_date=2026-12-16/event_hour=" + hour + "/events.parquet"
	}

	for _, tc := range []struct {
		name       string
		opts       query.Options
		downloaded []string
	}{
		{"key in two filtered files and the old one", query.Options{PKValues: "7"}, []string{"10", "12", "13"}},
		{"key in one filtered file", query.Options{PKValues: "8"}, []string{"11", "12"}},
		{"escaped key", query.Options{PKValues: "1|a\\|b"}, []string{"10", "12"}},
		{"unicode key", query.Options{PKValues: "ñandú|2"}, []string{"11", "12"}},
		{"case differs", query.Options{PKValues: "ab"}, []string{"12"}},
		{"absent key: only the file without a filter", query.Options{PKValues: "nope"}, []string{"12"}},
		{"IN: a file is kept when any key may be in it", query.Options{PKValuesIn: []string{"8", "nope"}}, []string{"11", "12"}},
		{"IN: two files", query.Options{PKValuesIn: []string{"8", "Ab"}}, []string{"11", "12", "13"}},
		{"no key: every file", query.Options{}, []string{"10", "11", "12", "13"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeS3()
			urls := s3Fixture(t, f, dir, rels...)
			got := fetchFromFake(t, f, urls, tc.opts)
			if want := fetchLocalIDs(t, dir, tc.opts); !slices.Equal(got, want) {
				t.Errorf("rows %v, want %v (the local read of the same files)", got, want)
			}
			for _, hour := range []string{"10", "11", "12", "13"} {
				want := 0
				if slices.Contains(tc.downloaded, hour) {
					want = 1
				}
				if n := f.fullCount(h(hour)); n != want {
					t.Errorf("hour %s downloaded %d times, want %d", hour, n, want)
				}
			}
			if _, ranged := f.totals(); len(bloomKeys(tc.opts)) == 0 && ranged != 0 {
				t.Errorf("a read without a key made %d ranged GETs, want none", ranged)
			}
		})
	}
}

// Every hour ruled out: no download, no rows, no error.
func TestFetchS3Downloaded_everyHourExcluded(t *testing.T) {
	skipWithoutCGO(t)
	dir := t.TempDir()
	var rels []string
	for i, hour := range []string{"01", "02", "03"} {
		rels = append(rels, writeKeyHour(t, dir, hour, 100*i+1, []string{"1", "2", "3"}, keyHourOpts{bloom: true}))
	}
	f := newFakeS3()
	urls := s3Fixture(t, f, dir, rels...)
	if got := fetchFromFake(t, f, urls, query.Options{PKValues: "nope"}); len(got) != 0 {
		t.Errorf("rows %v, want none", got)
	}
	if full, _ := f.totals(); full != 0 {
		t.Errorf("%d downloads, want 0", full)
	}
}

// A file only some of whose row groups carry a filter, and a file whose key
// sits in one row group only: neither can be skipped.
func TestProbeBloomSkip_everyRowGroupMustRuleTheKeyOut(t *testing.T) {
	dir := t.TempDir()
	keys := []string{"1", "2", "3", "4", "5", "6", "7", "8", "9"}
	partial := writeKeyHour(t, dir, "10", 1, keys, keyHourOpts{bloom: true, rowGroupSize: 3, dropFilterRGs: []int{1}})
	full := writeKeyHour(t, dir, "11", 100, keys, keyHourOpts{bloom: true, rowGroupSize: 3})
	f := newFakeS3()
	urls := s3Fixture(t, f, dir, partial, full)
	ctx := context.Background()

	// "5" is in row group 1, the one without a filter.
	for _, k := range []string{"5", "nope"} {
		if skip, err := probeBloomSkip(ctx, f, urls[0], []string{k}, false); err != nil || skip {
			t.Errorf("filter on some row groups only, key %q: skip = %v, err = %v; want a download", k, skip, err)
		}
	}
	// Each key is in exactly one row group of three.
	for _, k := range []string{"1", "5", "9"} {
		if skip, err := probeBloomSkip(ctx, f, urls[1], []string{k}, false); err != nil || skip {
			t.Errorf("key %q in one row group: skip = %v, err = %v; want a download", k, skip, err)
		}
	}
	if skip, err := probeBloomSkip(ctx, f, urls[1], []string{"nope"}, false); err != nil || !skip {
		t.Errorf("absent key: skip = %v, err = %v; want a skip", skip, err)
	}
	skipWithoutCGO(t)
	if got, want := fetchFromFake(t, f, urls, query.Options{PKValues: "5"}), fetchLocalIDs(t, dir, query.Options{PKValues: "5"}); !slices.Equal(got, want) || len(got) != 2 {
		t.Errorf("rows %v, want %v (two)", got, want)
	}
}

// A read filtered by statement digest does not skip a file without the
// query_hash column: downloading it is what prints the digest-coverage
// warning for it.
func TestProbeBloomSkip_keepsFilesWithoutQueryHashForADigestRead(t *testing.T) {
	dir := t.TempDir()
	rel := writeKeyHour(t, dir, "10", 1, []string{"1", "2"}, keyHourOpts{bloom: true, noQueryHash: true})
	f := newFakeS3()
	urls := s3Fixture(t, f, dir, rel)
	ctx := context.Background()
	if skip, err := probeBloomSkip(ctx, f, urls[0], []string{"nope"}, false); err != nil || !skip {
		t.Fatalf("without a digest filter: skip = %v, err = %v; want a skip", skip, err)
	}
	if skip, err := probeBloomSkip(ctx, f, urls[0], []string{"nope"}, true); err != nil || skip {
		t.Errorf("with a digest filter: skip = %v, err = %v; want a download", skip, err)
	}
	skipWithoutCGO(t)
	fetchFromFake(t, f, urls, query.Options{PKValues: "nope", QueryHash: strings.Repeat("a", 64)})
	if n, _ := f.totals(); n != 1 {
		t.Errorf("digest read: %d downloads, want 1", n)
	}
}

// Anything short of a clear answer downloads: a failing ranged GET, an object
// rewritten between the footer GET and a filter GET, a store that ignores
// Range, and footers that do not parse. Each file still returns its rows.
func TestFetchS3Downloaded_probeFailureDownloads(t *testing.T) {
	skipWithoutCGO(t)
	dir := t.TempDir()
	rel := writeKeyHour(t, dir, "10", 1, bigKeys(20000), keyHourOpts{bloom: true, rowGroupSize: 5000})
	for _, tc := range []struct {
		name  string
		setup func(f *fakeS3)
	}{
		{"ranged GET fails", func(f *fakeS3) { f.rangedErr = errors.New("connection reset") }},
		{"store ignores Range", func(f *fakeS3) { f.ignoreRange = true }},
		{"object rewritten between GETs", func(f *fakeS3) {
			f.afterRanged = func(f *fakeS3, k string) { f.etags[k] = fmt.Sprintf(`"rewritten-%d"`, f.ranged) }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeS3()
			urls := s3Fixture(t, f, dir, rel)
			tc.setup(f)
			// "nope" is absent: a probe that answered would skip the file.
			if got := fetchFromFake(t, f, urls, query.Options{PKValues: "nope"}); len(got) != 0 {
				t.Errorf("rows %v, want none", got)
			}
			if n, _ := f.totals(); n != 1 {
				t.Errorf("%d downloads, want 1", n)
			}
			if _, err := probeBloomSkip(context.Background(), f, urls[0], []string{"nope"}, false); err == nil {
				t.Error("probe: want an error")
			}
			// And a present key still comes back.
			if got := fetchFromFake(t, f, urls, query.Options{PKValues: "2"}); !slices.Equal(got, []uint64{2}) {
				t.Errorf("present key: rows %v, want [2]", got)
			}
		})
	}
}

// Footers and filters that do not parse are errors, never a skip.
func TestProbeBloomSkip_corruptFiles(t *testing.T) {
	dir := t.TempDir()
	rel := writeKeyHour(t, dir, "10", 1, []string{"1", "2", "3"}, keyHourOpts{bloom: true, rowGroupSize: 2})
	good, err := os.ReadFile(filepath.Join(dir, rel))
	if err != nil {
		t.Fatal(err)
	}
	footerLen := int(binary.LittleEndian.Uint32(good[len(good)-8:]))
	footerStart := len(good) - 8 - footerLen
	var md format.FileMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, good[footerStart:len(good)-8], &md); err != nil {
		t.Fatal(err)
	}
	var bloomOff int64
	for _, c := range md.RowGroups[0].Columns {
		if c.MetaData.BloomFilterOffset > 0 {
			bloomOff = c.MetaData.BloomFilterOffset
		}
	}
	if bloomOff == 0 {
		t.Fatal("fixture has no filter")
	}
	mutate := func(fn func(b []byte) []byte) []byte { return fn(slices.Clone(good)) }
	for _, tc := range []struct {
		name string
		obj  []byte
	}{
		{"empty object", nil},
		{"shorter than a footer", []byte("PAR1PAR1")},
		{"no magic at the end", mutate(func(b []byte) []byte { b[len(b)-1] = 'X'; return b })},
		{"footer length past the start", mutate(func(b []byte) []byte {
			binary.LittleEndian.PutUint32(b[len(b)-8:], uint32(len(b)))
			return b
		})},
		{"footer length zero", mutate(func(b []byte) []byte { binary.LittleEndian.PutUint32(b[len(b)-8:], 0); return b })},
		{"footer bytes garbled", mutate(func(b []byte) []byte {
			for i := footerStart; i < footerStart+footerLen/2; i++ {
				b[i] = 0xff
			}
			return b
		})},
		{"filter header garbled", mutate(func(b []byte) []byte {
			for i := bloomOff; i < bloomOff+8; i++ {
				b[i] = 0xff
			}
			return b
		})},
		{"filter longer than its region", mutate(func(b []byte) []byte {
			// The header's first field is NumBytes (compact i32 zigzag
			// varint after the field byte): make it far larger.
			end := bloomOff + 1
			for b[end]&0x80 != 0 {
				end++
			}
			return slices.Concat(b[:bloomOff+1], []byte{0xfe, 0xff, 0xff, 0x7f}, b[end+1:])
		})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFakeS3()
			f.put("bkt/x/events.parquet", tc.obj)
			skip, err := probeBloomSkipSafe(context.Background(), f, "s3://bkt/x/events.parquet", []string{"nope"}, false)
			if skip {
				t.Fatalf("skip = true (err %v); a file that does not parse must be downloaded", err)
			}
		})
	}
	// The uncorrupted file is skipped, so the cases above fail on the
	// corruption and not on the fixture.
	f := newFakeS3()
	f.put("bkt/x/events.parquet", good)
	if skip, err := probeBloomSkip(context.Background(), f, "s3://bkt/x/events.parquet", []string{"nope"}, false); err != nil || !skip {
		t.Fatalf("intact file: skip = %v, err = %v; want a skip", skip, err)
	}
}

// A footer bigger than the first suffix GET is completed with a second one.
func TestProbeBloomSkip_footerLargerThanTheFirstRead(t *testing.T) {
	dir := t.TempDir()
	keys := make([]string, 600)
	for i := range keys {
		keys[i] = strconv.Itoa(i)
	}
	// One row per row group: thousands of row groups, a footer of
	// hundreds of KB.
	rel := writeKeyHour(t, dir, "10", 1, keys, keyHourOpts{bloom: true, rowGroupSize: 1})
	b, err := os.ReadFile(filepath.Join(dir, rel))
	if err != nil {
		t.Fatal(err)
	}
	if n := binary.LittleEndian.Uint32(b[len(b)-8:]); n <= bloomFooterTail {
		t.Fatalf("footer is %d bytes; the fixture must exceed %d", n, bloomFooterTail)
	}
	f := newFakeS3()
	urls := s3Fixture(t, f, dir, rel)
	if skip, err := probeBloomSkip(context.Background(), f, urls[0], []string{"nope"}, false); err != nil || !skip {
		t.Errorf("absent key: skip = %v, err = %v; want a skip", skip, err)
	}
	if skip, err := probeBloomSkip(context.Background(), f, urls[0], []string{"599"}, false); err != nil || skip {
		t.Errorf("key in the last row group: skip = %v, err = %v; want a download", skip, err)
	}
}

// Early termination by limit with probes still running: the read stops, no
// goroutine is left waiting (the race detector and the test's own exit check
// this), and the rows are the local read's.
func TestFetchS3Downloaded_limitWithSkippedFiles(t *testing.T) {
	skipWithoutCGO(t)
	dir := t.TempDir()
	var rels []string
	for i := range 12 {
		keys := []string{"a", "b"}
		if i%3 == 0 {
			keys = append(keys, "7")
		}
		rels = append(rels, writeKeyHour(t, dir, fmt.Sprintf("%02d", i), 100*i+1, keys, keyHourOpts{bloom: true}))
	}
	f := newFakeS3()
	urls := s3Fixture(t, f, dir, rels...)
	opts := query.Options{PKValues: "7", Limit: 2}
	got := fetchFromFake(t, f, urls, opts)
	want := fetchLocalIDs(t, dir, opts)
	if !slices.Equal(got[:min(len(got), 2)], want) {
		t.Errorf("first rows %v, want %v", got, want)
	}
}

func TestParseContentRange(t *testing.T) {
	for _, tc := range []struct {
		in             string
		first, last, n int64
		ok             bool
	}{
		{"bytes 0-9/10", 0, 9, 10, true},
		{"bytes 90-99/100", 90, 99, 100, true},
		{"bytes 0-9/*", 0, 0, 0, false},
		{"bytes 9-0/10", 0, 0, 0, false},
		{"bytes 0-10/10", 0, 0, 0, false},
		{"0-9/10", 0, 0, 0, false},
		{"bytes -9/10", 0, 0, 0, false},
		{"", 0, 0, 0, false},
	} {
		first, last, n, err := parseContentRange(tc.in)
		if (err == nil) != tc.ok || (tc.ok && (first != tc.first || last != tc.last || n != tc.n)) {
			t.Errorf("parseContentRange(%q) = %d, %d, %d, %v", tc.in, first, last, n, err)
		}
	}
}

// A panic while probing (the footer read, or a filter read in its own
// goroutine) is an error, so the file is downloaded and the process lives:
// the console and the capture daemon share one process in `watch`.
func TestProbeBloomSkip_panicIsAnError(t *testing.T) {
	dir := t.TempDir()
	rel := writeKeyHour(t, dir, "10", 1, bigKeys(20000), keyHourOpts{bloom: true, rowGroupSize: 5000})
	for _, at := range []int{1, 2, 4} {
		t.Run(fmt.Sprintf("ranged GET %d", at), func(t *testing.T) {
			f := newFakeS3()
			urls := s3Fixture(t, f, dir, rel)
			f.panicAtRanged = at
			skip, err := probeBloomSkipSafe(context.Background(), f, urls[0], []string{"nope"}, false)
			if skip || err == nil || !strings.Contains(err.Error(), "panicked") {
				t.Errorf("skip = %v, err = %v; want a download and a panic error", skip, err)
			}
		})
	}
}

// filterExcludesAll is the full-filter check the probe must agree with: it
// decodes a whole filter region (header and bitset) and asks parquet-go's
// CheckSplitBlock over the whole bitset whether it rules out every hash.
func filterExcludesAll(region []byte, hashes []uint64) (bool, error) {
	br := bytes.NewReader(region)
	var h format.BloomFilterHeader
	if err := thrift.NewDecoder((&thrift.CompactProtocol{}).NewReader(br)).Decode(&h); err != nil {
		return false, err
	}
	hdr := int64(len(region) - br.Len())
	n := int64(h.NumBytes)
	if hdr+n > int64(len(region)) {
		return false, fmt.Errorf("filter of %d bytes past its %d-byte region", n, len(region))
	}
	bits := bytes.NewReader(region[hdr : hdr+n])
	for _, x := range hashes {
		if maybe, err := bloom.CheckSplitBlock(bits, n, x); err != nil || maybe {
			return false, err
		}
	}
	return true, nil
}

// filterRegions returns each row group's pk_values filter region of the
// parquet file b: from the filter offset to the next page offset.
func filterRegions(t *testing.T, b []byte) [][2]int64 {
	t.Helper()
	n := int64(binary.LittleEndian.Uint32(b[len(b)-8:]))
	var md format.FileMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, b[int64(len(b))-8-n:len(b)-8], &md); err != nil {
		t.Fatal(err)
	}
	var out [][2]int64
	for _, rg := range md.RowGroups {
		var off, end int64
		for _, c := range rg.Columns {
			if c.MetaData.BloomFilterOffset > 0 {
				off = c.MetaData.BloomFilterOffset
			}
		}
		end = int64(len(b))
		for _, c := range rg.Columns {
			for _, o := range []int64{c.MetaData.DictionaryPageOffset, c.MetaData.DataPageOffset} {
				if o > off && o < end {
					end = o
				}
			}
		}
		out = append(out, [2]int64{off, end - off})
	}
	return out
}

// The 32-byte probe and the full-filter check give the same verdict, row
// group by row group, for the escaped, Unicode, case and near-miss keys; and
// they still agree when the region is not exactly header plus bitset (the
// layout guess misses and the blocks are read again at the header's offsets).
func TestProbeRowGroup_agreesWithTheFullFilter(t *testing.T) {
	dir := t.TempDir()
	keys := append(slices.Clone(bloomTestKeys), "")
	var many []string
	for i := range 2000 {
		many = append(many, strconv.Itoa(i))
	}
	probes := append(slices.Clone(keys), "43", "ab", "AB", " x", "1|a|b", `1|a\\|b`, "line1", "ñandu|2", "Ñandú|2", "42 ", "7\x00", "1999", "2000", "-1")
	for _, tc := range []struct {
		name string
		keys []string
		rg   int
	}{
		{"fixture keys, groups of 7", slices.Repeat(keys, 3), 7},
		{"2000 keys, groups of 500", many, 500},
		{"2000 keys, one group", many, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rel := writeKeyHour(t, dir, "10", 1, tc.keys, keyHourOpts{bloom: true, rowGroupSize: tc.rg})
			b, err := os.ReadFile(filepath.Join(dir, rel))
			if err != nil {
				t.Fatal(err)
			}
			read := func(_ context.Context, off, n int64) ([]byte, error) {
				if off < 0 || off+n > int64(len(b)) {
					return nil, fmt.Errorf("read %d+%d past %d", off, n, len(b))
				}
				return b[off : off+n], nil
			}
			agreeExcluded, agreeMaybe := 0, 0
			for _, r := range filterRegions(t, b) {
				for _, k := range append(probes, tc.keys[:3]...) {
					hashes := []uint64{bloom.XXH64{}.Sum64([]byte(k))}
					want, err := filterExcludesAll(b[r[0]:r[0]+r[1]], hashes)
					if err != nil {
						t.Fatal(err)
					}
					// Exact region, a region 32 bytes too long (the guess
					// reads blocks one block off), and one 5 bytes too long
					// (no guess at all).
					for _, extra := range []int64{0, 32, 5} {
						got, err := probeRowGroup(context.Background(), read, r[0], r[1]+extra, hashes)
						if err != nil {
							t.Fatalf("key %q extra %d: %v", k, extra, err)
						}
						if got != want {
							t.Errorf("key %q region %v extra %d: 32-byte probe excluded = %v, full filter = %v", k, r, extra, got, want)
						}
					}
					if want {
						agreeExcluded++
					} else {
						agreeMaybe++
					}
				}
			}
			if agreeExcluded == 0 || agreeMaybe == 0 {
				t.Errorf("excluded %d, maybe %d: the comparison must see both answers", agreeExcluded, agreeMaybe)
			}
		})
	}
}

// The probe reads 32-byte blocks and short headers, never a whole filter.
func TestProbeBloomSkip_readsBlocksNotFilters(t *testing.T) {
	dir := t.TempDir()
	var many []string
	for i := range 20000 {
		many = append(many, strconv.Itoa(i))
	}
	rel := writeKeyHour(t, dir, "10", 1, many, keyHourOpts{bloom: true, rowGroupSize: 5000})
	if st, err := os.Stat(filepath.Join(dir, rel)); err != nil || st.Size() <= 2*bloomFooterTail {
		t.Fatalf("fixture must be well over the footer read (%d bytes): %v %v", bloomFooterTail, st, err)
	}
	f := newFakeS3()
	urls := s3Fixture(t, f, dir, rel)
	if skip, err := probeBloomSkip(context.Background(), f, urls[0], []string{"nope", "nada"}, false); err != nil || !skip {
		t.Fatalf("skip = %v, err = %v; want a skip", skip, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	// 4 row groups: one header read and two block reads each, except
	// for groups whose filter the footer read already holds.
	if n := len(f.rangedBytes); n == 0 || n > 12 || n%3 != 0 {
		t.Errorf("%d filter reads %v, want 3 per row group read", n, f.rangedBytes)
	}
	for _, n := range f.rangedBytes {
		if n > bloomHeaderRead {
			t.Errorf("a filter read of %d bytes; the filter is %d bytes per group and must not be read whole", n, 5000*10/8)
		}
	}
}

func TestGuessBloomLayout(t *testing.T) {
	for _, n := range []int64{32, 64, 1024, 153600, 1 << 20, 8 << 20} {
		b, err := thrift.Marshal(&thrift.CompactProtocol{}, &format.BloomFilterHeader{
			NumBytes:    int32(n),
			Algorithm:   format.BloomFilterAlgorithm{Block: &format.SplitBlockAlgorithm{}},
			Hash:        format.BloomFilterHash{XxHash: &format.XxHash{}},
			Compression: format.BloomFilterCompression{Uncompressed: &format.BloomFilterUncompressed{}},
		})
		if err != nil {
			t.Fatal(err)
		}
		hdr, got, ok := guessBloomLayout(int64(len(b)) + n)
		if !ok || hdr != int64(len(b)) || got != n {
			t.Errorf("bitset %d: guess = %d, %d, %v; want %d, %d", n, hdr, got, ok, len(b), n)
		}
	}
	if _, _, ok := guessBloomLayout(5); ok {
		t.Error("a 5-byte region has no layout")
	}
}

// A file that fits in the footer read is probed from that one GET.
func TestProbeBloomSkip_smallFileFromTheFooterRead(t *testing.T) {
	dir := t.TempDir()
	rel := writeKeyHour(t, dir, "10", 1, []string{"1", "2", "3"}, keyHourOpts{bloom: true, rowGroupSize: 1})
	f := newFakeS3()
	urls := s3Fixture(t, f, dir, rel)
	ctx := context.Background()
	if skip, err := probeBloomSkip(ctx, f, urls[0], []string{"nope"}, false); err != nil || !skip {
		t.Errorf("absent key: skip = %v, err = %v; want a skip", skip, err)
	}
	if skip, err := probeBloomSkip(ctx, f, urls[0], []string{"3"}, false); err != nil || skip {
		t.Errorf("key in the last row group: skip = %v, err = %v; want a download", skip, err)
	}
	if _, ranged := f.totals(); ranged != 2 {
		t.Errorf("%d ranged GETs, want 2 (one footer read per probe)", ranged)
	}
}

// A panic on the block read the header forces when the layout guess was
// wrong: that read runs in the row group's goroutine, outside the parallel
// header and guessed-block reads, so it needs that goroutine's recover.
func TestProbeBloomSkip_panicOnTheBlockReadAfterAWrongGuess(t *testing.T) {
	dir := t.TempDir()
	rel := writeKeyHour(t, dir, "10", 1, bigKeys(20000), keyHourOpts{bloom: true, rowGroupSize: 5000})
	path := filepath.Join(dir, rel)
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	// A key whose block under the wrong guess differs from its real
	// block in some row group, so a read happens outside the guessed ones.
	var key string
	real := map[int64]bool{}
	for i := 0; key == "" && i < 1000; i++ {
		k := "nope-" + strconv.Itoa(i)
		x := bloom.XXH64{}.Sum64([]byte(k))
		offs := map[int64]bool{}
		differs := false
		for _, r := range filterRegions(t, b) {
			br := bytes.NewReader(b[r[0] : r[0]+r[1]])
			var h format.BloomFilterHeader
			if err := thrift.NewDecoder((&thrift.CompactProtocol{}).NewReader(br)).Decode(&h); err != nil {
				t.Fatal(err)
			}
			hdr := r[1] - int64(br.Len())
			n := int64(h.NumBytes)
			offs[r[0]+hdr+splitBlockOffset(n, x)] = true
			differs = differs || splitBlockOffset(n, x) != splitBlockOffset(n+32, x)
		}
		if differs {
			key, real = k, offs
		}
	}
	if key == "" {
		t.Fatal("fixture: no key reads a different block under the wrong guess")
	}
	// Move every page 32 bytes later in the footer only: each filter
	// region looks 32 bytes longer, so the guess is one block too big and
	// the header sends the read elsewhere.
	n := int64(binary.LittleEndian.Uint32(b[len(b)-8:]))
	start := int64(len(b)) - 8 - n
	var md format.FileMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, b[start:int64(len(b))-8], &md); err != nil {
		t.Fatal(err)
	}
	for i := range md.RowGroups {
		for j := range md.RowGroups[i].Columns {
			c := &md.RowGroups[i].Columns[j].MetaData
			c.DataPageOffset += 32
			if c.DictionaryPageOffset > 0 {
				c.DictionaryPageOffset += 32
			}
		}
	}
	footer, err := thrift.Marshal(&thrift.CompactProtocol{}, &md)
	if err != nil {
		t.Fatal(err)
	}
	out := append(slices.Clone(b[:start]), footer...)
	out = binary.LittleEndian.AppendUint32(out, uint32(len(footer)))
	out = append(out, "PAR1"...)
	f := newFakeS3()
	f.put("bkt/x/events.parquet", out)
	if skip, err := probeBloomSkipSafe(context.Background(), f, "s3://bkt/x/events.parquet", []string{key}, false); err != nil || !skip {
		t.Fatalf("without a panic: skip = %v, err = %v; want a skip (the header corrects the guess)", skip, err)
	}
	f.panicAtOffsets = real
	skip, err := probeBloomSkipSafe(context.Background(), f, "s3://bkt/x/events.parquet", []string{key}, false)
	if skip || err == nil || !strings.Contains(err.Error(), "panicked") {
		t.Errorf("skip = %v, err = %v; want a download and a panic error", skip, err)
	}
}
