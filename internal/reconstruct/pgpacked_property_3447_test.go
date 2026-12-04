package reconstruct

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

// Whether a PostgreSQL fold puts rows away (#3447) moves nothing it answers.
// The oracle is the same fold with nothing put away: newFoldResult without
// columns, which is the fold as it was before this change (every reader
// reads RowAfter then, pgPackedImages being nil).

// p3447Cols are the property tests' table: a text key and three columns.
var p3447Cols = []string{"id", "a", "b", "note"}

var p3447Rel = baseline.PGRelation{OID: 34470, Columns: []baseline.PGColumn{
	{Name: "id", TypeOID: 25, TypeMod: -1, Type: "text", NotNull: true, Ordinal: 1},
	{Name: "a", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 2},
	{Name: "b", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 3},
	{Name: "note", TypeOID: 25, TypeMod: -1, Type: "text", Ordinal: 4},
}, PrimaryKey: []string{"id"}}

func p3447PK() []metadata.ColumnMeta {
	return []metadata.ColumnMeta{{Name: "id", OrdinalPosition: 1, IsPK: true}}
}

// p3447Fold folds pages as foldEventWindow does a PostgreSQL window, with
// rows put away (pack) or not; spill, when above 0, moves the changes to disk
// past that many rows.
func p3447Fold(t testing.TB, pages [][]query.ResultRow, pack bool, spill int64) (*foldResult, error) {
	fc := foldConfig{Schema: "public", Table: "t", PG: true}
	if pack {
		fc.PGColumns = p3447Cols
	}
	res := newFoldResult(fc)
	t.Cleanup(res.close)
	for _, p := range pages {
		if err := foldPage(p, "public", "t", p3447PK(), nil, foldOptions{pg: true}, res); err != nil {
			return res, err
		}
		if spill > 0 {
			if err := res.admit(spill, 0, 1, true); err != nil {
				return res, err
			}
		}
	}
	if err := res.pgTxnEnd("public", "t"); err != nil {
		return res, err
	}
	if res.Spill != nil {
		if err := res.Spill.finish(); err != nil {
			return res, err
		}
	}
	return res, nil
}

// p3447State is every key the fold holds, with its change and its row as
// read through the fold's own reader, in key order.
func p3447State(res *foldResult) (string, error) {
	keys := slices.Sorted(func(yield func(string) bool) {
		for k := range res.Changes {
			if !yield(k) {
				return
			}
		}
	})
	var b strings.Builder
	for _, k := range keys {
		ev := res.Changes[k]
		img, err := res.pgPacked.image(k, ev)
		if err != nil {
			return "", err
		}
		fmt.Fprintf(&b, "%q type=%d id=%d at=%s:%d deletes=%v row=%s\n", k, ev.EventType, ev.EventID, ev.BinlogFile, ev.StartPos,
			res.pgPacked.deletes(k, ev), p3447Image(img))
	}
	return b.String(), nil
}

func p3447Image(img map[string]any) string {
	if img == nil {
		return "<nil>"
	}
	cols := slices.Sorted(func(yield func(string) bool) {
		for c := range img {
			if !yield(c) {
				return
			}
		}
	})
	var b strings.Builder
	for _, c := range cols {
		fmt.Fprintf(&b, "%q=%#v;", c, img[c])
	}
	return b.String()
}

// p3447Pair is the pair the fold's changes make, or the error.
func p3447Pair(res *foldResult) string {
	in := mergeInput{Schema: "public", Table: "t", PG: true, Packed: res.pgPacked}
	ch, err := pgPairChangesOf(context.Background(), res, p3447Cols, func(m map[string]*query.ResultRow) error {
		return checkPostBaselineColumns(in, m, p3447Cols)
	})
	if err == nil {
		if extra := postBaselineColumnsOf(res.Changes, p3447Cols, res.pgPacked); len(extra) > 0 {
			err = fmt.Errorf("added columns %v", extra)
		}
	}
	if err != nil {
		return "error: " + err.Error()
	}
	defer ch.close()
	var b strings.Builder
	fmt.Fprintf(&b, "keys=%q del=%v\n", ch.keys, ch.del)
	if err := ch.each(func(c pgdelta.Change) error {
		fmt.Fprintf(&b, "%q %v %q %v\n", c.Key, c.Delete, c.Values, c.Nulls)
		return nil
	}); err != nil {
		fmt.Fprintf(&b, "error: %v\n", err)
	}
	return b.String()
}

// The cases of TestPGCarry_takesTheValueOfTheNewestEarlierChange that put a
// key's row away and then carry a value into it or from it, and the ones
// around them: a fold that puts rows away holds the same rows, and the same
// values still unsent, as one that does not.
func TestPGPacked_carriesAsTheUnpackedFold_3447(t *testing.T) {
	u := unsent()
	carriedThrough := 0
	for name, pages := range map[string][][]query.ResultRow{
		"an insert, then an update that leaves the value":                        {{ins3(1, 0x700, "s", "big")}, {upd3(2, 0x710, "t", u)}},
		"a nearer change arrives after the value was carried from a farther one": {{ins3(1, 0x700, "s", "old")}, {upd3(3, 0x720, "t", u)}, {upd3(2, 0x710, "s", "new")}},
		"a nearer change that leaves the value too changes nothing":              {{ins3(1, 0x700, "s", "old")}, {upd3(3, 0x720, "t", u)}, {upd3(2, 0x710, "x", u)}},
		"the last change arrives first, then the nearer one, then the farther":   {{upd3(3, 0x720, "t", u)}, {upd3(2, 0x710, "s", "new")}, {ins3(1, 0x700, "s", "old")}},
		"a delete that arrives late takes the value back":                        {{ins3(1, 0x700, "s", "first")}, {upd3(4, 0x730, "t", u)}, {del3(2, 0x710)}},
		"and the insert after it gives the row's own":                            {{ins3(1, 0x700, "s", "first")}, {upd3(4, 0x730, "t", u)}, {del3(2, 0x710)}, {ins3(3, 0x720, "s", "second")}},
		"a later change that holds every value forgets the rest":                 {{upd3(2, 0x710, "t", u)}, {upd3(3, 0x720, "v", "sent")}, {ins3(1, 0x700, "s", "old")}},
		"a row that arrived under the key by a change of key gives it": {{pgEv(1, 0x700, event.EventUpdate, row3("9", "s", "moved"), row3("1", "s", "moved"))},
			{upd3(2, 0x710, "t", u)}},
		"in one transaction": {{ins3(1, 0x700, "s", "big"), upd3(2, 0x700, "t", u)}},
	} {
		fold := func(pack bool) (bool, string) {
			res := &foldResult{Changes: map[string]*query.ResultRow{}}
			put := false
			if pack {
				res.pgPacked = newPGPackedImages("mydb", "orders", []string{"id", "status", "note"})
			}
			for _, p := range pages {
				if err := foldPage(p, "mydb", "orders", pkColsIntID(), nil, foldOptions{pg: true}, res); err != nil {
					return put, "error: " + err.Error()
				}
				put = put || (pack && len(res.pgPacked.rows) > 0)
			}
			state, err := p3447State(res)
			if err != nil {
				return put, "error: " + err.Error()
			}
			left, n := res.pgResidualToast(0)
			return put, fmt.Sprintf("%s%d left %+v", state, n, left)
		}
		_, want := fold(false)
		put, got := fold(true)
		if got != want {
			t.Errorf("%s:\n got %s\nwant %s", name, got, want)
		}
		if put {
			carriedThrough++
		}
	}
	// Most of these put the row of the change before the value away, and
	// read it back to carry the value from it.
	if carriedThrough < 5 {
		t.Fatalf("only %d cases put a row away on the way", carriedThrough)
	}
}

// ─── random histories ────────────────────────────────────────────────────────

var p3447Keys = []string{"1", "2", "3", "4", "5", "6", "10", "a|b", `c\d`, `\|`, "|", `\`, "日本|語", "x y", "Ünï", ""}

// p3447Values are the texts a column takes. LONE and RAW are written into the
// image's JSON as a lone surrogate escape and as bytes that are not UTF-8,
// and decoded the way the index's images are (query.UnmarshalRowImage).
var p3447Values = []any{nil, "", "x", "é😀 ﬁ", "a\xff\xfeb", "\ufffd", "9007199254740993", "-123456789012345678901234567890.0000000001",
	`{"a": [1, {"b": "\u00e9"}], "n": null}`, `\x00ff10`, `a|b\c`, "two\nlines\ttab", strings.Repeat("long ", 60), "  spaces  ", "LONE", "RAW"}

type p3447History struct {
	base  map[string]map[string]any // the file's rows
	pages [][]query.ResultRow
}

func p3447Value(r *rand.Rand) any { return p3447Values[r.IntN(len(p3447Values))] }

func p3447Row(r *rand.Rand, key string) map[string]any {
	return map[string]any{"id": key, "a": p3447Value(r), "b": p3447Value(r), "note": p3447Value(r)}
}

// p3447Decoded is img as the index hands it back: through JSON, with LONE
// and RAW put in as what they stand for.
func p3447Decoded(img map[string]any) map[string]any {
	if img == nil {
		return nil
	}
	b, err := json.Marshal(img)
	if err != nil {
		panic(err)
	}
	b = bytes.ReplaceAll(b, []byte(`"LONE"`), []byte(`"a\ud800b"`))
	b = bytes.ReplaceAll(b, []byte(`"RAW"`), []byte("\"a\xff\xfeb\""))
	return query.UnmarshalRowImage(b)
}

// p3447Gen is a random history of a table: its file's rows and the changes
// after it, in pages, some arriving out of the log's order. Each change is
// a key's insert, update (its earlier row whole, or its key only, then
// sometimes leaving the large column unsent), delete, or change of key.
// anomalies puts in, now and then, an image a fold must not put away: a
// column missing, a column more, a JSON number.
func p3447Gen(r *rand.Rand, anomalies, toast bool) p3447History {
	keys := slices.Clone(p3447Keys)
	r.Shuffle(len(keys), func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	keys = keys[:3+r.IntN(8)]
	h := p3447History{base: map[string]map[string]any{}}
	cur := map[string]map[string]any{}
	for _, k := range keys {
		if r.IntN(2) == 0 {
			row := p3447Row(r, k)
			row["a"], row["b"], row["note"] = p3447Text(row["a"]), p3447Text(row["b"]), p3447Text(row["note"])
			h.base[k], cur[k] = row, row
		}
	}
	keyOnly := func(k string) map[string]any {
		return map[string]any{"id": k, "a": notCaptured(), "b": notCaptured(), "note": notCaptured()}
	}
	var evs []query.ResultRow
	lsn := uint64(0x1000)
	n := 1 + r.IntN(40)
	for i := range n {
		lsn += uint64(r.IntN(3))
		k := keys[r.IntN(len(keys))]
		ev := query.ResultRow{EventID: uint64(i + 1), BinlogFile: lsnText(lsn), StartPos: lsn, EndPos: lsn, EventTimestamp: foldBase,
			SchemaName: "public", TableName: "t", PKValues: event.BuildPKValues(p3447PK(), map[string]any{"id": k})}
		was, exists := cur[k]
		switch {
		case !exists:
			ev.EventType = event.EventInsert
			after := p3447Row(r, k)
			ev.RowAfter = p3447Decoded(after)
			cur[k] = ev.RowAfter
		case r.IntN(7) == 0:
			ev.EventType = event.EventDelete
			ev.RowBefore = was
			if r.IntN(3) == 0 {
				ev.RowBefore = keyOnly(k)
			}
			delete(cur, k)
		case r.IntN(15) == 0:
			// A change of key, to a key with no row.
			to := keys[r.IntN(len(keys))]
			if _, taken := cur[to]; taken || to == k {
				continue
			}
			ev.EventType = event.EventUpdate
			ev.RowBefore = was
			ev.RowAfter = p3447Decoded(p3447Row(r, to))
			delete(cur, k)
			cur[to] = ev.RowAfter
		default:
			ev.EventType = event.EventUpdate
			ev.RowBefore = was
			after := p3447Decoded(p3447Row(r, k))
			if r.IntN(3) == 0 {
				ev.RowBefore = keyOnly(k)
				if toast && r.IntN(2) == 0 {
					after["note"] = unsent()
				}
			}
			ev.RowAfter = after
			if event.IsUnchangedToastMarker(after["note"]) {
				kept := maps3447Clone(after)
				kept["note"] = was["note"]
				cur[k] = kept
			} else {
				cur[k] = after
			}
		}
		if anomalies && ev.RowAfter != nil && r.IntN(25) == 0 {
			switch r.IntN(3) {
			case 0:
				delete(ev.RowAfter, "b")
			case 1:
				ev.RowAfter["extra"] = "y"
			case 2:
				ev.RowAfter["a"] = json.Number("12345678901234567890")
			}
		}
		evs = append(evs, ev)
	}
	// Out of the log's order, now and then.
	for range len(evs) / 4 {
		i := r.IntN(max(1, len(evs)-1))
		if i+1 < len(evs) {
			evs[i], evs[i+1] = evs[i+1], evs[i]
		}
	}
	for len(evs) > 0 {
		m := min(len(evs), 1+r.IntN(8))
		h.pages = append(h.pages, evs[:m])
		evs = evs[m:]
	}
	return h
}

func maps3447Clone(m map[string]any) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = v
	}
	return out
}

// p3447Text is v as a file's row holds it: LONE and RAW as what the index
// would have decoded them to.
func p3447Text(v any) any {
	switch v {
	case "LONE":
		return "a\ufffdb"
	case "RAW":
		return "a\ufffd\ufffdb"
	}
	// A file holds PostgreSQL's text, which is UTF-8: DuckDB refuses to read
	// a Parquet text that is not.
	if s, ok := v.(string); ok {
		return strings.ToValidUTF8(s, "\ufffd")
	}
	return v
}

// p3447Copy is a deep copy of the history's pages: a fold must leave its
// pages as they were, and each run gets pages of its own.
func p3447Copy(pages [][]query.ResultRow) [][]query.ResultRow {
	out := make([][]query.ResultRow, len(pages))
	for i, p := range pages {
		out[i] = make([]query.ResultRow, len(p))
		for j, ev := range p {
			ev.RowBefore, ev.RowAfter = p3447DeepImage(ev.RowBefore), p3447DeepImage(ev.RowAfter)
			out[i][j] = ev
		}
	}
	return out
}

func p3447DeepImage(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		if mv, ok := v.(map[string]any); ok {
			v = p3447DeepImage(mv)
		}
		out[k] = v
	}
	return out
}

func p3447Count(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil && v > 0 {
		return v
	}
	return def
}

// p3447FoldOutcome is all a fold answers without a file: its error, the
// state of its changes, the values still unsent, and the pair.
func p3447FoldOutcome(t testing.TB, h p3447History, pack bool, spill int64) string {
	res, err := p3447Fold(t, p3447Copy(h.pages), pack, spill)
	if err != nil {
		return "fold error: " + err.Error()
	}
	state, err := p3447State(res)
	if err != nil {
		return "state error: " + err.Error()
	}
	left, n := res.pgResidualToast(0)
	return fmt.Sprintf("total=%d ins=%d upd=%d del=%d changes=%d spilled=%v\n%s%d left %+v\n%s",
		res.Total, res.Inserts, res.Updates, res.Deletes, res.changeCount(), res.Spill != nil, state, n, left, p3447Pair(res))
}

// Thousands of random histories, held in memory and moved to disk: a fold
// that puts rows away answers byte for byte as one that does not, refusals
// included.
func TestPGPacked_randomHistories_3447(t *testing.T) {
	n := p3447Count("BT_3447_HISTORIES", 2000)
	var packedAny, clean, spilled int
	why := map[string]int{}
	for seed := range n {
		r := rand.New(rand.NewPCG(3447, uint64(seed)))
		h := p3447Gen(r, seed%5 == 0, seed%2 == 0)
		for _, spill := range []int64{0, 2} {
			want := p3447FoldOutcome(t, h, false, spill)
			got := p3447FoldOutcome(t, h, true, spill)
			if got != want {
				t.Fatalf("seed %d, spill %d:\n got %s\nwant %s", seed, spill, got, want)
			}
			if !strings.Contains(want, "error") {
				clean++
				if strings.Contains(want, "spilled=true") {
					spilled++
				}
			} else {
				why[p3447Why(want)]++
			}
		}
		if res, err := p3447Fold(t, p3447Copy(h.pages), true, 0); err == nil && len(res.pgPacked.rows) > 0 {
			packedAny++
		}
	}
	t.Logf("%d histories: %d folds with no refusal (%d of them on disk), %d histories with a row put away", n, clean, spilled, packedAny)
	t.Logf("refusals: %v", why)
	if clean < n || packedAny < n/2 || spilled < n/10 {
		t.Fatalf("too few histories exercise the fold: %d clean, %d put away, %d on disk", clean, packedAny, spilled)
	}
}

// ─── through the table's file ────────────────────────────────────────────────

// p3447WriteBase writes the history's file as pgbaseline does.
func p3447WriteBase(t testing.TB, dir string, rows map[string]map[string]any) string {
	rel, err := p3447Rel.Encode()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "public", "t.parquet")
	w, err := baseline.NewWriter(path, rawTextColumns(p3447Cols), baseline.WriterConfig{Compression: "none", RowGroupSize: 3,
		Metadata: map[string]string{
			baseline.MetaKeySnapshotTimestamp: "2026-12-01T00:00:00Z",
			baseline.MetaKeyLSN:               strconv.FormatUint(0x500, 10),
			baseline.MetaKeyPGRelation:        rel,
			baseline.MetaKeyRenderGUCs:        baseline.RenderGUCsPinned,
			baseline.MetaKeyLockMode:          baseline.LockStampPGRepeatableRead,
			baseline.MetaKeySnapshotProducer:  baseline.ProducerDump,
		}})
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]string, 0, len(rows))
	for k := range rows {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		vals, nulls := make([]string, len(p3447Cols)), make([]bool, len(p3447Cols))
		for i, c := range p3447Cols {
			if s, ok := rows[k][c].(string); ok {
				vals[i] = s
			} else {
				nulls[i] = true
			}
		}
		if err := w.WriteRow(vals, nulls); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// p3447Write is what reconstructPGTableWindow does after the fold: the
// values left unsent read from the file, then the table written as Parquet
// (psql false) or as SQL psql loads; the bytes written, or the error.
func p3447Write(t testing.TB, h p3447History, base string, pack bool, spill int64, psql bool) string {
	ctx := context.Background()
	res, err := p3447Fold(t, p3447Copy(h.pages), pack, spill)
	if err != nil {
		return "fold error: " + err.Error()
	}
	if left, n := res.pgResidualToast(0); n > 0 {
		for i, l := range left {
			if len(l.Gone) > 0 {
				return "toast error: " + pgToastResidueErr("public", "t", left[i], n-1).Error()
			}
		}
	}
	given, err := res.pgFillFromBase(ctx, base, p3447PK(), duckdbutil.Tuning{}, 0)
	if err != nil {
		return "fill error: " + err.Error()
	}
	if left, n := res.pgResidualToast(1); n > 0 {
		return "toast error: " + pgToastResidueErr("public", "t", left[0], n-1).Error()
	}
	md, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	out := t.TempDir()
	in := mergeInput{LocalBaselinePath: base, Schema: "public", Table: "t", PKCols: p3447PK(), Changes: res.Changes, Packed: res.pgPacked,
		Spill: res.Spill, ImageColumns: res.ImageColumns, SawImage: res.SawImage, SnapshotDir: out, OutputDir: out, SnapshotAt: at,
		PG: true, PGCutLSN: 0x2000, PGDeltaSince: at.Add(-time.Hour),
		SourceBaseline: baselineMeta{Path: base, Time: at.Add(-12 * time.Hour), Metadata: md}}
	rep := &TableReport{Schema: "public", Table: "t"}
	merge, path := mergeBaselineIntoParquet, filepath.Join(out, "public", "t.parquet")
	if psql {
		merge, path = mergeBaselineIntoPsql, filepath.Join(out, pgFileName("public", "t"))
	}
	if err := merge(ctx, in, rep); err != nil {
		return "merge error: " + err.Error()
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("given=%d base=%d updates=%d inserts=%d deletes=%d rows=%d\n%x", given, rep.BaselineRows, rep.UpdatesApplied,
		rep.InsertsEmitted, rep.DeletesSkipped, rep.RowsWritten, b)
}

// Random histories through the whole write: the file's values given to
// unsent ones, the merge over the file, held in memory and moved to disk,
// written as Parquet and as SQL. Byte for byte the same files.
func TestPGPacked_randomHistoriesWritten_3447(t *testing.T) {
	n := p3447Count("BT_3447_WRITTEN", 40)
	var written int
	why := map[string]int{}
	for seed := range n {
		r := rand.New(rand.NewPCG(34470, uint64(seed)))
		h := p3447Gen(r, seed%5 == 0, seed%2 == 0)
		base := p3447WriteBase(t, t.TempDir(), h.base)
		for _, spill := range []int64{0, 2} {
			for _, psql := range []bool{false, true} {
				want := p3447Write(t, h, base, false, spill, psql)
				got := p3447Write(t, h, base, true, spill, psql)
				if got != want {
					t.Fatalf("seed %d, spill %d, psql %v:\n got %.600s\nwant %.600s", seed, spill, psql, got, want)
				}
				if !strings.Contains(want, "error") {
					written++
				} else {
					why[p3447Why(want)]++
				}
			}
		}
	}
	t.Logf("%d histories, %d writes with no refusal", n, written)
	t.Logf("refusals: %v", why)
	if written < n {
		t.Fatalf("only %d of %d writes got through", written, 4*n)
	}
}

// What admit counts for a fold that puts rows away is at least what it
// holds: the rows put away and their slots included, measured on the heap.
func TestPGPacked_estimateNotBelowTheHeap_3447(t *testing.T) {
	const keys, page = 20000, 1000
	for name, wide := range map[string]int{"three columns": 0, "a long text": 400, "a longer text": 5000} {
		t.Run(name, func(t *testing.T) {
			pages := func(at int) []query.ResultRow {
				p := pgStoredPage(at, page, uint64(0x1000+at))
				for i := range p {
					p[i].RowAfter["note"] = strings.Repeat("n", wide)
				}
				return p
			}
			var seen []string
			for range 3 {
				before := pgHeapBytes()
				res := &foldResult{Changes: map[string]*query.ResultRow{}, pgPacked: newPGPackedImages("mydb", "orders", []string{"id", "status", "note"})}
				for at := 0; at < keys; at += page {
					if err := foldPage(pages(at), "mydb", "orders", pkColsIntID(), nil, foldOptions{pg: true}, res); err != nil {
						t.Fatal(err)
					}
				}
				// What admit sizes is the changes and their rows, not the
				// fold's other records: those go before measuring.
				res.pgTxn, res.pgSrc = nil, nil
				held := pgHeapBytes() - before
				est, _ := res.sampledChangeBytes()
				if len(res.pgPacked.rows) != keys {
					t.Fatalf("%d of %d rows put away", len(res.pgPacked.rows), keys)
				}
				seen = append(seen, fmt.Sprintf("estimate %d, heap %d (%d and %d a key)", est, held, est/keys, held/keys))
				runtime.KeepAlive(res)
				if est >= held && est <= 3*held {
					t.Logf("%s", strings.Join(seen, "; "))
					return
				}
			}
			t.Fatalf("the estimate is below the heap, or more than three times it, in every reading: %s", strings.Join(seen, "; "))
		})
	}
}

// And the tail's own count, for the rows it puts away.
func TestPGTail_bytesNotBelowTheHeap_3447(t *testing.T) {
	const keys, page = 20000, 1000
	var seen []string
	for range 3 {
		before := pgHeapBytes()
		tail := newPGTestTail(t)
		for at := 0; at < keys; at += page {
			if err := tail.Apply(pgStoredPage(at, page, uint64(0x1000+at))); err != nil {
				t.Fatal(err)
			}
		}
		clear(tail.dirty)
		held := pgHeapBytes() - before
		est := tail.Bytes()
		seen = append(seen, fmt.Sprintf("estimate %d, heap %d (%d and %d a key)", est, held, est/keys, held/keys))
		runtime.KeepAlive(tail)
		if est >= held {
			t.Logf("%s", strings.Join(seen, "; "))
			return
		}
	}
	t.Fatalf("the tail counts less than it holds in every reading: %s", strings.Join(seen, "; "))
}

// p3447Why is the start of the first refusal in an outcome, to count them by.
func p3447Why(s string) string {
	i := strings.Index(s, "error: ")
	if i < 0 {
		return "?"
	}
	s = s[i+len("error: "):]
	if j := strings.IndexByte(s, '\n'); j >= 0 {
		s = s[:j]
	}
	if len(s) > 70 {
		s = s[:70]
	}
	return s
}

// The real writers, handed a fold whose rows were put away without the set
// that holds them (mergeInput.Packed left out): an error, never a table
// written without the updated row.
func TestPGPacked_writerWithoutTheRowsRefuses_3447(t *testing.T) {
	base := p3447WriteBase(t, t.TempDir(), map[string]map[string]any{"1": {"id": "1", "a": "old", "b": nil, "note": ""}})
	was := map[string]any{"id": "1", "a": "old", "b": nil, "note": ""}
	page := []query.ResultRow{{EventID: 1, BinlogFile: lsnText(0x1000), StartPos: 0x1000, EndPos: 0x1000, EventTimestamp: foldBase,
		SchemaName: "public", TableName: "t", PKValues: "1", EventType: event.EventUpdate,
		RowBefore: was, RowAfter: map[string]any{"id": "1", "a": "new", "b": nil, "note": ""}}}
	md, err := baseline.ReadParquetMetadata(base)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	for _, psql := range []bool{false, true} {
		res, err := p3447Fold(t, [][]query.ResultRow{page}, true, 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.pgPacked.rows) != 1 {
			t.Fatalf("%d rows put away, want 1", len(res.pgPacked.rows))
		}
		out := t.TempDir()
		in := mergeInput{LocalBaselinePath: base, Schema: "public", Table: "t", PKCols: p3447PK(), Changes: res.Changes,
			ImageColumns: res.ImageColumns, SawImage: res.SawImage, SnapshotDir: out, OutputDir: out, SnapshotAt: at,
			PG: true, PGCutLSN: 0x2000, PGDeltaSince: at.Add(-time.Hour),
			SourceBaseline: baselineMeta{Path: base, Time: at.Add(-12 * time.Hour), Metadata: md}}
		merge := mergeBaselineIntoParquet
		if psql {
			merge = mergeBaselineIntoPsql
		}
		if err := merge(context.Background(), in, &TableReport{}); err == nil || !strings.Contains(err.Error(), `key "1"`) {
			t.Errorf("psql %v: %v, want the refusal of a change with no row", psql, err)
		}
	}
}
