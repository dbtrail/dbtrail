package reconstruct

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/keyidx"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/query"
)

// The randomized model test of #3681 (asked for on #1735, 2026-10-07): a
// chain of windows of random inserts, updates and deletes, published the way
// a refresh publishes them, against a plain key -> row map. At several points
// the chain is planned and staged, and B' must hold exactly what the map
// holds. The comparator inside the stage only proves B' equals the chain as
// the state SQL reads it; this test is what proves the chain (and so B') is
// the table.
//
// The keys are spelled the way the binlog parser spells them
// (event.BuildPKValues over the row image), and the base the way a dump
// writes it. Text keys assume a binary collation: under one that folds case
// or accents MySQL never holds "abc" and "ABC" as two keys at once, so the
// byte-distinct set is the harder case.

// modelKind is one primary-key shape over the table
// (<key columns>, v varchar(40), n int).
type modelKind struct {
	name   string
	keyDDL string // the key's column lines and PRIMARY KEY, inside CREATE TABLE
	pk     []metadata.ColumnMeta
	size   int
	// text is key i as a dump writes it, by column; image is key i as a row
	// image carries it (BINARY(n) without its trailing zero bytes); norm is
	// key i as normRows spells it.
	text  func(i int) map[string]string
	image func(i int) map[string]any
	norm  func(i int) map[string]string
	// fixed names the fixed BINARY(n) columns.
	fixed map[string]bool
}

func (k modelKind) create() string {
	return "CREATE TABLE `orders` (\n" + k.keyDDL + "\n  `v` varchar(40) DEFAULT NULL,\n  `n` int DEFAULT NULL,\n  PRIMARY KEY (" + k.pkList() + ")\n) ENGINE=InnoDB;\n"
}

func (k modelKind) pkList() string {
	q := make([]string, len(k.pk))
	for i, c := range k.pk {
		q[i] = "`" + c.Name + "`"
	}
	return strings.Join(q, ",")
}

var modelTextKeys = []string{
	"abc", "ABC", "Abc", "\u00e9", "e\u0301", "x", "x ", "x  ", " x", "a|b", `a\b`, `a\|b`, "|", `\`,
	"日本", "O'Brien", `"q"`, "", "naïve", "na\u0131ve",
}

func modelKinds() []modelKind {
	binKey := func(i int) []byte {
		switch i % 4 {
		case 0:
			return []byte{byte(0x80 | i), 0, 0, 0} // not UTF-8: spelled 0x… in pk_values
		case 1:
			return []byte{byte(0x41 + i%26), 0, 0, 0} // "A": spelled as text
		case 2:
			return []byte{0xab, byte(i), 0, 0}
		default:
			return []byte{0xcd, 0, byte(i), 0xff} // a zero inside, none trailing
		}
	}
	strip := func(b []byte) []byte { return []byte(strings.TrimRight(string(b), "\x00")) }
	dec := func(i int) string {
		c := (i - 15) * 25
		sign := ""
		if c < 0 {
			sign, c = "-", -c
		}
		return fmt.Sprintf("%s%d.%02d", sign, c/100, c%100)
	}
	enum := []string{"red", "green", "blue", "x y", "p|q", "zz"}
	composite := []string{"x", "X", "x ", "x|y", `x\y`, "\u00e9"}
	return []modelKind{
		{
			name: "int", keyDDL: "  `id` int NOT NULL,", size: 40,
			pk:    []metadata.ColumnMeta{{Name: "id", OrdinalPosition: 1, IsPK: true, DataType: "int"}},
			text:  func(i int) map[string]string { return map[string]string{"id": strconv.Itoa(i + 1)} },
			image: func(i int) map[string]any { return map[string]any{"id": float64(i + 1)} },
			norm:  func(i int) map[string]string { return map[string]string{"id": strconv.Itoa(i + 1)} },
		},
		{
			name: "composite", keyDDL: "  `a` int NOT NULL,\n  `b` varchar(10) NOT NULL,", size: 4 * len(composite),
			pk: []metadata.ColumnMeta{
				{Name: "a", OrdinalPosition: 1, IsPK: true, DataType: "int"},
				{Name: "b", OrdinalPosition: 2, IsPK: true, DataType: "varchar"},
			},
			text: func(i int) map[string]string {
				return map[string]string{"a": strconv.Itoa(i % 4), "b": composite[i/4]}
			},
			image: func(i int) map[string]any { return map[string]any{"a": float64(i % 4), "b": composite[i/4]} },
			norm: func(i int) map[string]string {
				return map[string]string{"a": strconv.Itoa(i % 4), "b": composite[i/4]}
			},
		},
		{
			name: "text", keyDDL: "  `k` varchar(40) NOT NULL,", size: len(modelTextKeys),
			pk:    []metadata.ColumnMeta{{Name: "k", OrdinalPosition: 1, IsPK: true, DataType: "varchar"}},
			text:  func(i int) map[string]string { return map[string]string{"k": modelTextKeys[i]} },
			image: func(i int) map[string]any { return map[string]any{"k": modelTextKeys[i]} },
			norm:  func(i int) map[string]string { return map[string]string{"k": modelTextKeys[i]} },
		},
		{
			name: "binary(4)", keyDDL: "  `k` binary(4) NOT NULL,", size: 32,
			pk:    []metadata.ColumnMeta{{Name: "k", OrdinalPosition: 1, IsPK: true, DataType: "binary", ColumnType: "binary(4)"}},
			text:  func(i int) map[string]string { return map[string]string{"k": "0x" + hex.EncodeToString(binKey(i))} },
			image: func(i int) map[string]any { return map[string]any{"k": strip(binKey(i))} },
			norm: func(i int) map[string]string {
				return map[string]string{"k": "0x" + hex.EncodeToString(strip(binKey(i)))}
			},
			fixed: map[string]bool{"k": true},
		},
		{
			name: "decimal", keyDDL: "  `k` decimal(10,2) NOT NULL,", size: 31,
			pk:    []metadata.ColumnMeta{{Name: "k", OrdinalPosition: 1, IsPK: true, DataType: "decimal", ColumnType: "decimal(10,2)"}},
			text:  func(i int) map[string]string { return map[string]string{"k": dec(i)} },
			image: func(i int) map[string]any { return map[string]any{"k": dec(i)} },
			norm:  func(i int) map[string]string { return map[string]string{"k": dec(i)} },
		},
		{
			name: "enum", keyDDL: "  `k` enum('red','green','blue','x y','p|q','zz') NOT NULL,", size: len(enum),
			pk:    []metadata.ColumnMeta{{Name: "k", OrdinalPosition: 1, IsPK: true, DataType: "enum", ColumnType: "enum('red','green','blue','x y','p|q','zz')"}},
			text:  func(i int) map[string]string { return map[string]string{"k": enum[i]} },
			image: func(i int) map[string]any { return map[string]any{"k": enum[i]} },
			norm:  func(i int) map[string]string { return map[string]string{"k": enum[i]} },
		},
	}
}

// modelValue is a row's non-key columns; nil is NULL.
type modelValue struct {
	v *string
	n *int
}

var modelStrings = []string{"", "0", "a|b", "ü", "NULL", "x ", "line\nbreak"}

func randomValue(rng *rand.Rand) modelValue {
	var mv modelValue
	if rng.Intn(5) != 0 {
		s := modelStrings[rng.Intn(len(modelStrings))]
		if rng.Intn(2) == 0 {
			s = fmt.Sprintf("v%d", rng.Intn(1000))
		}
		mv.v = &s
	}
	if rng.Intn(5) != 0 {
		n := rng.Intn(2001) - 1000
		mv.n = &n
	}
	return mv
}

func (k modelKind) rowText(i int, mv modelValue) map[string]string {
	r := k.text(i)
	if mv.v != nil {
		r["v"] = *mv.v
	}
	if mv.n != nil {
		r["n"] = strconv.Itoa(*mv.n)
	}
	return r
}

func (k modelKind) rowImage(i int, mv modelValue) map[string]any {
	r := k.image(i)
	r["v"], r["n"] = nil, nil
	if mv.v != nil {
		r["v"] = *mv.v
	}
	if mv.n != nil {
		r["n"] = float64(*mv.n)
	}
	return r
}

func (k modelKind) rowNorm(i int, mv modelValue) string {
	r := k.norm(i)
	r["v"], r["n"] = "<NULL>", "<NULL>"
	if mv.v != nil {
		r["v"] = *mv.v
	}
	if mv.n != nil {
		r["n"] = strconv.Itoa(*mv.n)
	}
	return rowString(r)
}

func (k modelKind) pkValues(i int) string { return event.BuildPKValues(k.pk, k.image(i)) }

// modelSeed is the seed of TestStageRewrite_randomizedModel_3681; set
// BINTRAIL_STAGE_SEED to replay one.
func modelSeed(t *testing.T) int64 {
	if s := os.Getenv("BINTRAIL_STAGE_SEED"); s != "" {
		v, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	return 3681
}

func TestStageRewrite_randomizedModel_3681(t *testing.T) {
	noCompaction(t)
	seed := modelSeed(t)
	const windows = 200
	// Window 100 is forced to rewrite the table in the refresh (the upserts
	// line), so the stage after it folds a base the writer wrote under a
	// chain of one empty pair, and the one after that a chain of two.
	const rewriteAt = 100
	stageAt := map[int]bool{1: true, 4: true, 17: true, 46: true, rewriteAt: true, rewriteAt + 1: true, 150: true, windows: true}
	for ki, kind := range modelKinds() {
		t.Run(kind.name, func(t *testing.T) {
			kseed := seed + int64(ki)
			rng := rand.New(rand.NewSource(kseed))
			fail := func(format string, args ...any) {
				t.Helper()
				t.Fatalf("seed %d (replay with BINTRAIL_STAGE_SEED=%d): %s", kseed, seed, fmt.Sprintf(format, args...))
			}
			// Keys come from the kinds' own lists; two that spell the same
			// pk_values would be one key to the chain and two to the model.
			seen := map[string]int{}
			for i := range kind.size {
				if j, dup := seen[kind.pkValues(i)]; dup {
					fail("keys %d and %d spell the same pk_values %q", i, j, kind.pkValues(i))
				}
				seen[kind.pkValues(i)] = i
			}
			root, stages := t.TempDir(), t.TempDir()
			if kind.name == "int" {
				requireKeyIndexRoom(t, stages)
			}
			t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
			model := map[int]modelValue{}
			// fromBase marks a key whose live row is the base file's own, not
			// one a pair of the current chain wrote.
			fromBase := map[int]bool{}
			var baseRows []map[string]string
			for i := range kind.size {
				if rng.Intn(2) == 0 {
					mv := randomValue(rng)
					model[i] = mv
					fromBase[i] = true
					baseRows = append(baseRows, kind.rowText(i, mv))
				}
			}
			base := writeBaseAt(t, root, t0, kind.create(), baseRows, nil)
			prevTime := t0
			modelRows := func() []string {
				var out []string
				for i, mv := range model {
					out = append(out, kind.rowNorm(i, mv))
				}
				slices.Sort(out)
				return out
			}

			// What the run exercised, counted so the test cannot pass over a
			// run that never reached the cases it is about. A primary key
			// change is a DELETE of the old key and an INSERT of the new one
			// in the change map a fold builds, so those two cover it.
			c := map[string]int{}
			deletedIn := map[int]int{}  // key -> window it was last deleted in
			insertedIn := map[int]int{} // key -> window it was last inserted in
			touched := map[int]map[int]bool{}
			wantSeq, wantStart := -1, t0
			lastPairChanged := false

			for w := 1; w <= windows; w++ {
				before := modelRows()
				changes := map[string]*query.ResultRow{}
				fold := &foldResult{Changes: changes}
				ops := rng.Intn(7)
				if ops == 0 {
					c["empty windows"]++
				}
				for range ops {
					i := rng.Intn(kind.size)
					pk := kind.pkValues(i)
					_, present := model[i]
					switch {
					case !present:
						mv := randomValue(rng)
						model[i] = mv
						changes[pk] = &query.ResultRow{PKValues: pk, EventType: event.EventInsert, RowAfter: kind.rowImage(i, mv)}
						fold.Inserts++
						if d, ok := deletedIn[i]; ok && d < w {
							c["keys deleted in one window and inserted in a later one"]++
						}
						insertedIn[i] = w
					case rng.Intn(10) < 6:
						mv := randomValue(rng)
						model[i] = mv
						changes[pk] = &query.ResultRow{PKValues: pk, EventType: event.EventUpdate, RowAfter: kind.rowImage(i, mv)}
						fold.Updates++
						if fromBase[i] {
							c["base rows updated by a pair"]++
						}
					default:
						delete(model, i)
						changes[pk] = &query.ResultRow{PKValues: pk, EventType: event.EventDelete}
						fold.Deletes++
						if fromBase[i] {
							c["base rows deleted by a pair"]++
						}
						if ins, ok := insertedIn[i]; ok && ins < w {
							c["keys inserted in one pair and deleted in a later one"]++
						}
						deletedIn[i] = w
					}
					fromBase[i] = false
					if touched[i] == nil {
						touched[i] = map[int]bool{}
					}
					touched[i][w] = true
				}
				fold.Total = fold.Inserts + fold.Updates + fold.Deletes
				at := t0.Add(time.Duration(w) * time.Minute)
				nb, rep, err := deltaWindow(t, root, base, prevTime, changes, at, &query.BinlogPos{File: "binlog.000009", Pos: uint64(1000 * w)},
					func(p *tableDeltaPublish) {
						p.pkCols, p.fold = kind.pk, fold
						if w == rewriteAt {
							p.cfg.MaxChainUpserts = 1
						}
					})
				if err != nil {
					fail("window %d: %v", w, err)
				}
				base, prevTime = nb, at
				switch {
				case rep.DeltaCompacted != "":
					// Rewritten in the refresh: every live row is now the
					// new base's, and a new chain starts at this run.
					if w != rewriteAt {
						fail("window %d was rewritten in the refresh (%s); only window %d should be", w, rep.DeltaCompacted, rewriteAt)
					}
					for i := range model {
						fromBase[i] = true
					}
					touched = map[int]map[int]bool{}
					wantSeq, wantStart, lastPairChanged = 0, at, false
				case rep.DeltaPairWritten:
					wantSeq = rep.DeltaSeq
					lastPairChanged = !slices.Equal(before, modelRows())
				}
				if w == rewriteAt && rep.DeltaCompacted == "" {
					fail("window %d was not rewritten in the refresh", w)
				}
				if !stageAt[w] {
					continue
				}
				dir, plan, err := planAndStage(t, base, kind.pk, at.Add(time.Minute), stages)
				if errors.Is(err, ErrRewriteStaged) {
					// The windows since the last stage were quiet: the chain
					// was carried into newer snapshots unchanged, and the
					// stage made then is this plan's. It must still hold
					// the model's state.
					dir, err = StageDir(stages, plan), nil
					c["stages already there after quiet windows"]++
				}
				if err != nil {
					fail("stage after window %d: %v", w, err)
				}
				if plan.Seq() != wantSeq || !plan.ChainStart().Equal(wantStart) {
					fail("plan after window %d: seq %d, chain start %s; want %d, %s", w, plan.Seq(), plan.ChainStart(), wantSeq, wantStart)
				}
				bmeta, err := baseline.ReadParquetMetadata(base)
				if err != nil {
					fail("%v", err)
				}
				if bmeta.Producer == SnapshotProducerReconstruct {
					c["stages over a base the writer wrote"]++
				}
				if len(plan.delta.Chain.Files) == 1 {
					c["stages over a chain of one pair"]++
				}
				if lastPairChanged {
					c["stages whose pair N changed the state"]++
				}
				want := modelRows()
				bPath := filepath.Join(dir, "mydb", "orders.parquet")
				got := normRows(t, bPath, kind.fixed)
				if !slices.Equal(got, want) {
					fail("B' after window %d differs from the model:\n%s", w, diffRows(got, want))
				}
				s := readStaged(t, dir)
				if s.Seq != plan.Seq() || s.Rows != int64(len(model)) || !s.Verdict.Match || !s.RowCountChecked {
					fail("sidecar after window %d: %+v (plan seq %d, model %d rows)", w, s, plan.Seq(), len(model))
				}
				// An integer key gets its index, written by the stage and
				// bound to B' where B' ended up; any other key gets none.
				if wantIdx := map[bool]string{true: "written", false: "not_applicable"}[kind.name == "int"]; s.KeyIndex != wantIdx {
					fail("sidecar after window %d: key index %q (%s), want %q", w, s.KeyIndex, s.KeyIndexReason, wantIdx)
				}
				if kind.name == "int" {
					if bound, err := keyidx.Bound(bPath); err != nil || !bound {
						fail("after window %d: the key index of B' is not bound to it (%v, %v)", w, bound, err)
					}
				}
				// The refresh that takes B' looks the window's keys up in it
				// (lookupBasePositions: the key index for an integer key, a
				// read of the key columns otherwise), spelled as the binlog
				// parser spells them. Every live key is found once, and no
				// deleted or never-written one is.
				live, gone := map[string]*query.ResultRow{}, map[string]*query.ResultRow{}
				for i := range kind.size {
					pk := kind.pkValues(i)
					if _, ok := model[i]; ok {
						live[pk] = &query.ResultRow{PKValues: pk, EventType: event.EventUpdate}
					} else {
						gone[pk] = &query.ResultRow{PKValues: pk, EventType: event.EventDelete}
					}
				}
				pos, st, err := lookupBasePositions(context.Background(), bPath, "mydb", "orders", kind.pk, live, duckdbutil.Tuning{})
				if err != nil || len(pos) != len(live) {
					fail("after window %d: %d live keys looked up in B' found %d rows (path %s, err %v)", w, len(live), len(pos), st.Path, err)
				}
				// Through the index the stage wrote: the lookup builds a
				// missing one itself, so Built says which it used.
				if kind.name == "int" && len(live) > 0 && (st.Path != "index" || st.Built != 0) {
					fail("after window %d: an integer key was looked up through %q (built %d), not the index the stage wrote", w, st.Path, st.Built)
				}
				if len(gone) > 0 {
					pos, st, err := lookupBasePositions(context.Background(), bPath, "mydb", "orders", kind.pk, gone, duckdbutil.Tuning{})
					if err != nil || len(pos) != 0 {
						fail("after window %d: %d keys not in the model found %d rows in B' (path %s, err %v)", w, len(gone), len(pos), st.Path, err)
					}
				}
			}
			for _, k := range touched {
				if len(k) >= 3 {
					c["keys touched in three or more pairs of one chain"]++
				}
			}
			for _, name := range []string{
				"empty windows", "keys deleted in one window and inserted in a later one", "base rows updated by a pair",
				"base rows deleted by a pair", "keys inserted in one pair and deleted in a later one",
				"keys touched in three or more pairs of one chain", "stages over a base the writer wrote",
				"stages over a chain of one pair", "stages whose pair N changed the state",
			} {
				if c[name] == 0 {
					fail("the run did not reach a case: no %s (%v)", name, c)
				}
			}
			t.Logf("seed %d: %d windows, %d rows at the end: %v", kseed, windows, len(model), c)
		})
	}
}

// diffRows names the rows only one side holds.
func diffRows(got, want []string) string {
	var b strings.Builder
	for _, r := range got {
		if !slices.Contains(want, r) {
			fmt.Fprintf(&b, "  only in B':    %q\n", r)
		}
	}
	for _, r := range want {
		if !slices.Contains(got, r) {
			fmt.Fprintf(&b, "  only in model: %q\n", r)
		}
	}
	return b.String()
}

// The writer round trip: every type a refresh's writer re-renders, with
// NULLs, through base + chain -> B', must match its chain under the
// comparator, which normalizes nothing. A mismatch here is a value the
// writer spells differently from how it was stored, and the test names the
// column.
func TestStageRewrite_writerRoundTrip_3681(t *testing.T) {
	noCompaction(t)
	const create = "CREATE TABLE `orders` (\n" +
		"  `id` int NOT NULL,\n" +
		"  `dec` decimal(65,30) DEFAULT NULL,\n" +
		"  `fb` binary(8) DEFAULT NULL,\n" +
		"  `vb` varbinary(8) DEFAULT NULL,\n" +
		"  `j` json DEFAULT NULL,\n" +
		"  `dt` datetime(6) DEFAULT NULL,\n" +
		"  `ts` timestamp(6) NULL DEFAULT NULL,\n" +
		"  `f` float DEFAULT NULL,\n" +
		"  `d` double DEFAULT NULL,\n" +
		"  `e` enum('a','b','c d') DEFAULT NULL,\n" +
		"  `u` bigint unsigned DEFAULT NULL,\n" +
		"  `t` text,\n" +
		"  `b` bit(8) DEFAULT NULL,\n" +
		"  `st` set('a','b','c') DEFAULT NULL,\n" +
		"  `tm` time(6) DEFAULT NULL,\n" +
		"  `yr` year DEFAULT NULL,\n" +
		"  `dd` date DEFAULT NULL,\n" +
		"  `bl` blob,\n" +
		"  `ch` char(5) DEFAULT NULL,\n" +
		"  PRIMARY KEY (`id`)\n" +
		") ENGINE=InnoDB;\n"
	root, stages := t.TempDir(), t.TempDir()
	t0 := time.Date(2026, 5, 1, 12, 0, 0, 0, time.UTC)
	base := writeBaseAt(t, root, t0, create, []map[string]string{
		{"id": "1", "dec": "12345678901234567890123456789012345.123456789012345678901234567890", "fb": "0x4142000000000000",
			"vb": "0xaabb0000", "j": `{"a": 1, "b": [1, 2]}`, "dt": "2026-01-02 03:04:05.123456", "ts": "2026-01-02 03:04:05.000001",
			"f": "1.5", "d": "-2.25e-300", "e": "c d", "u": "18446744073709551615", "t": "line1\nline2",
			"b": "0x05", "st": "a,c", "tm": "838:59:59.000000", "yr": "2026", "dd": "2026-01-02", "bl": "0xaa0000", "ch": "ab"},
		{"id": "2"},
		{"id": "3", "dec": "-0.000000000000000000000000000001", "fb": "0x0000000000000000", "vb": "0x00", "j": `"str"`,
			"dt": "1000-01-01 00:00:00", "ts": "1970-01-01 00:00:01", "f": "0.1", "d": "0.1", "e": "a", "u": "0", "t": "",
			"b": "0x00", "st": "", "tm": "-00:00:01", "yr": "1901", "dd": "1000-01-01", "bl": "0x00", "ch": ""},
		{"id": "4", "dec": "1.100000000000000000000000000000", "j": "null", "f": "3.4028235e+38", "d": "1.7976931348623157e+308"},
	}, nil)
	img := func(id int, vals map[string]any) map[string]any {
		r := map[string]any{"id": float64(id), "dec": nil, "fb": nil, "vb": nil, "j": nil, "dt": nil, "ts": nil, "f": nil, "d": nil, "e": nil, "u": nil, "t": nil,
			"b": nil, "st": nil, "tm": nil, "yr": nil, "dd": nil, "bl": nil, "ch": nil}
		for k, v := range vals {
			r[k] = v
		}
		return r
	}
	row := func(id int, et event.EventType, vals map[string]any) *query.ResultRow {
		r := &query.ResultRow{PKValues: pkStrForInt(id), EventType: et}
		if et != event.EventDelete {
			r.RowAfter = img(id, vals)
		}
		return r
	}
	cut := func(pos uint64) *query.BinlogPos { return &query.BinlogPos{File: "binlog.000009", Pos: pos} }
	w1 := changeMap(
		row(1, event.EventUpdate, map[string]any{"dec": "0.000000000000000000000000000001", "fb": []byte{0x41, 0x42}, "vb": []byte{0xaa, 0, 0},
			"j": `{"x": null}`, "dt": "2026-02-03 04:05:06.000007", "ts": "2026-02-03 04:05:06", "f": float64(0.1), "d": float64(0.1),
			"e": "b", "u": "18446744073709551614", "t": "ü|\\",
			// A row image carries BIT as a number and CHAR without its pad.
			"b": float64(6), "st": "b", "tm": "12:34:56.000001", "yr": float64(2027), "dd": "2026-03-04", "bl": []byte{0xbb, 0}, "ch": "xy"}),
		row(5, event.EventInsert, map[string]any{"dec": "-99999999999999999999999999999999999.999999999999999999999999999999",
			"fb": []byte{0xff, 0, 0xff}, "vb": []byte{}, "j": "[]", "dt": "9999-12-31 23:59:59.999999", "f": math.Copysign(0, -1),
			"d": math.Copysign(0, -1), "e": "c d", "b": float64(255), "st": "a,b,c", "tm": "-838:59:59", "yr": float64(2155), "dd": "9999-12-31",
			"bl": []byte{0, 0}, "ch": "abcde"}),
		row(6, event.EventInsert, nil),
		// No later pair touches row 8: these values reach B' as written.
		row(8, event.EventInsert, map[string]any{"f": math.Copysign(0, -1), "d": math.Copysign(0, -1), "b": float64(255), "st": "a,b,c",
			"tm": "-838:59:59", "yr": float64(2155), "dd": "9999-12-31", "bl": []byte{0, 0}, "ch": "abcde", "fb": []byte{0xff, 0, 0xff}}),
	)
	first, _, err := deltaWindow(t, root, base, t0, w1, t0.Add(time.Minute), cut(100), nil)
	if err != nil {
		t.Fatal(err)
	}
	w2 := changeMap(
		row(2, event.EventUpdate, map[string]any{"t": "", "j": `{"k": "v"}`, "vb": []byte{0, 0}}),
		row(5, event.EventUpdate, map[string]any{"fb": []byte{0x01}, "f": float64(16777217), "d": float64(0.30000000000000004)}),
		row(6, event.EventDelete, nil),
		row(7, event.EventInsert, map[string]any{"e": "a", "u": float64(42), "dec": "7"}),
	)
	second, _, err := deltaWindow(t, root, first, t0.Add(time.Minute), w2, t0.Add(2*time.Minute), cut(200), nil)
	if err != nil {
		t.Fatal(err)
	}
	// Keep a copy of B' whatever the verdict, so a mismatch can be named.
	kept := filepath.Join(t.TempDir(), "bprime.parquet")
	prev := stageAfterWrite
	t.Cleanup(func() { stageAfterWrite = prev })
	stageAfterWrite = func(path string, _ *TableReport) error {
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		return os.WriteFile(kept, b, 0o644)
	}
	dir, plan, err := planAndStage(t, second, pkColsIntID(), t0.Add(5*time.Minute), stages)
	if err != nil {
		t.Errorf("stage: %v", err)
	}
	// Column by column, the same comparison: which columns differ, if any.
	db := stateDB(t)
	left := baseWithChainSQL(second, plan.delta)
	right := "SELECT * FROM read_parquet('" + kept + "')"
	cols, _ := baseline.ParseSchemaText(create)
	for _, c := range cols {
		if c.Name == "id" {
			continue
		}
		pick := func(rel string) string { return "SELECT id, " + quoteIdent(c.Name) + " FROM (" + rel + ")" }
		v, err := CompareTableStates(context.Background(), db, pick(left), pick(right), []string{"id"})
		if err != nil {
			t.Fatalf("column %s: %v", c.Name, err)
		}
		if !v.Match {
			t.Errorf("column %s (%s) does not round-trip: %s; left %v right %v", c.Name, c.DeclaredType, v.Reason, v.Left.Columns, v.Right.Columns)
		}
	}
	// What B' holds for the columns a row image spells differently from a
	// dump, logged as read: the report says what the writer does with them.
	for _, r := range normRows(t, kept, nil) {
		t.Logf("B' row: %s", r)
	}
	if dir == "" {
		return
	}
	if s := readStaged(t, dir); s.Rows != 7 {
		t.Errorf("B' holds %d rows, want 7", s.Rows)
	}
	// The comparison hashes each row, and DuckDB hashes -0.0 and 0.0 alike,
	// so a lost sign would pass it: the dangerous values are read from B'
	// literally. BIT comes from a row image as a number and is stored as
	// the column's bytes, as a dump stores it (#3690); CHAR keeps no padding;
	// TIME keeps its sign.
	db2 := stateDB(t)
	var f32 float32
	var f64 float64
	var bit []byte
	var tm, ch string
	if err := db2.QueryRow("SELECT f, d, b, tm, ch FROM read_parquet('"+strings.ReplaceAll(kept, "'", "''")+"') WHERE id = 8").Scan(&f32, &f64, &bit, &tm, &ch); err != nil {
		t.Fatal(err)
	}
	if !math.Signbit(float64(f32)) || !math.Signbit(f64) || f32 != 0 || f64 != 0 {
		t.Errorf("-0 lost its sign in B': float %v double %v", f32, f64)
	}
	if !bytes.Equal(bit, []byte{0xff}) || tm != "-838:59:59" || ch != "abcde" {
		t.Errorf("row 8 in B': bit %x, time %q, char %q", bit, tm, ch)
	}
	if err := db2.QueryRow("SELECT b, ch FROM read_parquet('"+strings.ReplaceAll(kept, "'", "''")+"') WHERE id = 1").Scan(&bit, &ch); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(bit, []byte{0x06}) || ch != "xy" {
		t.Errorf("row 1 in B': bit %x, char %q", bit, ch)
	}
	// The same chain rewritten by the refresh itself (an empty window past
	// the upserts line): B' must be that file, row for row.
	third, rep3, err := deltaWindow(t, root, second, t0.Add(2*time.Minute), changeMap(), t0.Add(3*time.Minute), cut(300),
		func(p *tableDeltaPublish) { p.cfg.MaxChainUpserts = 1 })
	if err != nil {
		t.Fatal(err)
	}
	if rep3.DeltaCompacted == "" {
		t.Fatal("fixture: the refresh did not rewrite the table")
	}
	if got, want := normRows(t, kept, nil), normRows(t, third, nil); !slices.Equal(got, want) {
		t.Errorf("B' differs from the refresh's own rewrite:\n%s", diffRows(got, want))
	}
}
