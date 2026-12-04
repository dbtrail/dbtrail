package reconstruct

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
	"github.com/dbtrail/dbtrail/internal/query"
)

// pgPairChanges is a window's changes as a PostgreSQL pair is written from
// them: every changed key, ascending, whether its last change deletes the
// row, and each change handed over in that order as the row it leaves.
//
// The changes are the fold's map, or, for a fold that went over its memory
// budget, the changes it wrote to disk (foldResult.Spill). Those are read
// back a pass at a time, the passes the merge reads (changeSpill.eachPass),
// each pass written to a file of its own in the spill's folder as rows
// sorted by key; the pair is then written from those files merged. The
// alternative, the window's table written in full row by row, is what a
// spilled fold cost before: minutes on a table of tens of millions of rows,
// where the pair costs what the window changed.
type pgPairChanges struct {
	keys []string
	// del[i] is whether keys[i]'s last change deletes its row.
	del  []bool
	each func(yield func(pgdelta.Change) error) error
	// runs are the sorted files of a spilled fold, removed by close.
	runs []string
}

func (c *pgPairChanges) close() {
	for _, r := range c.runs {
		os.Remove(r)
	}
	c.runs = nil
}

// pgPairChangesOf is fold's changes for a pair over a file whose columns
// are colNames. check runs on each pass of a spilled fold before it is
// read, as the merge runs it on each of its passes (mergeCore.CheckPass):
// the guards prepareMerge runs on a fold held in memory.
func pgPairChangesOf(ctx context.Context, fold *foldResult, colNames []string, check func(map[string]*query.ResultRow) error) (*pgPairChanges, error) {
	if fold.Spill == nil {
		return pgPairChangesInMemory(fold.Changes, colNames, fold.pgPacked), nil
	}
	return pgPairChangesFromSpill(ctx, fold.Spill, colNames, check)
}

// pgPairChangesInMemory is changes as a pair is written from them. packed
// holds the rows the fold put away (nil: none), each decoded as its key is
// handed over, one at a time.
func pgPairChangesInMemory(changes map[string]*query.ResultRow, colNames []string, packed *pgPackedImages) *pgPairChanges {
	keys := make([]string, 0, len(changes))
	for k := range changes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	del := make([]bool, len(keys))
	for i, k := range keys {
		del[i] = packed.deletes(k, changes[k])
	}
	return &pgPairChanges{keys: keys, del: del, each: func(yield func(pgdelta.Change) error) error {
		for _, k := range keys {
			c, err := pgPairChange(k, changes[k], colNames, packed)
			if err != nil {
				return err
			}
			if err := yield(c); err != nil {
				return err
			}
		}
		return nil
	}}
}

// pgPairChange is the change of key k as a pair holds it: the row its last
// change leaves, its columns' text in the order of colNames, or none. A
// change leaves none when it is a DELETE or has no row after it, as in the
// full merge; a row the fold put away (packed) is its row, decoded here.
func pgPairChange(k string, ev *query.ResultRow, colNames []string, packed *pgPackedImages) (pgdelta.Change, error) {
	if packed.deletes(k, ev) {
		return pgdelta.Change{Key: k, Delete: true}, nil
	}
	after, err := packed.image(k, ev)
	if err != nil {
		return pgdelta.Change{}, err
	}
	values, nulls := make([]string, len(colNames)), make([]bool, len(colNames))
	for i, c := range colNames {
		v, ok := after[c]
		if !ok {
			return pgdelta.Change{}, fmt.Errorf("the row of key %q has no column %s", k, c)
		}
		text, null, err := renderBaselineValue(baseline.Column{Name: c, RawText: true}, v)
		if err != nil {
			return pgdelta.Change{}, err
		}
		values[i], nulls[i] = text, null
	}
	return pgdelta.Change{Key: k, Values: values, Nulls: nulls}, nil
}

// pgPairChangesFromSpill writes each pass of s, sorted by key, to a file of
// its own in s's folder, and hands the changes over from those files
// merged. The keys come from distinct groups (spillBucket), so no key is in
// two passes.
func pgPairChangesFromSpill(ctx context.Context, s *changeSpill, colNames []string, check func(map[string]*query.ResultRow) error) (_ *pgPairChanges, err error) {
	out := &pgPairChanges{}
	defer func() {
		if err != nil {
			out.close()
		}
	}()
	type keyDel struct {
		key string
		del bool
	}
	var all []keyDel
	_, err = s.eachPass(ctx, func(pass map[string]*query.ResultRow, _ *[spillBuckets]bool) error {
		if check != nil {
			if err := check(pass); err != nil {
				return err
			}
		}
		keys := make([]string, 0, len(pass))
		for k := range pass {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		path := filepath.Join(s.dir, fmt.Sprintf("pgpair-%03d.run", len(out.runs)))
		out.runs = append(out.runs, path)
		f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			return fmt.Errorf("write the changed rows sorted to the temporary directory %s: %w", s.dir, err)
		}
		w := bufio.NewWriterSize(f, 256<<10)
		for _, k := range keys {
			// A pass is read back from disk, where every row is decoded.
			c, err := pgPairChange(k, pass[k], colNames, nil)
			if err == nil {
				err = writePGRunChange(w, c)
			}
			if err != nil {
				f.Close()
				return err
			}
			all = append(all, keyDel{k, c.Delete})
		}
		if err := w.Flush(); err != nil {
			f.Close()
			return fmt.Errorf("write the changed rows sorted to the temporary directory %s: %w", s.dir, err)
		}
		if err := f.Close(); err != nil {
			return fmt.Errorf("write the changed rows sorted to the temporary directory %s: %w", s.dir, err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	slices.SortFunc(all, func(a, b keyDel) int { return strings.Compare(a.key, b.key) })
	out.keys, out.del = make([]string, len(all)), make([]bool, len(all))
	for i, e := range all {
		out.keys[i], out.del[i] = e.key, e.del
	}
	runs, written := out.runs, len(out.keys)
	// The files hand over as many rows as were written to them: a file cut
	// between two rows reads as whole, and the row it lost, a new one, would
	// be missing from the pair with nothing else to say so (a row of the
	// file the window changed is missed by the pair's writer, whose dead
	// rows would not add up).
	out.each = func(yield func(pgdelta.Change) error) error {
		read := 0
		if err := mergePGRuns(runs, len(colNames), func(c pgdelta.Change) error {
			read++
			return yield(c)
		}); err != nil {
			return err
		}
		if read != written {
			return fmt.Errorf("the changed rows sorted on disk read back %d of the %d written", read, written)
		}
		return nil
	}
	return out, nil
}

// A run file holds one record per change, in ascending key order: the
// key's length and bytes, 1 for a deletion or 0 for a row, and for a row
// each column as 1 for NULL or 0 followed by its text's length and bytes.
// Lengths are unsigned varints.

func writePGRunChange(w *bufio.Writer, c pgdelta.Change) error {
	var n [binary.MaxVarintLen64]byte
	str := func(s string) {
		w.Write(n[:binary.PutUvarint(n[:], uint64(len(s)))])
		w.WriteString(s)
	}
	str(c.Key)
	if c.Delete {
		return w.WriteByte(1)
	}
	w.WriteByte(0)
	for i, v := range c.Values {
		if c.Nulls[i] {
			w.WriteByte(1)
			continue
		}
		w.WriteByte(0)
		str(v)
	}
	// bufio.Writer keeps its first error and returns it from every call.
	_, err := w.Write(nil)
	return err
}

// pgRunReader reads a run file one change at a time.
type pgRunReader struct {
	f    *os.File
	r    *bufio.Reader
	cols int
	cur  pgdelta.Change
	done bool
}

func (rr *pgRunReader) next() error {
	str := func() (string, error) {
		l, err := binary.ReadUvarint(rr.r)
		if err != nil {
			return "", err
		}
		b := make([]byte, l)
		if _, err := io.ReadFull(rr.r, b); err != nil {
			return "", err
		}
		return string(b), nil
	}
	key, err := str()
	if errors.Is(err, io.EOF) {
		rr.done = true
		return nil
	}
	if err != nil {
		return err
	}
	op, err := rr.r.ReadByte()
	if err != nil {
		return err
	}
	rr.cur = pgdelta.Change{Key: key, Delete: op == 1}
	if rr.cur.Delete {
		return nil
	}
	rr.cur.Values, rr.cur.Nulls = make([]string, rr.cols), make([]bool, rr.cols)
	for i := range rr.cols {
		null, err := rr.r.ReadByte()
		if err != nil {
			return err
		}
		if null == 1 {
			rr.cur.Nulls[i] = true
			continue
		}
		if rr.cur.Values[i], err = str(); err != nil {
			return err
		}
	}
	return nil
}

// mergePGRuns hands every change of the run files to yield in ascending
// key order. Each file is ascending; a key in two of them is handed over
// twice, which the pair's writer refuses.
func mergePGRuns(paths []string, cols int, yield func(pgdelta.Change) error) error {
	readers := make([]*pgRunReader, 0, len(paths))
	defer func() {
		for _, rr := range readers {
			rr.f.Close()
		}
	}()
	for _, p := range paths {
		f, err := os.Open(p)
		if err != nil {
			return fmt.Errorf("read the changed rows sorted on disk back: %w", err)
		}
		rr := &pgRunReader{f: f, r: bufio.NewReaderSize(f, 256<<10), cols: cols}
		readers = append(readers, rr)
		if err := rr.next(); err != nil {
			return fmt.Errorf("read %s back: %w", p, err)
		}
	}
	for {
		var min *pgRunReader
		for _, rr := range readers {
			if !rr.done && (min == nil || rr.cur.Key < min.cur.Key) {
				min = rr
			}
		}
		if min == nil {
			return nil
		}
		if err := yield(min.cur); err != nil {
			return err
		}
		if err := min.next(); err != nil {
			return fmt.Errorf("read %s back: %w", min.f.Name(), err)
		}
	}
}
