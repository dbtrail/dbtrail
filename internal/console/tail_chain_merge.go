package console

import (
	"slices"

	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// A chain at tailMaxSegments files is shortened by merging its newest files,
// not by writing the whole tail again (#3081 for PostgreSQL, #3743 for every
// tail ordered by event id).
//
// The whole tail every eight writes was most of what a router wrote: on a
// table changing 3,000 rows a second, 94 of every 100 rows written (#3738).
// A statement reads every file of a chain, so the bound on its files stays;
// what changes is which files a write at the bound replaces. The first file,
// the whole tail as it was when the chain began, is left alone until the
// files after it have grown to its size.

// chainMergeTail is a tail that can write the keys changed after an event id
// (reconstruct.Tail.WriteSince), which is what replaces a chain's newest
// files.
type chainMergeTail interface {
	tailTable
	WriteSince(path string, afterID uint64) (int64, error)
	LastEventID() uint64
}

var (
	_ chainMergeTail = (*reconstruct.Tail)(nil)
	_ chainMergeTail = decodingTail{}
	_ chainMergeTail = (*reconstruct.PGTail)(nil)
)

// chainSegment is what the keeper remembers of one file of a chain.
type chainSegment struct {
	// high is, for a PostgreSQL tail, the highest commit LSN among the
	// file's rows, 1 for a file with none (0: not known, as for any other
	// tail).
	high uint64
	rows int64
	// lastID is the tail's last event id when the file was written.
	lastID uint64
}

// noteSegment records the file just written at the end of e's chain. No step
// for a tail that cannot merge its files.
func (k *tailKeeper) noteSegment(e *tailEntry, path string, rows int64) {
	tail, ok := e.tail.(chainMergeTail)
	if !ok {
		return
	}
	kept := make(map[string]chainSegment, len(e.segs))
	for _, p := range e.segs {
		if s, ok := e.segInfo[p]; ok {
			kept[p] = s
		}
	}
	var high uint64
	if pg, ok := e.tail.(pgChainTail); ok {
		high = pg.WrittenHigh()
		if rows == 0 {
			// A file with no rows holds nothing a cut could need: the lowest
			// known position, so it does not stop the retiring of the files
			// before it (0 reads as "not known").
			high = 1
		}
	}
	kept[path] = chainSegment{high: high, rows: rows, lastID: tail.LastEventID()}
	e.segInfo = kept
	if len(e.segs) == 1 {
		// A whole file: nothing is left from before a prune.
		e.pgPruned = 0
	}
}

// mergeNewest is the write of a chain at tailMaxSegments files: instead of
// the whole tail, one file replaces the newest files that are cheapest to
// merge (cheapestMerge), so a key is not written again every eight writes. It
// says whether it took the write (with the write's error, nothing changed on
// one). Not for a tail that cannot write the keys changed after an event id,
// when the chain is not this cut's, when its files are mostly overridden
// rows (the whole write is what shrinks them), or when fewer than
// two files were written since the last prune: a merge never takes in a file
// from before a prune, whose dropped keys no later write holds.
func (k *tailKeeper) mergeNewest(e *tailEntry, path string) (bool, error) {
	tail, ok := e.tail.(chainMergeTail)
	if !ok || e.fileCut != e.cut || len(e.segs) < tailMaxSegments ||
		e.segRows > int64(tailMergeRatio)*int64(e.tail.Keys()) || len(e.segs)-e.pgPruned < 2 {
		return false, nil
	}
	// A MySQL tail ordered by binary log position refuses WriteSince: the
	// whole write is its way.
	if o, ok := e.tail.(interface{ OrderedByID() bool }); ok && !o.OrderedByID() {
		return false, nil
	}
	for _, p := range e.segs[e.pgPruned:] {
		if _, known := e.segInfo[p]; !known {
			return false, nil
		}
	}
	sizes := make([]int64, len(e.segs)-e.pgPruned)
	for i, p := range e.segs[e.pgPruned:] {
		sizes[i] = e.segInfo[p].rows
	}
	first, rows := cheapestMerge(sizes)
	from := e.pgPruned + first
	var after uint64
	if from > 0 {
		s, known := e.segInfo[e.segs[from-1]]
		if !known {
			return false, nil
		}
		after = s.lastID
	}
	n, err := tail.WriteSince(path, after)
	if err != nil {
		return true, err
	}
	k.rowsWritten += n
	for _, p := range e.segs[from:] {
		e.old = append(e.old, tailOldFile{p, k.now()})
		delete(e.segInfo, p)
	}
	// A new slice: the version a statement was handed keeps its own.
	e.segs = append(slices.Clone(e.segs[:from]), path)
	e.segRows += n - rows
	e.dirty = false
	k.noteSegment(e, path, n)
	return true, nil
}

// cheapestMerge picks which newest files to merge, given the rows of each,
// oldest first (at least two): the run ending at the newest file that costs
// the fewest rows per file it takes off the chain, and those rows. A big old
// file is then rewritten only once the small ones after it have grown to its
// size, which is what makes a key's writes grow with the logarithm of the
// files and not with their number. On a tie, the shorter run.
func cheapestMerge(sizes []int64) (from int, rows int64) {
	n := len(sizes)
	from, rows = n-2, sizes[n-2]+sizes[n-1]
	sum := rows
	for i := n - 3; i >= 0; i-- {
		sum += sizes[i]
		// sum/(n-i-1) < rows/(n-from-1), without dividing.
		if sum*int64(n-from-1) < rows*int64(n-i-1) {
			from, rows = i, sum
		}
	}
	return from, rows
}
