package reconstruct

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
)

// PGSortedCopyEnv turns on, when set to 1, true, yes or on, the rows of a
// PostgreSQL table file that an update writes again in full in the order of
// its primary key (#3392). Off otherwise.
//
// A reader skips a row group whose smallest and largest value of a column
// rule a filter out. With the rows in no order every row group of a large
// table holds the whole range of its key, and none is skipped. The order is
// never a promise to a reader: a file written in it and one that is not
// hold the same table, side by side in one snapshot.
const PGSortedCopyEnv = "BINTRAIL_PG_SORTED_COPY"

var pgSortedCopyWarn sync.Once

// pgSortedCopyOn reads PGSortedCopyEnv. A value it does not know leaves it
// off, with one warning.
func pgSortedCopyOn(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	case "", "0", "false", "no", "off":
		return false
	}
	pgSortedCopyWarn.Do(func() {
		slog.Warn(PGSortedCopyEnv+" is not one of 1, true, yes, on, 0, false, no or off; PostgreSQL tables are written in no order, as by default",
			"value", raw)
	})
	return false
}

// pgSortKey is the columns a table whose recorded shape is shape is written
// in the order of: its primary key's, in the key's own order (not the
// table's), or none when PGSortedCopyEnv is off, the table has no key, its
// shape does not read (one whose key names a column the file does not hold
// is not read), or two of its column names differ only in case, which are
// one name to the engine that sorts.
func pgSortKey(shape string) []string {
	if !pgSortedCopyOn(os.Getenv(PGSortedCopyEnv)) {
		return nil
	}
	rel, ok, err := baseline.ParsePGRelation(shape)
	if err != nil || !ok {
		return nil
	}
	folded := map[string]bool{}
	for _, c := range rel.Columns {
		if folded[strings.ToLower(c.Name)] {
			return nil
		}
		folded[strings.ToLower(c.Name)] = true
	}
	return slices.Clone(rel.PrimaryKey)
}

// pgSortedSQL is sel with its rows in the order of key, each column in the
// order of the type sel gives it: whole numbers as numbers, text by its
// bytes (the engine's order with no collation set, and the order a file's
// smallest and largest text are kept in), not by PostgreSQL's collation. It
// is around sel, not added to it: there, a name would be the column sel
// reads, not the one it gives.
func pgSortedSQL(sel string, key []string) string {
	by := make([]string, len(key))
	for i, k := range key {
		by[i] = "bintrail_s." + quoteIdent(k)
	}
	return "SELECT * FROM (" + sel + ") AS bintrail_s ORDER BY " + strings.Join(by, ", ")
}

// pgSortMargin is the disk a sort leaves free, the gigabyte every other
// writer of a snapshot leaves (keyidx.FreeMargin, the daemon's disk check).
const pgSortMargin = 1 << 30

// Seams for tests: what the disk has, a sorted write that fails, and what
// the spill may take of the disk.
var (
	pgSortDiskSpace  = doctor.DiskSpace
	pgSortWriteFault = func() error { return nil }
	pgSortSpillLimit = func(bytes uint64) uint64 { return bytes }
)

// pgSortSlot is one sort at a time per process: the tables of an update are
// written two at once, and the free disk each would measure for its spill is
// the same one.
var pgSortSlot = make(chan struct{}, 1)

// pgSort is the sorted write of one table file. A sort that cannot be made
// (no room for its spill, memory, a disk that fills) is never the table's
// failure: the file is written as it would be with the switch off, and why
// says it. One goroutine uses it.
type pgSort struct {
	key []string
	why string
	// release gives back the turn and the session's limit on its spill;
	// nil when there is nothing to give back.
	release func()
}

// done gives back what the sort holds; only the first call does anything.
func (s *pgSort) done() {
	if r := s.release; r != nil {
		s.release = nil
		r()
	}
}

// newPGSort is the sorted write of a table whose recorded shape is shape,
// from files of size bytes together, in duck, the session that writes it.
// Its done must run before duck is closed.
//
// The sort spills under duckdbutil.ScratchDir, as every session does, when
// it passes the session's memory. Whatever that folder's disk is, 1 GiB of
// it and 1.3 times size stay free (the table file may be on it), and the
// engine is held to the rest: a sort that would take more stops, and the
// table is written unsorted. With less than that and 1.3 times size again it
// is not started. Space that cannot be measured lets it through.
func newPGSort(ctx context.Context, duck *sql.DB, shape string, size int64) *pgSort {
	s := &pgSort{key: pgSortKey(shape)}
	if len(s.key) == 0 {
		return s
	}
	select {
	case pgSortSlot <- struct{}{}:
	case <-ctx.Done():
		s.off(ctx.Err())
		return s
	}
	s.release = func() { <-pgSortSlot }
	dir := duckdbutil.ScratchDir()
	free, total, err := pgSortDiskSpace(dir)
	if err != nil || total == 0 {
		return s
	}
	room := uint64(max(size, 0)) / 10 * 13
	if free < pgSortMargin+2*room {
		s.off(fmt.Errorf("%s, where the sort may spill, has %s free, and it needs about %s plus %s kept free",
			dir, doctor.BinarySize(int64(free)), doctor.BinarySize(int64(2*room)), doctor.BinarySize(pgSortMargin)))
		return s
	}
	if _, err := duck.ExecContext(ctx, fmt.Sprintf("SET max_temp_directory_size = '%dKiB'", pgSortSpillLimit(free-pgSortMargin-room)>>10)); err != nil {
		s.off(fmt.Errorf("the disk its spill may take could not be limited: %w", err))
		return s
	}
	s.release = func() {
		if _, err := duck.ExecContext(context.WithoutCancel(ctx), "RESET max_temp_directory_size"); err != nil {
			slog.Debug("could not reset the spill's limit after a sorted write", "error", err)
		}
		<-pgSortSlot
	}
	return s
}

// off gives up the order of the table's rows, and the turn and the limit
// with it: what is written after runs as with the switch off, and does not
// hold up another table's sort.
func (s *pgSort) off(err error) {
	s.done()
	s.key = nil
	s.why = "not written in the order of its key: " + err.Error()
}

// try writes sel in the key's order with write, and says whether it did.
// false with no error is a sort that is off, or a write in order that failed
// (s.why): write is then to be called with sel as it is. An error is another matter: the write was
// cancelled, or a value of sel is not one a typed column holds.
func (s *pgSort) try(ctx context.Context, sel string, write func(string) error) (bool, error) {
	if len(s.key) == 0 {
		return false, nil
	}
	err := pgSortWriteFault()
	if err == nil {
		err = write(pgSortedSQL(sel, s.key))
	}
	switch {
	case err == nil:
		return true, nil
	case ctx.Err() != nil:
		return false, ctx.Err()
	case isPGNotTyped(err):
		return false, err
	}
	// Not said to be the sort's: the write may have failed for another
	// reason, such as a full disk where the file goes.
	s.off(fmt.Errorf("the write in that order failed: %w", err))
	return false, nil
}

// copy writes sel with write, in the key's order when it can; what a write
// that failed left is removed with clean before it is tried again.
func (s *pgSort) copy(ctx context.Context, sel string, write func(string) error, clean func()) error {
	if ok, err := s.try(ctx, sel, write); ok || err != nil {
		return err
	}
	clean()
	return write(sel)
}

// pgFilesSize is the size of the files at paths together; one that cannot be
// sized counts for nothing.
func pgFilesSize(paths ...string) int64 {
	var n int64
	for _, p := range paths {
		if fi, err := os.Stat(p); err == nil {
			n += fi.Size()
		}
	}
	return n
}
