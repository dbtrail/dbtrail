package reconstruct

import (
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/query"
)

// The row of each change a PostgreSQL table's full-table fold keeps, held as
// one run of bytes instead of the decoded image (#3447, part of #3445).
//
// A decoded image is a map: its header and groups, a boxed value and a string
// header per column, several times the text it holds. The fold of a busy
// table keeps one per changed key until the merge, and that map was most of
// what an update of the copy held. A PostgreSQL value is text or NULL, so the
// row is put away as its text, column by column, and decoded again only when
// it is read: by the pair (pgPairChange) and by the merge (scanBaselineQuery,
// emitLeftoverChanges), one key at a time.
//
// Only a row that comes back exactly as it went in is put away:
//
//   - its columns are exactly the table's (pgPackedImages.names), no more and
//     no fewer: a column added or dropped at the source, or a generated column
//     PostgreSQL 18 publishes, keeps the image as it arrived, so the checks
//     that read an image's columns (#602, #843) see what they always saw;
//   - each value is a Go string or nil: a marker (an unchanged large value),
//     a JSON number or anything else keeps the image as it arrived, for the
//     stage that refuses it to refuse it in its own words;
//   - its key has no value carried from an earlier change (foldResult.pgSrc):
//     pgCarry and pgFillFromBase write into that row, and must write into a
//     map the change holds.
//
// A change whose row is put away has RowAfter nil, the way a DELETE does, and
// is told apart by its entry here. So every reader of a change of this fold
// goes through image: a reader that reads RowAfter would take the row for one
// that was deleted. The readers, all on reconstructPGTableWindow's path:
// pgCarry (read only), pgFillFromBase (never one put away), the drain to disk
// (changeSpill.drainTxn, which writes the decoded row, so the groups read
// back are what they were), the estimates (sampledChangeBytes), the pair
// (pgPairChangesOf) and the merge (mergeCore.Packed). A MySQL or MariaDB fold,
// a tail and every other caller of the merge hold no rows here.
//
// One goroutine folds a table and then merges it, so nothing here is locked.

// pgPackedEntryBytesFold is what one row put away holds on the heap beside
// its own bytes: its slot in the map of rows (the key's string header, the
// change pointer and the slice header) at the map's lowest fill, right after
// it grows.
const pgPackedEntryBytesFold = 128

// errPGRowUnreadable marks the error of a row put away that does not read
// back (pgPackedImages.image): an internal error, never one of the table's
// files, so a reader that reports it must not send anyone to look at them.
var errPGRowUnreadable = errors.New("a changed row the fold held as bytes does not read back")

// errPGFoldInternal marks a refusal of the fold's own bookkeeping of the rows
// it holds as bytes (pgCarry, pgFillFromBase): a fault of this build, not of
// the data, so nothing that reports it may advise a new snapshot.
var errPGFoldInternal = errors.New("an internal error of this build, not a fault of the data: a new snapshot does not cure it, report it")

// pgPackedImages is the rows a full-table fold of one PostgreSQL table put
// away. nil holds none, and every method then reads RowAfter.
type pgPackedImages struct {
	schema, table string
	// names are the table's columns, the ones a row put away holds, in the
	// order it holds them.
	names []string
	rows  map[string]pgPackedRow
}

// newPGPackedImages starts an empty set for schema.table, whose columns are
// names. nil, which puts nothing away, when names is empty or names a column
// twice: a row would not be told from another one with fewer columns.
func newPGPackedImages(schema, table string, names []string) *pgPackedImages {
	if len(names) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(names))
	for _, n := range names {
		if seen[n] {
			return nil
		}
		seen[n] = true
	}
	return &pgPackedImages{schema: schema, table: table, names: append([]string(nil), names...), rows: map[string]pgPackedRow{}}
}

// packPGRow is img as a row put away: for each of names, 0 for NULL or the
// length of its text plus one as an unsigned varint, then the text. ok is
// false for an image that would not come back as it is (see above).
func packPGRow(img map[string]any, names []string) (row []byte, ok bool) {
	if img == nil || len(img) != len(names) {
		return nil, false
	}
	size := 0
	for _, c := range names {
		v, present := img[c]
		if !present {
			return nil, false
		}
		switch s := v.(type) {
		case nil:
			size++
		case string:
			var n [binary.MaxVarintLen64]byte
			size += binary.PutUvarint(n[:], uint64(len(s))+1) + len(s)
		default:
			return nil, false
		}
	}
	row = make([]byte, 0, size)
	for _, c := range names {
		if s, isText := img[c].(string); isText {
			row = binary.AppendUvarint(row, uint64(len(s))+1)
			row = append(row, s...)
		} else {
			row = append(row, 0)
		}
	}
	return row, true
}

// unpackPGRow is the image row was made from: names, each its text or nil.
// A row that does not read as len(names) columns and nothing after them is an
// error, never an image with fewer columns.
func unpackPGRow(row []byte, names []string) (map[string]any, error) {
	img := make(map[string]any, len(names))
	b := row
	for _, c := range names {
		n, w := binary.Uvarint(b)
		if w <= 0 || (n > 0 && uint64(len(b)-w) < n-1) {
			return nil, fmt.Errorf("column %s does not read (%d of %d bytes left)", c, len(b), len(row))
		}
		b = b[w:]
		if n == 0 {
			img[c] = nil
			continue
		}
		img[c] = string(b[:n-1])
		b = b[n-1:]
	}
	if len(b) != 0 {
		return nil, fmt.Errorf("%d bytes past its %d columns", len(b), len(names))
	}
	return img, nil
}

// pack puts away the row of kept, the change the fold now holds for key, and
// sets its RowAfter to nil; or, for a row that cannot be put away, keeps the
// image and drops any row an earlier change of key left here. carried: the
// key's row has a value carried from an earlier change, and is never put away.
func (p *pgPackedImages) pack(key string, kept *query.ResultRow, carried bool) {
	if p == nil {
		return
	}
	if kept.EventType == event.EventDelete || carried {
		delete(p.rows, key)
		return
	}
	row, ok := packPGRow(kept.RowAfter, p.names)
	if !ok {
		delete(p.rows, key)
		return
	}
	p.rows[key] = pgPackedRow{of: kept, row: row}
	kept.RowAfter = nil
}

// held is the row put away for ev, the change filed under key. A row left by
// a change of key the fold has since replaced is not ev's, and not read.
func (p *pgPackedImages) held(key string, ev *query.ResultRow) ([]byte, bool) {
	if p == nil || ev == nil {
		return nil, false
	}
	r, ok := p.rows[key]
	if !ok || r.of != ev {
		return nil, false
	}
	return r.row, true
}

// image is the row ev, the change filed under key, leaves: its row put away,
// decoded, or its own RowAfter. The map is new for a row put away, and
// changing it changes nothing here. A row that does not decode is an error,
// never a row that is not there.
func (p *pgPackedImages) image(key string, ev *query.ResultRow) (map[string]any, error) {
	row, ok := p.held(key, ev)
	if !ok {
		return ev.RowAfter, nil
	}
	img, err := unpackPGRow(row, p.names)
	if err != nil {
		return nil, fmt.Errorf("internal: %s.%s, key %q: %w: %w", p.schema, p.table, key, errPGRowUnreadable, err)
	}
	return img, nil
}

// deletes says whether ev, the change filed under key, leaves no row: a
// DELETE, or a change with no row after it that is not one put away.
func (p *pgPackedImages) deletes(key string, ev *query.ResultRow) bool {
	if ev.EventType == event.EventDelete {
		return true
	}
	if ev.RowAfter != nil {
		return false
	}
	_, ok := p.held(key, ev)
	return !ok
}

// forget drops the row of ev, the change filed under key, once nothing reads
// it again.
func (p *pgPackedImages) forget(key string, ev *query.ResultRow) {
	if _, ok := p.held(key, ev); ok {
		delete(p.rows, key)
	}
}

// reset drops every row: the changes they belong to went to disk. The map is
// replaced, not cleared, to give its memory back.
func (p *pgPackedImages) reset() {
	if p != nil {
		p.rows = map[string]pgPackedRow{}
	}
}

// bytes is what the row put away for ev holds on the heap, 0 for none.
func (p *pgPackedImages) bytes(key string, ev *query.ResultRow) int64 {
	row, ok := p.held(key, ev)
	if !ok {
		return 0
	}
	return pgPackedEntryBytesFold + allocBytes(cap(row))
}

// allocBytes is at least what an allocation of n bytes takes: the runtime
// rounds a small one up to its size class and a large one (past 32 KiB) to
// whole 8 KiB pages. Between two classes the step is up to about 18 % (6913
// bytes take 8192, 28673 take 32768) and more below 128 bytes, so a quarter
// plus 16 bytes covers every class.
func allocBytes(n int) int64 {
	if n <= 0 {
		return 0
	}
	if n > 32<<10 {
		return int64(n) + 8<<10
	}
	return int64(n) + int64(n)/4 + 16
}

// refusesRowless reports whether a change that is not a DELETE and leaves no
// row stops the merge (mergeCore.RefuseRowless), as it does too whenever the
// merge was handed rows put away.
func (in mergeCore) refusesRowless() bool {
	return in.RefuseRowless || in.Packed != nil
}

// rowlessChangeErr is the merge's refusal of such a change: the table would
// be written without a row its last change left.
func rowlessChangeErr(schema, table, key string, ev *query.ResultRow) error {
	return fmt.Errorf("%s.%s: the last change of key %q (event %d, %v) leaves a row and no row was handed to the merge for it: "+
		"its row image is missing from the index or could not be read, or the fold's rows were not passed on (an internal error); "+
		"nothing is written for the table", schema, table, key, ev.EventID, ev.EventType)
}
