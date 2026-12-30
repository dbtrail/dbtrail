package pgdelta

// The key index of a PostgreSQL table file (#3085): every row's key, as the
// index names it (KeyOf), with the row's number in the file, sorted by the
// key's bytes, in small blocks, and a table of the blocks' first keys at the
// end. BasePositionsOf asks it before it reads the file's key columns: a
// lookup reads that table and the blocks its keys fall in, not the file.
//
// It is the PostgreSQL sibling of internal/keyidx (#2496), which holds
// MySQL's integer keys at a fixed width; a PostgreSQL key is text of any
// length, so the records here are variable, and nothing of keyidx is changed
// for it. What ties an index to its file is the same: the file's size, the
// CRC-32C of its Parquet footer, its row count, its inode and its time of
// last write (keyidx.StatIdentity and keyidx.ParquetFooter, called as they
// are). A file rewritten under its name, copied, or with another row count
// does not match, and the index is not used.
//
// # Layout
//
// The file is <table>.pg.keyidx beside <table>.parquet (KeyIndexPath). Its
// name ends in keyidx.Suffix, so the snapshot upload and the console's list
// of a snapshot's files treat it as they treat a MySQL index: not snapshot
// data. Every integer is big-endian.
//
//	offset  size  field
//	0       8     magic "BTPGKIDX"
//	8       2     version, 1 (keys as text) or 2 (keys as integers)
//	10      2     key column count n
//	12      4     records per block
//	16      8     record count
//	24      8     the file's size in bytes
//	32      4     CRC-32C of the file's Parquet footer
//	36      8     the file's num_rows, from its footer
//	44      8     the file's inode (0 where the platform has none)
//	52      8     the file's time of last write, UNIX nanoseconds
//	60      ...   per key column its name, a 2-byte length then the bytes,
//	              in the order the key is joined in (KeyOf)
//
// The blocks follow, one after the other. A record is the length of the
// part of its key it shares with the record before it in the block, the
// length of the rest, the rest, and the row number, each length and the row
// number an unsigned varint; a block's first record shares nothing. After
// the blocks comes the table of blocks: per block its first key (a 4-byte
// length then the bytes), its offset (8), its length (4), its record count
// (4) and the CRC-32C of its bytes (4). The file ends with the table's
// offset (8), a CRC-32C over the header and the table (4), and the magic
// again (8).
//
// # What a lookup trusts
//
// The index is used only when every check of it passes: the trailer's CRC,
// the blocks laid end to end, their first keys in order, the record count
// the file's row count, the binding to the file as it is now, and the key
// columns those of the lookup, in the same order. A block is checked when it
// is read: its CRC, its records in order, its first key the table's. Then
// every key it found is checked against the file itself: the key columns of
// the row it names are read and joined as KeyOf joins them, and a row that
// does not hold that key makes the lookup read the file as it did before,
// with a warning, and the index is removed. A key the index does not hold
// cannot be checked that way (it would take the read the index saves): what
// stands behind an absent key is the binding to the file.
//
// The build refuses a key column holding NULL and a key the file holds
// twice, as BasePositionsOf refuses them: a file with either has no index,
// and is read as before. So an index bound to a file says the file has no
// NULL key, and its lookup makes no pass for one.
//
// # Two versions of the keys
//
// Version 1 holds each key as its text, KeyOf's. Version 2 is written for a
// file whose key columns are all stored as integers (SMALLINT, INTEGER or
// BIGINT, a typed copy's int2, int4 and int8): each key is its numbers, in
// the key's order, each 8 bytes big-endian with the sign bit flipped, so
// the keys' bytes sort as the numbers do. Spelling every number as text, to
// sort it as text, was most of what a build of a large table cost; the
// numbers are sorted as they are. Every other key, and every file of text
// (BINTRAIL_PG_TYPED_COPY=0), is version 1, as before.
//
// The lookup reads the version from the index, not from the file, so an
// index of either version bound to the file answers it. A key text asked of
// a version 2 index is read as its numbers only when it is each number's
// one spelling (strconv.FormatInt's, which is PostgreSQL's text of an
// integer and the file's): "01", "+1", "-0", a value past BIGINT or a
// backslash names no row, as no text of an integer is spelled so. A build
// before version 2 finds a version 2 index damaged, removes it with a
// warning and builds its own.

import (
	"bufio"
	"bytes"
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"github.com/dbtrail/dbtrail/internal/carrystore"
	"hash/crc32"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dbtrail/dbtrail/internal/doctor"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/keyidx"
)

const (
	// KeyIndexSuffix is the index's suffix, in the place of ".parquet".
	KeyIndexSuffix = ".pg" + keyidx.Suffix

	keyIndexMagic = "BTPGKIDX"
	// keyIndexVersionText holds each key as its text (KeyOf).
	keyIndexVersionText uint16 = 1
	// keyIndexVersionInt holds each key as its integers (appendIntKeyPart).
	keyIndexVersionInt uint16 = 2
	// keyIndexFixedHeader is the header before the key columns' names.
	keyIndexFixedHeader = 60
	// keyIndexTrailer is the table's offset, the CRC and the magic.
	keyIndexTrailer = 8 + 4 + 8
	// keyIndexMaxColumns bounds the header's column count (PostgreSQL's
	// own limit on a table's columns).
	keyIndexMaxColumns = 1600
)

// keyIndexBlockRecords is the records per block: small, so that a thousand
// keys scattered over ten million rows read a thousand small blocks and not
// the index. A variable so a test can make a few rows span several blocks.
var keyIndexBlockRecords = 512

var crc32c = crc32.MakeTable(crc32.Castagnoli)

// errKeyIndexDamaged is an index whose own checks fail.
var errKeyIndexDamaged = errors.New("the key index is damaged")

// errKeyIndexPermanent is a build that failed for what the table file holds
// (a NULL key, a key twice, a key column it does not have): built again on
// the same file, it fails again. Any other failure (memory, disk, a read
// that failed) may not, and is tried again later.
var errKeyIndexPermanent = errors.New("this version of the table file can have no key index")

// keyIndexSlots is one build at a time per process, as keyidx builds: each
// opens a DuckDB session at the daemon's budget.
var keyIndexSlots = make(chan struct{}, 1)

// keyIndexBlockHook, when set, runs after each block is written: the seam a
// test cancels a build from.
var keyIndexBlockHook func()

// afterKeyIndexFind runs between a lookup's read of the index and its check
// of the rows in the file: a test puts another file in its place there.
var afterKeyIndexFind = func(basePath string) {}

// keyIndexLookups counts the calls of BasePositionsOf answered by an index.
var keyIndexLookups atomic.Uint64

// KeyIndexLookups is how many calls of BasePositionsOf, since the process
// started, were answered from a key index beside the file.
func KeyIndexLookups() uint64 { return keyIndexLookups.Load() }

// keyIndexEnv is the key index's switch, the one the MySQL index answers to
// (reconstruct.KeyIndexEnv): 0/false/no/off (any case, spaces around) and no
// PostgreSQL key index is used or built; anything else, unset included,
// keeps it on. The MySQL side says at boot which way it went.
const keyIndexEnv = "BINTRAIL_KEY_INDEX"

// keyIndexOn is the switch, read once per process; a variable so a test can
// set it.
var keyIndexOn = sync.OnceValue(func() bool { return keyIndexSwitch(os.Getenv(keyIndexEnv)) })

func keyIndexSwitch(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "0", "false", "no", "off":
		return false
	}
	return true
}

// KeyIndexPath is the index's path beside basePath.
func KeyIndexPath(basePath string) string {
	return strings.TrimSuffix(basePath, ".parquet") + KeyIndexSuffix
}

// keyIndexBinding is what ties an index to its file.
type keyIndexBinding struct {
	keyidx.FileIdentity
	FooterCRC uint32
	Rows      int64
}

// bindingOf reads the binding of the file at path as it is now.
func bindingOf(path string) (keyIndexBinding, error) {
	id, err := keyidx.StatIdentity(path)
	if err != nil {
		return keyIndexBinding{}, err
	}
	size, crc, rows, err := keyidx.ParquetFooter(path)
	if err != nil {
		return keyIndexBinding{}, err
	}
	if size != id.Size {
		return keyIndexBinding{}, fmt.Errorf("%s changed while it was read", path)
	}
	return keyIndexBinding{FileIdentity: id, FooterCRC: crc, Rows: rows}, nil
}

// keyIndexHeaderSize is the header's size for the key columns names.
func keyIndexHeaderSize(names []string) int {
	n := keyIndexFixedHeader
	for _, name := range names {
		n += 2 + len(name)
	}
	return n
}

// KeyIndexResult says what BuildKeyIndex did.
type KeyIndexResult struct {
	Path    string
	Records int64
	Bytes   int64
	Build   time.Duration
	// Skipped is why no index was written when that was a decision, not a
	// failure (a file on S3, a table with no key, too little disk); Warn
	// whether it deserves a warning (disk) or a debug line.
	Skipped string
	Warn    bool
}

// keyIndexDiskSpace is doctor.DiskSpace; a seam for a test.
var keyIndexDiskSpace = doctor.DiskSpace

// BuildKeyIndex writes the key index beside the local table file at
// basePath for the key columns keyColumns, in the order the key is joined in
// (BasePositions says which). One DuckDB statement reads every row's key,
// built as the lookup's join builds it, with its row number, sorted by the
// key's bytes; the records stream into the file block by block, so what is
// held is a block and the table of blocks. The sort runs under tuning (the
// daemon's budget when it caps nothing) and spills to disk.
//
// A file on S3, a table with no key and too little disk are a
// KeyIndexResult.Skipped. An error is a build that failed: a NULL in a key
// column, a key twice, a key column the file does not have, a file that
// changed during the build, a write that failed. Whatever happens, no
// partial index is left under the index's name, an index already there is
// removed unless a new one replaced it, and the table file is not touched.
func BuildKeyIndex(ctx context.Context, basePath string, keyColumns []string, tuning duckdbutil.Tuning) (res KeyIndexResult, err error) {
	start := time.Now()
	res = KeyIndexResult{Path: KeyIndexPath(basePath)}
	if strings.Contains(basePath, "://") {
		res.Skipped = "the table file is not on this host's disk"
		return res, nil
	}
	written := false
	defer func() {
		if written {
			return
		}
		if rerr := os.Remove(res.Path); rerr != nil && !os.IsNotExist(rerr) {
			slog.Warn("could not remove a stale PostgreSQL key index", "path", res.Path, "error", rerr)
		}
	}()
	if len(keyColumns) == 0 {
		res.Skipped = "the table has no key columns"
		return res, nil
	}
	if len(keyColumns) > keyIndexMaxColumns {
		return res, fmt.Errorf("%d key columns", len(keyColumns))
	}
	for _, c := range keyColumns {
		if len(c) > 0xffff {
			return res, fmt.Errorf("a key column name of %d bytes", len(c))
		}
	}
	select {
	case keyIndexSlots <- struct{}{}:
	case <-ctx.Done():
		return res, ctx.Err()
	}
	defer func() { <-keyIndexSlots }()
	if err := ctx.Err(); err != nil {
		return res, err
	}
	// The file as it is once this build has its turn: a build queued behind
	// another must not bind its index to the file as it was when it queued.
	bind, err := bindingOf(basePath)
	if err != nil {
		return res, err
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		return res, fmt.Errorf("open duckdb: %w", err)
	}
	defer db.Close()
	if tuning.Threads == 0 && tuning.MemoryLimit == "" {
		tuning = duckdbutil.DefaultTuningFor(ctx)
	}
	tuning.Apply(ctx, db)
	duckdbutil.SetTempDirectory(ctx, db)

	quoted := make([]string, len(keyColumns))
	for i, c := range keyColumns {
		quoted[i] = quoteIdent(c)
	}
	src := "read_parquet(" + file(basePath) + ", file_row_number=true" + noHive + ")"
	// A key column the file does not have is the file's, not the moment's;
	// asked before the read, so a failed read is never taken for it.
	types, err := baseColumnTypesOf(ctx, db, basePath)
	if err != nil {
		return res, err
	}
	version := uint16(keyIndexVersionInt)
	for _, c := range keyColumns {
		ty, ok := types[c]
		if !ok {
			return res, fmt.Errorf("%w: the file has no key column %s", errKeyIndexPermanent, c)
		}
		if !intKeyType(ty) {
			version = keyIndexVersionText
		}
	}
	var reason string
	if version == keyIndexVersionInt {
		// A number per key column and per row: nothing to measure.
		reason = keyIndexRoomShort(basePath, bind.Rows*int64(8*len(keyColumns)+12))
	} else {
		reason = keyIndexSpaceShort(ctx, db, basePath, quoted, bind.Rows)
	}
	if reason != "" {
		res.Skipped, res.Warn = reason, true
		return res, nil
	}
	nullKey := func(row int64) error {
		return fmt.Errorf("%w: row %d of %s has no value in a key column (%s): a NULL key", errKeyIndexPermanent, row, basePath, strings.Join(keyColumns, ", "))
	}
	var rows *sql.Rows
	if version == keyIndexVersionInt {
		// The numbers sorted as numbers, in the key's order: the order of
		// the bytes appendIntKeyPart makes of them.
		rows, err = db.QueryContext(ctx, "SELECT "+strings.Join(quoted, ", ")+", file_row_number FROM "+src+
			" ORDER BY "+strings.Join(quoted, ", ")+", file_row_number")
	} else {
		rows, err = db.QueryContext(ctx, "SELECT encode("+keyTextSQL(quoted)+") AS bintrail_k, file_row_number FROM "+src+
			" ORDER BY bintrail_k, file_row_number")
	}
	if err != nil {
		return res, fmt.Errorf("read the keys of %s in order: %w", basePath, err)
	}
	defer rows.Close()
	var key []byte
	var row int64
	nums := make([]sql.NullInt64, len(keyColumns))
	dest := make([]any, 0, len(keyColumns)+1)
	if version == keyIndexVersionInt {
		for i := range nums {
			dest = append(dest, &nums[i])
		}
	} else {
		dest = append(dest, &key)
	}
	dest = append(dest, &row)
	next := func() ([]byte, int64, bool, error) {
		if !rows.Next() {
			if err := rows.Err(); err != nil {
				if cerr := ctx.Err(); cerr != nil {
					return nil, 0, false, cerr
				}
				return nil, 0, false, fmt.Errorf("read the keys of %s in order: %w", basePath, err)
			}
			return nil, 0, false, nil
		}
		if err := rows.Scan(dest...); err != nil {
			return nil, 0, false, fmt.Errorf("read the keys of %s in order: %w", basePath, err)
		}
		if version == keyIndexVersionInt {
			key = key[:0]
			for _, n := range nums {
				if !n.Valid {
					return nil, 0, false, nullKey(row)
				}
				key = appendIntKeyPart(key, n.Int64)
			}
		} else if key == nil {
			return nil, 0, false, nullKey(row)
		}
		return key, row, true, nil
	}
	if err := writeKeyIndexFile(ctx, res.Path, bind, version, keyColumns, next); err != nil {
		return res, err
	}
	// The file the keys were read from is still the one the index names.
	if now, err := bindingOf(basePath); err != nil || now != bind {
		os.Remove(res.Path)
		if err == nil {
			err = fmt.Errorf("%s changed while its keys were read", basePath)
		}
		return res, err
	}
	written = true
	if fi, err := os.Stat(res.Path); err == nil {
		res.Bytes = fi.Size()
	}
	res.Records = bind.Rows
	res.Build = time.Since(start)
	return res, nil
}

// keyIndexSpaceShort says why a build would not fit, or "": the index and
// the sort's spill, each about the text of the keys (keyTextSQL over the
// key columns, quoted) and a number per row, against the free space of the
// file's folder and of the spill's, summed when they are one file system,
// with keyidx.FreeMargin kept free. Space that cannot be measured lets the
// build through: a text that cannot be measured with a warning (the build
// then reads the same columns, and fails on its own if they cannot be
// read), a free space that cannot be read silently. A key column that is
// NULL counts for nothing; the build refuses such a file.
//
// The text is measured, not the bytes the file stores the key columns in:
// an integer stored as its type, or a text column stored with a dictionary,
// takes far fewer bytes in the file than the text the index holds and the
// sort spills. Measuring reads the key columns once more, which costs about
// a tenth of the build's sort.
//
// It is the room of an index of text (version 1); one of integers needs a
// fixed size per row, and asks keyIndexRoomShort without reading anything.
func keyIndexSpaceShort(ctx context.Context, db *sql.DB, basePath string, quoted []string, rows int64) string {
	var keyBytes sql.NullInt64
	if err := db.QueryRowContext(ctx, "SELECT sum(octet_length(encode("+keyTextSQL(quoted)+"))) FROM read_parquet("+file(basePath)+noHive+")").Scan(&keyBytes); err != nil {
		if ctx.Err() != nil {
			return ""
		}
		slog.Warn("PostgreSQL key index: the size of its keys' text cannot be read, so the free disk is not checked; building it anyway", "path", basePath, "error", err)
		return ""
	}
	return keyIndexRoomShort(basePath, keyBytes.Int64+rows*12)
}

// keyIndexRoomShort says why an index of about need bytes, and a sort's
// spill as large, would not fit beside basePath, or "" (keyIndexSpaceShort
// says how).
func keyIndexRoomShort(basePath string, need int64) string {
	short := func(dir string, need int64, what string) string {
		free, total, err := keyIndexDiskSpace(dir)
		if err != nil || total == 0 {
			return ""
		}
		if free >= uint64(need)+keyidx.FreeMargin {
			return ""
		}
		return fmt.Sprintf("%s has %d bytes free, and %s needs about %d plus %d kept free", dir, free, what, need, int64(keyidx.FreeMargin))
	}
	dir := filepath.Dir(basePath)
	spill := duckdbutil.ScratchDir()
	if spill == "" || sameFileSystem(dir, spill) {
		return short(dir, 2*need, "the index with its sort's spill")
	}
	if r := short(dir, need, "the index"); r != "" {
		return r
	}
	return short(spill, need, "the sort's spill")
}

// sameFileSystem says whether a and b are on one file system; false when it
// cannot tell.
func sameFileSystem(a, b string) bool {
	fa, err := os.Stat(a)
	if err != nil {
		return false
	}
	fb, err := os.Stat(b)
	if err != nil {
		return false
	}
	ia, ok := fileIDOf(fa)
	ib, ok2 := fileIDOf(fb)
	return ok && ok2 && ia.dev == ib.dev
}

// writeKeyIndexFile writes the index of the file bind describes to path,
// for the key columns names, from next: each record's key (its text, or its
// integers, as version says) and row number in the order of the keys'
// bytes, until it says there is none. A key that is not after the one
// before (out of order, or the same key twice), a row
// number outside the file, or a record count that is not the file's row
// count is an error, and so is a cancelled context; the index is written to
// <path>.tmp, synced, and renamed into place only when whole.
func writeKeyIndexFile(ctx context.Context, path string, bind keyIndexBinding, version uint16, names []string, next func() ([]byte, int64, bool, error)) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	fail := func(err error) error {
		f.Close()
		if rerr := os.Remove(tmp); rerr != nil && !os.IsNotExist(rerr) {
			slog.Warn("could not remove a PostgreSQL key index's temporary file", "path", tmp, "error", rerr)
		}
		return err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	hdr := encodeKeyIndexHeader(bind, version, names)
	if _, err := w.Write(hdr); err != nil {
		return fail(err)
	}
	per := keyIndexBlockRecords
	off := uint64(len(hdr))
	var block, table, prev, first []byte
	var prevRow int64
	inBlock, n := 0, int64(0)
	flush := func() error {
		if inBlock == 0 {
			return nil
		}
		table = binary.BigEndian.AppendUint32(table, uint32(len(first)))
		table = append(table, first...)
		table = binary.BigEndian.AppendUint64(table, off)
		table = binary.BigEndian.AppendUint32(table, uint32(len(block)))
		table = binary.BigEndian.AppendUint32(table, uint32(inBlock))
		table = binary.BigEndian.AppendUint32(table, crc32.Checksum(block, crc32c))
		if _, err := w.Write(block); err != nil {
			return err
		}
		off += uint64(len(block))
		block, inBlock = block[:0], 0
		if keyIndexBlockHook != nil {
			keyIndexBlockHook()
		}
		return ctx.Err()
	}
	for {
		key, row, ok, err := next()
		if err != nil {
			return fail(err)
		}
		if !ok {
			break
		}
		if n > 0 {
			switch c := bytes.Compare(key, prev); {
			case c == 0:
				a, b := min(prevRow, row), max(prevRow, row)
				return fail(fmt.Errorf("%w: the table file holds key %q twice, at rows %d and %d", errKeyIndexPermanent, keyIndexKeyText(version, key), a, b))
			case c < 0:
				return fail(fmt.Errorf("record %d of the key index is not after the one before it", n))
			}
		}
		if row < 0 || row >= bind.Rows {
			return fail(fmt.Errorf("row number %d is outside the table file's %d rows", row, bind.Rows))
		}
		shared := 0
		if inBlock == 0 {
			first = append(first[:0], key...)
		} else {
			for shared < len(key) && shared < len(prev) && key[shared] == prev[shared] {
				shared++
			}
		}
		block = binary.AppendUvarint(block, uint64(shared))
		block = binary.AppendUvarint(block, uint64(len(key)-shared))
		block = append(block, key[shared:]...)
		block = binary.AppendUvarint(block, uint64(row))
		prev, prevRow = append(prev[:0], key...), row
		inBlock++
		n++
		if inBlock == per {
			if err := flush(); err != nil {
				return fail(err)
			}
		}
	}
	if err := flush(); err != nil {
		return fail(err)
	}
	if n != bind.Rows {
		return fail(fmt.Errorf("the key read returned %d rows, and the table file's footer says %d", n, bind.Rows))
	}
	if _, err := w.Write(table); err != nil {
		return fail(err)
	}
	trailer := binary.BigEndian.AppendUint64(nil, off)
	trailer = binary.BigEndian.AppendUint32(trailer, crc32.Update(crc32.Checksum(hdr, crc32c), crc32c, table))
	trailer = append(trailer, keyIndexMagic...)
	if _, err := w.Write(trailer); err != nil {
		return fail(err)
	}
	if err := w.Flush(); err != nil {
		return fail(err)
	}
	if err := f.Sync(); err != nil {
		return fail(err)
	}
	if err := f.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// encodeKeyIndexHeader is the header for the file bind describes and the
// key columns names. The record count is the file's row count: an index
// with any other count is not written.
func encodeKeyIndexHeader(bind keyIndexBinding, version uint16, names []string) []byte {
	hdr := make([]byte, 0, keyIndexHeaderSize(names))
	hdr = append(hdr, keyIndexMagic...)
	hdr = binary.BigEndian.AppendUint16(hdr, version)
	hdr = binary.BigEndian.AppendUint16(hdr, uint16(len(names)))
	hdr = binary.BigEndian.AppendUint32(hdr, uint32(keyIndexBlockRecords))
	hdr = binary.BigEndian.AppendUint64(hdr, uint64(bind.Rows))
	hdr = binary.BigEndian.AppendUint64(hdr, uint64(bind.Size))
	hdr = binary.BigEndian.AppendUint32(hdr, bind.FooterCRC)
	hdr = binary.BigEndian.AppendUint64(hdr, uint64(bind.Rows))
	hdr = binary.BigEndian.AppendUint64(hdr, bind.Ino)
	hdr = binary.BigEndian.AppendUint64(hdr, uint64(bind.Mtime))
	for _, name := range names {
		hdr = binary.BigEndian.AppendUint16(hdr, uint16(len(name)))
		hdr = append(hdr, name...)
	}
	return hdr
}

// keyIndexBlock is one entry of the table of blocks.
type keyIndexBlock struct {
	first       []byte
	off         uint64
	size, count uint32
	crc         uint32
}

// keyIndex is an open index: its header and table of blocks read and
// checked, its blocks read on demand.
type keyIndex struct {
	f          *os.File
	version    uint16 // keyIndexVersionText or keyIndexVersionInt: how a key is held
	bind       keyIndexBinding
	names      []string
	records    int64
	blocks     []keyIndexBlock
	blocksRead int
}

func (ix *keyIndex) Close() error { return ix.f.Close() }

// openKeyIndex opens the index beside basePath and checks everything of it
// but its blocks: an absent index is an error os.ErrNotExist matches; one
// whose checks fail, errKeyIndexDamaged. Whether it is bound to the file and
// built on the lookup's key columns is the caller's question.
func openKeyIndex(basePath string) (*keyIndex, error) {
	f, err := os.Open(KeyIndexPath(basePath))
	if err != nil {
		return nil, err
	}
	ix, err := readKeyIndex(f)
	if err != nil {
		f.Close()
		return nil, err
	}
	return ix, nil
}

func damaged(format string, args ...any) error {
	return fmt.Errorf("%w: %s", errKeyIndexDamaged, fmt.Sprintf(format, args...))
}

func readKeyIndex(f *os.File) (*keyIndex, error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := fi.Size()
	if size < keyIndexFixedHeader+keyIndexTrailer {
		return nil, damaged("%d bytes", size)
	}
	var tail [keyIndexTrailer]byte
	if _, err := f.ReadAt(tail[:], size-keyIndexTrailer); err != nil {
		return nil, err
	}
	if string(tail[12:]) != keyIndexMagic {
		return nil, damaged("no magic at the end")
	}
	tableAt := binary.BigEndian.Uint64(tail[:8])
	if tableAt < keyIndexFixedHeader || tableAt > uint64(size-keyIndexTrailer) {
		return nil, damaged("the table of blocks at %d", tableAt)
	}
	fixed := make([]byte, keyIndexFixedHeader)
	if _, err := f.ReadAt(fixed, 0); err != nil {
		return nil, err
	}
	if string(fixed[:8]) != keyIndexMagic {
		return nil, damaged("no magic at the start")
	}
	version := binary.BigEndian.Uint16(fixed[8:])
	if version != keyIndexVersionText && version != keyIndexVersionInt {
		return nil, damaged("version %d, and this build reads %d and %d", version, keyIndexVersionText, keyIndexVersionInt)
	}
	ncols := int(binary.BigEndian.Uint16(fixed[10:]))
	if ncols == 0 || ncols > keyIndexMaxColumns {
		return nil, damaged("%d key columns", ncols)
	}
	ix := &keyIndex{f: f, version: version}
	ix.records = int64(binary.BigEndian.Uint64(fixed[16:]))
	ix.bind.Size = int64(binary.BigEndian.Uint64(fixed[24:]))
	ix.bind.FooterCRC = binary.BigEndian.Uint32(fixed[32:])
	ix.bind.Rows = int64(binary.BigEndian.Uint64(fixed[36:]))
	ix.bind.Ino = binary.BigEndian.Uint64(fixed[44:])
	ix.bind.Mtime = int64(binary.BigEndian.Uint64(fixed[52:]))
	// The names, one by one: the blocks follow them, and are not read here.
	var names []byte
	hdrLen := uint64(keyIndexFixedHeader)
	for range ncols {
		var l [2]byte
		if hdrLen+2 > tableAt {
			return nil, damaged("the key columns' names run past the header")
		}
		if _, err := f.ReadAt(l[:], int64(hdrLen)); err != nil {
			return nil, err
		}
		n := uint64(binary.BigEndian.Uint16(l[:]))
		if hdrLen+2+n > tableAt {
			return nil, damaged("the key columns' names run past the header")
		}
		name := make([]byte, n)
		if _, err := f.ReadAt(name, int64(hdrLen+2)); err != nil {
			return nil, err
		}
		names = append(append(names, l[:]...), name...)
		ix.names = append(ix.names, string(name))
		hdrLen += 2 + n
	}
	table := make([]byte, uint64(size-keyIndexTrailer)-tableAt)
	if _, err := f.ReadAt(table, int64(tableAt)); err != nil {
		return nil, err
	}
	crc := crc32.Update(crc32.Checksum(fixed, crc32c), crc32c, names)
	if crc32.Update(crc, crc32c, table) != binary.BigEndian.Uint32(tail[8:]) {
		return nil, damaged("the header or the table of blocks does not match its CRC")
	}
	off, total := hdrLen, int64(0)
	for len(table) > 0 {
		if len(table) < 4 {
			return nil, damaged("the table of blocks is cut")
		}
		l := uint64(binary.BigEndian.Uint32(table))
		if uint64(len(table)) < 4+l+20 {
			return nil, damaged("the table of blocks is cut")
		}
		b := keyIndexBlock{first: table[4 : 4+l]}
		e := table[4+l:]
		b.off, b.size, b.count, b.crc = binary.BigEndian.Uint64(e), binary.BigEndian.Uint32(e[8:]), binary.BigEndian.Uint32(e[12:]), binary.BigEndian.Uint32(e[16:])
		table = e[20:]
		switch {
		case b.off != off || b.count == 0 || b.size == 0:
			return nil, damaged("block %d is not where the one before it ends", len(ix.blocks))
		case len(ix.blocks) > 0 && bytes.Compare(b.first, ix.blocks[len(ix.blocks)-1].first) <= 0:
			return nil, damaged("block %d does not start after the one before it", len(ix.blocks))
		case !ix.keyLenOK(len(b.first)):
			return nil, damaged("block %d starts at a key of %d bytes", len(ix.blocks), len(b.first))
		}
		off += uint64(b.size)
		total += int64(b.count)
		ix.blocks = append(ix.blocks, b)
	}
	if off != tableAt {
		return nil, damaged("the blocks end at %d, and the table of blocks starts at %d", off, tableAt)
	}
	if total != ix.records || ix.records != ix.bind.Rows {
		return nil, damaged("%d records in the blocks, %d in the header, for a file of %d rows", total, ix.records, ix.bind.Rows)
	}
	return ix, nil
}

// findText is find for keys as KeyOf spells them (sorted, each once), the
// answer under the same text. An index of integers is asked each key's
// numbers, sorted again by their bytes, which is not the text's order ("9"
// is after "10" as text); a key that is not every number's one spelling
// names no row of it (intKeyOf).
func (ix *keyIndex) findText(keys []string) (map[string]int64, error) {
	if ix.version != keyIndexVersionInt {
		return ix.find(keys)
	}
	textOf := make(map[string]string, len(keys))
	asked := make([]string, 0, len(keys))
	for _, k := range keys {
		if b, ok := intKeyOf(k, len(ix.names)); ok {
			textOf[string(b)] = k
			asked = append(asked, string(b))
		}
	}
	sort.Strings(asked)
	found, err := ix.find(asked)
	if err != nil {
		return nil, err
	}
	out := make(map[string]int64, len(found))
	for b, row := range found {
		out[textOf[b]] = row
	}
	return out, nil
}

// appendIntKeyPart appends v as an index of integers holds a key column: 8
// bytes, big-endian, the sign bit flipped, so the bytes of two numbers sort
// as the numbers do.
func appendIntKeyPart(b []byte, v int64) []byte {
	return binary.BigEndian.AppendUint64(b, uint64(v)^(1<<63))
}

// intKeyOf is the key text key (KeyOf's) as an index of n integer key
// columns holds it, and false when it is not n numbers each spelled as
// strconv.FormatInt spells it: the only text PostgreSQL sends for an
// integer, and the only one the file's numbers are read back as, so a key
// spelled otherwise is no row's. A key of integers has no escaping: a
// backslash or a pipe inside a part is a key of no row.
func intKeyOf(key string, n int) ([]byte, bool) {
	if strings.ContainsRune(key, '\\') {
		return nil, false
	}
	b := make([]byte, 0, 8*n)
	i := 0
	for part := range strings.SplitSeq(key, "|") {
		if i == n {
			return nil, false
		}
		v, err := strconv.ParseInt(part, 10, 64)
		if err != nil || strconv.FormatInt(v, 10) != part {
			return nil, false
		}
		b = appendIntKeyPart(b, v)
		i++
	}
	if i != n {
		return nil, false
	}
	return b, true
}

// intKeyText is the key text (KeyOf's) of a key an index of integers holds.
func intKeyText(b []byte) string {
	parts := make([]string, 0, len(b)/8)
	for ; len(b) >= 8; b = b[8:] {
		parts = append(parts, strconv.FormatInt(int64(binary.BigEndian.Uint64(b)^(1<<63)), 10))
	}
	return KeyOf(parts)
}

// keyIndexKeyText is a key an index of version holds, as its text.
func keyIndexKeyText(version uint16, key []byte) string {
	if version == keyIndexVersionInt {
		return intKeyText(key)
	}
	return string(key)
}

// intKeyType says whether a key column the engine reads as ty is held as a
// number by an index of integers: the types a typed copy stores int2, int4
// and int8 as, each of which an int64 holds.
func intKeyType(ty string) bool {
	switch ty {
	case "SMALLINT", "INTEGER", "BIGINT":
		return true
	}
	return false
}

// keyLenOK says whether a key of n bytes can be one of the index's: any
// length for text, a number per key column for integers.
func (ix *keyIndex) keyLenOK(n int) bool {
	return ix.version != keyIndexVersionInt || n == 8*len(ix.names)
}

// find is the row of each of keys (sorted by their bytes, each once, held
// as the index holds them: text, or appendIntKeyPart's integers) the index
// holds. It reads each block one of the keys falls in, once, and checks it.
func (ix *keyIndex) find(keys []string) (map[string]int64, error) {
	found := map[string]int64{}
	for i := 0; i < len(keys); {
		// The last block that starts at or before the key.
		b := sort.Search(len(ix.blocks), func(j int) bool { return string(ix.blocks[j].first) > keys[i] }) - 1
		if b < 0 {
			i++
			continue
		}
		// Every key before the next block's start falls in this one.
		j := i + 1
		for j < len(keys) && (b+1 >= len(ix.blocks) || keys[j] < string(ix.blocks[b+1].first)) {
			j++
		}
		if err := ix.scanBlock(b, keys[i:j], found); err != nil {
			return nil, err
		}
		i = j
	}
	return found, nil
}

// scanBlock reads block b, checks it, and enters the row of each of want
// (sorted) it holds into found.
func (ix *keyIndex) scanBlock(b int, want []string, found map[string]int64) error {
	blk := ix.blocks[b]
	buf := make([]byte, blk.size)
	if _, err := ix.f.ReadAt(buf, int64(blk.off)); err != nil {
		if errors.Is(err, io.EOF) {
			return damaged("block %d is cut", b)
		}
		return err
	}
	ix.blocksRead++
	if crc32.Checksum(buf, crc32c) != blk.crc {
		return damaged("block %d does not match its CRC", b)
	}
	var prev []byte
	j := 0
	for r := range int(blk.count) {
		shared, n := binary.Uvarint(buf)
		if n <= 0 {
			return damaged("record %d of block %d", r, b)
		}
		buf = buf[n:]
		rest, n := binary.Uvarint(buf)
		if n <= 0 || shared > uint64(len(prev)) || (r == 0 && shared != 0) || rest > uint64(len(buf)-n) {
			return damaged("record %d of block %d", r, b)
		}
		buf = buf[n:]
		key := make([]byte, 0, int(shared)+int(rest))
		key = append(append(key, prev[:shared]...), buf[:rest]...)
		buf = buf[rest:]
		row, n := binary.Uvarint(buf)
		if n <= 0 || row >= uint64(ix.records) {
			return damaged("record %d of block %d", r, b)
		}
		buf = buf[n:]
		if (r == 0 && !bytes.Equal(key, blk.first)) || (r > 0 && bytes.Compare(key, prev) <= 0) {
			return damaged("record %d of block %d is out of order", r, b)
		}
		if !ix.keyLenOK(len(key)) {
			return damaged("record %d of block %d is a key of %d bytes", r, b, len(key))
		}
		for j < len(want) && want[j] < string(key) {
			j++
		}
		if j < len(want) && want[j] == string(key) {
			found[want[j]] = int64(row)
			j++
		}
		prev = key
	}
	if len(buf) != 0 {
		return damaged("block %d holds more than its records", b)
	}
	if b+1 < len(ix.blocks) && bytes.Compare(prev, ix.blocks[b+1].first) >= 0 {
		return damaged("block %d does not end before the next one starts", b)
	}
	return nil
}

// keyIndexVerdict is what openUsableKeyIndex found beside a file.
type keyIndexVerdict int

const (
	keyIndexUsable keyIndexVerdict = iota
	// keyIndexAbsent: no index beside the file.
	keyIndexAbsent
	// keyIndexUnusable: an index the lookup must not use: damaged, built on
	// other key columns, or bound to another version of the file. The error
	// says which.
	keyIndexUnusable
	// keyIndexUnchecked: the index or the file could not be read (a
	// permission, an I/O error): nothing is known of the index.
	keyIndexUnchecked
)

// errKeyIndexOther is an index built on other key columns, or bound to
// another version of its file.
var errKeyIndexOther = errors.New("the key index is not this file's")

// openUsableKeyIndex opens the index beside basePath when it is usable for
// a lookup on keyColumns: its own checks pass, it is built on those columns
// in that order, and it is bound to the file as it is now. Otherwise the
// verdict says why, with the cause.
func openUsableKeyIndex(basePath string, keyColumns []string) (*keyIndex, keyIndexVerdict, error) {
	ix, err := openKeyIndex(basePath)
	switch {
	case errors.Is(err, os.ErrNotExist):
		return nil, keyIndexAbsent, err
	case errors.Is(err, errKeyIndexDamaged):
		return nil, keyIndexUnusable, err
	case err != nil:
		return nil, keyIndexUnchecked, err
	}
	if !slicesEqual(ix.names, keyColumns) {
		ix.Close()
		return nil, keyIndexUnusable, fmt.Errorf("%w: it is built on the key columns %v, and the table's are %v", errKeyIndexOther, ix.names, keyColumns)
	}
	bind, err := bindingOf(basePath)
	if err != nil {
		ix.Close()
		return nil, keyIndexUnchecked, err
	}
	if bind != ix.bind {
		ix.Close()
		return nil, keyIndexUnusable, fmt.Errorf("%w: it was built on another version of the table file", errKeyIndexOther)
	}
	return ix, keyIndexUsable, nil
}

// lookupByKeyIndex answers keys from the key index beside basePath: the row
// of each key the file holds and, for each, the text of columns in it (nil
// for a NULL; columns may be none, and a key column among them is read
// once). The rows found are read ONCE, with the key columns among what is
// read: every row must hold the key the index names it for, and the values
// handed back are the ones that read found, so no row is read twice. limit
// bounds the text of columns (textLimit: below 0 for none); the key columns
// read for the check count only when asked for.
//
// false when there is no index to use, or the one there does not hold up,
// and the caller reads the file as before, for the whole call: an index
// damaged, or whose rows do not check out, is removed with a warning; one
// on other key columns or another version of the file is left (a debug
// line); text past limit is false too, and the caller's own read says so.
// See the file's comment for what is checked.
func lookupByKeyIndex(ctx context.Context, db *sql.DB, basePath string, keyColumns, keys, columns []string, limit int64) (map[string]int64, map[string]map[string]*string, bool) {
	if strings.Contains(basePath, "://") || len(keyColumns) == 0 || len(keys) == 0 || !keyIndexOn() {
		return nil, nil, false
	}
	path := KeyIndexPath(basePath)
	ix, verdict, err := openUsableKeyIndex(basePath, keyColumns)
	switch verdict {
	case keyIndexAbsent:
		return nil, nil, false
	case keyIndexUnusable:
		if errors.Is(err, errKeyIndexDamaged) {
			// Its own bytes say so, whatever file is beside it.
			dropKeyIndex(path, "the PostgreSQL key index beside the table file is damaged; it is removed and the file's key columns are read instead", err)
		} else {
			slog.Debug("the PostgreSQL key index is not used; the file's key columns are read instead", "path", path, "reason", err)
		}
		return nil, nil, false
	case keyIndexUnchecked:
		warnOnce(basePath, "the PostgreSQL key index beside the table file cannot be checked; it is left as it is and the file's key columns are read instead", "path", path, "error", err)
		return nil, nil, false
	}
	defer ix.Close()
	uniq := append([]string(nil), keys...)
	sort.Strings(uniq)
	uniq = compactStrings(uniq)
	found, err := ix.findText(uniq)
	if err != nil {
		if errors.Is(err, errKeyIndexDamaged) {
			dropOpenKeyIndex(ix, basePath, "the PostgreSQL key index beside the table file is damaged; it is removed and the file's key columns are read instead", err)
		} else {
			warnOnce(basePath, "the PostgreSQL key index beside the table file cannot be read; it is left as it is and the file's key columns are read instead", "path", path, "error", err)
		}
		return nil, nil, false
	}
	afterKeyIndexFind(basePath)
	// Two keys at one row: no file holds that, the index is wrong.
	at := make(map[int64]string, len(found))
	for k, row := range found {
		if other, twice := at[row]; twice {
			dropOpenKeyIndex(ix, basePath, "the PostgreSQL key index names one row for two keys; the index is removed and the file's key columns are read instead",
				fmt.Errorf("keys %q and %q at row %d", min(k, other), max(k, other), row))
			return nil, nil, false
		}
		at[row] = k
	}
	values := map[string]map[string]*string{}
	if len(found) > 0 {
		asked := make(map[string]bool, len(columns))
		read := append([]string(nil), columns...)
		for _, c := range columns {
			asked[c] = true
		}
		free := map[string]bool{}
		for _, c := range keyColumns {
			if !asked[c] {
				read = append(read, c)
				free[c] = true
			}
		}
		vals, err := baseValuesAt(ctx, db, basePath, found, read, limit, free)
		switch {
		case errors.Is(err, ErrBaseValuesTooLarge):
			return nil, nil, false
		case errors.Is(err, errRowsNotAsked):
			// The file did not hand back the rows the index names: the
			// index's fault, unless the file changed (dropOpenKeyIndex asks).
			dropOpenKeyIndex(ix, basePath, "the rows the PostgreSQL key index names are not the file's; the index is removed and the file's key columns are read instead", err)
			return nil, nil, false
		case err != nil:
			// Not the index's fault (memory, a full temporary folder, a read
			// that failed): it is left as it is, and this call reads the
			// file as before.
			if ctx.Err() == nil {
				warnOnce(basePath, "the rows the PostgreSQL key index names could not be read from the table file; the index is left as it is and the file's key columns are read instead", "path", path, "error", err)
			}
			return nil, nil, false
		}
		parts := make([]string, len(keyColumns))
		for key, row := range vals {
			ok := true
			for i, c := range keyColumns {
				if p := row[c]; p != nil {
					parts[i] = *p
				} else {
					ok = false
				}
			}
			if !ok || KeyOf(parts) != key {
				dropOpenKeyIndex(ix, basePath, "a row the PostgreSQL key index names does not hold the key it names it for; the index is removed and the file's key columns are read instead",
					fmt.Errorf("key %q at row %d", key, found[key]))
				return nil, nil, false
			}
			for c := range free {
				delete(row, c)
			}
			values[key] = row
		}
	}
	// The file the rows were read from is the one the index is bound to.
	if now, err := bindingOf(basePath); err != nil || now != ix.bind {
		slog.Debug("the table file changed during the PostgreSQL key index's lookup; the file's key columns are read instead", "path", path)
		return nil, nil, false
	}
	keyIndexLookups.Add(1)
	return found, values, true
}

// dropKeyIndex warns why the index at path is not used and removes it, so
// the warning is not repeated at every lookup.
func dropKeyIndex(path, why string, cause error) {
	slog.Warn(why, "path", path, "error", cause)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		slog.Warn("could not remove a PostgreSQL key index that is not used", "path", path, "error", err)
	}
}

// dropOpenKeyIndex is dropKeyIndex for the index ix a lookup opened beside
// basePath, which a read of the file found wrong: removed only while the
// file is still the one ix is bound to and the index's name still names ix.
// A file put in its place during the lookup, with an index of its own,
// explains the disagreement and keeps that index: the lookup only reads the
// file as before.
func dropOpenKeyIndex(ix *keyIndex, basePath, why string, cause error) {
	path := KeyIndexPath(basePath)
	if now, err := bindingOf(basePath); err != nil || now != ix.bind {
		slog.Debug("the table file changed during the PostgreSQL key index's lookup; the file's key columns are read instead", "path", path)
		return
	}
	held, err := ix.f.Stat()
	if err != nil {
		return
	}
	if named, err := os.Stat(path); err != nil || !os.SameFile(held, named) {
		slog.Debug("the PostgreSQL key index was replaced during the lookup; the new one is left and the file's key columns are read", "path", path)
		return
	}
	dropKeyIndex(path, why, cause)
}

// warned is, per message and version of a file, a warning already given: a
// condition that does not change between updates (an index this process may
// not read) is said once per version of the file, then at debug. Bounded by
// warnedCap, past which it is emptied and each warning given once more.
var (
	warnedMu  sync.Mutex
	warned    = map[warnedKey]struct{}{}
	warnedCap = 4096
)

type warnedKey struct {
	msg  string
	id   keyidx.FileIdentity
	path string
}

// warnOnce logs msg at WARN the first time for basePath's current version,
// at DEBUG after.
func warnOnce(basePath, msg string, args ...any) {
	k := warnedKey{msg: msg}
	if id, err := keyidx.StatIdentity(basePath); err == nil {
		k.id = id
	} else {
		k.path = basePath
	}
	warnedMu.Lock()
	_, again := warned[k]
	if !again {
		if len(warned) >= warnedCap {
			clear(warned)
		}
		warned[k] = struct{}{}
	}
	warnedMu.Unlock()
	if again {
		slog.Debug(msg, args...)
		return
	}
	slog.Warn(msg, args...)
}

func slicesEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// compactStrings drops the repeats of a sorted slice.
func compactStrings(s []string) []string {
	out := s[:0]
	for i, x := range s {
		if i == 0 || x != s[i-1] {
			out = append(out, x)
		}
	}
	return out
}

// WriteKeyIndexBeside is BuildKeyIndex under a publish's policy: the table
// file is already written and the index is an accelerator, never a
// dependency, so nothing here fails the caller. A build that failed is a
// warning with its reason, a skip for disk a warning, any other skip a debug
// line, a written index one Info line with its cost.
//
// With the switch off (BINTRAIL_KEY_INDEX=0) nothing is built.
func WriteKeyIndexBeside(ctx context.Context, schema, table, basePath string, keyColumns []string, tuning duckdbutil.Tuning) KeyIndexResult {
	if !keyIndexOn() {
		return KeyIndexResult{Path: KeyIndexPath(basePath), Skipped: keyIndexEnv + " is off"}
	}
	res, err := BuildKeyIndex(ctx, basePath, keyColumns, tuning)
	switch {
	case err != nil && ctx.Err() != nil:
		slog.Debug("PostgreSQL key index not written: the build was cancelled", "schema", schema, "table", table, "path", res.Path, "error", err)
	case err != nil:
		slog.Warn("PostgreSQL key index not written; a snapshot update finds the table's changed rows by reading the file's key columns", "schema", schema, "table", table, "path", res.Path, "error", err)
	case res.Skipped != "" && res.Warn:
		slog.Warn("PostgreSQL key index skipped; a snapshot update finds the table's changed rows by reading the file's key columns", "schema", schema, "table", table, "path", res.Path, "reason", res.Skipped)
	case res.Skipped != "":
		slog.Debug("PostgreSQL key index skipped", "schema", schema, "table", table, "reason", res.Skipped)
	default:
		slog.Info("PostgreSQL key index written", "schema", schema, "table", table, "path", res.Path,
			"records", res.Records, "bytes", res.Bytes, "build_ms", res.Build.Milliseconds())
	}
	return res
}

// CarryKeyIndex carries the key index beside srcBase to beside dstBase, the
// same table file carried forward into a newer snapshot: only when the file
// was carried by a hard link (linked), which keeps the inode and the time
// the index is bound to, and only an index bound to srcBase. Whatever was
// beside dstBase under the index's name is removed first. Nothing here
// fails the carry: a file with no index beside it is read as before. A
// copied file is remembered as one no index is built beside.
func CarryKeyIndex(srcBase, dstBase string, linked bool, schema, table string) {
	src, out := KeyIndexPath(srcBase), KeyIndexPath(dstBase)
	if err := os.Remove(out); err != nil && !os.IsNotExist(err) {
		slog.Debug("carry forward: could not remove a PostgreSQL key index beside the destination", "path", out, "error", err)
	}
	if !linked {
		// A copy: a new identity at every update, so no index is built
		// beside it either (EnsureKeyIndex asks the memo).
		rememberNoKeyIndex(dstBase)
		return
	}
	ix, err := openKeyIndex(srcBase)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Debug("carry forward: the PostgreSQL key index beside the previous file is not usable and is not carried", "schema", schema, "table", table, "path", src, "error", err)
		}
		return
	}
	held := ix.bind
	ix.Close()
	if bind, err := bindingOf(srcBase); err != nil || bind != held {
		slog.Debug("carry forward: the PostgreSQL key index beside the previous file is not bound to it and is not carried", "schema", schema, "table", table, "path", src)
		return
	}
	if _, err := carrystore.Carry(src, out); err != nil {
		slog.Debug("carry forward: could not link the PostgreSQL key index beside the carried file", "schema", schema, "table", table, "src", src, "dst", out, "error", err)
	}
}

// noKeyIndexFor remembers, per version of a table file (keyidx.FileIdentity:
// size, time of last write, inode), that no index is to be built beside it
// until it is rewritten or the process restarts: a build there failed for
// what the file holds (errKeyIndexPermanent: a NULL key, a key twice, a key
// column it does not have), or the file is a copy carried forward
// (CarryKeyIndex), whose identity is new at every update, so a build beside
// it would be paid at every update. A file carried by hard link keeps its
// identity, and the memory follows it. Process-wide, bounded by
// noKeyIndexCap: past it the memo is emptied, and the cost is one more
// attempt per file. The value is the path the entry was made under, for the
// debug line.
var (
	noKeyIndexMu  sync.Mutex
	noKeyIndexFor = map[keyidx.FileIdentity]string{}
	noKeyIndexCap = 4096
)

func rememberNoKeyIndex(basePath string) {
	id, err := keyidx.StatIdentity(basePath)
	if err != nil {
		return
	}
	noKeyIndexMu.Lock()
	defer noKeyIndexMu.Unlock()
	if _, known := noKeyIndexFor[id]; !known && len(noKeyIndexFor) >= noKeyIndexCap {
		clear(noKeyIndexFor)
	}
	noKeyIndexFor[id] = basePath
}

func noKeyIndexEntry(basePath string) (string, bool) {
	id, err := keyidx.StatIdentity(basePath)
	if err != nil {
		return "", false
	}
	noKeyIndexMu.Lock()
	defer noKeyIndexMu.Unlock()
	under, ok := noKeyIndexFor[id]
	return under, ok
}

// keyIndexRetries holds back, per version of a table file, a build that
// failed for a reason of the moment (memory, disk, a read that failed, an
// index just built that did not hold up, a stale one that would not go): not
// before its time, keyIndexRetryFirst after the first failure, doubling at
// each one after, up to keyIndexRetryMax. A build that succeeds forgets it;
// so does a file rewritten, which is a new version. Bounded like the memo.
var (
	keyIndexRetryMu    sync.Mutex
	keyIndexRetries    = map[keyidx.FileIdentity]keyIndexRetry{}
	keyIndexRetryFirst = 5 * time.Minute
	keyIndexRetryMax   = 6 * time.Hour
	keyIndexNow        = time.Now
)

type keyIndexRetry struct {
	at   time.Time
	wait time.Duration
}

// holdBackKeyIndex records a failure of the moment over basePath's current
// version and returns how long until the next try.
func holdBackKeyIndex(basePath string) time.Duration {
	id, err := keyidx.StatIdentity(basePath)
	if err != nil {
		return 0
	}
	keyIndexRetryMu.Lock()
	defer keyIndexRetryMu.Unlock()
	r, known := keyIndexRetries[id]
	if !known && len(keyIndexRetries) >= noKeyIndexCap {
		clear(keyIndexRetries)
	}
	r.wait = min(max(2*r.wait, keyIndexRetryFirst), keyIndexRetryMax)
	r.at = keyIndexNow().Add(r.wait)
	keyIndexRetries[id] = r
	return r.wait
}

// keyIndexHeldBack is when the next try over basePath's current version is
// due, and whether that is still ahead.
func keyIndexHeldBack(basePath string) (time.Time, bool) {
	id, err := keyidx.StatIdentity(basePath)
	if err != nil {
		return time.Time{}, false
	}
	keyIndexRetryMu.Lock()
	defer keyIndexRetryMu.Unlock()
	r, ok := keyIndexRetries[id]
	return r.at, ok && keyIndexNow().Before(r.at)
}

func forgetKeyIndexRetry(basePath string) {
	id, err := keyidx.StatIdentity(basePath)
	if err != nil {
		return
	}
	keyIndexRetryMu.Lock()
	defer keyIndexRetryMu.Unlock()
	delete(keyIndexRetries, id)
}

// keyIndexBuild is BuildKeyIndex; a seam so a test can count the builds
// EnsureKeyIndex runs, or make one fail.
var keyIndexBuild = BuildKeyIndex

// EnsureKeyIndex makes sure the local table file at basePath has a key
// index a lookup on keyColumns can use, building one where there is none
// or the one there is not usable, and returns how long a build took (zero
// when none ran): the refresh that paid for it reports it. The MySQL
// lookup's rules (#2496, slice 4), for the PostgreSQL index:
//
//   - a usable index: nothing done;
//   - none: built (a debug line first);
//   - one that is not usable (damaged, built on other key columns, bound to
//     another version of the file): one warning with its cause and that it
//     is rebuilt now, the file removed, and built again;
//   - one that cannot be checked (the index or the file could not be read):
//     nothing touched, nothing remembered, one warning per version of the
//     file;
//   - a build that fails for what the file holds (a NULL key, a key twice):
//     not tried again until the file is rewritten or the daemon restarts,
//     and the warning says so; nor beside a file carried by copy;
//   - a build that fails for a reason of the moment (memory, disk, a read
//     that failed, an index just built that does not hold up, a stale one
//     that cannot be removed): tried again later, holdBackKeyIndex's wait,
//     and the warning says when.
//
// A temporary file a build cut off by the process's end left beside the
// file is removed first. The switch off, a file on S3 or a table with no
// key: nothing.
func EnsureKeyIndex(ctx context.Context, schema, table, basePath string, keyColumns []string, tuning duckdbutil.Tuning) time.Duration {
	if !keyIndexOn() || strings.Contains(basePath, "://") || len(keyColumns) == 0 {
		return 0
	}
	path := KeyIndexPath(basePath)
	if err := os.Remove(path + ".tmp"); err != nil && !os.IsNotExist(err) {
		warnOnce(basePath, "could not remove a PostgreSQL key index's temporary file left by a build that did not end", "path", path+".tmp", "error", err)
	}
	ix, verdict, err := openUsableKeyIndex(basePath, keyColumns)
	switch verdict {
	case keyIndexUsable:
		ix.Close()
		return 0
	case keyIndexUnchecked:
		warnOnce(basePath, "the PostgreSQL key index beside the table file cannot be checked; it is left as it is and the file's key columns are read",
			"schema", schema, "table", table, "path", path, "error", err)
		return 0
	}
	if under, memo := noKeyIndexEntry(basePath); memo {
		slog.Debug("no usable PostgreSQL key index beside the table file, and none is built for this version of the file; the file's key columns are read",
			"schema", schema, "table", table, "path", path, "tried_under", under)
		return 0
	}
	if at, later := keyIndexHeldBack(basePath); later {
		slog.Debug("no usable PostgreSQL key index beside the table file; the build that failed is tried again later; the file's key columns are read",
			"schema", schema, "table", table, "path", path, "next_try", at)
		return 0
	}
	if verdict == keyIndexAbsent {
		slog.Debug("no PostgreSQL key index beside the table file; building it now", "schema", schema, "table", table, "path", path)
	} else {
		slog.Warn("the PostgreSQL key index beside the table file is not usable; rebuilding it now", "schema", schema, "table", table, "path", path, "error", err)
		if rerr := os.Remove(path); rerr != nil && !os.IsNotExist(rerr) {
			wait := holdBackKeyIndex(basePath)
			slog.Warn(fmt.Sprintf("the PostgreSQL key index that is not usable could not be removed, so it is not rebuilt; the file's key columns are read, and the index is tried again in %s", wait),
				"schema", schema, "table", table, "path", path, "error", rerr)
			return 0
		}
	}
	start := time.Now()
	res, berr := keyIndexBuild(ctx, basePath, keyColumns, tuning)
	built := time.Since(start)
	if ctx.Err() != nil {
		// A shutdown: nothing remembered, the next update builds.
		return built
	}
	switch {
	case errors.Is(berr, errKeyIndexPermanent):
		rememberNoKeyIndex(basePath)
		slog.Warn("PostgreSQL key index not built for this version of the table file; the file's key columns are read, and the index is not tried again until the file is rewritten or the daemon restarts",
			"schema", schema, "table", table, "path", path, "error", berr)
		return built
	case berr != nil:
		wait := holdBackKeyIndex(basePath)
		slog.Warn(fmt.Sprintf("PostgreSQL key index not built; the file's key columns are read, and the build is tried again in %s", wait),
			"schema", schema, "table", table, "path", path, "error", berr)
		return built
	case res.Skipped != "":
		wait := holdBackKeyIndex(basePath)
		slog.Warn(fmt.Sprintf("PostgreSQL key index skipped; the file's key columns are read, and the build is tried again in %s", wait),
			"schema", schema, "table", table, "path", path, "reason", res.Skipped)
		return built
	}
	slog.Info("PostgreSQL key index written", "schema", schema, "table", table, "path", res.Path,
		"records", res.Records, "bytes", res.Bytes, "build_ms", res.Build.Milliseconds())
	ix, verdict, err = openUsableKeyIndex(basePath, keyColumns)
	switch verdict {
	case keyIndexUsable:
		ix.Close()
		forgetKeyIndexRetry(basePath)
	case keyIndexUnchecked:
		// Not known to be wrong: left as it is, nothing remembered.
		warnOnce(basePath, "the PostgreSQL key index just built cannot be checked; it is left as it is and the file's key columns are read",
			"schema", schema, "table", table, "path", path, "error", err)
	default:
		wait := holdBackKeyIndex(basePath)
		slog.Warn(fmt.Sprintf("the PostgreSQL key index just built is not usable; it is removed, the file's key columns are read, and the build is tried again in %s", wait),
			"schema", schema, "table", table, "path", path, "error", err)
		os.Remove(path)
	}
	return built
}

// baseColumnTypesOf is the type the engine reads each column of a table
// file as, by the column's name (baseColumnsOf's columns).
func baseColumnTypesOf(ctx context.Context, db *sql.DB, basePath string) (map[string]string, error) {
	rows, err := db.QueryContext(ctx, "SELECT column_name, column_type FROM (DESCRIBE SELECT * FROM read_parquet("+file(basePath)+", file_row_number=true"+noHive+"))")
	if err != nil {
		return nil, fmt.Errorf("read the columns of %s: %w", basePath, err)
	}
	defer rows.Close()
	types := map[string]string{}
	for rows.Next() {
		var name, ty string
		if err := rows.Scan(&name, &ty); err != nil {
			return nil, fmt.Errorf("read the columns of %s: %w", basePath, err)
		}
		types[name] = ty
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read the columns of %s: %w", basePath, err)
	}
	return types, nil
}
