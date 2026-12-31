package baseline

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"

	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// Names of the kept-rows files (kept.go), and from when the kept rows of a
// snapshots root are complete (#3935).
//
// A refresh leaves one small file per table it saw a DELETE of, so a table
// purged all day gets 288 a day at the default interval. CommitKeptRows
// joins small neighbours into one. A joined file is named after the first
// and the last snapshot whose rows it holds:
//
//	<first>.kept                    the rows of one refresh
//	<first>_<last>.kept             the rows of every refresh from first to last
//	<either of them>~<snapshot>.kept  the same, written again by snapshot's
//	                                run without keys that were deleted again
//
// So a name says which other files it stands for, and a reader that lists a
// folder while a file is being replaced can tell the old from the new
// (CurrentKeptFiles) instead of counting their rows twice.

// KeptJoinMark separates the first from the last snapshot in the name of a
// joined file. A snapshot's own name has no such character.
const KeptJoinMark = "_"

// KeptJoinedName is the name of the file that holds the rows of first and
// last, two file names, and of every file between them.
func KeptJoinedName(first, last string) string {
	return parseKeptName(first).first + KeptJoinMark + parseKeptName(last).last + KeptFileSuffix
}

// keptName is a kept-rows file's name in parts. The snapshots' names sort as
// their times do.
type keptName struct {
	first, last string // the snapshots it covers; equal for one refresh's file
	again       string // the snapshot whose run wrote it again, "" for none
}

func parseKeptName(name string) keptName {
	base, again, _ := strings.Cut(strings.TrimSuffix(name, KeptFileSuffix), KeptRewriteMark)
	first, last, joined := strings.Cut(base, KeptJoinMark)
	if !joined {
		last = first
	}
	return keptName{first: first, last: last, again: again}
}

// KeptFileStart is the time of the first snapshot a file's name covers.
func KeptFileStart(name string) (time.Time, bool) {
	return snapshotdir.ParseTime(parseKeptName(name).first)
}

// replaces reports whether k holds what o held: it covers o's snapshots, and
// is the wider of the two or the one written later.
func (k keptName) replaces(o keptName) bool {
	if k.first > o.first || k.last < o.last {
		return false
	}
	if k.first == o.first && k.last == o.last {
		return k.again > o.again
	}
	return true
}

// CurrentKeptFiles splits a table folder's kept-rows file names into the
// ones a reader reads and the ones another file already stands for. Both
// come back oldest first.
func CurrentKeptFiles(names []string) (current, replaced []string) {
	parsed := make([]keptName, len(names))
	for i, n := range names {
		parsed[i] = parseKeptName(n)
	}
	for i, n := range names {
		old := false
		for j := range names {
			if i != j && parsed[j].replaces(parsed[i]) {
				old = true
				break
			}
		}
		if old {
			replaced = append(replaced, n)
		} else {
			current = append(current, n)
		}
	}
	sort.Strings(current)
	sort.Strings(replaced)
	return current, replaced
}

// KeptFileNames lists a table folder's kept-rows files; a missing folder has
// none.
func KeptFileNames(tableDir string) ([]string, error) {
	entries, err := os.ReadDir(tableDir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), KeptFileSuffix) {
			out = append(out, e.Name())
		}
	}
	return out, nil
}

// KeptCoverage says between which two snapshots every DELETE was kept: From
// is where the first refresh that kept rows started, or the first one after
// a gap, and Through is the newest snapshot whose window was kept.
//
// A gap is a window nobody folded with the kept rows on (the option was off,
// the bucket could not be read, a table was read again in full from the
// source) and whose deletes the next refresh could not read from the history
// either. The rows deleted in it are missing for good, and a reader that
// asks for a moment before From has to be told so, since the answer looks
// like any other. One record for the whole root: a gap of one table counts
// for all of them.
type KeptCoverage struct {
	From, Through time.Time
	// Mark is the event mark of Through's run (MetaKeyEventMark), "" when it
	// had none: where in the history a refresh starts that reads the deletes
	// of a window that was not folded.
	Mark string
}

// KeptCoverageFileName, in KeptRoot, holds the record: the two snapshots'
// names, one per line, then the mark when there is one.
const KeptCoverageFileName = "_coverage"

// Next is the coverage once the refresh that published snapshot kept its
// rows, where newestSource is the newest snapshot one of its tables was
// folded from.
func (c KeptCoverage) Next(newestSource, snapshot time.Time, mark string) KeptCoverage {
	if c.Through.IsZero() || newestSource.After(c.Through) {
		c.From = newestSource
	}
	c.Through, c.Mark = snapshot, mark
	return c
}

func (c KeptCoverage) encode() []byte {
	out := snapshotdir.Name(c.From) + "\n" + snapshotdir.Name(c.Through) + "\n"
	if c.Mark != "" {
		out += c.Mark + "\n"
	}
	return []byte(out)
}

func parseKeptCoverage(body []byte) (KeptCoverage, error) {
	lines := strings.Split(strings.TrimSpace(string(body)), "\n")
	if len(lines) != 2 && len(lines) != 3 {
		return KeptCoverage{}, fmt.Errorf("%s: want two snapshot names, got %q", KeptCoverageFileName, body)
	}
	from, ok1 := snapshotdir.ParseTime(lines[0])
	through, ok2 := snapshotdir.ParseTime(lines[1])
	if !ok1 || !ok2 {
		return KeptCoverage{}, fmt.Errorf("%s: not two snapshot names: %q", KeptCoverageFileName, body)
	}
	c := KeptCoverage{From: from, Through: through}
	if len(lines) == 3 {
		c.Mark = lines[2]
	}
	return c, nil
}

// ReadKeptCoverage reads the record under a local snapshots root; the zero
// value when there is none, which is a root that keeps no deleted rows.
func ReadKeptCoverage(baselinesRoot string) (KeptCoverage, error) {
	body, err := os.ReadFile(filepath.Join(KeptRoot(baselinesRoot), KeptCoverageFileName))
	if errors.Is(err, fs.ErrNotExist) {
		return KeptCoverage{}, nil
	}
	if err != nil {
		return KeptCoverage{}, err
	}
	return parseKeptCoverage(body)
}

// WriteKeptCoverage writes the record, through a rename.
func WriteKeptCoverage(baselinesRoot string, c KeptCoverage) error {
	if err := os.MkdirAll(KeptRoot(baselinesRoot), 0o755); err != nil {
		return err
	}
	path := filepath.Join(KeptRoot(baselinesRoot), KeptCoverageFileName)
	if err := os.WriteFile(path+".tmp", c.encode(), 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}

// KeptFilesOf is the files a reader of one table's kept rows under a local
// root reads now, oldest first, and the names, in lower case, of the columns
// they hold between them.
func KeptFilesOf(baselinesRoot, schema, table string) (files []string, columns map[string]bool, err error) {
	dir := KeptTableDir(baselinesRoot, schema, table)
	names, err := KeptFileNames(dir)
	if err != nil {
		return nil, nil, err
	}
	removed, err := ReadKeptRemoved(dir)
	if err != nil {
		return nil, nil, err
	}
	names, _ = CurrentKeptFiles(names)
	columns = map[string]bool{}
	for _, n := range names {
		if removed[n] {
			continue
		}
		path := filepath.Join(dir, n)
		if err := addKeptColumns(path, columns); err != nil {
			return nil, nil, err
		}
		files = append(files, path)
	}
	return files, columns, nil
}

func addKeptColumns(path string, into map[string]bool) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	pf, err := parquet.OpenFile(f, info.Size(), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		return fmt.Errorf("%s: %w", filepath.Base(path), err)
	}
	for _, field := range pf.Schema().Fields() {
		into[strings.ToLower(field.Name())] = true
	}
	return nil
}
