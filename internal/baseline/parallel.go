package baseline

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"

	"github.com/parquet-go/parquet-go"

	"github.com/dbtrail/dbtrail/internal/consistency"
)

// One table's SQL dump is converted on several CPUs (#3852).
//
// The table's goroutine reads its data files in order and cuts them into
// blocks of whole statements. The run's parsePool parses a block per worker,
// converts its values and hashes its rows. The table's goroutine takes the
// blocks back in the order they were cut and writes their rows, so the file
// holds the rows in the order a serial conversion writes them, and the
// Parquet writer still has one caller.
//
// The pool belongs to the run, not to a table: Run converts as many tables
// at once as the host has CPUs, and the tables share the pool's workers and
// its bound on the blocks held in memory.

// sqlBlockBytes is the dump text one block holds, about. A block ends before
// the next statement, so one statement larger than this is one block.
const sqlBlockBytes = 1 << 20

// sqlBlock is a run of whole statements of one data file.
type sqlBlock struct {
	seq          int
	path         string
	firstLine    int // line number of the block's first line, from 1
	text         string
	storedLatin1 bool
}

type sqlBlockResult struct {
	seq    int
	rows   []parquet.Row
	hasher *consistency.Hasher
	err    error
}

// startsStatement reports whether a line opens an INSERT or REPLACE, the test
// readSQLLine applies to a line outside a statement. A line inside one is a
// tuple, which starts with '(' or ',', so a block cut before such a line is
// cut between statements; parseSQLBlock still checks that it was.
func startsStatement(line string) bool {
	t := strings.TrimLeft(line, " \t\r\n")
	return hasPrefixFold(t, "INSERT") || hasPrefixFold(t, "REPLACE")
}

// readSQLBlocks cuts a data file into blocks of whole statements and gives
// each to fn, in order.
func readSQLBlocks(path string, blockBytes int, fn func(firstLine int, text string) error) error {
	f, err := os.Open(path)
	if err != nil {
		return fmt.Errorf("open sql file %s: %w", path, err)
	}
	defer f.Close()
	reader := bufio.NewReaderSize(f, 1<<20)
	var b strings.Builder
	lineNum, firstLine, startOfLine := 0, 1, true
	for {
		line, readErr := reader.ReadSlice('\n')
		if len(line) > 0 {
			// A line longer than the reader's buffer comes in pieces
			// (bufio.ErrBufferFull); only its first piece starts a line.
			if startOfLine {
				lineNum++
				if b.Len() >= blockBytes && startsStatement(string(line[:min(len(line), 32)])) {
					if err := fn(firstLine, b.String()); err != nil {
						return err
					}
					b.Reset()
					firstLine = lineNum
				}
			}
			startOfLine = line[len(line)-1] == '\n'
			b.Write(line)
		}
		if readErr != nil && !errors.Is(readErr, bufio.ErrBufferFull) {
			if errors.Is(readErr, io.EOF) {
				break
			}
			return fmt.Errorf("%s: reading line %d: %w", path, lineNum+1, readErr)
		}
	}
	if b.Len() > 0 {
		return fn(firstLine, b.String())
	}
	return nil
}

// parseSQLBlock feeds fn the rows of a block, as ReadSQLFile does a file's.
func parseSQLBlock(path string, firstLine int, text string, fn func(values []string, nulls []bool) error) error {
	inStatement := false
	lineNum := firstLine - 1
	for len(text) > 0 {
		line := text
		if i := strings.IndexByte(text, '\n'); i >= 0 {
			line, text = text[:i+1], text[i+1:]
		} else {
			text = ""
		}
		lineNum++
		if err := readSQLLine(path, lineNum, line, &inStatement, fn); err != nil {
			return err
		}
	}
	if inStatement {
		return fmt.Errorf("%s: unterminated INSERT statement (missing ';') — dump file may be truncated", path)
	}
	return nil
}

// parsePool is a run's workers for sqlBlocks and its bound on the blocks cut
// and not yet written, over every table of the run.
type parsePool struct {
	jobs   chan func()
	tokens chan struct{}
	wg     sync.WaitGroup
	// blockBytes is sqlBlockBytes; a test cuts smaller blocks.
	blockBytes int
	// gate, when set, bounds how many workers parse at once (#3822).
	gate *slotGate
}

// slotGate bounds how many jobs run at once, with a bound that can change.
type slotGate struct {
	mu    sync.Mutex
	cv    *sync.Cond
	busy  int
	limit int
}

func newSlotGate(limit int) *slotGate {
	g := &slotGate{limit: limit}
	g.cv = sync.NewCond(&g.mu)
	return g
}

func (g *slotGate) take() {
	g.mu.Lock()
	for g.busy >= g.limit {
		g.cv.Wait()
	}
	g.busy++
	g.mu.Unlock()
}

// tryTake takes a place if one is free, and never waits.
func (g *slotGate) tryTake() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.busy >= g.limit {
		return false
	}
	g.busy++
	return true
}

func (g *slotGate) free() {
	g.mu.Lock()
	g.busy--
	g.mu.Unlock()
	g.cv.Signal()
}

func (g *slotGate) setLimit(n int) {
	g.mu.Lock()
	g.limit = n
	g.mu.Unlock()
	g.cv.Broadcast()
}

// parseBlocksHeldPerWorker bounds the blocks a pool holds: cut, being parsed
// or parsed and waiting for the block before them to be written. A parsed
// block of sqlBlockBytes of text holds several times that in memory (a
// 24-byte cell per value, and the values).
const parseBlocksHeldPerWorker = 2

// newParsePool starts workers goroutines; close ends them.
func newParsePool(workers int) *parsePool {
	p := &parsePool{jobs: make(chan func()), tokens: make(chan struct{}, parseBlocksHeldPerWorker*workers), blockBytes: sqlBlockBytes}
	for range workers {
		p.wg.Add(1)
		go func() {
			defer p.wg.Done()
			for job := range p.jobs {
				if p.gate != nil {
					p.gate.take()
				}
				job()
				if p.gate != nil {
					p.gate.free()
				}
			}
		}()
	}
	return p
}

func (p *parsePool) close() {
	close(p.jobs)
	p.wg.Wait()
}

// convertSQLTableParallel is processTable's row pass for a "sql" dump, with
// the blocks parsed on pool. It returns the rows written.
//
// A block holds one of the pool's tokens from the moment it is cut until it
// is written or dropped. A table's blocks are cut in order, so the block its
// writer waits for always holds a token and is on its way: tables that wait
// for tokens cannot wait on each other.
func convertSQLTableParallel(ctx context.Context, tf TableFiles, cols []Column, isLatin1 []bool, tc *textCheck, w *Writer, hasher *consistency.Hasher, pool *parsePool) (int64, error) {
	i := 0
	next := func() (string, bool) {
		if i >= len(tf.DataFiles) {
			return "", false
		}
		i++
		return tf.DataFiles[i-1], true
	}
	return convertSQLFilesParallel(ctx, tf, next, nil, cols, isLatin1, tc, w, hasher, pool)
}

// convertSQLFilesParallel is convertSQLTableParallel over data files that
// next hands out one at a time, false when there are no more; next may
// block (an early conversion waits there for mydumper's next file, #3822).
// cut, when set, is told each file once all of it is cut into blocks.
func convertSQLFilesParallel(ctx context.Context, tf TableFiles, nextFile func() (string, bool), cut func(file string), cols []Column, isLatin1 []bool, tc *textCheck, w *Writer, hasher *consistency.Hasher, pool *parsePool) (int64, error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// As many as the tokens there are, so a worker never waits on a table.
	results := make(chan sqlBlockResult, cap(pool.tokens))

	var tcMu sync.Mutex
	parse := func(b sqlBlock) sqlBlockResult {
		res := sqlBlockResult{seq: b.seq, hasher: consistency.NewHasher()}
		if err := ctx.Err(); err != nil {
			res.err = err
			return res
		}
		var local *textCheck
		if tc != nil {
			c := *tc
			c.file, c.warned, c.mu, c.shared = b.path, make([]bool, len(tc.warned)), &tcMu, tc
			local = &c
		}
		rows := 0
		err := parseSQLBlock(b.path, b.firstLine, b.text, func(values []string, nulls []bool) error {
			if rows++; rows%1024 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			// See processTable's rowFn: the same check, for the same reason.
			if len(values) != len(cols) {
				return fmt.Errorf("row has %d values but schema %s has %d columns "+
					"(generated columns are excluded from both) — dump/schema mismatch for %s.%s",
					len(values), tf.SchemaFile, len(cols), tf.Database, tf.Table)
			}
			written, stored := values, values
			if isLatin1 != nil {
				if b.storedLatin1 {
					written = decodeLatin1Row(values, nulls, isLatin1)
				} else {
					stored = storedLatin1Row(values, nulls, isLatin1)
				}
			}
			local.row(written, nulls)
			row, err := w.convertRow(written, nulls)
			if err != nil {
				return err
			}
			res.rows = append(res.rows, row)
			res.hasher.AddStrings(stored, nulls)
			return nil
		})
		if err != nil {
			res.rows = nil
			res.err = fmt.Errorf("read sql file %s: %w", b.path, err)
		}
		return res
	}

	// The reader: cuts every file and hands each block to the pool. Every
	// block handed over comes back on results, parsed or not.
	var readErr error
	go func() {
		defer close(results)
		var inFlight sync.WaitGroup
		defer inFlight.Wait()
		seq := 0
		for {
			dataFile, ok := nextFile()
			if !ok || ctx.Err() != nil {
				return
			}
			stored := true
			if isLatin1 != nil {
				var err error
				if stored, err = fileHoldsStoredLatin1(ctx, dataFile, tf.Format, isLatin1); err != nil {
					if ctx.Err() == nil {
						readErr = err
						cancel()
					}
					return
				}
			}
			err := readSQLBlocks(dataFile, pool.blockBytes, func(firstLine int, text string) error {
				select {
				case pool.tokens <- struct{}{}:
				case <-ctx.Done():
					return ctx.Err()
				}
				b := sqlBlock{seq: seq, path: dataFile, firstLine: firstLine, text: text, storedLatin1: stored}
				inFlight.Add(1)
				job := func() {
					defer inFlight.Done()
					results <- parse(b)
				}
				select {
				case pool.jobs <- job:
				case <-ctx.Done():
					inFlight.Done()
					<-pool.tokens
					return ctx.Err()
				}
				seq++
				return nil
			})
			if err != nil {
				if ctx.Err() == nil {
					readErr = fmt.Errorf("read sql file %s: %w", dataFile, err)
					cancel()
				}
				return
			}
			if cut != nil {
				cut(dataFile)
			}
		}
	}()

	// The writer: blocks in the order they were cut. After a failure it only
	// drains, so the reader and the workers end and every token goes back.
	var rowCount int64
	var firstErr error
	pending := map[int]sqlBlockResult{}
	next := 0
	for res := range results {
		pending[res.seq] = res
		for {
			r, ok := pending[next]
			if !ok {
				break
			}
			delete(pending, next)
			next++
			if firstErr == nil && r.err != nil {
				firstErr = r.err
				cancel()
			}
			if firstErr == nil {
				if err := w.writeConverted(r.rows); err != nil {
					firstErr = err
					cancel()
				} else {
					hasher.Merge(r.hasher)
					rowCount += int64(len(r.rows))
				}
			}
			<-pool.tokens
		}
	}
	// results is closed: the reader is done, and readErr is safe to read.
	// The reader sets it only while nothing else has failed, so when it is
	// set it is the cause, and the blocks that were dropped for it are not.
	if readErr != nil {
		return rowCount, readErr
	}
	if firstErr != nil {
		return rowCount, firstErr
	}
	return rowCount, ctx.Err()
}
