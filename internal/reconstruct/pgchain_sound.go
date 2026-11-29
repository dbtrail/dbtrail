package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/pgdelta"
)

// ErrPGBadChain marks a PostgreSQL table refused because the delta beside
// its file holds a key twice, keeps a row it deletes, or spells its keys
// unlike the file, and the table cannot be written again from the changes
// since the file: it would have to be published as its file and that delta,
// as they are. A full read of the table replaces both.
var ErrPGBadChain = errors.New("the delta beside a PostgreSQL table's file holds keys wrongly")

// ErrPGChainUnverified marks a PostgreSQL table refused because the delta
// beside its file could not be checked (memory, disk, a file that would not
// read) where it would have been published as it is. Nothing is known to be
// wrong with it; the next update checks it again.
var ErrPGChainUnverified = errors.New("the delta beside a PostgreSQL table's file could not be checked")

// pgBadChainRemedy is what a refusal for a bad delta tells the operator: what
// happens on its own, and what to do now.
const pgBadChainRemedy = "If a snapshot schedule runs this server, the web console reads the source in full in place of the refused update, " +
	"at most once a day, which replaces this table's file and its delta; or take a new snapshot of the table now (`bintrail-pg baseline`)"

// pgChainRefusal is a table refused for the delta beside its file on a path
// that would publish the two as they are (pgCarryForward): why is that path,
// fault what was found, or why nothing could be. It is ErrPGBadChain or
// ErrPGChainUnverified, and unwraps to its fault, so the counts travel.
type pgChainRefusal struct {
	schema, table, why string
	fault              *pgChainKeysError
}

func (e *pgChainRefusal) Error() string {
	name := e.schema + "." + e.table
	if e.fault.err != nil {
		return fmt.Sprintf("%s: could not verify the delta beside its file: %v; the table would be published as its file and that delta as they are (%s), "+
			"so it is not published until the delta is checked, and the next update tries again", name, e.fault.err, e.why)
	}
	return fmt.Sprintf("%s: %s; the table would be published as its file and that delta as they are (%s), so it is not published. %s",
		name, e.fault.Error(), e.why, pgBadChainRemedy)
}

func (e *pgChainRefusal) Is(target error) bool {
	if e.fault.err != nil {
		return target == ErrPGChainUnverified
	}
	return target == ErrPGBadChain
}

func (e *pgChainRefusal) Unwrap() error { return e.fault }

// pgFaultDetail is fault in words for a table's report.
func pgFaultDetail(fault *pgChainKeysError) string {
	if fault.err != nil {
		return "the delta could not be checked: " + fault.err.Error()
	}
	return fault.Error()
}

// pgRelKeyColumns is the key of rel in the table's order, as the index
// writes a key; nil when rel records no key.
func pgRelKeyColumns(rel baseline.PGRelation) []string {
	inKey := make(map[string]bool, len(rel.PrimaryKey))
	for _, c := range rel.PrimaryKey {
		inKey[c] = true
	}
	var cols []string
	for _, c := range rel.Columns {
		if inKey[c.Name] {
			cols = append(cols, c.Name)
		}
	}
	return cols
}

// pgUnmarkedCheck is pgChainKeyFaults as pgChainSound calls it, a seam a
// test counts the checks of unmarked chains through.
var pgUnmarkedCheck = pgChainKeyFaults

// pgChainSound is nil when the chain beside the table file at base (dead and
// rows: its files, one entry per pair; last: its last pair's footer) can be
// taken as sound: its last pair is marked checked (pgPairMetaKeyChecked),
// this process found it sound before (pgCheckedChains), or it passes
// pgChainKeyFaults now. Otherwise the fault: counts, or why the check could
// not run (fault.err; the context's error when it was cancelled).
//
// The memory is keyed by the table and the last pair's file and write:
// another table's chain with a footer alike is checked on its own.
func pgChainSound(ctx context.Context, duck *sql.DB, key pgKeyCheck, base string, dead, rows []string, last map[string]string) *pgChainKeysError {
	if last[pgPairMetaKeyChecked] == "1" {
		return nil
	}
	memo := key.schema + "\x00" + key.table + "\x00" + last[pgdelta.MetaKeyBase] + "\x00" + last[pgdelta.MetaKeyRun]
	if _, sound := pgCheckedChains.Load(memo); sound {
		return nil
	}
	err := pgUnmarkedCheck(ctx, duck, base, dead, rows, key)
	if err == nil {
		pgCheckedChains.Store(memo, true)
		return nil
	}
	if cerr := ctx.Err(); cerr != nil {
		return &pgChainKeysError{err: cerr}
	}
	var fault *pgChainKeysError
	if errors.As(err, &fault) {
		return fault
	}
	return &pgChainKeysError{err: err}
}

// pgCarryCheck is what pgCarryForward is told of the chain beside the file it
// may copy: the table's key columns and the engine's budget to check it with,
// a fault this run already found in it (known), and why the table is being
// published as it is, for a refusal.
type pgCarryCheck struct {
	keyColumns []string
	tuning     duckdbutil.Tuning
	known      *pgChainKeysError
	why        string
}

// pgCarryChainFault is the fault of the chain of names beside the table file
// at srcPath, nil when it is sound (pgChainSound).
func pgCarryChainFault(ctx context.Context, srcPath, schema, table string, names []string, check pgCarryCheck) *pgChainKeysError {
	if check.known != nil {
		return check.known
	}
	chain, err := pgdelta.ChainOf(table, names)
	if err != nil || len(chain.Pairs) == 0 {
		if err == nil {
			err = errors.New("no pair in it")
		}
		return &pgChainKeysError{err: fmt.Errorf("read the delta beside the file: %w", err)}
	}
	duck, err := sql.Open("duckdb", "")
	if err != nil {
		return &pgChainKeysError{err: err}
	}
	defer duck.Close()
	applyDuckDBTuning(ctx, duck, check.tuning)
	dir := filepath.Dir(srcPath)
	var dead, rows []string
	for _, p := range chain.Pairs {
		dead, rows = append(dead, filepath.Join(dir, p.Dead)), append(rows, filepath.Join(dir, p.New))
	}
	last, err := pgdelta.Footer(ctx, duck, rows[len(rows)-1])
	if err != nil {
		return &pgChainKeysError{err: err}
	}
	return pgChainSound(ctx, duck, pgKeyCheck{schema, table, check.keyColumns}, srcPath, dead, rows, last)
}
