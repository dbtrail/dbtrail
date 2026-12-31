package baseline

import (
	"fmt"
	"path/filepath"
	"strings"
)

// Kept rows (#3935) are the rows a DELETE removed from a table, written by a
// `baseline refresh` run that was asked to keep them. They live beside the
// snapshots, not inside one:
//
//	<baselines>/_kept/<schema>/<table>/<snapshot>.kept
//
// one file per refresh that saw a DELETE of the table, named after the
// snapshot that refresh published, until small ones are joined
// (keptfiles.go). The folder's name does not parse as a
// snapshot's, so no snapshot listing, prune or upload of a snapshot sees it,
// and a table read again in full from the source leaves it as it is: the
// source no longer has these rows, so this is the only place they are.
//
// # Why the files do not end in .parquet
//
// They ARE Parquet files. As with a table delta, the suffix keeps every
// reader that globs for a table's file from picking one up.
//
// A file's columns are the table's own, as the refresh that wrote it knew
// them, followed by three technical ones: KeptPKColumn, the row's key as the
// index stores it (pk_values); KeptDeletedAtColumn, the time of the DELETE
// in seconds since the epoch (the statement's own time; a number, so that no
// reader's time zone moves it); and KeptSeqColumn, the order the refresh met
// the row in.
//
// KeptPKFileName, in the table's folder, lists the table's primary key
// columns, one per line, as the last refresh that kept a row knew them: the
// table's own file has no key column, so a reader that leaves out a kept row
// whose key is alive again compares these.
//
// The store holds ONE row per key. A key deleted, inserted again and deleted
// again is written once more, and the file that held the earlier row is
// written again without it (CommitKeptRows in internal/reconstruct), so a
// reader never has to pick the newest of several.
const (
	KeptDirName         = "_kept"
	KeptStagingDirName  = ".staging"
	KeptFillingDirName  = ".filling" // older rows being read from the history
	KeptFileSuffix      = ".kept"
	KeptPKColumn        = TableDeltaPKColumn
	KeptDeletedAtColumn = "bintrail_deleted_at"
	KeptSeqColumn       = "bintrail_seq"
	KeptPKFileName      = "_pk"
	KeptPKFileSuffix    = ".pk"
)

// KeptReservedColumns are the column names a kept-rows file needs for itself.
var KeptReservedColumns = []string{KeptPKColumn, KeptDeletedAtColumn, KeptSeqColumn, "filename"}

// KeptColumns is a kept-rows file's schema: the table's columns followed by
// the three technical ones. A table with a column under a reserved name is
// refused.
func KeptColumns(cols []Column) ([]Column, error) {
	for _, c := range cols {
		for _, reserved := range KeptReservedColumns {
			if strings.EqualFold(c.Name, reserved) {
				return nil, fmt.Errorf("the table has a column named %s, which the kept rows reserve", c.Name)
			}
		}
	}
	tech, err := ParseSchemaText("CREATE TABLE `kept` (\n  `" + KeptPKColumn + "` varchar(512) NOT NULL,\n  `" +
		KeptDeletedAtColumn + "` bigint NOT NULL,\n  `" + KeptSeqColumn + "` bigint NOT NULL\n);")
	if err != nil {
		return nil, fmt.Errorf("internal: kept rows technical columns: %w", err)
	}
	out := make([]Column, 0, len(cols)+len(tech))
	out = append(out, cols...)
	return append(out, tech...), nil
}

// KeptRewriteMark separates, in the name of a kept-rows file that was
// written again without some keys, the name it had from the snapshot whose
// run wrote it again: <first snapshot>~<that snapshot>.kept. A file keeps
// its name for as long as it exists, which is what lets a folder and a
// bucket be compared by name (keptsync.go).
const KeptRewriteMark = "~"

// KeptRewrittenName is the name of file name once snapshot's run wrote it
// again.
func KeptRewrittenName(name, snapshot string) string {
	base := strings.TrimSuffix(name, KeptFileSuffix)
	if i := strings.Index(base, KeptRewriteMark); i >= 0 {
		base = base[:i]
	}
	return base + KeptRewriteMark + snapshot + KeptFileSuffix
}

// KeptRoot is the folder under a baselines root that holds every table's kept
// rows.
func KeptRoot(baselinesRoot string) string { return filepath.Join(baselinesRoot, KeptDirName) }

// KeptTableDir is the folder that holds one table's kept rows.
func KeptTableDir(baselinesRoot, schema, table string) string {
	return filepath.Join(KeptRoot(baselinesRoot), schema, table)
}

// KeptStagingDir is where a refresh writes its kept rows until its snapshot
// is complete: <baselines>/_kept/.staging/<snapshot>/<schema>/<table>.kept.
func KeptStagingDir(baselinesRoot, snapshot string) string {
	return filepath.Join(KeptRoot(baselinesRoot), KeptStagingDirName, snapshot)
}

// KeptGlob is the pattern that names every kept-rows file of one table.
func KeptGlob(baselinesRoot, schema, table string) string {
	if strings.HasPrefix(baselinesRoot, "s3://") {
		return strings.TrimSuffix(baselinesRoot, "/") + "/" + KeptDirName + "/" + schema + "/" + table + "/*" + KeptFileSuffix
	}
	return filepath.Join(KeptTableDir(baselinesRoot, schema, table), "*"+KeptFileSuffix)
}
