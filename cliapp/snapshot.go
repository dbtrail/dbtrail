package cliapp

import (
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/byos"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/metadata"
	"github.com/dbtrail/dbtrail/internal/serverid"
	"github.com/dbtrail/dbtrail/internal/status"
)

var snapshotCmd = &cobra.Command{
	Use:   "snapshot",
	Short: "Take a schema snapshot from the source MySQL server",
	Long: `Reads column metadata from information_schema on the source server and stores
it in the index database. The snapshot is used by the index command to map
binlog column ordinals to column names and to compute pk_values.

Must be run before 'bintrail index', or index will run it automatically if no
snapshot exists.

A table without a primary key, or not on InnoDB, cannot be captured. The
snapshot leaves it out, records it, names it with the statement that fixes it,
and keeps every other table. Once the table has a primary key on InnoDB, run
this command again and the table is in the new snapshot (a running stream does
that by itself when it reads the ALTER TABLE). The command refuses, and writes
nothing, only when no table in scope can be captured.`,
	RunE: runSnapshot,
}

var (
	snapshotSourceDSN string
	snapshotIndexDSN  string
	snapshotSchemas   string
	snapshotFormat    string
)

func init() {
	snapshotCmd.Flags().StringVar(&snapshotSourceDSN, "source-dsn", "", "DSN for the source MySQL server (required)")
	snapshotCmd.Flags().StringVar(&snapshotIndexDSN, "index-dsn", "", "DSN for the index MySQL database (required)")
	snapshotCmd.Flags().StringVar(&snapshotSchemas, "schemas", "", "Comma-separated schemas to snapshot (default: all user schemas)")
	snapshotCmd.Flags().StringVar(&snapshotFormat, "format", "text", "Output format: text or json")
	_ = snapshotCmd.MarkFlagRequired("source-dsn")
	_ = snapshotCmd.MarkFlagRequired("index-dsn")
	bindCommandEnv(snapshotCmd)

	rootCmd.AddCommand(snapshotCmd)
}

func runSnapshot(cmd *cobra.Command, args []string) error {
	if !cliutil.IsValidOutputFormat(snapshotFormat) {
		return fmt.Errorf("invalid --format %q; must be text or json", snapshotFormat)
	}
	schemas := cliutil.ParseSchemaList(snapshotSchemas)

	sourceDB, err := config.Connect(snapshotSourceDSN)
	if err != nil {
		return fmt.Errorf("failed to connect to source MySQL: %w", err)
	}
	defer sourceDB.Close()

	indexDB, err := config.Connect(snapshotIndexDSN)
	if err != nil {
		return fmt.Errorf("failed to connect to index database: %w", err)
	}
	defer indexDB.Close()

	// Resolve server identity before doing any index work.
	bintrailID, err := byos.ResolveServerIdentity(cmd.Context(), sourceDB, indexDB, snapshotSourceDSN)
	if err != nil {
		if errors.Is(err, serverid.ErrConflict) {
			return fmt.Errorf("cannot snapshot: %w", err)
		}
		slog.Warn("server identity resolution failed; proceeding without bintrail_id", "error", err)
	} else {
		slog.Info("server identity resolved", "bintrail_id", bintrailID)
	}

	if snapshotFormat != "json" {
		if len(schemas) > 0 {
			fmt.Printf("Snapshotting schemas: %s\n", strings.Join(schemas, ", "))
		} else {
			fmt.Println("Snapshotting all user schemas...")
		}
	}

	stats, err := metadata.TakeCaptureSnapshot(sourceDB, indexDB, schemas)
	if err != nil {
		return err
	}
	if len(stats.Excluded) > 0 {
		slog.Warn(metadata.ExcludedTablesWarning,
			"excluded_tables", metadata.DescribeExcluded(stats.Excluded), "snapshot_id", stats.SnapshotID)
	}

	if snapshotFormat == "json" {
		return cliutil.OutputJSON(snapshotJSON(stats))
	}
	writeSnapshotText(os.Stdout, stats)
	return nil
}

// snapshotExcludedJSON is one table the snapshot left out, in --format json.
type snapshotExcludedJSON struct {
	Schema string `json:"schema"`
	Table  string `json:"table"`
	Reason string `json:"reason"`
	// Fix is the statement that makes the table capturable; empty when none
	// could be written (see status.UncapturedTable.FixSQL).
	Fix string `json:"fix,omitempty"`
}

type snapshotJSONOut struct {
	SnapshotID    int `json:"snapshot_id"`
	Tables        int `json:"tables"`
	Columns       int `json:"columns"`
	FKConstraints int `json:"fk_constraints"`
	// ExcludedTables is always present, [] when nothing was left out, so a
	// script reading it never mistakes a missing key for "none" (#3369).
	ExcludedTables []snapshotExcludedJSON `json:"excluded_tables"`
}

func snapshotJSON(stats metadata.SnapshotStats) snapshotJSONOut {
	out := snapshotJSONOut{
		SnapshotID:     stats.SnapshotID,
		Tables:         stats.TableCount,
		Columns:        stats.ColumnCount,
		FKConstraints:  stats.FKCount,
		ExcludedTables: []snapshotExcludedJSON{},
	}
	for _, e := range stats.Excluded {
		out.ExcludedTables = append(out.ExcludedTables, snapshotExcludedJSON{
			Schema: e.Schema, Table: e.Table, Reason: e.Reason, Fix: excludedFix(e),
		})
	}
	return out
}

// excludedFix is the statement the status report and doctor print for the
// same table, from the same code.
func excludedFix(e metadata.ExcludedTable) string {
	return status.UncapturedTable{Schema: e.Schema, Table: e.Table, Reason: e.Reason, PKColumn: e.PKColumn}.FixSQL()
}

// writeSnapshotText is the text report: the counts, then every table left out
// with why and the statement that fixes it, then how a fixed table gets in.
func writeSnapshotText(w io.Writer, stats metadata.SnapshotStats) {
	fmt.Fprintf(w, "Snapshot complete.\n")
	fmt.Fprintf(w, "  snapshot_id      : %d\n", stats.SnapshotID)
	fmt.Fprintf(w, "  tables           : %d\n", stats.TableCount)
	fmt.Fprintf(w, "  columns          : %d\n", stats.ColumnCount)
	fmt.Fprintf(w, "  fk constraints   : %d\n", stats.FKCount)
	if len(stats.Excluded) == 0 {
		return
	}
	fmt.Fprintf(w, "\nLeft out: %d table(s). Their changes are NOT captured; every other table is.\n", len(stats.Excluded))
	for _, e := range stats.Excluded {
		fmt.Fprintf(w, "  %s.%s: %s\n", e.Schema, e.Table, e.Reason)
		if fix := excludedFix(e); fix != "" {
			fmt.Fprintf(w, "    fix: %s\n", fix)
		} else {
			fmt.Fprintf(w, "    fix: give it a primary key by hand\n")
		}
	}
	fmt.Fprintln(w, "\nOnce a table has a primary key on InnoDB, run `bintrail snapshot` again and")
	fmt.Fprintln(w, "it is captured from its next change. A running stream does this by itself")
	fmt.Fprintln(w, "when it reads the ALTER TABLE. Changes made before then are not kept.")
}
