package main

import (
	"errors"
	"fmt"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/mongobaseline"
	"github.com/dbtrail/dbtrail/internal/mongocapture"
)

var baselineCmd = &cobra.Command{
	Use:   "baseline",
	Short: "Copy the captured collections to Parquet files, once (experimental)",
	Long: `EXPERIMENTAL. Reads every collection that 'stream' captures and writes each one as
a Parquet file with typed columns. Start 'stream' first and leave it running: the
copy is of no single instant, and it is the changes made while it was read that
complete it. Then 'refresh' applies them and 'sql' runs reports on the copy.

The columns come from 5,000 documents of each collection taken at random. What has
no column, because it is rare or of another type, is in the column _rest as JSON.
No value is dropped. _pk is the key the index knows the document by.

It reads in _id order, --parallelism ranges at a time, and goes on where it was if
the connection breaks. A run that is stopped leaves its folder marked _INCOMPLETE;
delete it and start again.

Output: <output>/<timestamp>/<database>/<collection>.parquet`,
	Example: `  bintrail-mongo baseline \
    --source-uri "mongodb://dbtrail:secret@mongo1:27017/?replicaSet=rs0" \
    --index-dsn "dbtrail:secret@tcp(127.0.0.1:3306)/mongo_index" \
    --output /var/lib/dbtrail/mongo`,
	Args: cobra.NoArgs,
	RunE: runBaseline,
}

var baselineCfg mongobaseline.Config

func init() {
	f := baselineCmd.Flags()
	f.StringVar(&baselineCfg.IndexDSN, "index-dsn", "", "DSN for the index MySQL database (required)")
	f.StringVar(&baselineCfg.SourceURI, "source-uri", "", "MongoDB connection string (required; env "+sourceURIEnv+")")
	cli.AddOutputFlag(baselineCmd, &baselineCfg.OutputDir, "", "Folder for the copies (required)")
	f.IntVar(&baselineCfg.Parallelism, "parallelism", 4, "How many ranges to read from MongoDB at once")
	_ = baselineCmd.MarkFlagRequired("index-dsn")
	_ = baselineCmd.MarkFlagRequired(cli.OutputFlag)
	cli.BindCommandEnv(baselineCmd)
	rootCmd.AddCommand(baselineCmd)
}

func runBaseline(cmd *cobra.Command, args []string) error {
	if baselineCfg.SourceURI == "" { // read here, as in runStream
		baselineCfg.SourceURI = os.Getenv(sourceURIEnv)
	}
	if baselineCfg.SourceURI == "" {
		return errors.New("--source-uri is required (or " + sourceURIEnv + ")")
	}
	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// Most of the memory is the columns being encoded, which stays: collecting
	// sooner took a third less memory and the same time.
	if os.Getenv("GOGC") == "" {
		debug.SetGCPercent(50)
	}
	stats, err := mongobaseline.Run(ctx, baselineCfg)
	if err != nil {
		return err
	}
	out := cmd.OutOrStdout()
	fmt.Fprintf(out, "Copied %d documents of %d collections to %s\n", stats.Documents, stats.Collections, stats.Dir)
	for _, l := range stats.LeftOut {
		fmt.Fprintf(out, "Left out: %s\n", l)
	}
	if !stats.Captured {
		fmt.Fprintf(out, "It is complete once capture passes %s ('status' shows where it is)\n", mongocapture.PositionText(stats.Complete))
	}
	return nil
}
