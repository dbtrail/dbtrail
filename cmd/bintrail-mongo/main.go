// Command bintrail-mongo captures a MongoDB change stream into the same MySQL
// index the other sources use.
//
// EXPERIMENTAL (#3940). A binary of its own, as bintrail-pg is, so the others do
// not link the MongoDB driver (cliapp/mongofree_test.go). It has the read
// commands that work on a MongoDB index: status and query.
package main

import (
	"encoding/json"
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
	"github.com/dbtrail/dbtrail/internal/telemetry"
)

var (
	logLevel  string
	logFormat string
	tel       cli.TelemetryHook
)

// Set with -ldflags, under the names the other binaries use.
var (
	Version   = "dev"
	CommitSHA = "none"
	BuildDate = "unknown"
)

var rootCmd = &cobra.Command{
	Use:   "bintrail-mongo",
	Short: "Record every change of a MongoDB database (experimental)",
	Long: `EXPERIMENTAL: what this stores and how it is used can change from one version to
the next, with no way to convert what an earlier one stored. Do not rely on it to
recover data.

bintrail-mongo reads a MongoDB change stream and stores each change, with the
document before and after it, in a MySQL index. 'query' reads them back, 'recover'
writes the mongosh script that undoes them and 'status' says how capture is doing.

'baseline' copies the collections once to Parquet files, 'refresh' brings the copy
up to date with the captured changes, 'sql' runs reports on it and 'port' serves it
to PostgreSQL clients.`,
	PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
		observe.Setup(os.Stderr, logFormat, logLevel)
		tel.Start(cmd)
		return nil
	},
	SilenceErrors: true, // main prints them
	SilenceUsage:  true,
}

func init() {
	rootCmd.Version = fmt.Sprintf("%s (commit %s, built %s)", Version, CommitSHA, BuildDate)
	rootCmd.PersistentFlags().StringVar(&logLevel, "log-level", "info", "Log level: debug, info, warn, error")
	rootCmd.PersistentFlags().StringVar(&logFormat, "log-format", "text", "Log format: text or json")
	rootCmd.PersistentFlags().String("telemetry", "", "Usage telemetry: on or off (overrides BINTRAIL_TELEMETRY; DO_NOT_TRACK=1 overrides everything)")
	cli.AddHistoryCommands(rootCmd)
	cli.AddMaintenanceCommands(rootCmd)
	cli.AddTelemetryCommand(rootCmd)
	telemetry.SetVersion(Version)
	cli.SetBuildVersion(Version)
}

func main() {
	// Started by 'sql' to run its statement in a process of its own.
	if sqlsandbox.IsWorkerInvocation(os.Args) {
		observe.Setup(os.Stderr, "text", "warn")
		os.Exit(sqlsandbox.WorkerMain(os.Stdin, os.Stdout, os.Stderr))
	}
	cli.HideAccessProfileHelp(rootCmd)
	err := tel.Execute(rootCmd)
	if err == nil {
		return
	}
	if !wantsJSON(rootCmd) || json.NewEncoder(os.Stderr).Encode(map[string]string{"error": err.Error()}) != nil {
		fmt.Fprintln(os.Stderr, err)
	}
	os.Exit(1)
}

// wantsJSON reports whether the command was asked for JSON with --format.
func wantsJSON(root *cobra.Command) bool {
	cmd, _, _ := root.Find(os.Args[1:])
	if cmd == nil {
		return false
	}
	f := cmd.Flags().Lookup("format")
	return f != nil && f.Value.String() == "json"
}
