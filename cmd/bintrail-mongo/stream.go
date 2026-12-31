package main

import (
	"errors"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/cliutil"
	"github.com/dbtrail/dbtrail/internal/indexer"
	"github.com/dbtrail/dbtrail/internal/mongostreamrun"
	"github.com/dbtrail/dbtrail/internal/rotation"
)

var streamCmd = &cobra.Command{
	Use:   "stream",
	Short: "Capture the changes of a MongoDB replica set (experimental)",
	Long: `EXPERIMENTAL. Reads a MongoDB change stream and stores every change in the MySQL
index, until it is stopped. Started again, it goes on from where it was: no change
is lost and none is stored twice.

What the source needs:
  - MongoDB 6.0.9 or newer, as a replica set (one member is enough)
  - an account that can read the databases captured; with more than one database,
    or none named, it has to be able to read all of them
  - the images turned on in every collection, once each:

      db.runCommand({collMod: "orders", changeStreamPreAndPostImages: {enabled: true}})

    Without them the updates and deletes of the collection are skipped, not its
    inserts. The log gives the command for each collection and 'status' reports
    capture as degraded. This command never changes a setting of the source.

How a document is stored: the database is the schema, the collection is the table,
the _id is the primary key and each top-level field is a column whose value is
JSON. Types JSON does not have are written as MongoDB Extended JSON
({"$oid": "..."}, {"$date": "..."}, {"$numberLong": "..."}, {"$numberDecimal": "..."}).

If capture is down for longer than the oplog keeps its changes, the position is
gone: the command says so and stops, and 'status' shows the loss. --reset then
starts from now.`,
	Example: `  bintrail-mongo stream \
    --source-uri "mongodb://dbtrail:secret@mongo1:27017/?replicaSet=rs0" \
    --index-dsn "dbtrail:secret@tcp(127.0.0.1:3306)/mongo_index" \
    --server-id 1 --schemas shop

  bintrail-mongo query --index-dsn "..." --schema shop --table orders --pk 65a1b2c3d4e5f60718293a4b`,
	Args: cobra.NoArgs,
	RunE: runStream,
}

var (
	cfg             mongostreamrun.Config
	schemas, tables string
	checkpoint      int
	rotateRetain    string
	rotateInterval  string
	rotateAddFuture int
)

// sourceURIEnv keeps the password out of the process list.
const sourceURIEnv = "BINTRAIL_MONGO_URI"

func init() {
	f := streamCmd.Flags()
	f.StringVar(&cfg.IndexDSN, "index-dsn", "", "DSN for the index MySQL database (required)")
	f.StringVar(&cfg.SourceURI, "source-uri", "", "MongoDB connection string (required; env "+sourceURIEnv+")")
	f.Uint32Var(&cfg.ServerID, "server-id", 0, "Identifier recorded in stream_state (required, must differ from all other sources)")
	f.StringVar(&schemas, "schemas", "", "Only capture these databases (comma-separated)")
	f.StringVar(&tables, "tables", "", "Only capture these collections (comma-separated, e.g. shop.orders)")
	f.IntVar(&cfg.BatchSize, "batch-size", 1000, indexer.BatchSizeHelp())
	f.DurationVar(&indexer.WriteTimeout, "write-timeout", indexer.DefaultWriteTimeout, "Deadline for each write to the index")
	f.IntVar(&checkpoint, "checkpoint", 5, "Longest time, in seconds, that a change waits to be stored")
	f.IntVar(&cfg.Partitions, "partitions", 48, "binlog_events partitions made when the index is created")
	f.BoolVar(&cfg.Reset, "reset", false, "Drop the saved position and start from now. The changes in between are lost, and it is recorded. Use it once: it does so on every start")
	f.StringVar(&rotateRetain, "rotate-retain", indexer.DefaultRotateRetain, "Built-in rotation: drop index partitions older than this (Nd/Nh; \"off\" disables)")
	f.StringVar(&rotateInterval, "rotate-interval", "1h", "Built-in rotation: how often to run a rotation cycle")
	f.IntVar(&rotateAddFuture, "rotate-add-future", 3, "Built-in rotation: keep at least N future hourly partitions ready")
	_ = streamCmd.MarkFlagRequired("index-dsn")
	_ = streamCmd.MarkFlagRequired("server-id")
	cli.BindCommandEnv(streamCmd)
	rootCmd.AddCommand(streamCmd)
}

func runStream(cmd *cobra.Command, args []string) error {
	// Read here and not at init: BindCommandEnv loads the env file.
	if cfg.SourceURI == "" {
		cfg.SourceURI = os.Getenv(sourceURIEnv)
	}
	if cfg.SourceURI == "" {
		return errors.New("--source-uri is required (or " + sourceURIEnv + ")")
	}
	cfg.Filters = cliutil.BuildIndexFilters(schemas, tables)
	cfg.Checkpoint = time.Duration(checkpoint) * time.Second
	rot, err := rotation.ParseSettings(rotateRetain, rotateInterval, rotateAddFuture, cmd.Flags().Changed("rotate-retain"))
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	go tel.Client().RunDaemon(ctx, cmd.Name())
	// Not before the tables exist: the first cycle runs at once.
	cfg.OnIndexReady = func() {
		rotation.StartLoop(ctx,
			func() rotation.Settings { return rot },
			func() []rotation.RotateTarget { return []rotation.RotateTarget{{DSN: cfg.IndexDSN}} })
	}
	return mongostreamrun.Run(ctx, cfg)
}
