package main

import (
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/cli"
	"github.com/dbtrail/dbtrail/internal/mongobaseline"
	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// portPasswordEnv keeps the password out of the process list.
const portPasswordEnv = "BINTRAIL_MONGO_PORT_PASSWORD"

var portCmd = &cobra.Command{
	Use:   "port",
	Short: "Serve the copy to dashboards and SQL clients that speak PostgreSQL (experimental)",
	Long: `EXPERIMENTAL. Answers PostgreSQL clients, such as psql, from the copy
that 'baseline' took and 'refresh' keeps up to date. MongoDB is not asked for
anything, and nothing can be written.

The database to connect to is the MongoDB database, any username does, and the
password is the one in ` + portPasswordEnv + `. There is no TLS: listen on this
machine only, or on a network you trust.

Each collection is a table. A field inside a nested object is a column named with
dots ("customer.city", in quotes), and each array is a table of its own with a row
for each element ("orders.items", with _pk to join it and _pos). The language is
DuckDB's SQL, close to PostgreSQL's but not the same.`,
	Example: `  export ` + portPasswordEnv + `=...
  bintrail-mongo port --baseline-dir /var/lib/dbtrail/mongo
  psql "host=127.0.0.1 port=5434 dbname=shop user=report"`,
	Args: cobra.NoArgs,
	RunE: runPort,
}

var (
	portDir, portListen string
	portConns           int
	portLimits          sqlsandbox.Limits
)

func init() {
	d := sqlsandbox.DefaultLimits()
	f := portCmd.Flags()
	f.StringVar(&portDir, "baseline-dir", "", "Folder given to 'baseline' as --output (required)")
	f.StringVar(&portListen, "listen", "127.0.0.1:5434", "Address to listen on")
	f.IntVar(&portConns, "max-connections", 100, "Most connections at once")
	f.DurationVar(&portLimits.Timeout, "timeout", d.Timeout, "Stop a statement after this long")
	f.IntVar(&portLimits.Threads, "threads", d.Threads, "CPU threads for each statement; two run at once")
	f.StringVar(&portLimits.MemoryLimit, "memory-limit", d.MemoryLimit, "Memory for each statement; past it, it uses disk")
	_ = portCmd.MarkFlagRequired("baseline-dir")
	cli.BindCommandEnv(portCmd)
	rootCmd.AddCommand(portCmd)
}

func runPort(cmd *cobra.Command, args []string) error {
	password := os.Getenv(portPasswordEnv)
	if password == "" {
		return errors.New("set the port's password in " + portPasswordEnv)
	}
	if portConns < 1 || portLimits.Threads < 1 || portLimits.Timeout <= 0 {
		return errors.New("--max-connections, --threads and --timeout must be over 0")
	}
	ctx, stop := signal.NotifyContext(cmd.Context(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	if _, err := mongobaseline.Open(ctx, portDir); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", portListen)
	if err != nil {
		return fmt.Errorf("open the port: %w", err)
	}
	slog.Info("answering PostgreSQL clients from the copy (experimental)", "listen", ln.Addr().String())
	return mongobaseline.ServePort(ctx, ln, mongobaseline.PortConfig{Dir: portDir, Password: password, MaxConns: portConns,
		Runner: sqlsandbox.New(sqlsandbox.Config{Limits: portLimits}), Limits: portLimits})
}
