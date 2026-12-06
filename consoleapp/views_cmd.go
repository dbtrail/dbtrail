package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	neturl "net/url"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/console"
)

// `views`: the DuckDB views file of a server, the one the web interface's
// "Download views.sql" button saves, written to standard output. Like
// `snapshot` and `port`, it asks the running daemon (ctl.go), over the same
// route the button uses, so the two files are the same file.

var (
	viewsIncludeEvents bool
	viewsPortable      bool

	// viewsAnswerLimit bounds the file read from the daemon. A file larger
	// than it is refused whole, never written cut short: a views file that
	// ends mid-statement fails in DuckDB far from here.
	viewsAnswerLimit int64 = 256 << 20
)

// viewsOptions are the web interface's two boxes, as flags. Both off is the
// button's default, and the route's.
type viewsOptions struct {
	// IncludeEvents: "Include the change log" (include_events=1).
	IncludeEvents bool
	// Portable: "Works on another machine" (portable_baseline=1).
	Portable bool
}

func init() {
	viewsCmd := &cobra.Command{
		Use:   "views [server]",
		Short: "Write a server's DuckDB views file (views.sql) to standard output",
		Long: `Writes the DuckDB views file of a server to standard output: the file the
web interface's "Download views.sql" button saves, byte for byte, with the
same choices as flags.

  bintrail-console views shop > views.sql
  duckdb -c ".read views.sql" -c "SELECT count(*) FROM shop.orders"

With one server the name can be left out. The file has one view per table of
the server's newest snapshot, and no credentials. --include-events adds the
view over every recorded change ("Include the change log"), which takes
longer to open the further back the archive goes. --portable is "Works on
another machine": for a server that keeps its snapshots both in a folder on
DBTrail's machine and in S3, the views read them from S3.

DuckDB runs the file, on your machine; DBTrail runs nothing.`,
		Args: cobra.MaximumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			name := ""
			if len(args) == 1 {
				name = args[0]
			}
			opts := viewsOptions{IncludeEvents: viewsIncludeEvents, Portable: viewsPortable}
			// os.Stdout as it is, never cmdOut(): that one rewrites
			// "bintrail-console <verb>" to the name this process was
			// started as, and the file must be the route's, byte for byte.
			return runViews(cmd.Context(), c, name, opts, os.Stdout, progWriter{os.Stderr})
		},
	}
	viewsCmd.Flags().BoolVar(&viewsIncludeEvents, "include-events", false, `Add the events view over every recorded change ("Include the change log" in the web interface). It opens one Parquet footer per archived file before it returns a row, so the file takes longer to open the further back the archive goes`)
	viewsCmd.Flags().BoolVar(&viewsPortable, "portable", false, `"Works on another machine": read the snapshots from the server's S3 location instead of its folder on DBTrail's machine. Only for a server that keeps them in both`)
	addCtlFlags(viewsCmd, &srvURL, &srvAccessFile)
	rootCmd.AddCommand(viewsCmd)
}

// viewsQuery is the route's query for opts: what the button sends for the
// same boxes, and nothing when both are off.
func viewsQuery(opts viewsOptions) string {
	q := neturl.Values{}
	if opts.IncludeEvents {
		q.Set("include_events", "1")
	}
	if opts.Portable {
		q.Set("portable_baseline", "1")
	}
	if len(q) == 0 {
		return ""
	}
	return "?" + q.Encode()
}

// runViews writes the views file of the server named (or of the only one)
// to out, and a line about it to note. On any failure nothing is written to
// out: the file is written only once all of it was read.
func runViews(ctx context.Context, c *ctlClient, name string, opts viewsOptions, out, note io.Writer) error {
	s, err := viewsServer(ctx, c, name)
	if err != nil {
		return err
	}
	hdr := http.Header{}
	hdr.Set(console.ServerHeader, s.ID)
	data, got, err := c.send(ctx, http.MethodGet, "/api/views.sql"+viewsQuery(opts), nil, hdr, viewsAnswerLimit)
	if err != nil {
		return viewsError(err, s, opts)
	}
	// The route answers text/plain. Anything else is not a views file (a
	// page of a proxy in front of DBTrail, say), and written to a .sql file
	// it would fail only when DuckDB reads it.
	if ct := got.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		return fmt.Errorf("%s answered %q instead of a views file. Is that address DBTrail's?", c.base, ct)
	}
	if len(data) == 0 {
		return fmt.Errorf("DBTrail answered an empty views file for %q; its log may say why", s.Name)
	}
	if _, err := out.Write(data); err != nil {
		return fmt.Errorf("writing the views file: %w", err)
	}
	fmt.Fprintf(note, "The DuckDB views of %q. In DuckDB:  .read views.sql  (the file you saved them to)\n", s.Name)
	return nil
}

// viewsServer is the server named, or with no name the only one there is.
// The route answers for the daemon's default server when it is not told
// one, which may not be the one meant: with several, a name is asked for.
func viewsServer(ctx context.Context, c *ctlClient, name string) (ctlServer, error) {
	if name != "" {
		return serverByName(ctx, c, name)
	}
	servers, err := listServers(ctx, c)
	if err != nil {
		return ctlServer{}, err
	}
	switch len(servers) {
	case 0:
		return ctlServer{}, errors.New("DBTrail has no servers yet, so there is no views file to write. Add one:  bintrail-console server add -h <host> -u dbtrail -p")
	case 1:
		return servers[0], nil
	}
	names := make([]string, 0, len(servers))
	for _, s := range servers {
		names = append(names, s.Name)
	}
	return ctlServer{}, fmt.Errorf("DBTrail has %d servers: name the one whose views to write, e.g.  bintrail-console views %s\nThe servers: %s",
		len(servers), servers[0].Name, strings.Join(names, ", "))
}

// viewsError says a refusal of the route in the terminal's words: the route
// speaks to the web interface, whose fixes are boxes to tick.
func viewsError(err error, s ctlServer, opts viewsOptions) error {
	var apiErr *ctlAPIError
	if !errors.As(err, &apiErr) {
		return err
	}
	msg := apiErr.Msg
	switch {
	case apiErr.Status == http.StatusNotFound && msg == console.ViewsNothingToDescribe:
		return fmt.Errorf("%q has no snapshot and no archived changes yet, so DuckDB views would have nothing to read. Take its first snapshot:  bintrail-console snapshot run %s",
			s.Name, s.Name)
	case apiErr.Status == http.StatusNotFound && strings.HasPrefix(msg, console.ViewsNoViewPrefix):
		// The change log is the fix only when the snapshot is what is
		// missing: a snapshot whose tables all sit in schemas DuckDB keeps
		// for itself is refused with the same start, and there
		// --include-events can lead to one more refusal.
		if !opts.IncludeEvents && strings.HasPrefix(msg, console.ViewsNoSnapshotNoViewPrefix) {
			return fmt.Errorf("DBTrail says: %s\nFrom the terminal, --include-events adds the view over the recorded changes:  bintrail-console views %s --include-events", msg, s.Name)
		}
		return fmt.Errorf("DBTrail says: %s", msg)
	case apiErr.Status == http.StatusUnprocessableEntity && strings.HasPrefix(msg, console.ViewsNoPortableBaselinePrefix):
		return fmt.Errorf("--portable is for a server that keeps its snapshots in two places, a folder on DBTrail's machine and S3. %q keeps them in one, so there is no other place to read them from: leave --portable out", s.Name)
	case apiErr.Status == http.StatusForbidden:
		return fmt.Errorf("DBTrail refused the views file: %s\nThe file needs the settings:read permission, and is refused under an access-control profile. On DBTrail's machine the command uses DBTrail's own access (with sudo on an install without Docker)", msg)
	}
	return err
}
