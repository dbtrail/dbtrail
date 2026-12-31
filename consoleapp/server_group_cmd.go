package consoleapp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"text/tabwriter"

	"github.com/spf13/cobra"
)

// `server group set|list|remove` (#3929): name a list of servers that hold
// the same tables, so that one statement reads all of them.

var serverGroupCmd = &cobra.Command{
	Use:   "group",
	Short: "Name several servers that hold the same tables, to query them as one",
	Long: `Name several servers that hold the same tables (shards), to query them as one.

A statement run over a group names a table as on one server, shop.orders, and
reads that table from every server of the group. Each row carries one more
column, dbtrail_server, with the name of the server it came from:

  bintrail-console server group set shards east west
  bintrail-console server group list
  bintrail-console server group remove shards

In the web interface, the SQL card then has a "Read from" choice with the
group. A group holds no data of its own, and removing it removes nothing
else: the servers stay as they are.

Every server of the group has to answer. When one cannot be read (it has no
snapshot yet, or does not have the table), the statement is refused and says
which server and why, so a total never leaves a server out without a word.`,
}

var (
	srvGroupFormat string
)

type groupDoc struct {
	Name    string `json:"name"`
	Members []struct {
		ID   string `json:"id"`
		Name string `json:"name"`
	} `json:"members"`
}

func (g groupDoc) names() string {
	n := make([]string, len(g.Members))
	for i, m := range g.Members {
		n[i] = m.Name
	}
	return strings.Join(n, ", ")
}

var serverGroupSetCmd = &cobra.Command{
	Use:   "set <group> <server> <server> [<server>...]",
	Short: "Make a group, or replace the servers of one",
	Long: `Makes a group of the servers named, or replaces the servers of a group that
exists. Two servers or more, by the name ` + "`server list`" + ` shows.

The group's name cannot be the name of a server.`,
	Args: func(cmd *cobra.Command, args []string) error {
		if len(args) < 3 {
			return errors.New("give the group's name and two servers or more: server group set <group> <server> <server>")
		}
		return nil
	},
	RunE: func(cmd *cobra.Command, args []string) error {
		c, err := resolveCtl(srvURL, srvAccessFile)
		if err != nil {
			return err
		}
		return runServerGroupSet(cmd.Context(), c, args[0], args[1:], cmdOut())
	},
}

var serverGroupListCmd = &cobra.Command{
	Use:     "list",
	Aliases: []string{"ls"},
	Short:   "List the groups and the servers of each",
	Args:    cobra.NoArgs,
	RunE: func(cmd *cobra.Command, args []string) error {
		if srvGroupFormat != "text" && srvGroupFormat != "json" {
			return fmt.Errorf("--format is text or json, not %q", srvGroupFormat)
		}
		c, err := resolveCtl(srvURL, srvAccessFile)
		if err != nil {
			return err
		}
		return runServerGroupList(cmd.Context(), c, srvGroupFormat, cmdOut())
	},
}

var serverGroupRemoveCmd = &cobra.Command{
	Use:     "remove <group>",
	Aliases: []string{"rm"},
	Short:   "Forget a group; its servers stay as they are",
	Args:    cobra.ExactArgs(1),
	RunE: func(cmd *cobra.Command, args []string) error {
		c, err := resolveCtl(srvURL, srvAccessFile)
		if err != nil {
			return err
		}
		return runServerGroupRemove(cmd.Context(), c, args[0], cmdOut())
	},
}

func init() {
	serverGroupListCmd.Flags().StringVar(&srvGroupFormat, "format", "text", "Output format: text or json")
	serverGroupCmd.AddCommand(serverGroupSetCmd, serverGroupListCmd, serverGroupRemoveCmd)
	serverCmd.AddCommand(serverGroupCmd)
}

func groupPath(name string) string { return "/api/server-groups/" + url.PathEscape(name) }

func runServerGroupSet(ctx context.Context, c *ctlClient, name string, members []string, out io.Writer) error {
	var g groupDoc
	if err := c.do(ctx, http.MethodPut, groupPath(name), map[string]any{"members": members}, &g); err != nil {
		return oldDaemonNoGroups(err)
	}
	fmt.Fprintf(out, "Group %q reads %s.\n", g.Name, g.names())
	return nil
}

func runServerGroupList(ctx context.Context, c *ctlClient, format string, out io.Writer) error {
	var got struct {
		Groups []groupDoc `json:"groups"`
	}
	if err := c.do(ctx, http.MethodGet, "/api/server-groups", nil, &got); err != nil {
		return oldDaemonNoGroups(err)
	}
	if format == "json" {
		if got.Groups == nil {
			got.Groups = []groupDoc{}
		}
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(got.Groups)
	}
	if len(got.Groups) == 0 {
		fmt.Fprintln(out, "No groups. Make one with: bintrail-console server group set <group> <server> <server>")
		return nil
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "GROUP\tSERVERS")
	for _, g := range got.Groups {
		fmt.Fprintf(tw, "%s\t%s\n", g.Name, g.names())
	}
	return tw.Flush()
}

func runServerGroupRemove(ctx context.Context, c *ctlClient, name string, out io.Writer) error {
	if err := c.do(ctx, http.MethodDelete, groupPath(name), nil, nil); err != nil {
		return oldDaemonNoGroups(err)
	}
	fmt.Fprintf(out, "Group %q was removed. Its servers were not changed.\n", name)
	return nil
}

// oldDaemonNoGroups says what a 405 or a bare 404 means here: the DBTrail
// that is running is older than this command.
func oldDaemonNoGroups(err error) error {
	var apiErr *ctlAPIError
	if errors.As(err, &apiErr) && apiErr.Status == http.StatusMethodNotAllowed {
		return fmt.Errorf("the DBTrail that is running does not know server groups: upgrade it and restart it (%w)", err)
	}
	return err
}
