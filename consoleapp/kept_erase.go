package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
)

// EraseDeletedRows implements console.DeletedRowsEraser (#3935).
//
// The folder is matched with the bucket before, so that rows only the bucket
// has are found, and after, which is what erases them there. When the second
// fails the rows are gone from this machine only, and asking again finishes:
// the list of erased keys is on this machine.
func (s *baselineSupervisor) EraseDeletedRows(ctx context.Context, req console.EraseDeletedRowsRequest) (int64, error) {
	if req.BaselineDir == "" || req.BaselineS3 == "" {
		return 0, &console.EraseRefusal{Reason: fmt.Sprintf("%q keeps no deleted rows: that needs a snapshots folder and an S3 destination", req.ServerName)}
	}
	if _, err := syncKeptRows(ctx, req.BaselineDir, req.BaselineS3); err != nil {
		return 0, fmt.Errorf("the kept rows in the bucket could not be read, so nothing was erased: %w", err)
	}
	cov, err := baseline.ReadKeptCoverage(req.BaselineDir)
	if err != nil {
		return 0, err
	}
	if cov.Through.IsZero() {
		return 0, &console.EraseRefusal{Reason: fmt.Sprintf("%q has no kept rows: %s has not been on", req.ServerName, keepDeletedFlag)}
	}
	rows, err := reconstruct.EraseKeptRows(soloLaneCtx(ctx, laneCheck), req.BaselineDir, req.Schema, req.Table,
		reconstruct.KeptErase{Keys: req.Keys, Match: req.Match}, req.DryRun)
	if errors.Is(err, reconstruct.ErrKeptEraseInput) {
		return 0, &console.EraseRefusal{Reason: err.Error()}
	}
	if err != nil || req.DryRun {
		return rows, err
	}
	if _, err := syncKeptRows(ctx, req.BaselineDir, req.BaselineS3); err != nil {
		return rows, fmt.Errorf("%d rows were erased on this machine and are still in the bucket; run the command again to finish: %w", rows, err)
	}
	return rows, nil
}

func newEraseDeletedRowsCmd() *cobra.Command {
	var keys, match []string
	var yes bool
	cmd := &cobra.Command{
		Use:   "erase-deleted-rows <server> <schema.table>",
		Short: "Erase for good rows deleted at the source that DBTrail kept",
		Long: `Erases rows from the ones DBTrail kept when they were deleted at the source
(baseline-keep-deleted-rows), on its machine and in the bucket: a report
with <table>_since no longer has them, and they are not kept again.

  bintrail-console snapshot erase-deleted-rows shop shop.customers --key 1042
  bintrail-console snapshot erase-deleted-rows shop shop.orders --where customer_id=1042

It says how many rows there are and asks before it erases them. A key of
several columns is written with a | between the values: --key 'eu|1042'.

It erases those copies alone. A row that is in the table at the source stays,
and so does what DBTrail saved for other purposes: the change history, in the
index and in the archive in S3, and the snapshots taken while the row was in
the table, until each one's own retention removes it.`,
		Args: cobra.ExactArgs(2),
		RunE: func(cmd *cobra.Command, args []string) error {
			c, err := resolveCtl(srvURL, srvAccessFile)
			if err != nil {
				return err
			}
			return runEraseDeletedRows(cmd.Context(), c, args[0], args[1], keys, match, yes, newTerminalAsker(), cmdOut())
		},
	}
	cmd.Flags().StringArrayVar(&keys, "key", nil, "Primary key of a row to erase. Repeat it for more")
	cmd.Flags().StringArrayVar(&match, "where", nil, "Erase the rows whose column has this value, as column=value. Repeated, every one has to match")
	cmd.Flags().BoolVar(&yes, "yes", false, "Erase without asking")
	return cmd
}

func runEraseDeletedRows(ctx context.Context, c *ctlClient, name, table string, keys, where []string, yes bool, ask asker, out io.Writer) error {
	if (len(keys) == 0) == (len(where) == 0) {
		return errors.New("say which rows: --key <primary key>, or --where column=value")
	}
	match := map[string]string{}
	for _, w := range where {
		col, val, ok := strings.Cut(w, "=")
		if col = strings.TrimSpace(col); !ok || col == "" {
			return fmt.Errorf("--where takes column=value, not %q", w)
		}
		if _, twice := match[col]; twice {
			return fmt.Errorf("--where names %s twice, and no row has two values in it", col)
		}
		match[col] = val
	}
	s, err := serverByName(ctx, c, name)
	if err != nil {
		return err
	}
	erase := func(dryRun bool) (int64, error) {
		var res struct {
			Rows int64 `json:"rows"`
		}
		body := map[string]any{"table": table, "dry_run": dryRun}
		if len(keys) > 0 {
			body["keys"] = keys
		} else {
			body["match"] = match
		}
		err := c.do(ctx, http.MethodPost, "/api/servers/"+s.ID+"/deleted-rows/erase", body, &res)
		return res.Rows, err
	}
	if !yes {
		if !ask.Interactive() {
			return errors.New("this is not a terminal, so it cannot ask for confirmation: add --yes")
		}
		n, err := erase(true)
		if err != nil {
			return err
		}
		if n == 0 && len(keys) == 0 {
			fmt.Fprintf(out, "No kept row of %s matches. Nothing was changed.\n", table)
			return nil
		}
		question := fmt.Sprintf("Erase %s of %s for good, here and in the bucket? [y/N]", plural(int(n), "kept row"), table)
		if n == 0 {
			question = fmt.Sprintf("No kept row of %s has that key now. Make sure none deleted until now is kept later? [y/N]", table)
		}
		answer, err := ask.Line(question, "")
		if err != nil {
			return err
		}
		if a := strings.ToLower(answer); a != "y" && a != "yes" {
			fmt.Fprintln(out, "Nothing was changed.")
			return nil
		}
	}
	n, err := erase(false)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "Erased %s of %s, here and in the bucket.\n", plural(int(n), "kept row"), table)
	fmt.Fprintln(out, "The change history and the older snapshots still have what they had, until their own retention removes it.")
	return nil
}
