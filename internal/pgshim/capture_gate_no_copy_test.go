package pgshim

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// The host's own words about the copy's list (no copy yet) reach the client
// as they are; any other failure keeps the gate's.
func TestCaptureGateSaysTheHostsError(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for name, c := range map[string]struct {
		err       error
		code, msg string
	}{
		"the host's own": {&Error{Code: "55000", Message: `server "shop" has no copy yet`}, "55000", `server "shop" has no copy yet; nothing was sent to the source`},
		"any other":      {errors.New("disk"), "0A000", captureRefusedPrefix + "the copy's tables could not be listed (disk)" + captureNotSent},
	} {
		t.Run(name, func(t *testing.T) {
			p := newTablesPort(t)
			p.l.captureAccount = true
			p.l.names = func() [][2]string { return nil }
			p.l.namesErr = c.err
			p.l.copyErr = func(string) error { return errors.New("the copy failed") }
			_, err := costPortConn(t, ctx, p.l).Exec(ctx, "SELECT n FROM t WHERE id = 1").ReadAll()
			var pe *pgconn.PgError
			if !errors.As(err, &pe) || pe.Code != c.code || pe.Message != c.msg {
				t.Errorf("%v\nwant %s %s", err, c.code, c.msg)
			}
		})
	}
}
