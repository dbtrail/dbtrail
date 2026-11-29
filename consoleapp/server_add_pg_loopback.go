package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"

	"github.com/dbtrail/dbtrail/internal/doctor"
)

// pgAddLoopback is, for `server add --flavor postgres`, the fix the MySQL
// path makes without asking (runServerAdd): a 127.0.0.1, localhost or ::1
// typed for a DBTrail that runs in a container is the container itself, and
// when a PostgreSQL answers at the container host's address the command uses
// that and says so, with the MySQL path's words. The daemon looks (POST
// /api/servers/identify-postgres), since it is the daemon that connects.
//
// Asked only for an address of this machine: no other is ever moved, and a
// remote one costs no extra round trip. A DBTrail older than the route
// (404), or one that will not look at the address (400, the checks after
// say why), leaves the address as typed. Any other refusal ends the
// command, as the MySQL path's does: going on would bury the real reason
// under the checks.
func pgAddLoopback(ctx context.Context, c *ctlClient, in *addInput, out io.Writer) error {
	if !doctor.IsLoopbackHost(in.Host) {
		return nil
	}
	var id doctor.Identification
	err := c.do(ctx, http.MethodPost, "/api/servers/identify-postgres",
		map[string]string{"source_host": in.Host, "source_port": in.Port}, &id)
	var apiErr *ctlAPIError
	switch {
	case err == nil:
		if id.Kind == doctor.KindLoopbackInContainer && id.Suggest != "" {
			if h, p, serr := net.SplitHostPort(id.Suggest); serr == nil {
				fmt.Fprintf(out, "DBTrail runs in a container, where %s is the container itself. A database answers at %s: using that.\n",
					in.Host, id.Suggest)
				in.Host, in.Port = h, p
			}
		}
		return nil
	case errors.As(err, &apiErr) && (apiErr.Status == http.StatusBadRequest || apiErr.Status == http.StatusNotFound):
		return nil
	default:
		return err
	}
}
