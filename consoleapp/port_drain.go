package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"
)

// How the routers stop (#3585). Until now SIGTERM closed every connection on
// the port at once, a statement in the middle of its answer included: a
// router restart, an upgrade, a pod moved by Kubernetes read on the client's
// side as a broken network.
//
// Now the first SIGINT or SIGTERM starts a drain: the router reports itself
// not ready (/readyz), closes its listener, closes the connections that wait
// for their next statement, and gives the statements already running up to
// --drain-timeout to finish and be answered. Past that, each one still
// running is stopped and answered with the protocol's own shutdown error:
// 1053 (ER_SERVER_SHUTDOWN) on the MySQL port, 57P01 (admin_shutdown) on the
// PostgreSQL port. A second signal stops them at once, the same way.
//
// The drain is for a stop only. A password withdrawn in the web interface, or
// the port turned off there, still closes the port's connections as before:
// that is someone being put out, and it must not wait.

// errPortWithdrawn is the cause the port's context ends with when the port
// is closed from the web interface (a password withdrawn, the port turned
// off): its connections close at once, whether or not a stop begins.
var errPortWithdrawn = errors.New("the port was closed from the web interface")

// defaultDrainTimeout is how long the statements running when the router is
// asked to stop have to finish.
const defaultDrainTimeout = 30 * time.Second

// maxDrainTimeout is the longest --drain-timeout taken: whatever stops the
// router (Docker, systemd, Kubernetes) must wait at least that long before it
// kills the process, and past an hour that is no longer a stop.
const maxDrainTimeout = time.Hour

// drainHardStop is how long a statement that was stopped has to give its
// connection back before the connection is closed without a word. The
// PostgreSQL port's own (pgshim) is the same 2 seconds.
const drainHardStop = 2 * time.Second

// parseDrainTimeout reads --drain-timeout. Empty is the default; 0 (with or
// without a unit) is no wait: a running statement is stopped at once, and
// still answered with the shutdown error. A bare number other than 0 is
// refused rather than guessed at, as --max-wait does.
func parseDrainTimeout(name, v string) (time.Duration, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		return defaultDrainTimeout, nil
	}
	if bare := strings.TrimLeft(v, "+-"); bare != "" && strings.Trim(bare, "0123456789.") == "" && strings.Count(bare, ".") <= 1 && bare != "." {
		if strings.Trim(bare, "0.") == "" {
			return 0, nil
		}
		if bare != strings.TrimPrefix(v, "+") {
			return 0, fmt.Errorf("%s %q is negative: write a time like 30s, or 0 to stop running statements at once", name, v)
		}
		return 0, fmt.Errorf("%s %q has no unit: write it with one, like %ss", name, v, bare)
	}
	d, err := time.ParseDuration(v)
	switch {
	case err != nil:
		return 0, fmt.Errorf("%s %q is not a time: write it like 30s or 2m, or 0 to stop running statements at once", name, v)
	case d < 0:
		return 0, fmt.Errorf("%s %q is negative: write a time like 30s, or 0 to stop running statements at once", name, v)
	case d > maxDrainTimeout:
		return 0, fmt.Errorf("%s %q is more than %s: whatever stops the router would have to wait that long before it kills it", name, v, maxDrainTimeout)
	}
	return d, nil
}

// portDrain is one router's stop: begun at the first signal, cut short at the
// second. Both routers use it; each port does its own drain with it.
type portDrain struct {
	timeout time.Duration

	begunOnce sync.Once
	begun     chan struct{}
	nowOnce   sync.Once
	now       chan struct{}
}

func newPortDrain(timeout time.Duration) *portDrain {
	return &portDrain{timeout: timeout, begun: make(chan struct{}), now: make(chan struct{})}
}

// begin starts the drain: from here the router is not ready.
func (d *portDrain) begin() { d.begunOnce.Do(func() { close(d.begun) }) }

// cutNow ends the wait: running statements are stopped at once.
func (d *portDrain) cutNow() { d.nowOnce.Do(func() { close(d.now) }) }

// draining reports whether the drain has begun. nil never drains.
func (d *portDrain) draining() bool {
	if d == nil {
		return false
	}
	select {
	case <-d.begun:
		return true
	default:
		return false
	}
}

// drainOnSignals returns a context that ends at the first signal on sigs,
// once d has begun, so whatever sees the context end sees the drain begun.
// A second signal cuts the drain short. who names the router in the log.
func drainOnSignals(parent context.Context, d *portDrain, sigs <-chan os.Signal, who string) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(parent)
	go func() {
		select {
		case <-sigs:
		case <-ctx.Done():
			return
		}
		slog.Info(who+": stopping: not ready, no new connections, idle connections closed; running statements may finish", "drain_timeout", d.timeout)
		d.begin()
		cancel()
		select {
		case <-sigs:
			slog.Info(who + ": a second stop signal: running statements are stopped now")
			d.cutNow()
		case <-parent.Done():
		}
	}()
	return ctx, cancel
}

// drainLine says, where a router starts, what a stop does. errName is the
// error a statement stopped at the end of the wait is answered with.
func drainLine(who string, timeout time.Duration, errName string) string {
	if timeout == 0 {
		return fmt.Sprintf("%s: when it is stopped (SIGTERM), it takes no new connections, closes the idle ones, and stops the statements still running at once, answering them with %s (--drain-timeout is 0).\n", who, errName)
	}
	return fmt.Sprintf("%s: when it is stopped (SIGTERM), it takes no new connections, closes the idle ones, and gives the statements still running up to %s to finish (--drain-timeout); past that they are stopped and answered with %s. A second SIGTERM stops them at once. Whatever stops the router must wait longer than that before it kills it.\n", who, timeout, errName)
}
