package pgcapture

import (
	"log/slog"
	"strings"
	"syscall"
	"time"
)

// tcpUserTimeout is TCP_USER_TIMEOUT (linux/tcp.h), which package syscall does
// not define on every architecture.
const tcpUserTimeout = 0x12

// limitUnacknowledged is the dialer's Control: the kernel ends the connection
// when data it sent has gone unacknowledged for after. Unix sockets have no
// such limit and need none.
func limitUnacknowledged(after time.Duration) func(network, address string, c syscall.RawConn) error {
	return func(network, _ string, c syscall.RawConn) error {
		if !strings.HasPrefix(network, "tcp") {
			return nil
		}
		var set error
		if err := c.Control(func(fd uintptr) {
			set = syscall.SetsockoptInt(int(fd), syscall.IPPROTO_TCP, tcpUserTimeout, int(after.Milliseconds()))
		}); err != nil {
			return err
		}
		if set != nil {
			// The keepalive probes are left, which find a peer that is gone while
			// nothing is in flight; a capture that cannot connect is worse.
			slog.Warn("pgcapture: could not limit how long the source may leave data unacknowledged; a source that goes away without closing the connection may be noticed only after many minutes", "error", set)
		}
		return nil
	}
}
