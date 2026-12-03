//go:build !linux

package pgcapture

import (
	"syscall"
	"time"
)

// limitUnacknowledged has no equivalent here: the keepalive probes still find
// a peer that is gone while nothing is in flight.
func limitUnacknowledged(time.Duration) func(network, address string, c syscall.RawConn) error {
	return nil
}
