//go:build integration && linux

package pgstreamrun_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/pgcapture"
	"github.com/dbtrail/dbtrail/internal/pgstreamrun"
)

// cutSilently makes the kernel drop every packet that arrives on this
// process's TCP connections to port, acknowledgements included and with no
// reset to either side, as a firewall's DROP does. The connection whose local
// port is keep stays. It returns how many were cut.
func cutSilently(t *testing.T, port, keep int) int {
	t.Helper()
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		t.Error(err)
		return 0
	}
	at := func(sa syscall.Sockaddr) int {
		switch a := sa.(type) {
		case *syscall.SockaddrInet4:
			return a.Port
		case *syscall.SockaddrInet6:
			return a.Port
		}
		return 0
	}
	n := 0
	for _, e := range entries {
		fd, err := strconv.Atoi(e.Name())
		if err != nil {
			continue
		}
		peer, err := syscall.Getpeername(fd)
		if err != nil || at(peer) != port {
			continue
		}
		local, err := syscall.Getsockname(fd)
		if err != nil || at(local) == keep {
			continue
		}
		if err := syscall.AttachLsf(fd, []syscall.SockFilter{{Code: syscall.BPF_RET | syscall.BPF_K, K: 0}}); err != nil {
			t.Errorf("attach the filter: %v", err)
			continue
		}
		n++
	}
	return n
}

// skipIfNoPacketFilter skips where the kernel gives packet filters on TCP
// sockets only to root. The PostgreSQL job of CI runs this test as root and
// fails unless it passed.
func skipIfNoPacketFilter(t *testing.T) {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer syscall.Close(fd)
	if err := syscall.AttachLsf(fd, []syscall.SockFilter{{Code: syscall.BPF_RET | syscall.BPF_K, K: 0}}); err == syscall.EPERM {
		t.Skip("this kernel attaches a packet filter to a TCP socket only for root")
	}
}

// The reported sequence (#3468) on a real PostgreSQL: a large first
// transaction is being received when the connection goes silent, the slot is
// gone when capture connects again, and no position was ever saved.
func TestIntegrationPGSilentCutInFirstTransaction_3468(t *testing.T) {
	defer pgstreamrun.SetMaxTxnRowsForTest(5000)()
	r := newResumeRig(t, "silent3468", 1000)
	r.cfg.Checkpoint = 5 * time.Second
	const total = 400000
	skipIfNoPacketFilter(t)

	var cutAt time.Time
	seen := 0
	restore := pgstreamrun.SetBeforeWriteForTest(func(step string) {
		if step != "recognize" {
			return
		}
		if seen++; seen == 20000 {
			port := int(r.pg.Config().Port)
			keep := r.pg.PgConn().Conn().LocalAddr().(*net.TCPAddr).Port
			if n := cutSilently(t, port, keep); n == 0 {
				t.Error("no connection was cut")
			}
			cutAt = time.Now()
		}
	})
	ctx, cancel := context.WithTimeout(r.ctx, 3*time.Minute)
	defer cancel()
	ended := make(chan error, 1)
	go func() { ended <- pgstreamrun.One(ctx, r.cfg) }()
	waitFor(t, 20*time.Second, r.slotActive, "replication slot active")
	r.exec(fmt.Sprintf("INSERT INTO %s SELECT g, repeat('x', 200) FROM generate_series(1, %d) g", r.tbl, total))
	err := <-ended
	took := time.Since(cutAt)
	restore()
	t.Logf("noticed after %s: %v", took.Round(time.Second), err)
	if !pgcapture.IsSourceUnreachable(err) {
		t.Fatalf("the capture ended with %v, want the source as unreachable", err)
	}
	if !errors.Is(err, syscall.ETIMEDOUT) {
		t.Errorf("the error does not say the connection timed out: %v", err)
	}
	if took > 75*time.Second {
		t.Errorf("noticed after %s, want about a minute", took)
	}
	n := r.rows()
	if n == 0 || n >= total {
		t.Fatalf("the index holds %d of %d rows, want part of them", n, total)
	}
	if r.saved() != 0 {
		t.Fatal("a position was saved")
	}

	// The server's side of it, which the test keeps: gone, with its slot.
	waitFor(t, 30*time.Second, func() bool {
		_, _ = r.pg.Exec(r.ctx, "SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name=$1 AND active", r.slot)
		return !r.slotActive()
	}, "replication slot inactive")
	r.dropSlot()
	r.exec(fmt.Sprintf("DELETE FROM %s WHERE id = 1", r.tbl)) // lost: no slot
	r.runUntilLoss()
	l := r.covered(time.Now().UTC().Add(-time.Second))
	t.Logf("%d of %d rows are in the history; the recorded loss: %s to %s: %s", n, total, l.from.Time, l.at.Time, l.detail.String)
}
