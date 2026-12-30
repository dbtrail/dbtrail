package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/indexha"
)

// A history store of two MySQL servers, one writable and one its replica
// (#3888).
//
// With BINTRAIL_INDEX_PAIR set to the two servers' own addresses, `watch`
// keeps the pair (internal/indexha): it makes the second server a replica
// of the first, puts the replica in the writable server's place when that
// one has been out of reach for index-pair-takeover-after, and makes a
// server that comes back the replica of the one that took over. All of it
// is SQL; what runs the two servers also restarts them.
//
// The history store's DSN stays one address, which must lead only to the
// writable server (the chart's Service does). When the writable server
// changes, a process that has the turn (or runs alone) stops, so that what
// supervises it starts it again: every connection, lock and position it
// held was the earlier server's. One that waits for its turn
// (BINTRAIL_CONSOLE_STANDBY) goes on waiting, and finds the turn free on
// the new server.
const (
	indexPairEnv          = "BINTRAIL_INDEX_PAIR"
	indexPairTakeoverEnv  = "BINTRAIL_INDEX_PAIR_TAKEOVER_AFTER"
	indexPairMinTakeover  = 12 * time.Second
	indexPairSwitchedText = "the history store's writable server changed: this DBTrail stops, and goes on with the new one when it is started again"
)

var errIndexPairSwitched = errors.New(indexPairSwitchedText)

// indexPairSwitchGrace is how long a daemon has to stop in an orderly way
// after the writable server changed, before the process exits. Short: what
// an orderly stop saves, it saves on the server that is gone, and capture
// goes on from the position the new one holds.
var indexPairSwitchGrace = 5 * time.Second

// indexPair is the running keeper, as watch holds it.
type indexPair struct {
	// arm is called once this process has the turn (or runs alone): from
	// then on a change of the writable server stops it. A process that
	// still waits for its turn holds nothing of the earlier server's, and
	// goes on waiting, on the new one.
	arm func()
	// stop ends the keeper and reports errIndexPairSwitched when the
	// writable server changed while this process ran armed.
	stop func() error
}

// startIndexPair starts the pair's keeper when BINTRAIL_INDEX_PAIR is set.
func startIndexPair(cmd *cobra.Command, indexDSN string) (*indexPair, error) {
	raw := strings.TrimSpace(os.Getenv(indexPairEnv))
	if raw == "" {
		return &indexPair{arm: func() {}, stop: func() error { return nil }}, nil
	}
	cfg := indexha.Config{DSN: indexDSN, Servers: strings.Split(raw, ",")}
	if v := strings.TrimSpace(os.Getenv(indexPairTakeoverEnv)); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil {
			return nil, fmt.Errorf("%s=%q is not a duration (20s, 1m)", indexPairTakeoverEnv, v)
		}
		// Under this the replica has not yet had the time to notice that
		// its source went silent, which is the second witness a takeover
		// waits for.
		if d < indexPairMinTakeover {
			return nil, fmt.Errorf("%s=%q is too short: the least is %s", indexPairTakeoverEnv, v, indexPairMinTakeover)
		}
		cfg.FailoverAfter = d
	}
	k, err := indexha.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", indexPairEnv, err)
	}
	slog.Info("history store pair: this DBTrail keeps the two servers", "servers", raw, "takeover_after", k.TakeoverAfter().String())

	keeperCtx, stopKeeper := context.WithCancel(context.WithoutCancel(cmd.Context()))
	done := make(chan struct{})
	go func() {
		defer close(done)
		k.Run(keeperCtx)
	}()

	ctx, cancel := context.WithCancelCause(cmd.Context())
	cmd.SetContext(ctx)
	var (
		once     sync.Once
		switched atomic.Bool
	)
	arm := func() {
		once.Do(func() {
			changed := k.Watch()
			go func() {
				select {
				case <-changed:
					switched.Store(true)
					slog.Error("history store pair: " + indexPairSwitchedText)
					cancel(errIndexPairSwitched)
					// As for a lost turn: an orderly stop can wait on a
					// write to the server that is gone.
					time.AfterFunc(indexPairSwitchGrace, func() {
						slog.Error("history store pair: this DBTrail did not finish stopping in time; exiting now", "waited", indexPairSwitchGrace.String())
						watchTurnLostExit(1)
					})
				case <-keeperCtx.Done():
				}
			}()
		})
	}
	stop := func() error {
		stopKeeper()
		<-done
		k.Close()
		cancel(nil)
		if switched.Load() {
			return errIndexPairSwitched
		}
		return nil
	}
	return &indexPair{arm: arm, stop: stop}, nil
}
