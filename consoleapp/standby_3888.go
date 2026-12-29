package consoleapp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/copymirror"
	"github.com/dbtrail/dbtrail/internal/statefollow"
)

// A second `watch` that waits to take the first one's place (#3888).
//
// With BINTRAIL_CONSOLE_STANDBY set, `watch` runs only while it holds the
// turn: a lock on the history store, named after its database, of the same
// kind as a capture lock (captureLock: one session, a question every second,
// lost at once when that session is). Two such processes on two machines,
// each with a state folder of its own, take turns:
//
//   - The one that finds the turn free runs as `watch` always has.
//   - The other waits. While it waits it keeps its folder like the first
//     one's, from that one's follower listener (BINTRAIL_FOLLOW_FROM): every
//     saved file and each server's snapshots. It answers /api/healthz, so
//     that what watches the process sees it alive, and nothing else: the
//     web interface is the other one's.
//   - When the first one stops, or its machine is gone (the turn's session
//     silent, see endSilentCaptureLockHolder), the one that waited takes the
//     turn, stops following and starts: capture goes on from the position
//     the history store holds, on the folder it kept.
//   - A process that loses the turn stops. Started again, it waits.
//
// Each server's capture keeps its own lock under this one: the turn decides
// which process runs, never whether a write is allowed.
const standbyEnv = "BINTRAIL_CONSOLE_STANDBY"

// errStoppedWaitingForTurn: the process was told to stop while it waited.
var errStoppedWaitingForTurn = errors.New("stopped while waiting for the turn")

// errWatchTurnLost ends a daemon that lost the turn: a failed run, so that
// what supervises it starts it again, to wait.
var errWatchTurnLost = errors.New("this DBTrail lost its turn on the history store: another one may be running in its place")

// watchTurnLostGrace is how long a daemon that lost the turn has to stop in
// an orderly way before the process exits. watchTurnLostExit is os.Exit,
// a variable for tests.
var (
	watchTurnLostGrace = 30 * time.Second
	watchTurnLostExit  = os.Exit
)

// watchTurnLockName names the turn's lock after the history store's
// database: two daemons on one history store are two captures of the same
// servers. Hashed, as bootStreamLockName is, for the 64 characters MySQL
// allows.
func watchTurnLockName(indexDB string) string {
	sum := sha256.Sum256([]byte(indexDB))
	return "bintrail_watch_" + hex.EncodeToString(sum[:])[:40]
}

// standbyOn reports whether this process takes turns.
func standbyOn() bool { return envBoolOr(standbyEnv, false) }

// standbySettings is what a process that takes turns needs to wait.
type standbySettings struct {
	from, ca, token string
	every           time.Duration
	serversFile     string
	listen          string
}

func readStandbySettings(cmd *cobra.Command) (standbySettings, error) {
	st := standbySettings{
		from:        os.Getenv(followFromEnv),
		ca:          os.Getenv(followCAEnv),
		every:       defaultFollowEvery,
		serversFile: upConsoleServersFile,
		listen:      upConsoleListen,
	}
	if !cmd.Flags().Changed("console-servers-file") {
		if v := os.Getenv("BINTRAIL_CONSOLE_SERVERS"); v != "" {
			st.serversFile = v
		}
	}
	if st.serversFile == "" {
		st.serversFile = console.DefaultRegistryPath()
	}
	if !cmd.Flags().Changed("console-listen") {
		if v := os.Getenv("BINTRAIL_CONSOLE_LISTEN"); v != "" {
			st.listen = v
		}
	}
	if !filepath.IsAbs(st.serversFile) {
		return st, fmt.Errorf("%s: the server list %q is not an absolute path", standbyEnv, st.serversFile)
	}
	if st.from == "" {
		return st, fmt.Errorf("%s is set and %s is not: the address where the other DBTrail serves its saved files and snapshots (%s there), e.g. https://dbtrail-follow:8443",
			standbyEnv, followFromEnv, followListenEnv)
	}
	if err := checkFollowFrom(st.from); err != nil {
		return st, err
	}
	if v := os.Getenv(followEveryEnv); v != "" {
		every, err := time.ParseDuration(v)
		if err != nil || every < time.Second {
			return st, fmt.Errorf("%s %q is not a time of a second or more, such as 15s", followEveryEnv, v)
		}
		st.every = every
	}
	var err error
	if st.token, err = readStatusToken(followClientTokenEnv, followClientTokenFile); err != nil {
		return st, err
	}
	if st.token == "" {
		return st, fmt.Errorf("%s is set and no token is: put the other DBTrail's follower token in %s or name its file in %s",
			standbyEnv, followClientTokenEnv, followClientTokenFile)
	}
	return st, nil
}

// takeWatchTurn returns once this process holds the turn. Without
// BINTRAIL_CONSOLE_STANDBY it returns at once and holds nothing.
//
// lost closes when the turn is lost: the caller stops the daemon. release
// gives the turn back; safe to call more than once.
func takeWatchTurn(ctx context.Context, cmd *cobra.Command, indexDSN string) (lost <-chan struct{}, release func(), err error) {
	none := func() {}
	if !standbyOn() {
		return nil, none, nil
	}
	st, err := readStandbySettings(cmd)
	if err != nil {
		return nil, none, configRefusal(err)
	}
	cfg, err := mysql.ParseDSN(indexDSN)
	if err != nil {
		return nil, none, fmt.Errorf("index DSN: %s", config.ScrubDSNError(err, indexDSN))
	}
	name := watchTurnLockName(cfg.DBName)
	// The lock's session names no database: a first start has not made the
	// history store's yet, and a lock belongs to the server, not to one.
	indexDB := cfg.DBName
	cfg.DBName = ""
	lockDSN := cfg.FormatDSN()
	lock, err := tryCaptureLock(ctx, lockDSN, name)
	if lock != nil {
		slog.Info("standby: this DBTrail has the turn; another one started with the same history store waits and takes its place when this one stops",
			"history_database", indexDB, "lock", name)
		return lock.Lost(), lock.Release, nil
	}
	if ctx.Err() != nil {
		return nil, none, errStoppedWaitingForTurn
	}
	// Taken, or the history store did not answer: wait, and meanwhile keep
	// this machine's folder like the other one's.
	lock, werr := waitForWatchTurn(ctx, st, lockDSN, name, indexDB, err)
	if werr != nil {
		return nil, none, werr
	}
	// See captureLockTakeoverDelay: the one that had the turn may not know
	// yet that it lost it.
	select {
	case <-time.After(captureLockTakeoverDelay()):
	case <-ctx.Done():
		lock.Release()
		return nil, none, errStoppedWaitingForTurn
	}
	slog.Info("standby: this DBTrail took the turn; starting", "history_database", indexDB, "lock", name)
	return lock.Lost(), lock.Release, nil
}

func waitForWatchTurn(ctx context.Context, st standbySettings, indexDSN, name, indexDB string, firstErr error) (*captureLock, error) {
	hc, err := followHTTPClient(st.ca)
	if err != nil {
		return nil, configRefusal(err)
	}
	dir := filepath.Dir(st.serversFile)
	fl := &statefollow.Follower{
		Client:   &statefollow.Client{Base: st.from, Token: st.token, HTTP: hc},
		Dir:      dir,
		CopyRoot: dir,
		// This folder may be one this process captured into before it
		// lost the turn: its snapshots are the base of what it follows now.
		TakeOver:   true,
		SourceName: st.from,
		Log:        func(msg string, args ...any) { slog.Info("standby: "+msg, args...) },
	}
	stopAlive, err := serveStandbyAlive(st.listen)
	if err != nil {
		return nil, err
	}
	fctx, stopFollow := context.WithCancel(ctx)
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		followLoop(fctx, fl, st.every)
	}()
	// Both end before this returns: the daemon that starts next writes the
	// folder and binds the address.
	defer func() {
		stopFollow()
		wg.Wait()
		stopAlive()
	}()

	scrub := func(err error) string { return config.ScrubDSNError(err, indexDSN) }
	var lastWarn time.Time
	onBusy := func() {
		slog.Warn("standby: another DBTrail has the turn on this history store; this one waits, keeps its folder like that one's, and takes its place when it stops",
			"history_database", indexDB, "lock", name, "following", st.from, "folder", dir)
	}
	onErr := func(err error) {
		if ctx.Err() == nil && time.Since(lastWarn) >= time.Minute {
			lastWarn = time.Now()
			slog.Warn("standby: could not ask the history store for the turn; asking again", "history_database", indexDB, "error", scrub(err))
		}
	}
	if firstErr != nil {
		onErr(firstErr)
	}
	lock, err := waitCaptureLock(ctx, indexDSN, name, onBusy, onErr)
	if err != nil {
		return nil, errStoppedWaitingForTurn
	}
	return lock, nil
}

// standbyWaitingMessage is what a waiting process answers to everything but
// the health check: a browser, and the dbtrail command run on its machine.
const standbyWaitingMessage = "This DBTrail waits for its turn: another one, started with the same history store, is running, and commands and the web interface are that one's. On Kubernetes, run the command in the pod that is ready (1/1): kubectl get pods"

// standbyAliveBody is what a waiting process answers on /api/healthz.
const standbyAliveBody = `{"status":"standby"}` + "\n"

// serveStandbyAlive answers on the web interface's address while this
// process waits: 200 on /api/healthz (alive), 503 on everything else, the
// readiness path (/api/active) included, so nothing sends it a browser. stop
// closes the listener and returns once the address is free.
func serveStandbyAlive(listen string) (stop func(), err error) {
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return nil, fmt.Errorf("standby: cannot bind %s to answer health checks while waiting: %w", listen, err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(standbyAliveBody))
	})
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/api/") {
			// The dbtrail command asks here and prints "error" as it is.
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"error": standbyWaitingMessage})
			return
		}
		http.Error(w, standbyWaitingMessage, http.StatusServiceUnavailable)
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = srv.Serve(ln)
	}()
	return func() {
		_ = srv.Close()
		<-done
	}, nil
}

// releaseStandbyMirrors runs in the process that has the turn. While it
// waited, each server's snapshot folder here was a mirror of the other
// DBTrail's (copymirror.SourceFile names it). From now on this process makes
// the snapshots in them, so the name comes off: a mirror reads a snapshot
// without its marker as one it brought whole and did not get to mark, and
// would mark complete one this process left half made, the next time it
// waits. Without the name, the mirror takes the folder over and removes
// such a snapshot (copymirror.Config.TakeOver).
//
// Only a name this process's own waiting wrote is removed: the mirror of an
// S3 snapshot root keeps its own.
func releaseStandbyMirrors(reg *console.Registry) {
	from := strings.TrimSuffix(os.Getenv(followFromEnv), "/")
	if from == "" {
		return
	}
	for _, s := range followServers(reg) {
		p := filepath.Join(s.Dir, copymirror.SourceFile)
		b, err := os.ReadFile(p)
		if err != nil {
			if !errors.Is(err, fs.ErrNotExist) {
				slog.Warn("standby: could not read what a snapshot folder followed while this DBTrail waited", "server", s.Name, "file", p, "error", err)
			}
			continue
		}
		if strings.TrimSpace(string(b)) != from+"/"+s.ID {
			continue
		}
		if err := os.Remove(p); err != nil {
			slog.Warn("standby: a snapshot folder still names the DBTrail it followed while this one waited", "server", s.Name, "file", p, "error", err)
		}
	}
}
