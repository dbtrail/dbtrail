package consoleapp

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/spf13/cobra"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/copymirror"
	"github.com/dbtrail/dbtrail/internal/portfeed"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

// The routers' own copies, brought from the port feed (#3585, step 2).
//
// With --port-feed-s3 and --port-feed-dir, a router (MySQL or PostgreSQL)
// keeps a copy of each of its servers' snapshots on its own disk, under
// <dir>/<server id>, mirrored from <feed>/<server id> (what `watch
// --port-feed-s3` publishes), and SQL on the copy reads that copy and no
// other folder (console.Config.PortFeedMirrorRoot). Without them nothing here
// runs and nothing changes. The servers file, the port's settings and its
// certificate are still read from the state folder, as before.
//
// One goroutine per server, and in it one thing at a time: read the feed's
// _NEWEST for the server (one small object, every feedMirrorPoll), and run a
// copymirror round only when it names something this copy does not hold,
// when the last round failed, or every feedMirrorFallback in any case (a
// publish whose pointer could not be moved leaves _NEWEST behind,
// portfeed.ErrPointer). A round is never cancelled by a poll; it ends when
// it is done, when the server leaves the registry, or when the router stops.
// Rounds run with copymirror.Config.KeepTarget: a round cut short (a network
// error, a restart) goes on with the snapshot it had started on the next
// time, while the feed still holds it, instead of throwing away what it
// downloaded because a newer one was published meanwhile.
//
// A supervisor goroutine starts and stops the servers' goroutines as the
// registry changes, every feedMirrorPoll, and removes the copies no server
// uses any more.
//
// Locks: feedMirror.mu guards the servers map, each server's state and the
// supervisor's last pass. It is a leaf: never held across a request, a round,
// a file operation or a call out of this file. Each server's folder belongs
// to its goroutine alone (and copymirror locks it against other processes);
// the supervisor touches a folder only when no goroutine of that server is
// in the map, and a goroutine leaves the map only after it has cleaned up.

// feedMirrorPoll is how often each server's _NEWEST is read, and how often
// the supervisor looks at the registry.
const feedMirrorPoll = 20 * time.Second

// feedMirrorFallback is how often a round runs although _NEWEST did not
// change: a publish that could not move the pointer leaves it behind.
const feedMirrorFallback = 10 * time.Minute

// feedMirrorPointerTimeout bounds one read of _NEWEST, the opening of the
// client included: copymirror's own stall watch covers its rounds, not this.
const feedMirrorPointerTimeout = 30 * time.Second

// feedMirrorSettings is the router's port feed, resolved.
type feedMirrorSettings struct {
	// URL is the feed's s3:// prefix, cleaned; "" when it is not set.
	URL            string
	bucket, prefix string
	// Dir is where the copies are kept, absolute and cleaned.
	Dir string
}

func (s feedMirrorSettings) on() bool { return s.URL != "" }

// feedMirrorFrom resolves the two options. s3Name and dirName are how each
// was given, for a refusal; stateDir is the folder of the servers file, which
// the copies must stay out of (it is the capture process's, and a router
// mounts it read-only).
func feedMirrorFrom(s3Name, s3, dirName, dir, stateDir string) (feedMirrorSettings, error) {
	s3, dir = strings.TrimSpace(s3), strings.TrimSpace(dir)
	switch {
	case s3 == "" && dir == "":
		return feedMirrorSettings{}, nil
	case s3 == "":
		return feedMirrorSettings{}, fmt.Errorf("%s is set without %s: the folder holds the copies brought from the port feed, so it needs the feed's s3:// prefix, the one the capture service publishes to (--port-feed-s3 of watch)", dirName, s3Name)
	case dir == "":
		return feedMirrorSettings{}, fmt.Errorf("%s is set without %s: the copies brought from the port feed need a folder on this machine's own disk, where the router can write", s3Name, dirName)
	}
	bucket, prefix, err := portfeed.ParseURL(s3)
	if err != nil {
		return feedMirrorSettings{}, fmt.Errorf("%s=%q is not an s3:// prefix: %v", s3Name, s3, err)
	}
	if !filepath.IsAbs(dir) {
		return feedMirrorSettings{}, fmt.Errorf("%s=%q must be a full path starting with /", dirName, dir)
	}
	dir = filepath.Clean(dir)
	if stateDir != "" {
		state := filepath.Clean(stateDir)
		if insideDir(dir, state) || insideDir(state, dir) {
			return feedMirrorSettings{}, fmt.Errorf("%s=%s and the folder of the servers file (%s) are one inside the other: the copies need a folder of their own, outside the capture service's", dirName, dir, state)
		}
	}
	u := "s3://" + bucket
	if prefix != "" {
		u += "/" + prefix
	}
	return feedMirrorSettings{URL: u, bucket: bucket, prefix: prefix, Dir: dir}, nil
}

// addFeedMirrorFlags adds --port-feed-s3 and --port-feed-dir to a router,
// whose variables are envS3 and envDir: the router's own, never the capture
// service's BINTRAIL_PORT_FEED_S3, so one environment file serving both does
// not switch a router over by itself.
func addFeedMirrorFlags(cmd *cobra.Command, envS3, envDir, diskMore string) {
	f := cmd.Flags()
	f.String("port-feed-s3", "", "The s3:// prefix the capture service publishes each server's newest snapshot to (its own --port-feed-s3): set with --port-feed-dir, this router keeps its own copy of each of its servers from there, on its own disk, "+
		"checks for a new snapshot every 20 seconds, and reads SQL on the copy only from those copies, never from the state folder. A server with no copy here yet has its statements answered by its source where the port forwards them, and /readyz says not ready while a server with a snapshot published has none. "+
		"The servers file, the port's settings and its certificate are still read from the state folder. Empty: the copies are read from the state folder, as before. Env "+envS3+".")
	f.String("port-feed-dir", "", "Folder on this machine's own disk for the copies brought from --port-feed-s3, a full path outside the state folder and not the other router's (MySQL or PostgreSQL) copies folder: up to two snapshots per server, plus one being downloaded"+diskMore+", and 1 GB is always left free. Env "+envDir+".")
}

// feedMirrorFromFlags resolves the two options of addFeedMirrorFlags, a flag
// winning over its variable; stateDir is the folder of the servers file.
func feedMirrorFromFlags(cmd *cobra.Command, envS3, envDir, stateDir string) (feedMirrorSettings, error) {
	f := cmd.Flags()
	val := func(flag, env string) (name, v string) {
		v, _ = f.GetString(flag)
		if f.Changed(flag) {
			return "--" + flag, v
		}
		if e := os.Getenv(env); e != "" {
			return env, e
		}
		return "--" + flag + " (" + env + ")", v
	}
	s3Name, s3 := val("port-feed-s3", envS3)
	dirName, dir := val("port-feed-dir", envDir)
	return feedMirrorFrom(s3Name, s3, dirName, dir, stateDir)
}

// readyzCopiesWords is the part of the /readyz start line about the copies:
// with the feed, each router holds its own, so every one counts.
func readyzCopiesWords(feed bool) string {
	if feed {
		return "(every server with a snapshot in the port feed needs its copy here, readable)"
	}
	return "(one that cannot among others is only logged)"
}

// insideDir reports whether path is dir or below it.
func insideDir(path, dir string) bool {
	rel, err := filepath.Rel(dir, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// feedMirrorStartLine is what the router says at start about its copies.
// watchVar is whether the capture service's own variable is in the
// environment, which this router does not read.
func feedMirrorStartLine(set feedMirrorSettings, routerVar string, watchVar bool) string {
	if set.on() {
		return fmt.Sprintf("Copies: each server's newest snapshot is brought from the port feed %s into %s, looked for every %s; "+
			"SQL on the copy reads only those copies, and a server with none yet is answered by its source where the port forwards.\n",
			set.URL, set.Dir, feedMirrorPoll)
	}
	if watchVar {
		return "BINTRAIL_PORT_FEED_S3 is set, and it is the capture service's: it publishes the snapshots there. " +
			"This router reads the copies from the state folder, as before. To read them from the feed instead, set " + routerVar + " and its folder.\n"
	}
	return ""
}

// feedServerState is what the last poll and round of one server left.
type feedServerState struct {
	// checkedAt is when _NEWEST was last read, failing or not; zero before
	// the first read ends.
	checkedAt time.Time
	// published: _NEWEST is there (it names a snapshot, or something a
	// round has to list to make sense of). feedErr: it could not be read.
	published, feedErr bool
	// local is the newest snapshot in this router's copy, "" when none.
	local string
	// syncing: a round is running. failed and noSpace are about the last
	// round that ended.
	syncing, failed, noSpace bool
}

type feedServer struct {
	name    string
	cancel  context.CancelFunc
	removed bool
	st      feedServerState
}

// feedMirror is the loop of one router.
type feedMirror struct {
	set feedMirrorSettings
	// serves says whether a server is this router's (its family); ids lists
	// the registry; name is a server's display name, for the log.
	serves func(id string) bool
	ids    func() []string
	name   func(id string) string

	// Seams; set by newFeedMirror.
	pointer func(ctx context.Context, root string) (name string, found bool, err error)
	source  func(ctx context.Context, url string) (copymirror.Source, error)
	sync    func(ctx context.Context, cfg copymirror.Config) (copymirror.Result, error)
	cfg     func(cfg *copymirror.Config) // tests: a clock, free space
	now     func() time.Time
	poll    time.Duration
	// fallback and pointerTimeout: see the constants.
	fallback, pointerTimeout time.Duration

	said *copyMirrorState // what was logged, so a lasting failure is said once an hour

	mu      sync.Mutex
	servers map[string]*feedServer
	wg      sync.WaitGroup
	// passAt is when the supervisor last looked at the registry.
	passAt time.Time
	// resolveRetry is when a table of a copy whose merge into a resolved
	// pair failed may be merged again (port_feed_resolve.go), by
	// resolveRetryKey.
	resolveRetry map[string]time.Time
}

// newFeedMirror is the loop for set over srv's servers that serves accepts,
// nil when the feed is not set.
func newFeedMirror(set feedMirrorSettings, srv *console.Server, serves func(id string) bool) *feedMirror {
	if !set.on() {
		return nil
	}
	return &feedMirror{
		set: set, serves: serves, ids: srv.RegistryServerIDs, name: srv.ServerName,
		pointer: func(ctx context.Context, root string) (string, bool, error) {
			store, err := portfeed.OpenS3(ctx, set.bucket)
			if err != nil {
				return "", false, err
			}
			return portfeed.ReadNewest(ctx, store, root)
		},
		source: func(ctx context.Context, url string) (copymirror.Source, error) { return copymirror.OpenS3(ctx, url, "") },
		sync:   copymirror.Sync,
		now:    time.Now, poll: feedMirrorPoll, fallback: feedMirrorFallback, pointerTimeout: feedMirrorPointerTimeout,
		said: newCopyMirrorState(), servers: map[string]*feedServer{},
	}
}

// root is server id's key prefix in the feed, "" when the id cannot be one.
func (f *feedMirror) root(id string) string {
	r, err := portfeed.RootOf(f.set.prefix, id)
	if err != nil {
		return ""
	}
	return r
}

// run keeps the copies until ctx ends, and returns once every server's
// goroutine has.
func (f *feedMirror) run(ctx context.Context) {
	if f == nil {
		return
	}
	if err := os.MkdirAll(f.set.Dir, 0o700); err != nil {
		// Each round says it again, with the server; the readiness says
		// that no copy is here.
		slog.Error("port feed mirror: the folder for the copies cannot be made; no copy can be brought until it can", "dir", f.set.Dir, "error", err)
	}
	t := time.NewTicker(f.poll)
	defer t.Stop()
	for {
		f.pass(ctx)
		select {
		case <-ctx.Done():
			f.wg.Wait()
			return
		case <-t.C:
		}
	}
}

// pass starts a goroutine for every server this router serves that has
// none, stops those of servers that left the registry, and removes copies no
// server uses.
func (f *feedMirror) pass(ctx context.Context) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("port feed mirror: the pass over the servers hit an internal error; the next one runs as usual",
				"panic", r, "stack", string(debug.Stack()))
		}
	}()
	want := map[string]bool{}
	// Every server still in the registry, whatever its family: the sweep
	// never touches one. The other router may keep its copies in this same
	// folder, and its servers are not this router's to remove.
	registered := map[string]bool{}
	for _, id := range f.ids() {
		registered[id] = true
		if !f.serves(id) {
			continue
		}
		if console.PortFeedMirrorDir(f.set.Dir, id) == "" || f.root(id) == "" {
			if f.said.sayNow(id, "unusable id") {
				slog.Warn("port feed mirror: this server's id cannot name a folder, so it gets no copy here and its statements are answered by its source",
					"server", f.name(id), "id", id)
			}
			continue
		}
		want[id] = true
	}
	f.mu.Lock()
	for id, s := range f.servers {
		if !want[id] && !s.removed {
			s.removed = true
			s.cancel()
		}
	}
	var start []string
	for id := range want {
		if _, running := f.servers[id]; !running && ctx.Err() == nil {
			start = append(start, id)
		}
	}
	for _, id := range start {
		sctx, cancel := context.WithCancel(ctx)
		f.servers[id] = &feedServer{name: f.name(id), cancel: cancel}
		f.wg.Add(1)
		go f.follow(sctx, id)
	}
	held := make(map[string]bool, len(f.servers))
	for id := range f.servers {
		held[id] = true
	}
	f.passAt = f.now()
	f.mu.Unlock()
	f.sweep(registered, held)
}

// sweep removes the copies under the folder that no server has: a server
// removed while the router was not running. Only what is shown to be a copy
// of this feed goes: a folder carrying copymirror's source file that names a
// root of this feed, or an empty folder. Anything else is said once and left.
func (f *feedMirror) sweep(registered, held map[string]bool) {
	entries, err := os.ReadDir(f.set.Dir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) { // not made yet: run said why
			warnCopyMirrorSweepOnce(f.set.Dir, "port feed mirror: the folder of the copies cannot be read, so copies no server uses are not removed", err.Error())
		}
		return
	}
	if why := ownFolder(f.set.Dir); why != "" {
		warnCopyMirrorSweepOnce(f.set.Dir, "port feed mirror: copies no server uses are not removed, because the folder that holds them cannot be trusted", why)
		return
	}
	for _, e := range entries {
		id := e.Name()
		if registered[id] || held[id] || !e.IsDir() {
			continue
		}
		f.removeCopy(id, filepath.Join(f.set.Dir, id))
	}
}

// removeCopy deletes dir, server id's copy, if it is shown to be a copy of
// this feed's root for id.
func (f *feedMirror) removeCopy(id, dir string) {
	if why := ownFolder(dir); why != "" {
		if _, err := os.Lstat(dir); err == nil {
			warnCopyMirrorSweepOnce(dir, "port feed mirror: the copy of a server no longer in the registry is left as it is, because its folder cannot be trusted", why)
		}
		return
	}
	b, err := os.ReadFile(filepath.Join(dir, copymirror.SourceFile))
	if err != nil {
		if os.Remove(dir) != nil { // only an empty one
			warnCopyMirrorSweepOnce(dir, "port feed mirror: a folder among the copies is not one and was left as it is", "it has no "+copymirror.SourceFile)
		}
		return
	}
	if got := strings.TrimSpace(string(b)); got != f.sourceURL(id) {
		warnCopyMirrorSweepOnce(dir, "port feed mirror: a folder among the copies follows another feed and was left as it is", "it follows "+got)
		return
	}
	// Under the lock a round holds: a round still writing it (another
	// process's, the other router sharing this folder) keeps it until the
	// next pass.
	unlock, busy, err := copymirror.TryLock(dir)
	switch {
	case err != nil:
		warnCopyMirrorSweepOnce(dir, "port feed mirror: could not remove the copy of a server no longer in the registry", err.Error())
		return
	case busy:
		return
	}
	defer unlock()
	if err := os.RemoveAll(dir); err != nil {
		warnCopyMirrorSweepOnce(dir, "port feed mirror: could not remove the copy of a server no longer in the registry", err.Error())
		return
	}
	slog.Info("port feed mirror: removed the copy of a server no longer in the registry", "id", id, "dir", dir)
}

func (f *feedMirror) sourceURL(id string) string { return "s3://" + f.set.bucket + "/" + f.root(id) }

func (f *feedMirror) update(id string, edit func(*feedServerState)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s := f.servers[id]; s != nil {
		edit(&s.st)
	}
}

func (f *feedMirror) state(id string) feedServerState {
	f.mu.Lock()
	defer f.mu.Unlock()
	if s := f.servers[id]; s != nil {
		return s.st
	}
	return feedServerState{}
}

// follow is one server's goroutine.
func (f *feedMirror) follow(ctx context.Context, id string) {
	defer f.wg.Done()
	dir := console.PortFeedMirrorDir(f.set.Dir, id)
	defer func() {
		f.mu.Lock()
		removed := f.servers[id] != nil && f.servers[id].removed
		f.mu.Unlock()
		if removed {
			f.removeCopy(id, dir)
		}
		f.mu.Lock()
		delete(f.servers, id)
		f.mu.Unlock()
	}()
	mem := &followMemory{first: true}
	t := time.NewTicker(f.poll)
	defer t.Stop()
	for ctx.Err() == nil {
		f.guardedStep(ctx, id, dir, mem)
		select {
		case <-ctx.Done():
		case <-t.C:
		}
	}
}

// followMemory is what one server's goroutine keeps between its steps.
type followMemory struct {
	first     bool
	lastRound time.Time
}

// guardedStep is step with its panic recovered and logged: the router is
// the port, and a copy that cannot be followed must not end it.
func (f *feedMirror) guardedStep(ctx context.Context, id, dir string, mem *followMemory) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("port feed mirror: following this server's copy hit an internal error; the router and the other servers' copies are unaffected, and the next poll runs as usual",
				"server", f.name(id), "panic", r, "stack", string(debug.Stack()))
		}
	}()
	f.step(ctx, id, dir, mem)
}

// step is one poll of server id: read _NEWEST, and run a round when it is
// due. Never two at once for a server: its goroutine runs them in turn.
func (f *feedMirror) step(ctx context.Context, id, dir string, mem *followMemory) {
	name, found, perr := f.readPointer(ctx, id)
	if ctx.Err() != nil {
		return
	}
	// What the copy holds, read from the folder at every poll: at start a
	// copy already on disk is served before any round ends, and a folder
	// that went away (removed by hand, a disk replaced) is no copy, for
	// /readyz and for the round it makes due.
	disk := newestLocalCopy(dir)
	f.update(id, func(s *feedServerState) {
		s.checkedAt, s.published, s.feedErr, s.local = f.now(), found, perr != nil, disk
	})
	st := f.state(id)
	f.reportPointer(id, found, perr, st)
	// Due: the first time (what the folder holds is learned from the
	// round), a feed that cannot be read (the round says more), a round
	// that failed (tried again at once, not at the next publish), a
	// _NEWEST naming what the copy does not hold or nothing readable, and
	// in any case every fallback.
	due := mem.first || perr != nil || st.failed || (found && (name == "" || name != st.local)) || f.now().Sub(mem.lastRound) >= f.fallback
	if !due {
		return
	}
	mem.first = false
	mem.lastRound = f.now()
	f.round(ctx, id, dir)
	if ctx.Err() == nil {
		// The pairs of whatever the copy holds now (port_feed_resolve.go):
		// a new snapshot's, the ones a failed merge still owes, and, on the
		// first step, those of a copy left on disk by an earlier run.
		f.resolveCopy(ctx, id, dir)
	}
}

// readPointer reads server id's _NEWEST under its own time limit.
func (f *feedMirror) readPointer(ctx context.Context, id string) (name string, found bool, err error) {
	pctx, cancel := context.WithTimeout(ctx, f.pointerTimeout)
	defer cancel()
	type answer struct {
		name  string
		found bool
		err   error
	}
	// The client is opened inside, and an SDK that does not watch its
	// context would hold this goroutine past the limit: asked aside, and
	// given up on at the limit.
	ch := make(chan answer, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				ch <- answer{err: fmt.Errorf("reading the port feed panicked: %v", r)}
			}
		}()
		n, ok, err := f.pointer(pctx, f.root(id))
		ch <- answer{n, ok, err}
	}()
	select {
	case a := <-ch:
		if a.err != nil && pctx.Err() != nil && ctx.Err() == nil {
			a.err = fmt.Errorf("no answer from the port feed in %s: %w", f.pointerTimeout, a.err)
		}
		return a.name, a.found, a.err
	case <-pctx.Done():
		if ctx.Err() != nil {
			return "", false, ctx.Err()
		}
		return "", false, fmt.Errorf("no answer from the port feed in %s", f.pointerTimeout)
	}
}

// round runs one copymirror round for server id and records what it did.
func (f *feedMirror) round(ctx context.Context, id, dir string) {
	f.update(id, func(s *feedServerState) { s.syncing = true })
	res, err := f.guardedSync(ctx, id, dir)
	stopping := ctx.Err() != nil
	local := res.Newest
	if local == "" && err != nil {
		// A round that failed before it looked at the folder (the bucket's
		// client, a panic) says nothing of it: what it holds is still
		// what statements read.
		local = newestLocalCopy(dir)
	}
	prev := f.state(id)
	f.update(id, func(s *feedServerState) {
		s.syncing = false
		s.local = local
		if !stopping {
			s.failed, s.noSpace = err != nil, errors.Is(err, copymirror.ErrNoSpace)
		}
	})
	f.reportRound(id, res, err, prev, stopping)
}

func (f *feedMirror) guardedSync(ctx context.Context, id, dir string) (res copymirror.Result, err error) {
	defer func() {
		if r := recover(); r != nil {
			slog.Error("port feed mirror: a round panicked; the router and the other servers' copies are unaffected",
				"server", f.name(id), "panic", r, "stack", string(debug.Stack()))
			err = fmt.Errorf("the round panicked: %v", r)
		}
	}()
	url := f.sourceURL(id)
	src, err := f.source(ctx, url)
	if err != nil {
		return res, err
	}
	cfg := copymirror.Config{Dir: dir, Source: src, SourceName: url, KeepTarget: true,
		OnDownload: func(snapshot string, files int, bytes int64) {
			slog.Info("port feed mirror: bringing a snapshot from the port feed", "server", f.name(id), "snapshot", snapshot,
				"files", files, "bytes_to_download", bytes)
		}}
	if f.cfg != nil {
		f.cfg(&cfg)
	}
	return f.sync(ctx, cfg)
}

// newestLocalCopy is the newest complete snapshot in a copy's folder, ""
// when it holds none or cannot be read.
func newestLocalCopy(dir string) string {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return ""
	}
	var name string
	var at time.Time
	for _, e := range entries {
		t, ok := snapshotdir.ParseTime(e.Name())
		if !ok || !e.IsDir() || !baseline.SnapshotComplete(filepath.Join(dir, e.Name())) {
			continue
		}
		if name == "" || t.After(at) {
			name, at = e.Name(), t
		}
	}
	return name
}

// reportPointer logs a feed that cannot be read, and a server with nothing
// published and no copy, each when it starts and then once an hour.
func (f *feedMirror) reportPointer(id string, found bool, err error, st feedServerState) {
	switch {
	case err != nil:
		if f.said.sayNow(id, "pointer: "+err.Error()) {
			slog.Warn("port feed mirror: the port feed cannot be read for this server; it keeps answering from the copy it has, if any",
				"server", f.name(id), "feed", f.sourceURL(id), "error", err)
		}
	case !found && st.local == "":
		if f.said.sayNow(id, "nothing published") {
			slog.Warn("port feed mirror: nothing is published for this server in the port feed, so there is no copy of it here and its statements are answered by its source: "+
				"no snapshot of it taken yet, or the capture service publishes to another prefix (its --port-feed-s3)",
				"server", f.name(id), "feed", f.sourceURL(id))
		}
	}
}

// reportRound logs what a round did, as the watch daemon's mirror does
// (reportCopyMirror): what happened once is said once, what goes on being
// true when it starts and once an hour.
func (f *feedMirror) reportRound(id string, res copymirror.Result, err error, prev feedServerState, stopping bool) {
	for _, n := range res.Notes {
		if f.said.sayNow(id, "note: "+n) {
			slog.Warn("port feed mirror: "+n, "server", f.name(id))
		}
	}
	if res.Downloaded != "" {
		slog.Info("port feed mirror: brought a snapshot from the port feed", "server", f.name(id), "snapshot", res.Downloaded,
			"downloaded_bytes", res.BytesDownloaded, "linked_bytes", res.BytesLinked, "resumed_bytes", res.BytesResumed, "removed", res.Removed)
	}
	switch {
	case err != nil && stopping:
	case err != nil:
		if f.said.sayNow(id, "error: "+err.Error()) {
			slog.Warn("port feed mirror: this server's copy could not be brought up to date; it keeps answering from the copy it has, if any, and the next round tries again",
				"server", f.name(id), "feed", f.sourceURL(id), "copy_newest", res.Newest, "error", err)
		}
	case prev.failed:
		slog.Info("port feed mirror: this server's copy is followed again", "server", f.name(id), "copy_newest", res.Newest)
	}
}

// readiness is what the copies add to /readyz: reasons not to be ready, and
// notes that do not stop it. Fixed sentences with counts only, as every
// reason there (port_ready.go): no server, bucket or error.
func (f *feedMirror) readiness(now time.Time) (reasons, notes []string) {
	if f == nil {
		return nil, nil
	}
	stale := 3*f.poll + f.pointerTimeout
	f.mu.Lock()
	passAt := f.passAt
	var notChecked, unreadable, missing, noSpace, quiet, nothing, behind int
	for _, s := range f.servers {
		if s.removed {
			continue
		}
		st := s.st
		switch {
		case st.local != "":
			if st.feedErr {
				behind++
			}
		case st.checkedAt.IsZero():
			notChecked++
		case st.feedErr:
			unreadable++
		case st.noSpace:
			noSpace++
		case st.published:
			missing++
		case now.Sub(st.checkedAt) > stale && !st.syncing:
			quiet++
		default:
			nothing++
		}
	}
	f.mu.Unlock()
	if passAt.IsZero() {
		reasons = append(reasons, "the servers have not been looked at yet for their copies from the port feed")
	} else if d := now.Sub(passAt); d > stale {
		reasons = append(reasons, fmt.Sprintf("the loop that brings the copies from the port feed last ran %s ago (more than %s); see the router's log", d.Round(time.Second), stale))
	}
	if notChecked > 0 {
		reasons = append(reasons, fmt.Sprintf("%s: the port feed has not been read yet, and there is no copy here", countOfServers(notChecked)))
	}
	if unreadable > 0 {
		reasons = append(reasons, fmt.Sprintf("%s: the port feed cannot be read, and there is no copy here; see the router's log", countOfServers(unreadable)))
	}
	if noSpace > 0 {
		reasons = append(reasons, fmt.Sprintf("%s: not enough free disk here for the copy from the port feed; see the router's log", countOfServers(noSpace)))
	}
	if missing > 0 {
		reasons = append(reasons, fmt.Sprintf("%s: a snapshot is published in the port feed and its copy is not here yet (still downloading, or the download failed; see the router's log)", countOfServers(missing)))
	}
	if quiet > 0 {
		reasons = append(reasons, fmt.Sprintf("%s: the port feed was last read more than %s ago, and there is no copy here", countOfServers(quiet), stale))
	}
	if nothing > 0 {
		notes = append(notes, fmt.Sprintf("%s: nothing is published in the port feed yet, so there is no copy here and the source answers", countOfServers(nothing)))
	}
	if behind > 0 {
		notes = append(notes, fmt.Sprintf("%s: the port feed cannot be read; statements are answered from the copy here, which may be behind", countOfServers(behind)))
	}
	return reasons, notes
}
