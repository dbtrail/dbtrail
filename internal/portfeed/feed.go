package portfeed

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"runtime/debug"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/observe"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// Feed publishes the snapshots of every server of a daemon to one bucket
// prefix, a root per server (<prefix>/<server id>). Kick asks for a round
// for one server and never waits: the process that publishes is also the
// one that captures, and neither the capture nor the snapshot update may
// wait on a bucket.
//
// One round at a time for the whole daemon, in one goroutine started when
// there is work and ended when there is none. That is the single flight: a
// root is never written by two rounds at once, and a bucket that is slow
// takes one connection's worth of the network from the capture, not one
// per server. A Kick for a server already waiting replaces its folder
// (the newest wins) and keeps its place, so a server whose updates come
// faster than its uploads gets one round per upload, each for the newest
// snapshot, and never a queue of stale ones.
//
// Locks: mu guards the queue and the log memory below. It is a leaf: never
// held across a request, a round, or a call out of this package, and taken
// by Kick only after the caller has released whatever it holds (the
// supervisor calls Kick from the refresh goroutine, outside its own mu).
type Feed struct {
	ctx    context.Context
	url    string
	bucket string
	prefix string // without slashes at either end; "" is the bucket's root
	// backupRoots names the backup destinations the feed must not overlap,
	// asked every round: servers and their destinations change while the
	// daemon runs.
	backupRoots func() []string

	open    func(ctx context.Context, bucket string) (Store, error)
	publish func(ctx context.Context, cfg Config) (Result, error)
	now     func() time.Time

	// minAge is Config.MinAge for every round (SetMinAge); stall is
	// Config.StallTimeout. slowAfter is how long a round runs before it is
	// said to be slow, and again every slowAfter after that.
	minAge    time.Duration
	stall     time.Duration
	slowAfter time.Duration

	mu      sync.Mutex
	pending map[string]job // server id -> the newest request
	order   []string       // server ids waiting, first come first served
	running bool
	failing map[string]bool      // server id -> its last round failed
	said    map[string]time.Time // what was logged and when, see sayNow
}

type job struct{ name, dir string }

// New is the feed for an s3:// URL. backupRoots may be nil. The URL is
// cleaned of empty segments: s3://b/feed/ and s3://b//feed are s3://b/feed.
func New(ctx context.Context, rawURL string, backupRoots func() []string) (*Feed, error) {
	bucket, prefix, err := parseURL(rawURL)
	if err != nil {
		return nil, err
	}
	return &Feed{
		ctx: ctx, url: "s3://" + strings.TrimSuffix(bucket+"/"+prefix, "/"), bucket: bucket, prefix: prefix,
		backupRoots: backupRoots, open: OpenS3, publish: Publish, now: time.Now, slowAfter: DefaultSlowRound,
		pending: map[string]job{}, failing: map[string]bool{}, said: map[string]time.Time{},
	}, nil
}

// DefaultSlowRound is how long a round runs before the log says it is still
// running. Every request is bounded (DefaultStallTimeout), so a round ends;
// this says so while it lasts, since nothing else is published meanwhile.
const DefaultSlowRound = 15 * time.Minute

// SetMinAge sets how long a complete snapshot is kept at least, past the
// newest two (Config.MinAge). Call before the first Kick.
func (f *Feed) SetMinAge(d time.Duration) { f.minAge = d }

// MinAge is what SetMinAge set (zero: Config's default).
func (f *Feed) MinAge() time.Duration { return f.minAge }

// URL is the feed's prefix as it was cleaned.
func (f *Feed) URL() string { return f.url }

func parseURL(raw string) (bucket, prefix string, err error) {
	bucket, prefix, err = storage.ParseS3URL(strings.TrimSpace(raw))
	if err != nil {
		return "", "", fmt.Errorf("port feed: %w", err)
	}
	return bucket, strings.Join(segments(prefix), "/"), nil
}

func segments(prefix string) []string {
	var out []string
	for _, s := range strings.Split(prefix, "/") {
		if s != "" {
			out = append(out, s)
		}
	}
	return out
}

// Root is the key prefix of one server's root, without a trailing slash.
// A server id that cannot be one path segment of its own is refused: the
// root of one server must never be inside another's, or hold the feed's own
// objects.
func (f *Feed) Root(serverID string) (string, error) { return RootOf(f.prefix, serverID) }

// RootOf is Feed.Root for a prefix given as ParseURL returns it: what a
// reader of the feed (the routers' mirror, #3585) asks for, the same key a
// feed writes.
func RootOf(prefix, serverID string) (string, error) {
	if err := checkServerID(serverID); err != nil {
		return "", err
	}
	if prefix == "" {
		return serverID, nil
	}
	return prefix + "/" + serverID, nil
}

// ParseURL is the bucket and the key prefix of a feed's s3:// URL, cleaned as
// New cleans it: s3://b/feed/ and s3://b//feed are s3://b/feed.
func ParseURL(raw string) (bucket, prefix string, err error) { return parseURL(raw) }

func checkServerID(id string) error {
	bad := id == "" || len(id) > 128 || id[0] == '.' || id[0] == '_'
	for _, c := range id {
		switch {
		case c >= '0' && c <= '9', c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c == '-', c == '_', c == '.':
		default:
			bad = true
		}
	}
	if bad {
		return fmt.Errorf("server id %q cannot name a folder in the port feed prefix (letters, digits, '-', '_' and '.' only, not starting with '.' or '_')", id)
	}
	return nil
}

// Overlaps reports whether two s3:// URLs name prefixes one of which holds
// the other (or the same one): a feed there would trim snapshots a backup
// keeps, or a backup's cleanup would take the feed's. Compared by whole
// segments (s3://b/a does not hold s3://b/ab), with empty segments dropped
// and the bucket name in any case. Anything that is not an s3:// URL
// overlaps nothing.
func Overlaps(a, b string) bool {
	ab, ap, err := storage.ParseS3URL(strings.TrimSpace(a))
	if err != nil {
		return false
	}
	bb, bp, err := storage.ParseS3URL(strings.TrimSpace(b))
	if err != nil || !strings.EqualFold(ab, bb) {
		return false
	}
	as, bs := segments(ap), segments(bp)
	n := min(len(as), len(bs))
	for i := range n {
		if as[i] != bs[i] {
			return false
		}
	}
	return true
}

// Kick asks for a round for one server: its local folder of snapshots and
// its name (for the log). It returns at once. Safe on a nil *Feed (no feed
// configured), which does nothing.
func (f *Feed) Kick(serverID, serverName, localRoot string) {
	if f == nil {
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, waiting := f.pending[serverID]; !waiting {
		f.order = append(f.order, serverID)
	}
	f.pending[serverID] = job{name: serverName, dir: localRoot}
	if !f.running {
		f.running = true
		go f.run()
	}
}

// idle reports whether no round is running or waiting (tests).
func (f *Feed) idle() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return !f.running
}

func (f *Feed) run() {
	defer func() {
		// A belt: each round recovers its own panic (round). Whatever
		// escapes still frees the flag, or no round would ever start again.
		if r := recover(); r != nil {
			f.mu.Lock()
			f.running = false
			f.mu.Unlock()
			slog.Error("port feed: the publishing loop panicked; it starts again at the next update",
				"panic", r, "stack", string(debug.Stack()))
		}
	}()
	for {
		f.mu.Lock()
		if len(f.order) == 0 {
			f.running = false
			f.mu.Unlock()
			return
		}
		id := f.order[0]
		f.order = f.order[1:]
		j := f.pending[id]
		delete(f.pending, id)
		f.mu.Unlock()
		f.round(id, j)
	}
}

// round publishes one server and says how it went.
func (f *Feed) round(id string, j job) {
	defer func() {
		if r := recover(); r != nil {
			f.fail(id, j.name, fmt.Errorf("the round panicked: %v", r), "stack", string(debug.Stack()))
		}
	}()
	if f.ctx.Err() != nil {
		return // the daemon is stopping; what is half sent stays incomplete
	}
	stopSlow := f.watchSlow(id, j.name)
	res, err := f.once(id, j)
	stopSlow()
	switch {
	case err != nil && f.ctx.Err() != nil:
		slog.Debug("port feed: round stopped with the daemon", "server", j.name, "id", id, "error", err)
	case err != nil:
		f.fail(id, j.name, err, roundArgs(res)...)
	case res.Snapshot == "":
		observe.PortFeedRound(id, "nothing", time.Time{})
		f.ok(id, j.name)
		slog.Debug("port feed: the server has no complete local snapshot to publish yet", "server", j.name, "id", id)
	case res.LocalBehind:
		observe.PortFeedRound(id, "local_behind", time.Time{})
		f.ok(id, j.name)
		if f.sayNow(id, "behind") {
			slog.Warn("port feed: the prefix already names a newer snapshot than this server's newest local one, so nothing is published "+
				"until a newer one is made here (was the local folder restored, or does another daemon publish to this prefix?)",
				append([]any{"server", j.name, "id", id}, roundArgs(res)...)...)
		}
	case res.UpToDate:
		observe.PortFeedRound(id, "up_to_date", f.now())
		f.ok(id, j.name)
		slog.Debug("port feed: newest snapshot already published", "server", j.name, "id", id, "snapshot", res.Snapshot)
	default:
		observe.PortFeedRound(id, "published", f.now())
		f.ok(id, j.name)
		slog.Info("port feed: snapshot published", append([]any{"server", j.name, "id", id}, roundArgs(res)...)...)
		if len(res.Notes) > 0 {
			slog.Warn("port feed: the snapshot is published, with notes", "server", j.name, "id", id, "notes", strings.Join(res.Notes, "; "))
		}
	}
}

// watchSlow says, every slowAfter while a round runs, that it is still
// running: the rounds of every other server wait behind it. It returns what
// stops it.
func (f *Feed) watchSlow(id, name string) (stop func()) {
	if f.slowAfter <= 0 {
		return func() {}
	}
	done := make(chan struct{})
	started := time.Now()
	go func() {
		t := time.NewTicker(f.slowAfter)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case <-t.C:
				slog.Warn("port feed: a publish is still running; the other servers' publishes wait for it",
					"server", name, "id", id, "running_for", time.Since(started).Round(time.Second))
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { close(done) }) }
}

func (f *Feed) once(id string, j job) (Result, error) {
	root, err := f.Root(id)
	if err != nil {
		return Result{}, err
	}
	if f.backupRoots != nil {
		for _, b := range f.backupRoots() {
			if Overlaps(f.url, b) {
				return Result{}, fmt.Errorf("the port feed prefix %s overlaps the backup destination %s; nothing is published, because the feed "+
					"keeps only the newest %d snapshots of its prefix and would remove backups. Give the feed a prefix of its own", f.url, b, Keep)
			}
		}
	}
	if strings.TrimSpace(j.dir) == "" {
		return Result{}, errors.New("the server has no local snapshot folder, so there is nothing to publish")
	}
	store, err := f.open(f.ctx, f.bucket)
	if err != nil {
		return Result{}, fmt.Errorf("open the port feed bucket %s: %w", f.bucket, err)
	}
	return f.publish(f.ctx, Config{LocalRoot: j.dir, Store: store, Root: root, Now: f.now, MinAge: f.minAge, StallTimeout: f.stall})
}

func roundArgs(res Result) []any {
	r := res.Requests
	args := []any{"snapshot", res.Snapshot, "previous", res.Previous,
		"files_sent", res.FilesSent, "files_copied", res.FilesCopied, "bytes_sent", res.BytesSent,
		"put_data", r.DataPuts, "put_control", r.ControlPuts, "copy", r.Copies, "get", r.Gets, "head", r.Heads, "list", r.Lists, "delete", r.Deletes}
	if res.CopyFallbacks > 0 {
		args = append(args, "copies_sent_instead", res.CopyFallbacks)
	}
	if len(res.Removed) > 0 {
		args = append(args, "removed", strings.Join(res.Removed, ","))
	}
	return args
}

// fail says a round failed: at Error the first time and whenever the
// reason changes, and again every hour while it lasts.
func (f *Feed) fail(id, name string, err error, args ...any) {
	observe.PortFeedRound(id, "failed", time.Time{})
	f.mu.Lock()
	f.failing[id] = true
	f.mu.Unlock()
	if !f.sayNow(id, "fail "+err.Error()) {
		return
	}
	slog.Error("port feed: could not publish the snapshot; the prefix keeps the last snapshot it had whole, capture and updates go on, "+
		"and the next update tries again",
		append([]any{"server", name, "id", id, "prefix", f.url, "error", err}, args...)...)
}

// ok closes a run of failures with one line.
func (f *Feed) ok(id, name string) {
	f.mu.Lock()
	was := f.failing[id]
	delete(f.failing, id)
	if was {
		for k := range f.said {
			if strings.HasPrefix(k, id+"\x00") {
				delete(f.said, k)
			}
		}
	}
	f.mu.Unlock()
	if was {
		slog.Info("port feed: publishing works again", "server", name, "id", id)
	}
}

// repeatEvery is how often a line that stays true is logged again.
const repeatEvery = time.Hour

// changing matches what differs between two tellings of the same failure:
// counts, sizes, request ids.
var changing = regexp.MustCompile(`[A-Za-z0-9+/=_.:-]*[0-9][A-Za-z0-9+/=_.:-]*`)

// sayNow reports whether a line about server id should be logged now: the
// first time, and again once repeatEvery has passed.
func (f *Feed) sayNow(id, text string) bool {
	now := f.now()
	key := id + "\x00" + changing.ReplaceAllString(text, "#")
	f.mu.Lock()
	defer f.mu.Unlock()
	if last, ok := f.said[key]; ok && now.Sub(last) < repeatEvery {
		return false
	}
	for k, last := range f.said {
		if now.Sub(last) >= repeatEvery {
			delete(f.said, k)
		}
	}
	f.said[key] = now
	return true
}
