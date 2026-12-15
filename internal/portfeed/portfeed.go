// Package portfeed publishes a server's snapshots to a bucket prefix of their
// own after every update, for the replicas of the SQL port to mirror
// (#3585, step 2). It is the producer side of internal/copymirror: what it
// writes is shaped by what copymirror reads, not the other way around.
//
// The layout, one root per server, <feed>/<server id>/:
//
//	<root>/_PORT_FEED          this root belongs to a feed (written first)
//	<root>/<snapshot>/...       the snapshot's files, as the local folder has them
//	<root>/_NEWEST              the newest snapshot published, one line
//
// and nothing else under it. copymirror lists the snapshot directories of a
// root and takes the newest COMPLETE one: _SUCCESS present, or _INCOMPLETE
// absent (baseline.SnapshotComplete). A directory with neither marker reads
// as complete, so a round writes, in this order:
//
//  1. <snapshot>/_INCOMPLETE, before anything else of the snapshot;
//  2. the data files: those whose CRC-32C in the local _MANIFEST is the one
//     the published snapshot before records for the same path are COPIED
//     inside the bucket from it (no bytes leave this machine), every other
//     file is sent;
//  3. <snapshot>/_MANIFEST, then <snapshot>/_SUCCESS;
//  4. _NEWEST, last, so it never names a snapshot that is not whole. It is
//     for a reader that polls one small object instead of listing;
//     copymirror itself does not read it.
//
// _INCOMPLETE is left in place: next to _SUCCESS it changes nothing, and it
// is what lets the removal of an old snapshot hide it at once (step 5).
//
//  5. the root is trimmed: the two newest complete snapshots (Keep) stay,
//     and so does every complete snapshot younger than MinAge (30 minutes by
//     default), counted from when its _SUCCESS landed in the bucket. The count alone is not enough: a reader that starts from
//     nothing on a large copy can take longer than two updates, and a
//     snapshot removed under it makes copymirror throw away everything it
//     downloaded and start again, forever if the copy is large enough. With
//     updates every five minutes and the default, a root holds about 7
//     snapshots (an estimate), each a full copy in the bucket; a copy
//     too large to download in 30 minutes needs a longer MinAge. A snapshot is removed by
//     deleting its _SUCCESS first, which makes it incomplete for every
//     reader, then its files. Leftovers of an interrupted round are removed
//     the same way, whatever their age.
//
// Copying instead of linking: copymirror takes a snapshot only whole under
// its own directory (its manifest naming a file the listing does not is
// ErrSourceChanged), so an unchanged file has to be in the new directory
// too. A copy costs one request and no transfer.
//
// One publisher per root: a root is written by one process, and in it by
// one round at a time (Feed). Nothing here locks the bucket.
package portfeed

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/copymirror"
	"github.com/dbtrail/dbtrail/internal/snapshotdir"
)

const (
	// MarkerName is the object at a root that says a feed owns it.
	MarkerName = "_PORT_FEED"
	// markerBody is what the marker holds.
	markerBody = "dbtrail port feed v1\n"
	// Keep is how many complete snapshots a root keeps.
	Keep = 2
	// DefaultCopyMax is the largest object one CopyObject request copies (5
	// GiB); a larger unchanged file is sent again instead.
	DefaultCopyMax = 5 << 30
	// DefaultMinAge is how long a complete snapshot stays at least, past
	// Keep: the time a reader starting from nothing has to finish
	// downloading one.
	DefaultMinAge = 30 * time.Minute
	// DefaultStallTimeout bounds one request to the bucket that is not a
	// file upload; a file upload gets it plus a second per MiB
	// (minUploadRate). A request that hangs must not hold every server's
	// publish, silently, for good.
	DefaultStallTimeout = 2 * time.Minute
	minUploadRate       = 1 << 20 // bytes per second

	// pointerMax bounds the read of _NEWEST (one snapshot name).
	pointerMax = 256
	// manifestMax bounds the read of a published manifest, as copymirror does.
	manifestMax = 64 << 20
	// concurrency is how many small files or copies are in flight at once;
	// a file of parallelMaxSize or more is sent alone, after them, as the
	// backup upload does (baseline.uploadParallelMaxSize).
	concurrency     = 8
	parallelMaxSize = 16 << 20
)

// ErrNotOurs: the root holds snapshots and no MarkerName, so something else
// wrote them (a backup root, another tool). Nothing was written or deleted.
var ErrNotOurs = errors.New("the port feed prefix holds snapshots it did not publish")

// ErrPointer: the snapshot is published whole, but _NEWEST could not be
// moved to it.
var ErrPointer = errors.New("the snapshot is published, but the root's _NEWEST pointer is not up to date")

// ErrCorrupt: a local file is not the bytes the local manifest records, so
// the snapshot is not published (a mirror would refuse it, and stay behind).
var ErrCorrupt = errors.New("a file of the local snapshot does not match its manifest")

// ErrUnsafeName: the local snapshot holds a file the mirror refuses
// (copymirror.SafeKey), which would make every mirror refuse the snapshot.
var ErrUnsafeName = errors.New("the local snapshot holds a file name the mirror refuses")

// Config is one round for one server.
type Config struct {
	// LocalRoot is the server's local folder of snapshots.
	LocalRoot string
	// Store is the bucket; Root is the server's root in it, a key prefix
	// without a trailing slash.
	Store Store
	Root  string
	// Now is the clock. Nil is time.Now.
	Now func() time.Time
	// CopyMax is the largest file copied inside the bucket. Zero is
	// DefaultCopyMax.
	CopyMax int64
	// MinAge keeps every complete snapshot younger than it, past Keep. Zero
	// is DefaultMinAge; negative keeps only Keep.
	MinAge time.Duration
	// StallTimeout bounds each request (see DefaultStallTimeout). Zero is
	// the default.
	StallTimeout time.Duration
}

// Requests counts what a round asked the bucket, by kind. A COPY is billed
// as a PUT on AWS; it is counted apart because it moves no bytes.
type Requests struct {
	DataPuts, ControlPuts, Copies, Gets, Heads, Lists, Deletes int
}

// Total is every request of the round.
func (r Requests) Total() int {
	return r.DataPuts + r.ControlPuts + r.Copies + r.Gets + r.Heads + r.Lists + r.Deletes
}

// Result is what a round did. Set as far as the round got, on failure too.
type Result struct {
	// Snapshot is the local snapshot the round was for; "" when the local
	// folder holds none it can publish.
	Snapshot string
	// Previous is the snapshot _NEWEST named when the round started.
	Previous string
	// UpToDate: _NEWEST already named Snapshot; nothing was written.
	UpToDate bool
	// LocalBehind: _NEWEST names a snapshot newer than Snapshot; nothing
	// was written (a mirror only ever brings newer ones).
	LocalBehind bool
	// Published: Snapshot is whole in the bucket and _NEWEST names it.
	Published bool
	// FilesSent and BytesSent are the files whose bytes went over the
	// network; FilesCopied were copied inside the bucket from Previous.
	// CopyFallbacks are files planned as copies and sent instead.
	FilesSent, FilesCopied, CopyFallbacks int
	BytesSent                             int64
	// Removed names the snapshots taken out of the root.
	Removed []string
	// Notes say what a round that did not fail still wants read.
	Notes    []string
	Requests Requests
}

// Publish runs one round: the newest local snapshot, if the root does not
// have it yet, then the trim. See the package comment for the order.
func Publish(ctx context.Context, cfg Config) (Result, error) {
	var res Result
	if cfg.LocalRoot == "" || cfg.Store == nil || cfg.Root == "" || strings.HasSuffix(cfg.Root, "/") {
		return res, errors.New("portfeed: a round needs a local folder, a store and a root without a trailing slash")
	}
	stall := cfg.StallTimeout
	if stall <= 0 {
		stall = DefaultStallTimeout
	}
	p := &publisher{cfg: cfg, res: &res, store: &countingStore{Store: timedStore{Store: cfg.Store, stall: stall}, n: &res.Requests}}
	err := p.round(ctx)
	p.store.flush()
	return res, err
}

type publisher struct {
	cfg   Config
	res   *Result
	store *countingStore
}

func (p *publisher) now() time.Time {
	if p.cfg.Now != nil {
		return p.cfg.Now().UTC()
	}
	return time.Now().UTC()
}

func (p *publisher) note(format string, args ...any) {
	p.res.Notes = append(p.res.Notes, fmt.Sprintf(format, args...))
}

func (p *publisher) key(rel ...string) string {
	return path.Join(append([]string{p.cfg.Root}, rel...)...)
}

func (p *publisher) round(ctx context.Context) error {
	name, err := p.localNewest()
	if err != nil || name == "" {
		return err
	}
	p.res.Snapshot = name
	dir := filepath.Join(p.cfg.LocalRoot, name)
	// The local cleanup must not take the snapshot while its files are read.
	// Pinned, then looked at again: the cleanup may have taken it between
	// the listing and the pin.
	release := baseline.PinSnapshot(p.cfg.LocalRoot, name, "the port feed upload", 0)
	defer release()
	if afterPin != nil {
		afterPin(dir)
	}
	if !hasSuccess(dir) {
		return fmt.Errorf("local snapshot %s was removed before it could be published", dir)
	}
	// Everything the round sends is decided before the first request: a
	// snapshot the round would refuse leaves nothing in the bucket.
	files, manifestRaw, digests, err := p.plan(dir)
	if err != nil {
		return err
	}
	if err := p.claim(ctx); err != nil {
		return err
	}
	prev, err := p.readPointer(ctx)
	if err != nil {
		return err
	}
	p.res.Previous = prev
	switch {
	case prev == name:
		p.res.UpToDate = true
		return nil
	case prev != "" && newerName(prev, name):
		p.res.LocalBehind = true
		return nil
	}
	// A round that sent the whole snapshot and could not move the pointer
	// left it complete: only the pointer is owed.
	done, err := p.store.Exists(ctx, p.key(name, baseline.SuccessMarker))
	if err != nil {
		return fmt.Errorf("ask whether snapshot %s is already published: %w", name, err)
	}
	if !done {
		if err := p.send(ctx, name, files, manifestRaw, digests, prev); err != nil {
			return err
		}
	}
	if err := p.store.PutBytes(ctx, p.key(baseline.NewestPointerName), []byte(name+"\n")); err != nil {
		return fmt.Errorf("%w: snapshot %s: %v", ErrPointer, name, err)
	}
	p.res.Published = true
	p.trim(ctx, name)
	return nil
}

// localNewest is the snapshot the local port reads: the one `current` names
// when it names a complete one, else the newest complete one. Complete here
// is strict, _SUCCESS present: the feed writes the marker itself, so it
// must know the snapshot is whole. One dated after the clock is not
// published (copymirror never brings one).
func (p *publisher) localNewest() (string, error) {
	entries, err := os.ReadDir(p.cfg.LocalRoot)
	if err != nil {
		return "", fmt.Errorf("read the local snapshot folder %s: %w", p.cfg.LocalRoot, err)
	}
	now := p.now()
	ok := func(name string) bool {
		at, parsed := snapshotdir.ParseTime(name)
		return parsed && !at.After(now) && hasSuccess(filepath.Join(p.cfg.LocalRoot, name))
	}
	if cur, has := baseline.ResolveCurrentPointer(p.cfg.LocalRoot); has && ok(cur) {
		return cur, nil
	}
	var best string
	var bestAt time.Time
	for _, e := range entries {
		at, parsed := snapshotdir.ParseTime(e.Name())
		if !parsed || !e.IsDir() || !ok(e.Name()) {
			continue
		}
		if best == "" || at.After(bestAt) {
			best, bestAt = e.Name(), at
		}
	}
	return best, nil
}

func hasSuccess(dir string) bool {
	fi, err := os.Stat(filepath.Join(dir, baseline.SuccessMarker))
	return err == nil && fi.Mode().IsRegular()
}

// localFile is one file of the local snapshot to publish.
type localFile struct {
	rel  string // slash-separated, relative to the snapshot
	path string
	size int64
}

// plan lists the files of the local snapshot to publish and reads its
// manifest. digests is nil when the snapshot has no manifest this build can
// use; manifestRaw is nil when it has none at all.
func (p *publisher) plan(dir string) (files []localFile, manifestRaw []byte, digests map[string]string, err error) {
	err = filepath.WalkDir(dir, func(fp string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, fp)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		switch {
		case rel == baseline.SuccessMarker, rel == baseline.IncompleteMarker, rel == baselineintegrity.ManifestName:
			// Written by the round itself, in their places in the order.
			return nil
		case rel == baseline.SnapshotViewsName:
			// It names this machine's paths; the mirror never takes it and
			// writes its own (copymirror's skipped).
			return nil
		case baseline.SnapshotEntryLocalOnly(d.Name()):
			return nil
		}
		info, err := os.Stat(fp) // follows a link, as the backup upload does
		if err != nil {
			return fmt.Errorf("read %s of the local snapshot: %w", fp, err)
		}
		if !info.Mode().IsRegular() {
			return fmt.Errorf("%s in the local snapshot is a %s, not a file; it cannot be published whole", fp, info.Mode().Type())
		}
		if !copymirror.SafeKey(rel) {
			return fmt.Errorf("%w: %q in %s", ErrUnsafeName, rel, dir)
		}
		files = append(files, localFile{rel: rel, path: fp, size: info.Size()})
		return nil
	})
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read the local snapshot %s: %w", dir, err)
	}
	sort.Slice(files, func(i, j int) bool { return files[i].rel < files[j].rel })
	manifestRaw, err = os.ReadFile(filepath.Join(dir, baselineintegrity.ManifestName))
	switch {
	case errors.Is(err, fs.ErrNotExist):
		p.note("local snapshot %s has no manifest, so every file is sent", filepath.Base(dir))
		return files, nil, nil, nil
	case err != nil:
		return nil, nil, nil, fmt.Errorf("read the manifest of %s: %w", dir, err)
	}
	digests = usableDigests(manifestRaw)
	if digests == nil {
		p.note("the manifest of local snapshot %s is of a kind this build cannot read, so every file is sent", filepath.Base(dir))
		return files, manifestRaw, nil, nil
	}
	// Every file the manifest records has to be sent: a mirror refuses a
	// snapshot whose manifest names a file its listing lacks, and would
	// stay on the older one while _NEWEST said this one was published.
	sent := make(map[string]bool, len(files))
	for _, f := range files {
		sent[f.rel] = true
	}
	var missing []string
	for rel := range digests {
		if !sent[rel] {
			missing = append(missing, rel)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return nil, nil, nil, fmt.Errorf("%w: the manifest of %s records %s, which the snapshot does not hold as a file to publish",
			ErrCorrupt, dir, strings.Join(missing, ", "))
	}
	return files, manifestRaw, digests, nil
}

// usableDigests reads a manifest's digests, nil when it is not the one kind
// there is (version 1, crc32c): the kind copymirror checks against.
func usableDigests(raw []byte) map[string]string {
	var m baselineintegrity.Manifest
	if json.Unmarshal(raw, &m) != nil || m.Version != 1 || m.Algo != "crc32c" {
		return nil
	}
	return m.Files
}

// claim makes sure the root is a feed's: it carries the marker, or it holds
// no snapshot and takes the marker now. Everything later treats every
// snapshot in the root as the feed's own, and removes some.
func (p *publisher) claim(ctx context.Context) error {
	body, found, err := p.store.GetSmall(ctx, p.key(MarkerName), pointerMax)
	if err != nil {
		return fmt.Errorf("read %s: %w", p.key(MarkerName), err)
	}
	if found {
		if string(body) != markerBody {
			return fmt.Errorf("%w: %s holds %q, which this build did not write", ErrNotOurs, p.key(MarkerName), string(body))
		}
		return nil
	}
	dirs, err := p.store.ListDirs(ctx, p.cfg.Root+"/")
	if err != nil {
		return fmt.Errorf("list %s: %w", p.cfg.Root, err)
	}
	for _, d := range dirs {
		if _, ok := snapshotdir.ParseTime(d); ok {
			return fmt.Errorf("%w: %s holds snapshot %s and no %s; give the port feed a prefix of its own", ErrNotOurs, p.cfg.Root, d, MarkerName)
		}
	}
	if err := p.store.PutBytes(ctx, p.key(MarkerName), []byte(markerBody)); err != nil {
		return fmt.Errorf("write %s: %w", p.key(MarkerName), err)
	}
	return nil
}

// readPointer is the snapshot _NEWEST names, "" when there is none or it
// holds no snapshot name. A pointer that cannot be read stops the round: the
// snapshot to copy from and the one to keep are both decided by it.
func (p *publisher) readPointer(ctx context.Context) (string, error) {
	body, found, err := p.store.GetSmall(ctx, p.key(baseline.NewestPointerName), pointerMax)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", p.key(baseline.NewestPointerName), err)
	}
	if !found {
		return "", nil
	}
	name := strings.TrimSpace(string(body))
	if _, ok := snapshotdir.ParseTime(name); !ok || !plainName(name) {
		p.note("%s holds %q, which names no snapshot; it is replaced", p.key(baseline.NewestPointerName), name)
		return "", nil
	}
	return name, nil
}

// ReadNewest is the snapshot a root's _NEWEST names, for a reader that polls
// that one small object instead of listing the root (the routers' mirror,
// #3585). found is false when there is no _NEWEST: nothing published there
// yet, or another prefix. A _NEWEST that names no snapshot is found with
// name "": the reader should list the root, as copymirror does.
func ReadNewest(ctx context.Context, store Store, root string) (name string, found bool, err error) {
	key := root + "/" + baseline.NewestPointerName
	body, found, err := store.GetSmall(ctx, key, pointerMax)
	if err != nil {
		return "", false, fmt.Errorf("read %s: %w", key, err)
	}
	if !found {
		return "", false, nil
	}
	name = strings.TrimSpace(string(body))
	if _, ok := snapshotdir.ParseTime(name); !ok || !plainName(name) {
		return "", true, nil
	}
	return name, true, nil
}

// afterPin, when set, runs between the pin and the second look (tests).
var afterPin func(dir string)

// newerName reports whether snapshot a is dated after snapshot b. Both
// parse; readPointer and localNewest only hand over names that do.
func newerName(a, b string) bool {
	at, _ := snapshotdir.ParseTime(a)
	bt, _ := snapshotdir.ParseTime(b)
	return at.After(bt)
}

// plainName is copymirror's rule for a snapshot directory's name: only what
// a time is written with.
func plainName(name string) bool {
	if name == "" || name[0] == '.' {
		return false
	}
	for _, c := range name {
		switch {
		case c >= '0' && c <= '9', c >= 'A' && c <= 'Z', c >= 'a' && c <= 'z', c == '-', c == '+', c == '.':
		default:
			return false
		}
	}
	return true
}

// send writes snapshot name: _INCOMPLETE, the files, _MANIFEST, _SUCCESS.
func (p *publisher) send(ctx context.Context, name string, files []localFile, manifestRaw []byte, digests map[string]string, prev string) error {
	var prevDigests map[string]string
	if prev != "" && digests != nil {
		raw, found, err := p.store.GetSmall(ctx, p.key(prev, baselineintegrity.ManifestName), manifestMax+1)
		switch {
		case err != nil:
			// Not a reason to fail: every file is sent instead of copied.
			p.note("could not read the manifest of published snapshot %s, so every file is sent: %v", prev, err)
		case !found:
			p.note("published snapshot %s has no manifest, so every file is sent", prev)
		case len(raw) > manifestMax:
			p.note("the manifest of published snapshot %s is too large to be one, so every file is sent", prev)
		default:
			if prevDigests = usableDigests(raw); prevDigests == nil {
				p.note("the manifest of published snapshot %s is of a kind this build cannot read, so every file is sent", prev)
			}
		}
	}
	copyMax := p.cfg.CopyMax
	if copyMax <= 0 {
		copyMax = DefaultCopyMax
	}

	if err := p.store.PutBytes(ctx, p.key(name, baseline.IncompleteMarker), nil); err != nil {
		return fmt.Errorf("start snapshot %s: %w", name, err)
	}
	var mu sync.Mutex // guards the counts in p.res below
	var small, large []func(context.Context) error
	for _, f := range files {
		want := digests[f.rel]
		dst := p.key(name, f.rel)
		sendIt := func(ctx context.Context) error {
			// The bytes sent are the bytes the manifest records, or the
			// snapshot is not published: a mirror refuses a file whose
			// CRC is not its manifest's, and stays on the older snapshot.
			if want != "" {
				got, err := baselineintegrity.CRC32CFile(f.path)
				if err != nil {
					return fmt.Errorf("read %s: %w", f.path, err)
				}
				if got != want {
					return fmt.Errorf("%w: %s has CRC-32C %s and the manifest records %s", ErrCorrupt, f.path, got, want)
				}
			}
			if err := p.store.PutFile(ctx, dst, f.path); err != nil {
				return err
			}
			mu.Lock()
			p.res.FilesSent++
			p.res.BytesSent += f.size
			mu.Unlock()
			return nil
		}
		if want != "" && prevDigests[f.rel] == want && f.size <= copyMax {
			src := p.key(prev, f.rel)
			small = append(small, func(ctx context.Context) error {
				err := p.store.Copy(ctx, src, dst)
				if err == nil {
					mu.Lock()
					p.res.FilesCopied++
					mu.Unlock()
					return nil
				}
				if ctx.Err() != nil {
					return err
				}
				// Gone from the snapshot before, or a store that will not
				// copy: the bytes are here, so they are sent.
				mu.Lock()
				p.res.CopyFallbacks++
				if p.res.CopyFallbacks == 1 {
					p.note("a copy inside the bucket failed, so the file was sent instead (%v)", err)
				}
				mu.Unlock()
				return sendIt(ctx)
			})
			continue
		}
		if f.size >= parallelMaxSize {
			large = append(large, sendIt)
		} else {
			small = append(small, sendIt)
		}
	}
	if err := runJobs(ctx, small, concurrency); err != nil {
		return fmt.Errorf("send snapshot %s: %w", name, err)
	}
	if err := runJobs(ctx, large, 1); err != nil {
		return fmt.Errorf("send snapshot %s: %w", name, err)
	}
	if manifestRaw != nil {
		if err := p.store.PutBytes(ctx, p.key(name, baselineintegrity.ManifestName), manifestRaw); err != nil {
			return fmt.Errorf("send the manifest of snapshot %s: %w", name, err)
		}
	}
	if err := p.store.PutBytes(ctx, p.key(name, baseline.SuccessMarker), nil); err != nil {
		return fmt.Errorf("mark snapshot %s complete: %w", name, err)
	}
	return nil
}

// runJobs runs jobs up to limit at a time. The first failure cancels the
// rest; the snapshot stays incomplete either way.
func runJobs(ctx context.Context, jobs []func(context.Context) error, limit int) error {
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(limit)
	for _, job := range jobs {
		if gctx.Err() != nil {
			break
		}
		g.Go(func() error {
			if err := gctx.Err(); err != nil {
				return err
			}
			return job(gctx)
		})
	}
	if err := g.Wait(); err != nil {
		return err
	}
	return ctx.Err()
}

// trim keeps the Keep newest complete snapshots of the root, and newest,
// and removes every other snapshot there, complete or not. It runs only
// after a round that moved _NEWEST, in the same single flight, so no
// snapshot of the root is being written. A question it cannot answer stops
// it before it removes anything: what is kept is decided whole or not at
// all. Its failures are notes, not the round's: the snapshot is published.
func (p *publisher) trim(ctx context.Context, newest string) {
	dirs, err := p.store.ListDirs(ctx, p.cfg.Root+"/")
	if err != nil {
		p.note("could not list %s to remove older snapshots: %v", p.cfg.Root, err)
		return
	}
	type snap struct {
		name string
		at   time.Time
	}
	var snaps []snap
	for _, d := range dirs {
		if at, ok := snapshotdir.ParseTime(d); ok && plainName(d) {
			snaps = append(snaps, snap{d, at})
		}
	}
	sort.Slice(snaps, func(i, j int) bool { return snaps[i].at.After(snaps[j].at) })
	minAge := p.cfg.MinAge
	if minAge == 0 {
		minAge = DefaultMinAge
	}
	now := p.now()
	keep := map[string]bool{newest: true}
	complete := 0
	var drop []string
	for _, s := range snaps {
		whole := s.name == newest
		if !whole {
			ok, completed, err := p.store.Stat(ctx, p.key(s.name, baseline.SuccessMarker))
			if err != nil {
				p.note("could not tell whether snapshot %s is complete, so nothing was removed: %v", s.name, err)
				return
			}
			whole = ok
			// Its age counts from when it became complete in the bucket,
			// not from the time in its name: an update that took 25
			// minutes, a publish that kept failing, or a wait behind
			// another server's round would otherwise eat the floor. When
			// the bucket gives no time, the later of the two counts.
			if completed.After(s.at) {
				s.at = completed
			}
		}
		switch {
		case whole && complete < Keep:
			complete++
			keep[s.name] = true
		case whole && now.Sub(s.at) < minAge:
			// A reader starting from nothing may be on it still.
			keep[s.name] = true
		case !keep[s.name]:
			drop = append(drop, s.name)
		}
	}
	for _, name := range drop {
		if p.remove(ctx, name) {
			p.res.Removed = append(p.res.Removed, name)
		}
	}
}

// remove takes one snapshot out of the root: _INCOMPLETE made sure of, then
// _SUCCESS deleted, which hides it from every reader at once, then the rest.
// It reports whether the snapshot is hidden; files left behind are a note.
func (p *publisher) remove(ctx context.Context, name string) bool {
	keys, err := p.store.ListKeys(ctx, p.key(name)+"/")
	if err != nil {
		p.note("could not list snapshot %s to remove it: %v", name, err)
		return false
	}
	succ, inc := p.key(name, baseline.SuccessMarker), p.key(name, baseline.IncompleteMarker)
	var hasSucc, hasInc bool
	var rest []string
	for _, k := range keys {
		switch k {
		case succ:
			hasSucc = true
		case inc:
			hasInc = true
		default:
			rest = append(rest, k)
		}
	}
	if hasSucc {
		// Without _INCOMPLETE, deleting _SUCCESS would leave a directory
		// with neither marker, which every reader takes for complete.
		if !hasInc {
			if err := p.store.PutBytes(ctx, inc, nil); err != nil {
				p.note("could not mark snapshot %s incomplete to remove it: %v", name, err)
				return false
			}
		}
		if err := p.store.Delete(ctx, succ); err != nil {
			p.note("could not remove snapshot %s: %v", name, err)
			return false
		}
	} else if !hasInc && len(rest) > 0 {
		// A directory with files and no marker at all reads as complete; it
		// is hidden first, like a complete one.
		if err := p.store.PutBytes(ctx, inc, nil); err != nil {
			p.note("could not mark snapshot %s incomplete to remove it: %v", name, err)
			return false
		}
	}
	jobs := make([]func(context.Context) error, 0, len(rest))
	var failed atomic.Int64
	for _, k := range rest {
		jobs = append(jobs, func(ctx context.Context) error {
			if err := p.store.Delete(ctx, k); err != nil {
				failed.Add(1)
			}
			return nil
		})
	}
	_ = runJobs(ctx, jobs, concurrency)
	if n := failed.Load(); n > 0 {
		p.note("snapshot %s is hidden from readers, but %d of its files could not be deleted; the next round tries again", name, n)
		return true
	}
	if err := p.store.Delete(ctx, inc); err != nil {
		p.note("snapshot %s is removed but its %s marker could not be deleted: %v", name, baseline.IncompleteMarker, err)
	}
	return true
}
