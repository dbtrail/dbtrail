package console

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/copymirror"
)

// Every server keeps a local copy of its snapshots by default (#1681), in a
// folder of its own under DBTrail's state directory, and keeps the newest
// DefaultLocalKeepNewest of them, with or without an external destination
// (#2658: with one, a snapshot past the count goes only once the destination
// confirms its copy).
//
// DefaultLocalKeepNewest is 3: two is the least that keeps a comparison
// possible (the verify check that compares one snapshot with the one before
// needs both), and the third is the spare for the moment the newest turns out
// to be the one that is wrong, so a bad run never leaves a single good copy.
// Unchanged tables are shared between snapshots as hard links, so each extra
// snapshot costs only the tables that changed.
//
// Only NEW servers get it, at creation. An entry saved before #1681 has
// LocalKeepNewest 0 and keeps every local snapshot exactly as it always
// did, and so does one saved with an S3 destination before #2658, whose
// count did nothing and was cleared on upgrade (clearInertKeepCounts): what
// happens to existing servers is a separate decision, and until it is made
// nothing changes for them. This constant is also the one switch that turns
// pruning off for new servers: 0 here means they are created with no local
// retention.
const DefaultLocalKeepNewest = 3

// maxLocalKeepNewest bounds the saved count. Past it the number stops being a
// retention and becomes a typo that keeps everything.
const maxLocalKeepNewest = 1000

// localSnapshotsDirName is the folder under the state directory that holds
// one folder per server, named by the server's id. NOT "baselines": the
// compose stack documents <state dir>/baselines as the daemon's own startup
// folder (BASELINE_DIR), and a server folder nested inside it was walked into
// by that folder's S3 upload, which published the server's files under the
// startup prefix and then refused the whole upload at the server's `current`
// link. Pinned by TestDefaultFolder_isNeverInsideTheStartupFolder.
const localSnapshotsDirName = "snapshots"

// DefaultBaselineDir is where server id keeps its local snapshots unless the
// operator names another folder: <state dir>/snapshots/<id>, where the state
// directory is the one holding this registry file. Keyed by the id (random
// hex, stable, path-safe), never by the display name, which is editable free
// text: renaming a server must not orphan its snapshots. "" for an in-memory
// registry, which has no state directory.
func (r *Registry) DefaultBaselineDir(id string) string {
	if r == nil || r.path == "" || id == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(r.path), localSnapshotsDirName, id)
}

// copyMirrorDirName is the folder under the state directory that holds the
// local mirrors of servers whose snapshots are only in S3 (#2302). Its own
// folder, beside "snapshots" and never inside it or inside the startup
// folder: nothing that prunes, uploads or lists a snapshot location may walk
// into a mirror (see localSnapshotsDirName for what happened when two such
// folders nested).
const copyMirrorDirName = "copy-mirror"

// CopyMirrorRoot is the folder that holds every server's mirror folder,
// <state dir>/copy-mirror. "" for a registry in memory.
func (r *Registry) CopyMirrorRoot() string {
	if r == nil || r.path == "" {
		return ""
	}
	return filepath.Join(filepath.Dir(r.path), copyMirrorDirName)
}

// CopyMirrorDir is where the local mirror of entry's S3 snapshots lives:
// <state dir>/copy-mirror/<id>/<digest of the bucket and prefix>. "" when the
// entry has no mirror: it keeps a local folder (that folder is the copy), it
// has no bucket, its mirror is switched off (ServerEntry.NoSQLMirror), or the
// registry is in memory.
//
// The last segment changes with the bucket or the prefix, so a server pointed
// at another one gets an empty folder and never reads the old one's
// snapshots as its own. One trailing slash apart is the same location, as it
// is for the storage layer.
//
// An id that is not a plain name gets no mirror. Ids are minted here as hex,
// but the registry file can be edited by hand, and an id is a path segment
// in this folder: one holding a separator or a dot name would put the mirror,
// and the directories handed to the SQL worker, outside it.
func (r *Registry) CopyMirrorDir(entry ServerEntry) string {
	if r == nil || r.path == "" || !plainPathSegment(entry.ID) || entry.BaselineS3 == "" || entry.BaselineDir != "" || entry.NoSQLMirror {
		return ""
	}
	sum := sha256.Sum256([]byte(strings.TrimSuffix(entry.BaselineS3, "/")))
	return filepath.Join(r.CopyMirrorRoot(), entry.ID, hex.EncodeToString(sum[:8]))
}

// PortFeedMirrorDir is the folder a router keeps server id's copy in, brought
// from the port feed (#3585): <root>/<id>. "" when root is "" or the id
// cannot be one folder name (plainPathSegment, as CopyMirrorDir refuses it):
// the router then has no copy of that server, and never reads another
// folder in its place.
func PortFeedMirrorDir(root, id string) string {
	if root == "" || !plainPathSegment(id) {
		return ""
	}
	return filepath.Join(root, id)
}

// RegistryServerIDs is the ids of the servers in the registry, sorted: the
// servers a router that reads the port feed keeps a copy of (#3585).
func (s *Server) RegistryServerIDs() []string {
	if s == nil || s.cm == nil || s.cm.reg == nil {
		return nil
	}
	var out []string
	for _, e := range s.cm.reg.List() {
		out = append(out, e.ID)
	}
	slices.Sort(out)
	return out
}

// CopyMirrorOff reports whether entry's mirror is switched off: it would have
// one, and ServerEntry.NoSQLMirror is all that keeps it from it. The switch
// on a server that has no mirror to turn off is not "off".
func (r *Registry) CopyMirrorOff(entry ServerEntry) bool {
	if !entry.NoSQLMirror {
		return false
	}
	entry.NoSQLMirror = false
	return r.CopyMirrorDir(entry) != ""
}

// BootServerID is the id of the server the daemon was started with on its
// command line, for the callers outside this package that name it.
const BootServerID = bootServerID

// BootCopyMirrorDir is CopyMirrorDir for the server the daemon was started
// with on its command line, which is not in the registry: the same folder
// layout under the id every surface knows it by. "" when that server has no
// mirror, by the same rules.
func (r *Registry) BootCopyMirrorDir(baselineDir, baselineS3 string) string {
	return r.CopyMirrorDir(ServerEntry{ID: bootServerID, BaselineDir: baselineDir, BaselineS3: baselineS3})
}

// plainPathSegment reports whether s is safe as one folder name: letters,
// digits, - and _ only, and not empty.
func plainPathSegment(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		switch {
		case c >= '0' && c <= '9', c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '-', c == '_':
		default:
			return false
		}
	}
	return true
}

// errLocalDirInvalid marks a refusal of the folder itself, which the handlers
// answer with 400 rather than 500.
var errLocalDirInvalid = errors.New("invalid snapshot folder")

// prepareLocalSnapshotDir makes dir usable as a server's snapshot folder or
// says, in words, why it cannot be (#1681). Before this, a folder that did not
// exist was saved with a tick, and the Snapshots page then showed a raw "no
// such file or directory" with nothing to click.
//
// A relative path is refused: it would resolve against whatever directory the
// daemon was started from, a different place for every process that reads it.
// A missing folder is created (0700, like the registry's own directory, since
// snapshots hold the rows of the operator's tables); an existing one must be a
// folder DBTrail can write into, proven by writing into it.
//
// Only the watch daemon creates and writes (s.mayCreateFolders). The
// read-only serve writes nothing on the filesystem but its registry, so there
// it only CHECKS: the folder must exist, be a folder, and be writable by this
// user, and a missing one is refused with where to create it.
func (s *Server) prepareLocalSnapshotDir(dir string) error {
	if !s.mayCreateFolders {
		return checkLocalSnapshotDir(dir)
	}
	return prepareLocalSnapshotDir(dir)
}

// checkLocalSnapshotDir is the read-only half: no folder is created and
// nothing is written.
func checkLocalSnapshotDir(dir string) error {
	if !filepath.IsAbs(dir) {
		return fmt.Errorf("%w: the folder must be a full path starting with /, because a relative one would depend on where DBTrail was started (got %q)", errLocalDirInvalid, dir)
	}
	info, err := os.Stat(dir)
	if os.IsNotExist(err) {
		return fmt.Errorf("%w: the folder %s does not exist, and this DBTrail only reads, so it does not create folders. Create it, or save this where DBTrail takes the snapshots", errLocalDirInvalid, dir)
	}
	if err != nil {
		return fmt.Errorf("%w: DBTrail could not open the folder %s: %v", errLocalDirInvalid, dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("%w: %s is a file, not a folder", errLocalDirInvalid, dir)
	}
	if err := dirWritable(dir); err != nil {
		return fmt.Errorf("%w: DBTrail cannot write into the folder %s: %v", errLocalDirInvalid, dir, err)
	}
	return nil
}

func prepareLocalSnapshotDir(dir string) error {
	if !filepath.IsAbs(dir) {
		return fmt.Errorf("%w: the folder must be a full path starting with /, because a relative one would depend on where DBTrail was started (got %q)", errLocalDirInvalid, dir)
	}
	// A file at that path is named as such; MkdirAll would only say "not a
	// directory", which reads as a DBTrail fault rather than a typo.
	if info, err := os.Stat(dir); err == nil && !info.IsDir() {
		return fmt.Errorf("%w: %s is a file, not a folder", errLocalDirInvalid, dir)
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("%w: DBTrail could not create the folder %s: %v", errLocalDirInvalid, dir, err)
	}
	probe, err := os.CreateTemp(dir, ".dbtrail-write-check-*")
	if err != nil {
		return fmt.Errorf("%w: DBTrail cannot write into the folder %s: %v", errLocalDirInvalid, dir, err)
	}
	name := probe.Name()
	probe.Close()
	if err := os.Remove(name); err != nil {
		return fmt.Errorf("%w: DBTrail wrote into the folder %s but could not clean up after itself: %v", errLocalDirInvalid, dir, err)
	}
	return nil
}

// localCopyRequiredMsg refuses a request for a server with no local copy
// (#2431): every server keeps one, and S3 is kept beside it.
const localCopyRequiredMsg = "every server keeps a copy of its snapshots on this machine, with S3 beside it when set: local_copy can no longer be false"

// localDirRequiredMsg refuses a request that empties a server's folder.
const localDirRequiredMsg = "every server keeps a copy of its snapshots on this machine, so its folder cannot be emptied: send another folder, or leave baseline_dir out to keep this one"

// localDirWithS3Msg refuses a request that would give a server with no
// folder an S3 destination alone.
const localDirWithS3Msg = "every server keeps a copy of its snapshots on this machine, so an S3 destination needs a folder beside it: " +
	"send baseline_dir with it, or local_copy true in the server's snapshot settings for its default folder"

// LocalCopyAssignment is one server GiveEveryServerALocalCopy gave its
// default folder, or could not (Err set, the entry left as it was).
type LocalCopyAssignment struct {
	ID, Name, Dir string
	Err           error
	// Moved names the snapshots taken from the server's mirror into the
	// folder; MoveErr says why none or not all were (nil with Moved empty:
	// the mirror held none).
	Moved   []string
	MoveErr error
}

// GiveEveryServerALocalCopy gives every entry that keeps its snapshots only
// in S3 (a bucket and no folder: a file saved before #2431, or edited by
// hand) its default folder, creates it and saves the entry, then moves the
// complete snapshots its mirror holds into it, so SQL on its copy keeps
// reading what it read before. Only the process that takes the snapshots
// calls it; the registry is never changed on read. An entry that already has
// a folder, or has neither a folder nor a bucket, is not touched; a
// read-only registry (written by a newer version) is not touched at all.
// The returned list names what was done, for the log.
func (r *Registry) GiveEveryServerALocalCopy() []LocalCopyAssignment {
	if r.ReadOnly() {
		return nil
	}
	var out []LocalCopyAssignment
	for _, e := range r.List() {
		if strings.TrimSpace(e.BaselineS3) == "" || strings.TrimSpace(e.BaselineDir) != "" {
			continue
		}
		// The mirror is named by the entry as it is now: once it has a
		// folder it has none.
		mirror := r.CopyMirrorDir(e)
		a := LocalCopyAssignment{ID: e.ID, Name: e.Name, Dir: r.DefaultBaselineDir(e.ID)}
		if a.Dir == "" {
			a.Err = errors.New("this registry has no state directory to put the folder in")
			out = append(out, a)
			continue
		}
		fresh := !dirExists(a.Dir)
		if a.Err = prepareLocalSnapshotDir(a.Dir); a.Err == nil {
			e.BaselineDir = a.Dir
			if a.Err = r.Update(e); a.Err != nil && fresh {
				_ = os.RemoveAll(a.Dir) // made by this call, for an entry that did not take it
			}
		}
		if a.Err == nil {
			a.Moved, a.MoveErr = copymirror.MoveSnapshots(mirror, a.Dir)
		}
		out = append(out, a)
	}
	return out
}

// adoptsSnapshots refuses to point a server that removes old snapshots at a
// folder that already holds some (#1681): the next prune would remove every
// one past the count, and nobody chose that for those copies. A folder that
// cannot be listed is refused the same way, since whether it holds any is
// unknown. keep <= 0 (keep everything) never refuses. It is asked with or
// without an S3 destination (#2658): with one, the snapshots already there
// would be sent to it and then removed, which nobody chose either.
func adoptsSnapshots(dir string, keep int) error {
	if keep <= 0 {
		return nil
	}
	n, err := baseline.CountLocalSnapshots(dir)
	if err != nil {
		return fmt.Errorf("%w: DBTrail could not list the folder %s to check for snapshots already in it: %v", errLocalDirInvalid, dir, err)
	}
	if n > 0 {
		what := fmt.Sprintf("%d snapshots", n)
		if n == 1 {
			what = "1 snapshot"
		}
		return fmt.Errorf("%w: the folder %s already holds %s, and with Keep the newest at %d all but the newest %d would be removed. Empty Keep the newest to keep them all, or choose another folder", errLocalDirInvalid, dir, what, keep, keep)
	}
	return nil
}

// validLocalKeepNewest refuses a count the prune could not honor.
func validLocalKeepNewest(n int) error {
	if n < 0 || n > maxLocalKeepNewest {
		return fmt.Errorf("the number of snapshots to keep must be between 1 and %d, or 0 to keep them all", maxLocalKeepNewest)
	}
	return nil
}

// LocalKeepTargets is the ONE rule for which local folders the daemon prunes
// down to a keep-newest count (#1681), shared by the prune loop, the snapshot
// listing that reports the policy and the settings row that describes it, so
// none of them can announce a retention the loop does not apply, or miss one
// it does.
//
// A folder qualifies when exactly ONE server keeps its snapshots there
// (BaselineDir), that server has a count (LocalKeepNewest > 0), and the
// folder is not one of excluded (the daemon's own --baseline-dir). Whether
// the server also has an external destination does not matter (#2658): the
// count names the snapshots past it either way, and LocalKeepServer names
// the destination each of those must be confirmed against before it goes. A
// folder two servers share is never
// pruned: a snapshot does not record which server wrote it, so one server's
// newer copy of a table would count as the newest copy of the other's.
// Folders are compared after resolving symlinks, so a second spelling of the
// same folder is still the same folder. A folder that USED to be shared and
// still holds the other server's snapshots (heldNow) is never pruned
// either: the reason above outlives the sharing.
func LocalKeepTargets(entries []ServerEntry, excluded ...string) map[string]int {
	return localKeepTargetsWith(canonicalDir, entries, excluded...)
}

// localKeepTargetsWith is LocalKeepTargets with the way a folder is resolved
// handed in, so a caller holding resolved paths does not touch the disk.
func localKeepTargetsWith(canon func(string) string, entries []ServerEntry, excluded ...string) map[string]int {
	users := map[string]int{}
	for _, e := range entries {
		if e.BaselineDir != "" {
			users[canon(e.BaselineDir)]++
		}
	}
	blocked := map[string]bool{}
	for _, d := range excluded {
		if d != "" && !isS3Location(d) {
			blocked[canon(d)] = true
		}
	}
	out := map[string]int{}
	for _, e := range entries {
		if e.BaselineDir == "" || e.LocalKeepNewest <= 0 || heldNowWith(canon, e) {
			continue
		}
		if LocalKeepSharedS3(entries, e, excluded...) {
			continue
		}
		dir := canon(e.BaselineDir)
		if users[dir] > 1 || blocked[dir] {
			continue
		}
		out[dir] = e.LocalKeepNewest
	}
	return out
}

// isS3Location tells an S3 location from a folder among the excluded values.
func isS3Location(s string) bool { return strings.HasPrefix(strings.TrimSpace(s), "s3://") }

// LocalKeepSharedS3 reports whether e's S3 destination is also another
// server's, or one of excluded (the daemon's own --baseline-s3, passed among
// the excluded values as an s3:// location): the same prefix, trailing
// slashes aside, the comparison the write refusal uses (#1684, sameS3).
//
// Such a folder is never pruned to a count (#2658). The prune asks the
// bucket for <prefix>/<snapshot name>/_SUCCESS, and a snapshot name is the
// second its run started, with no per-server segment: two servers on one
// prefix and the same schedule write the same names, so the bucket would
// answer "I have it" for the OTHER server's upload, and a local snapshot
// whose own upload failed would be removed with no copy of it anywhere.
// Writes into a shared location are refused, but two entries can still be
// saved that way.
func LocalKeepSharedS3(entries []ServerEntry, e ServerEntry, excluded ...string) bool {
	mine := strings.TrimSpace(e.BaselineS3)
	if mine == "" {
		return false
	}
	for _, d := range excluded {
		if isS3Location(d) && sameS3(mine, strings.TrimSpace(d)) {
			return true
		}
	}
	for _, o := range entries {
		if o.ID != e.ID && sameS3(mine, strings.TrimSpace(o.BaselineS3)) {
			return true
		}
	}
	return false
}

// AgePruneSharedS3 reports whether the S3 prefix s3 is also the destination
// of a writer whose snapshots are kept in a folder other than dir, or in no
// folder at all: another server's entry, or the daemon's own --baseline-dir
// and --baseline-s3 pair (globalDir, globalS3). Prefixes compare as sameS3
// does (trailing slashes aside, surrounding spaces ignored), folders as
// canonicalDir resolves them.
//
// Such a folder is never pruned by age either (#2675), for the reason a
// shared destination is never pruned to a count (LocalKeepSharedS3): the
// prune asks the bucket for <prefix>/<snapshot name>/_SUCCESS, a snapshot
// name has no server in it, and two writers on one prefix and one schedule
// write the same names, so the bucket confirms the other writer's upload.
// The writer's identity cannot be asked instead: both uploads land at the
// SAME keys, so the bucket holds one set of files for the name, not one per
// writer.
//
// Writers that share both the prefix AND the folder are one set of
// snapshots (the startup migration gives servers the daemon's own pair), so
// a name exists once in the folder and nothing is confirmed for another
// folder. That is not counted as shared here.
func AgePruneSharedS3(entries []ServerEntry, dir, s3, globalDir, globalS3 string) bool {
	return agePruneSharedS3With(canonicalDir, entries, dir, s3, globalDir, globalS3)
}

// agePruneSharedS3With is AgePruneSharedS3 with the way a folder is resolved
// handed in.
func agePruneSharedS3With(canon func(string) string, entries []ServerEntry, dir, s3, globalDir, globalS3 string) bool {
	mine := strings.TrimSpace(s3)
	if mine == "" {
		return false
	}
	other := func(d, p string) bool {
		return sameS3(mine, strings.TrimSpace(p)) && !sameDirWith(canon, dir, d)
	}
	if other(globalDir, globalS3) {
		return true
	}
	for _, o := range entries {
		if other(o.BaselineDir, o.BaselineS3) {
			return true
		}
	}
	return false
}

// LocalKeepServer is the ONE server that keeps its snapshots in dir, a folder
// LocalKeepTargets named, in the spelling it returned. Its S3 destination,
// when it has one, is what a snapshot past the count must be confirmed
// against before it is removed (#2658).
func LocalKeepServer(entries []ServerEntry, dir string) (ServerEntry, bool) {
	for _, e := range entries {
		if e.BaselineDir != "" && canonicalDir(e.BaselineDir) == dir {
			return e, true
		}
	}
	return ServerEntry{}, false
}

// LocalKeepBlocked reports whether e's folder is one LocalKeepTargets refuses
// to prune whatever e's count says: shared with another server, once shared
// and still holding its snapshots, or the daemon's own folder. The settings
// row says so instead of promising a count.
func LocalKeepBlocked(entries []ServerEntry, e ServerEntry, excluded ...string) bool {
	if e.BaselineDir == "" {
		return false
	}
	if heldNow(e) {
		return true
	}
	if LocalKeepSharedS3(entries, e, excluded...) {
		return true
	}
	dir := canonicalDir(e.BaselineDir)
	for _, d := range excluded {
		if d != "" && !isS3Location(d) && canonicalDir(d) == dir {
			return true
		}
	}
	n := 0
	for _, o := range entries {
		if o.BaselineDir != "" && canonicalDir(o.BaselineDir) == dir {
			n++
		}
	}
	return n > 1
}

// FolderKeepsEverySnapshot reports whether no cleanup reaches dir: neither a
// count (LocalKeepTargets) nor an age, which needs the folder paired with an
// S3 destination that is not shared with another writer. ageSet is whether an
// age retention is in force. It states the plan consoleapp.prunePlan builds,
// and a test there holds the two together. It decides nothing: the pages use
// it to say that a folder grows until someone sets a limit (#2475).
func FolderKeepsEverySnapshot(entries []ServerEntry, dir, globalDir, globalS3 string, ageSet bool) bool {
	return folderKeepsEveryWith(canonicalDir, entries, dir, globalDir, globalS3, ageSet)
}

// folderKeepsEveryWith is FolderKeepsEverySnapshot with the way a folder is
// resolved handed in: the pages pass paths already resolved in the background,
// because resolving a folder on a disk that stopped answering never returns.
func folderKeepsEveryWith(canon func(string) string, entries []ServerEntry, dir, globalDir, globalS3 string, ageSet bool) bool {
	if localKeepTargetsWith(canon, entries, globalDir, globalS3)[canon(dir)] > 0 {
		return false
	}
	if !ageSet {
		return true
	}
	aged := func(d, s3 string) bool {
		return s3 != "" && sameDirWith(canon, d, dir) && !agePruneSharedS3With(canon, entries, d, s3, globalDir, globalS3)
	}
	if aged(globalDir, globalS3) {
		return false
	}
	for _, e := range entries {
		if aged(e.BaselineDir, e.BaselineS3) {
			return false
		}
	}
	return true
}

// markHeldFolders marks, in after, every entry left ALONE in a folder that
// before had more than one server (#1681): the others' snapshots are still in
// it, and a snapshot does not say which server wrote it. The registry calls it
// on every update and delete, the only two ways a folder stops being shared
// (a delete, an answer of no, or a move elsewhere). Marking is the safe
// direction: a held folder keeps every snapshot until its server moves to a
// new folder. Callers hold the registry lock.
func markHeldFolders(before, after []ServerEntry) {
	count := func(list []ServerEntry) map[string]int {
		n := map[string]int{}
		for _, e := range list {
			if e.BaselineDir != "" {
				n[canonicalDir(e.BaselineDir)]++
			}
		}
		return n
	}
	was, now := count(before), count(after)
	for i := range after {
		if after[i].BaselineDir == "" {
			continue
		}
		d := canonicalDir(after[i].BaselineDir)
		if was[d] > 1 && now[d] == 1 {
			after[i].LocalKeepHeldDir = after[i].BaselineDir
		}
	}
}

// heldNow reports whether e's current folder is the one the registry marked
// held (LocalKeepHeldDir).
func heldNow(e ServerEntry) bool { return heldNowWith(canonicalDir, e) }

func heldNowWith(canon func(string) string, e ServerEntry) bool {
	return e.BaselineDir != "" && e.LocalKeepHeldDir != "" && canon(e.BaselineDir) == canon(e.LocalKeepHeldDir)
}

// sameDirWith is sameDir with the way a folder is resolved handed in.
func sameDirWith(canon func(string) string, a, b string) bool {
	return a != "" && b != "" && canon(a) == canon(b)
}

// CanonicalDir is canonicalDir for the callers outside this package that
// compare a folder with the ones LocalKeepTargets names.
func CanonicalDir(p string) string { return canonicalDir(p) }

// canonicalDir is the folder a path names, symlinks resolved; a path that
// cannot be resolved (not created yet) is compared as cleaned text.
func canonicalDir(p string) string {
	if r, err := filepath.EvalSymlinks(p); err == nil {
		return r
	}
	return filepath.Clean(p)
}
