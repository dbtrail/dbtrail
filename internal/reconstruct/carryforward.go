package reconstruct

import (
	"context"
	"errors"
	"fmt"
	"github.com/dbtrail/dbtrail/internal/carrystore"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"syscall"

	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/keyidx"
)

// carryForward publishes a table into a new Parquet snapshot by taking the
// previous snapshot's file as-is, for the case where the delta window held no
// events for that table at all.
//
// # Why this is correct rather than a shortcut
//
// The fold that would otherwise run has an empty change map, so its output is
// the baseline's rows in the baseline's own encoding: the same bytes, minus
// whatever a re-encode would perturb. What makes carrying the file forward
// safe, though, is not that the rows match but that the ANCHOR travels with
// them. Each table's Parquet footer holds its own
// bintrail.baseline_binlog_file / _position, so a table with no deltas has an
// anchor that still points exactly at where its deltas resume. The next fold
// picks up from there and finds the same nothing.
//
// Snapshot DISCOVERY does not read that footer: findBaselineLocal derives a
// snapshot's time from its directory name. So a file carried into a newer
// directory is discovered at the newer time, which is what makes this work
// without rewriting the footer — and rewriting it is not cheap, since a
// Parquet footer is not practically editable in place and re-emitting the file
// costs about what the fold costs.
//
// # What must stay ahead of this
//
// "No row events" is NOT the same as "nothing happened": a TRUNCATE, DROP or
// RENAME emits no row events at all. CheckDestructiveDDL covers the window and
// REFUSES, and it runs at step 3b, before the change map exists. This must
// stay behind it. The same ordering gives the stale-schema and capture-gap
// refusals for free.
//
// The chain stays continuous across cycles: this run checked from the source
// snapshot's time and publishes at the new one, so the next run checking from
// the new time skips no window.
//
// The stale-schema check (3a-bis) is likewise ahead of this and likewise
// refuses. The capture-gap check is NOT, in the sense that matters: under
// --allow-gaps it reports and proceeds, which is why carryForwardEligible
// takes the finding rather than relying on the ordering.
//
// # Integrity
//
// The source is validated against its own snapshot's _MANIFEST before it is
// linked or copied. Skipping that would let a corrupt file propagate into a
// fresh snapshot and be re-certified under the new manifest (the manifest
// writer reuses the source manifest's digest for a linked file, #1717), which
// is worse than reading it: the merge path validates on read
// (materializeBaselineLocal), so carrying forward without validating would be
// the one route into a snapshot that bypasses the check.
//
// The check is ValidateLocalFileOnce (#2517): the guarantee is kept, the
// repetition is dropped. A base is read whole and hashed when it is new to
// the process (its identity, device + inode + size + mtime, is not in the
// memo), when its snapshot's manifest lists a digest other than the one the
// memo matched, and when its last check is older than the memo's TTL (about
// a week, spread per file). A file carried forward by hard link keeps all
// four, so the base this refresh links into snapshot N+1 is the inode the
// process verified, or wrote, at snapshot N (the manifest writer remembers
// what it hashed), and it is not read again; before this every refresh
// re-read every base end to end, on a host whose bases exceed RAM about two
// thirds of the refresh. A rewritten base is a new inode with a new digest
// in its manifest, which is what covers the writers' rewrites. The copy
// fallback below is a new inode too: the manifest writer hashes it (nothing
// to reuse, #1717) and remembers it. Corruption that appears on the disk
// between a check and the TTL's end changes none of the four and is not
// seen until then; the digest reuse re-certifies the same inode under each
// new manifest for that long. Within one process every reader of a base
// shares the memo, except the compaction job (consoleapp, deliberate: it is
// the one path where bytes it reads become a freshly certified file, and
// its full read is the daemon's real periodic re-check) and `query
// --include-snapshot`.
//
// What that check does NOT do is worth stating: ValidateLocalFileOnce, like
// ValidateLocalFile, passes when the snapshot has no manifest at all, or lists
// no entry for this file. It catches a CRC mismatch, not an absent guarantee.
// A legacy snapshot with no manifest is carried forward unverified, exactly
// as the merge path would read it unverified.
//
// # Hard link, then copy
//
// A link is tried first because the whole point is to stop paying for bytes
// that did not change. Under the daemon loop the old and new snapshot
// directories live under one baseline root and therefore one filesystem, so it
// normally succeeds. That is a property of the loop, not of the function: the
// CLI's `baseline refresh --baseline-dir /a --output /b` is a documented shape
// and puts the two on different devices, which is what the copy path is for.
// Snapshot files are written once and never modified in place, so sharing an
// inode between two snapshots is safe. The copy fallback covers a filesystem
// that has no links and the cross-device case.
//
// One consequence to know: a prune that removes the older snapshot will not
// reclaim a linked file's bytes while the newer one still references it. That
// is correct (the data is still in use) but it means the prune pass behind
// `bintrail baseline --baseline-retain` reports reclaimed bytes it did not
// reclaim: it sums file sizes, and a shared inode's blocks are counted whole.
//
// `du` is the narrower hazard it is tempting to state too broadly: one `du`
// over the baseline root tracks inodes within its own traversal and reports the
// truth. It is a `du` run per snapshot directory, as separate invocations, that
// counts the shared file twice.
// linkFile is os.Link, indirected so a test can drive the copy fallback.
//
// Every test machine has one filesystem, so os.Link always succeeds and the
// copy branch never ran anywhere: replacing copyFile's call with `return nil`
// published a snapshot MISSING the table's Parquet file and passed both tiers.
// A missing file is not caught until a later reconstruct, verify or drill trips
// over it, which is a long way from here.
var linkFile = carryLink

// carryLink gives src the name dst without copying it: a hard link, or on a
// network file system a symbolic link to the one stored file (carrystore,
// #3747), which leaves the file's link count, and so its change time, alone.
// Either way dst is the file src names, which is all a caller here relies on.
func carryLink(src, dst string) error {
	_, err := carrystore.Carry(src, dst)
	return err
}

// carryForward reports HOW it published as well as whether it did: linked is
// true only when the destination shares the source's inode, which is the only
// arm that saves disk. The copy arm is still a reuse (no fold ran, no source
// was read), but every byte was written again — collapsing the two is how the
// console came to confirm a disk saving the daemon log denied (#1578).
func carryForward(ctx context.Context, srcPath, snapshotDir, schema, table string) (linked bool, err error) {
	dst := filepath.Join(snapshotDir, schema, table+".parquet")
	linked, err = carryForwardFile(ctx, srcPath, dst, true)
	if err != nil {
		return false, err
	}
	carryKeyIndex(srcPath, dst, linked, schema, table)
	return linked, nil
}

// carryKeyIndex carries the key index beside srcPath (#2496) to beside dst,
// the base just carried forward, so the next refresh over dst resolves its
// keys through it instead of scanning. Only by hard link, and only an index
// Bound ties to srcPath: the index is bound to the base's inode, so a COPIED
// base (the other arm) gets none, and is remembered (rememberNoIndex) as a
// base the lookup must not build beside: a copy has a new inode and
// modification time at every refresh, so a build beside it would be paid
// at every refresh (15 s and 1.5 GB per 61 M-row table, every five
// minutes); the copy is read through DuckDB until the snapshot folders
// share a filesystem. Nothing here fails the table: an absent index is a
// Debug line, a copy is a Debug line, a link that cannot be made is a Debug
// line; a damaged or unbound index beside the previous base is a WARN once
// per carry, naming the file, because that is damage worth knowing about;
// the next refresh builds a new one beside the carried base. Bound
// reads the header, the skip table and their CRC, not the body (that is
// the whole index, per table, per refresh): a block with a bad CRC is found
// by the lookup that reads it, which replaces the index.
func carryKeyIndex(srcPath, dst string, linked bool, schema, table string) {
	src, out := keyidx.PathFor(srcPath), keyidx.PathFor(dst)
	if err := os.Remove(out); err != nil && !os.IsNotExist(err) {
		slog.Debug("carry forward: could not remove a key index beside the destination", "path", out, "error", err)
	}
	if _, err := os.Stat(src); err != nil {
		slog.Debug("carry forward: no key index beside the previous file; the next refresh builds one beside the carried file", "schema", schema, "table", table, "path", src)
		return
	}
	if !linked {
		rememberNoIndex(dst)
		slog.Debug("carry forward: the file was copied, so its key index is not carried (an index is bound to one inode) and none is built beside the copy; the base is read through DuckDB until the snapshot folders share a filesystem", "schema", schema, "table", table, "path", src)
		return
	}
	ok, err := keyidx.Bound(srcPath)
	switch {
	case err != nil:
		slog.Warn("carry forward: the key index beside the previous file is not usable and is not carried; the next refresh builds a new one beside the carried file; remove it to silence this",
			"schema", schema, "table", table, "path", src, "error", err)
		return
	case !ok:
		slog.Warn("carry forward: the key index beside the previous file is not bound to it and is not carried; the next refresh builds a new one beside the carried file; remove it to silence this",
			"schema", schema, "table", table, "path", src)
		return
	}
	if err := linkFile(src, out); err != nil {
		slog.Debug("carry forward: could not link the key index beside the carried file; the next refresh builds one there", "schema", schema, "table", table, "src", src, "dst", out, "error", err)
	}
}

// carryForwardFile is carryForward for one file at an explicit destination:
// the base, or one file of a table delta's chain (#1718), which travel the
// same way. validate runs the manifest check on the source first
// (ValidateLocalFileOnce: a read per process per identity, #2517); a caller
// that just validated the file (readTableDelta, over every pair of a chain)
// passes false rather than resolve the manifest twice per refresh.
// A caller passing validate=false asserts that srcPath was already validated
// against its snapshot's manifest in this run (readTableDelta does, for every
// pair of a chain): the manifest writer reuses that manifest's digest for the
// linked file (#1717), which is only right for a file that was checked
// against it.
func carryForwardFile(ctx context.Context, srcPath, dst string, validate bool) (linked bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if validate {
		if err := baselineintegrity.ValidateLocalFileOnce(srcPath); err != nil {
			return false, fmt.Errorf("validate the snapshot being carried forward: %w", err)
		}
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return false, err
	}
	// Remove before writing, and the reason is the COPY path rather than the
	// link path. os.Create truncates, and after a carry-forward the destination
	// may share an inode with a file an OLDER snapshot still references, so
	// truncating in place would empty that one too. Unlinking first breaks the
	// share before anything is written. (os.Link would also fail with EEXIST,
	// though reconstruct's leftovers refusal already rules that out.)
	if err := os.Remove(dst); err != nil && !os.IsNotExist(err) {
		return false, err
	}
	linkErr := linkFile(srcPath, dst)
	if linkErr == nil {
		return true, nil
	}
	// The copy is the designed fallback, not a failure, so the error is never
	// returned. The LEVEL splits by cause, because the two causes are worlds
	// apart. A cross-device destination is the documented shape (`--baseline-dir
	// /a --output /b`): it copies by design, every time, and saying so at Warn
	// would be a line per table per cycle forever. Anything else, a permission
	// or a filesystem with no links, silently costs the operator the exact
	// rewrite the opt-in was taken to avoid, and Debug is below the console
	// binary's default level, so it would never be said at all.
	if errors.Is(linkErr, syscall.EXDEV) {
		slog.Debug("carry forward: source and destination are on different filesystems, copying instead",
			"src", srcPath, "dst", dst)
	} else {
		slog.Warn("carry forward: could not hard link, so the file was COPIED and no disk space was saved. "+
			"Reusing an unchanged table is meant to avoid rewriting it; a copy still writes every byte.",
			"src", srcPath, "dst", dst, "error", linkErr)
	}
	return false, copyFile(srcPath, dst)
}

// carryForwardEligible reports whether a table can be published by carrying its
// previous file forward instead of folding.
//
// # On unless turned off
//
// enabled is the daemon's --baseline-carry-forward-unchanged, on by default
// since #1681 (the one-shot CLI commands still opt in). The output
// is the same rows either way, but the REPRESENTATION on disk is not: carrying
// a file forward can leave two snapshots sharing one inode (a hard link where
// the filesystem allows one, a copy otherwise), so a prune reports space it
// will not reclaim while the newer snapshot references it, and one snapshot
// ends up holding tables anchored at different binlog coordinates. Those are
// reporting costs, not correctness ones, for a loop that would otherwise
// rewrite terabytes to apply a handful of rows, which is why #1681 made them
// the default rather than a question.
//
// # A known capture gap disqualifies the table
//
// This is the same trap as TRUNCATE, one step further along, and it is worth
// stating separately because the refusal that closes it does not refuse.
// CheckDestructiveDDL returns an error and stops the run. CheckCaptureGapStatus
// under --allow-gaps returns the FINDING and lets the run continue, so a gap
// reaches this point as a value rather than as an abort.
//
// Two things go wrong if it is ignored. The events in the gap are permanently
// lost, so an empty change map no longer means the table was untouched: the
// missing events may be exactly this table's, and carrying the previous file
// forward would republish a state the source has moved on from while the
// summary calls it "unchanged".
//
// And the marker would vanish. A gap the run proceeded over is stamped into
// the new snapshot as bintrail.capture_gap by the merge path, which this
// branch skips, so a carried file would arrive in the new snapshot carrying no
// record that its window was knowingly incomplete. That inheritance exists so
// nobody has to reconstruct the provenance chain by hand (#1170).
//
// Falling through to the fold costs a rewrite and gets both right: the rows are
// re-emitted and the stamp is written.
//
// S3 sources are excluded deliberately rather than incidentally. A refresh
// writes Parquet to a filesystem, and the daemon-wide interval loop is always
// local-to-local; since #1539 a per-server scheduled fold on an S3-backed
// server reads its previous snapshot from the BUCKET, where carrying a file
// forward would mean downloading it — an S3 source would have to be downloaded, which buys the
// re-encode back and reintroduces the cost this avoids. Those runs take the
// ordinary merge path, which is correct, just not free.
func carryForwardEligible(enabled bool, format, srcPath string, changes int, capGap *CaptureGap) bool {
	// Mydumper output is a SQL dump for a human to load, not a snapshot to be
	// discovered, so there is no previous file to carry: the rows still have
	// to be emitted.
	return enabled && format == OutputFormatParquet && changes == 0 && capGap == nil &&
		!strings.HasPrefix(srcPath, "s3://")
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	// Close before returning success: a deferred close would drop a write
	// error on a file this snapshot is about to certify in its manifest.
	return out.Close()
}
