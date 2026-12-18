package console

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/dbtrail/dbtrail/internal/hiderules"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/reconstruct"
	"github.com/dbtrail/dbtrail/internal/storage"
	"github.com/dbtrail/dbtrail/internal/views"
)

// errNoViewSources: the selected server has neither archived partitions nor a
// baseline snapshot — there is no Parquet layout to describe (views.sql) or to
// query (the SQL panel).
var errNoViewSources = errors.New("this server has no archived partitions and no baseline snapshot yet")

// The refusals of GET /api/views.sql that `bintrail-console views` tells
// apart, so it can name the terminal's fix instead of the web page's. Shared
// by both sides, so a reworded refusal cannot quietly lose its fix.
var (
	// ViewsNothingToDescribe: the server has neither archives nor a
	// snapshot (404).
	ViewsNothingToDescribe = errNoViewSources.Error() + "; nothing to generate views over"
	// ViewsNoViewPrefix starts the refusal of a file that would define no
	// view at all, the change log left out and no snapshot to build state
	// views from (404).
	ViewsNoViewPrefix = "this would define no view at all"
	// ViewsNoSnapshotNoViewPrefix starts the one of those refusals whose
	// fix is the change log: no snapshot, and the change log left out.
	ViewsNoSnapshotNoViewPrefix = ViewsNoViewPrefix + ": no baseline snapshot was found"
	// ViewsNoPortableBaselinePrefix starts the refusal of portable_baseline
	// on a server with one snapshot location (422).
	ViewsNoPortableBaselinePrefix = "this server has no S3 snapshot prefix to read from"
)

// sqlNoCopyMessage refuses a statement on the copy of such a server.
var sqlNoCopyMessage = errNoViewSources.Error() + "; there is no copy to run SQL on yet"

// buildViewsInput resolves the selected server's Parquet layout — archive
// sources from archive_state plus the NEWEST baseline snapshot's tables — into
// the generator input shared by GET /api/views.sql and the SQL panel. A
// baseline root that is configured but unlistable is an upstream fault worth
// viewsRequest is what the reader asked the download for, kept apart from what
// this server can actually offer. Every field defaults to the cheap, local,
// nothing-extra answer, so a zero value is the file a first-time reader gets.
type viewsRequest struct {
	// PortableArchives names each archive by its registered S3 location where
	// one exists, instead of this host's local copy. The download runs on the
	// operator's machine, where the local copy is not there (#1456).
	PortableArchives bool
	// OmitEvents leaves out the events view. A PARAMETER rather than something
	// the caller sets afterwards: NeedsS3 asks whether the rendered file reads
	// any s3:// path, and the events view is the half that reads the archives.
	// Set after buildViewsInput returns, that gate ran with the zero value and
	// a default download 502'd over an S3 variable its file never touches,
	// while the CLI, which knows before it asks, did not.
	OmitEvents bool
	// PinSnapshot binds the state views to the snapshot discovered now instead
	// of letting them follow a later one (#1484).
	PinSnapshot bool
	// PortableBaseline reads the state views out of this server's S3 backup
	// prefix instead of its local backup directory (#1551).
	//
	// Only meaningful when the server has BOTH, which is exactly when
	// bundle.baselineFallbackSrc is set: with one location there is no choice
	// to make, and emitting a location the snapshots were never written to
	// produces a file whose every state view fails to resolve.
	PortableBaseline bool
	// S3Baseline reads the state views from whichever of this server's two
	// snapshot locations is the S3 one, the primary on a server with only a
	// bucket and the fallback on one that also keeps a local folder (#2014).
	// The Overview's dashboards card asks for it: the file goes to a teammate,
	// and only the bucket is reachable from there. With no S3 location the
	// input names no baseline at all, never the local folder in its place.
	S3Baseline bool
	// StateOnly skips the archive half entirely: no archive_state read, no
	// archive bucket in the region detection. Set with OmitEvents by a caller
	// whose file never reads the archives, so a bucket the file does not touch
	// cannot make the region ambiguous and leave the secret unpinned (#2014).
	StateOnly bool
	// ForStatement marks the input for one SQL statement on the copy
	// (#2026), not for a downloaded file: the header notes nobody reads are
	// not computed, in particular the listing of the OTHER snapshot
	// location (an S3 listing with a 15 s timeout on a server that keeps
	// snapshots both locally and in S3), which exists to tell a file's
	// reader that a newer snapshot lives elsewhere.
	ForStatement bool
	// LocalCopy reads the state views from where SQL on the copy reads them
	// (bundle.sqlCopySource): for a server whose snapshots are only in S3,
	// the local mirror once it holds one (#2302). Set by the SQL surfaces
	// alone. A downloaded file never sets it: the mirror's paths exist on
	// this host only.
	LocalCopy bool
	// SnapshotAt pins the state views to that snapshot instead of the
	// newest (#2210): SQL on the copy answers from an earlier copy when the
	// newest one holds more unmerged changes than a statement can merge.
	// Zero means the newest, as before. A snapshot that is not there is an
	// error, never a silent fall back to the newest.
	SnapshotAt time.Time
	// ApplyHidden applies the server's hidden rules (#2529): set by the
	// surfaces that run statements for a reader (SQL on the copy, the
	// MySQL-protocol port, the MCP sql tool) and never by a downloaded
	// views file, which the operator's own DuckDB reads directly. Rules
	// this build cannot enforce fail the build with a *hiddenRulesError.
	ApplyHidden bool
}

// hiddenRulesError refuses a statement on a server whose stored hidden rules
// this build cannot enforce (hiderules.Load): serving it without them would
// show what someone asked to hide.
type hiddenRulesError struct{ err error }

func (e *hiddenRulesError) Error() string {
	return "this server's statements are refused: " + e.err.Error()
}

// hiddenRulesFor loads the CURRENT hidden rules of b's server from the
// registry, never from the bundle, so an edit governs the next statement of
// a connection that is already open. The command-line server has none.
func (s *Server) hiddenRulesFor(b *bundle) (*hiderules.Set, error) {
	if b == nil || b.serverID == "" || b.serverID == bootServerID || s.cm == nil || s.cm.reg == nil {
		return nil, nil
	}
	e, ok := s.cm.reg.Get(b.serverID)
	if !ok {
		// The entry is gone (deleted, or a bundle outliving it): its rules
		// cannot be known, so nothing is served under none.
		return nil, &hiddenRulesError{errors.New("the server is no longer in the registry, so its hidden rules cannot be read")}
	}
	set, err := hiderules.Load(e.Hidden)
	if err != nil {
		return nil, &hiddenRulesError{err}
	}
	return set, nil
}

// naming, not a degrade: silently dropping the baseline half would hand over a
// layout missing every state view.
//
// req is what the reader asked for. Its two "portable" fields are DIFFERENT
// axes over different halves of the file, and the names are spelled out rather
// than shared because conflating them silently emits the wrong paths: archives
// feed the events view, baselines feed the state views, and a server can have
// its archives in S3 while its backups are on local disk or the reverse.
func (s *Server) buildViewsInput(ctx context.Context, b *bundle, req viewsRequest) (views.Input, error) {
	var hidden *hiderules.Set
	if req.ApplyHidden {
		set, err := s.hiddenRulesFor(b)
		if err != nil {
			return views.Input{}, err
		}
		hidden = set
	}
	in, err := s.buildViewsInputAll(ctx, b, req)
	if err != nil {
		return in, err
	}
	views.ApplyHidden(&in, hidden)
	return in, nil
}

// buildViewsInputAll is buildViewsInput before the hidden rules.
func (s *Server) buildViewsInputAll(ctx context.Context, b *bundle, req viewsRequest) (views.Input, error) {
	portable, omitEvents, pinSnapshot := req.PortableArchives, req.OmitEvents, req.PinSnapshot
	in := views.Input{
		GeneratedAt: time.Now().UTC(),
		Version:     s.version,
		OmitEvents:  omitEvents,
	}
	// LiveLegHowTo is deliberately NOT set any more. It existed because this
	// reader had a checkbox and "a flag they cannot pass is not remediation"
	// (see the field's own doc). The card no longer offers the live leg, so
	// that reader has no control, and the generator's own wording — regenerate
	// with `bintrail views --include-live` — became the truthful route rather
	// than the fallback. Leaving the override in place would point at a box
	// that does not exist, which is the exact failure the constant was added
	// to prevent, in the other direction.
	//
	// LiveLegUnavailable still matters and is still per-server: a server this
	// console cannot reach by host and port cannot carry the leg from ANY
	// surface, so the note must not send its reader to the CLI either.
	if !consoleCanOfferLiveLeg(b) {
		in.LiveLegUnavailable = true
	}
	var archiveErr error
	if !req.StateOnly {
		in.ArchiveSources, archiveErr = consoleArchiveSources(ctx, b.db, portable)
	}
	in.PortableRouting = portable && !req.StateOnly
	in.ArchivesNotAsked = req.StateOnly
	in.ArchiveDiscoveryFailed = archiveErr != nil
	if archiveErr == nil && !req.StateOnly {
		// Per-column-set groups (#1535): whether a statement over the events
		// view waits on EVERY archived file's footer or on one per schema.
		// The wait this saves is the operator's in a downloaded file, and the
		// SQL card's and the MySQL-protocol port's for every statement that
		// names events (they install these views per statement, #2026).
		//
		// A failure to read the column sets is NOT fatal and NOT reported as
		// discovery failure: the sources resolved, so the file is honest with
		// the globbed leg it has always carried. Only the speed is lost.
		groups, ungrouped, err := query.ArchiveGroups(ctx, b.db, in.ArchiveSources)
		if err != nil {
			slog.Warn("console: could not read archived column sets; the events view keeps the globbed bind",
				"error", err)
		} else {
			in.UngroupedPartitions = ungrouped
			if ungrouped == 0 {
				// Its own loop rather than a shared helper, deliberately: the
				// CLI half has one too, and a test on each surface is what
				// keeps one of them from silently losing the grouping.
				in.ArchiveGroups = make([]views.ArchiveGroup, len(groups))
				for i, g := range groups {
					in.ArchiveGroups[i] = views.ArchiveGroup{Columns: g.Columns, Files: g.Files}
				}
			}
		}
	}
	baseSrc := b.baselineSrc
	mirrored := req.LocalCopy && b.usesSQLMirror()
	if mirrored {
		baseSrc = b.sqlMirrorDir
	}
	baseUnreadable := 0
	if req.PortableBaseline && b.baselineFallbackSrc != "" {
		// Read from the bundle, never from the request: the two locations this
		// server actually has are the only two it can be asked for, so a
		// request cannot name a prefix nothing was written to.
		baseSrc = b.baselineFallbackSrc
	}
	if req.S3Baseline {
		baseSrc = bundleBaselineS3(b)
	}
	if baseSrc != "" {
		in.BaselineSource = baseSrc
		files, skipped, err := reconstruct.ListBaselinesReport(ctx, baseSrc)
		if err != nil {
			return views.Input{}, fmt.Errorf("list baselines: %w", err)
		}
		// A partial read of the file's OWN location (#1601): the newest
		// snapshot this file pins may not be the newest one there. Carried
		// into the header, since silence reads as "this is the newest".
		in.BaselineUnreadable = skipped
		baseUnreadable = skipped
		if !req.SnapshotAt.IsZero() && !slices.ContainsFunc(files, func(f reconstruct.BaselineFile) bool { return f.SnapshotTime.Equal(req.SnapshotAt) }) {
			if mirrored {
				// The mirror keeps the newest snapshots only, and its path
				// is this host's: name neither as where to look.
				return views.Input{}, fmt.Errorf("the snapshot of %s is only in S3; the local mirror SQL reads keeps the newest ones",
					req.SnapshotAt.UTC().Format(time.RFC3339))
			}
			return views.Input{}, fmt.Errorf("no snapshot of %s under %s", req.SnapshotAt.UTC().Format(time.RFC3339), baseSrc)
		}
		if len(files) > 0 {
			newest := files[0].SnapshotTime // ListBaselines returns newest first
			if !req.SnapshotAt.IsZero() {
				newest = req.SnapshotAt
			}
			in.BaselineSnapshot = newest
			// #1571: this file pins ONE location, so a newer snapshot in the
			// other one is invisible to its reader. Not merged -- the state
			// views resolve paths under a single root, and a mixed file
			// resolves for nobody. Named instead, best-effort.
			// Not for the mirror either: its "other location" is the bucket
			// it follows, and being a little behind it is what a mirror is.
			if other := otherBaselineSource(b, baseSrc); other != "" && !req.ForStatement && !mirrored {
				octx, cancel := context.WithTimeout(ctx, baselineListTimeout)
				othersFiles, oskipped, oerr := reconstruct.ListBaselinesReport(octx, other)
				cancel()
				newerThere := len(othersFiles) > 0 && othersFiles[0].SnapshotTime.After(newest)
				switch {
				case oerr != nil || (oskipped > 0 && !newerThere):
					// A location that answered in part is an unanswered
					// question for THIS purpose (#1601): the snapshot it could
					// not read may be the newer one. A newer snapshot it DID
					// read is still reported below, as the more useful fact.
					slog.Warn("console: could not check the other snapshot location in full for a newer snapshot; the generated file says the check did not answer",
						"source", other, "error", oerr, "unreadable_directories", oskipped)
					// Carried into the file, not swallowed: a header that says
					// nothing reads as "the other location holds nothing
					// newer", and that reader stops looking.
					in.NewerElsewhereUnchecked = other
				case newerThere:
					in.NewerElsewhere = othersFiles[0].SnapshotTime
					in.NewerElsewhereSource = other
					// The route, not just the fact (#1551 gave the download a
					// control for exactly this). Named only when the toggle
					// moves the reader TOWARD the newer snapshot: with the box
					// already ticked, the newer snapshot is the local one, and
					// telling this reader to untick would hand a file of local
					// paths to someone who asked for one that travels. The
					// fact alone is right there; only the route is withheld.
					if !req.PortableBaseline && !req.S3Baseline {
						in.NewerElsewhereHowTo = `To read that one instead, tick "Works on another machine" and download again.`
					}
				}
			}
			for _, f := range files {
				if !f.SnapshotTime.Equal(newest) {
					continue
				}
				in.Baselines = append(in.Baselines, views.BaselineTable{
					Schema: f.Schema, Table: f.Table, Path: f.Path,
				})
			}
			// Table deltas (#1638), while Path is still the real path. Not
			// best-effort: without the mark a table with a delta renders as
			// the file alone, which is the table as it was when its chain
			// started, presented as the snapshot's state.
			if err := views.MarkTableDeltas(ctx, in.Baselines); err != nil {
				return views.Input{}, err
			}
			views.MarkPGPairsListed(ctx, in.Baselines) // PostgreSQL table deltas (#2757), same moment
			// The chain already merged into one pair beside the snapshots
			// (#2231), for the views of one statement only: a views file
			// outlives that pair, which goes when its snapshot is no longer
			// one of the newest.
			if req.ForStatement && req.PinSnapshot {
				views.MarkResolvedTableDeltas(in.Baselines)
			}
			// Column types for the state views' decimal casts. Best-effort and
			// memoized per snapshot; serves the download and the SQL panel
			// alike, both of which reach the same Parquet through the same
			// views.
			//
			// BEFORE the rewrite, and that order is the whole reason this is
			// not a bug: the memo is keyed by snapshot and matched back by
			// exact PATH, so a followed request and a pinned one would poison
			// each other's entry and ship every DECIMAL column uncast, blaming
			// a footer read that never failed. Both spellings name the same
			// file, since following only happens when the pointer names this
			// snapshot, so reading the pinned one costs nothing.
			s.resolveBaselineDecimals(ctx, &in)
			views.ApplyFollow(&in, baseSrc, pinSnapshot)
			views.UseNewestPointer(ctx, &in)
		}
	}
	if len(in.ArchiveSources) == 0 && len(in.Baselines) == 0 {
		if baseUnreadable > 0 {
			// Not "nothing here": the location holds snapshot directories
			// this process could not open (#1601). "No baseline yet" would
			// send the operator to take a backup they already have.
			err := fmt.Errorf("list baselines: %d snapshot director(y/ies) under %s could not be read (DBTrail's log has the error); nothing readable to generate views over", baseUnreadable, baseSrc)
			if archiveErr != nil {
				// Two things broke; name both, or the operator fixes the
				// permission and meets the second refusal cold.
				err = fmt.Errorf("%w; and the archive listing failed too: %v", err, archiveErr)
			}
			return views.Input{}, err
		}
		if archiveErr != nil {
			// Not "nothing archived": the registry could not be read, and
			// with no baseline half to carry the file there is nothing
			// honest to serve. Same 502-for-upstream-fault rule as an
			// unlistable baseline root.
			return views.Input{}, fmt.Errorf("read archive_state: %w", archiveErr)
		}
		return views.Input{}, errNoViewSources
	}
	// After the layout is known: a server whose archives are all local reads
	// nothing through httpfs, so an unrelated S3 variable must not 502 its
	// page. Where the file does name s3:// paths, the store this daemon reads
	// from is the store the file must name, and an invalid value is an
	// upstream fault worth reporting rather than a file that points at AWS.
	if in.NeedsS3() {
		ep, err := storage.S3EndpointFromEnv()
		if err != nil {
			return views.Input{}, fmt.Errorf("S3 endpoint configuration: %w", err)
		}
		in.S3Endpoint = ep
		// Only the stores of the buckets this layout reads. The table is
		// process-wide, one entry per bucket of EVERY server, and the file
		// leaves this host: another server's bucket name and its internal
		// endpoint are not this reader's business (#2014 review). A secret
		// for a bucket the file never reads would also do nothing.
		in.BucketStores = layoutBucketStores(in)
		// The region for this layout, when it was actually DETECTED (#1462).
		// Not "the region our own reads use": those fall back to the ambient
		// one and are right to, since they fail here and loudly. A file that
		// leaves the host pins nothing rather than a guess.
		in.ArchiveRegion, in.RegionAmbiguous = s.archiveRegion(ctx, in)
	}
	return in, nil
}

// parseIncludeLive reads the include_live parameter.
//
// isTrue is the house convention for a boolean query parameter and stays that
// everywhere else, but it treats every unrecognized value as false, and here
// false is not a harmless default: the reader gets a 200 and an archives-only
// file whose own note tells them to tick the box they believe they ticked.
// "on" is what a bare HTML checkbox posts, so it is a value a client really
// sends. An unrecognized value is refused with the ones that work.
func parseIncludeLive(v string) (bool, error) {
	return parseStrictInclude("include_live", "add the live index leg", v)
}

// parseIncludeEvents reads the include_events parameter (#1535). Same strictness
// and for the same reason as include_live: a silently-false unrecognized value
// hands back a 200 and a file missing the very view the reader asked for, and
// the file's own note then tells them to ask for it.
func parseIncludeEvents(v string) (bool, error) {
	return parseStrictInclude("include_events", "add the events view", v)
}

func parseStrictInclude(name, does, v string) (bool, error) {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "":
		return false, nil
	case "1", "true":
		return true, nil
	case "0", "false":
		return false, nil
	}
	return false, fmt.Errorf("%s=%q is not a value this route understands; "+
		"use %s=1 to %s, or leave it out", name, v, name, does)
}

// handleViewsSQL serves GET /api/views.sql: the same DuckDB view definitions
// `bintrail views` generates, with the paths resolved from the selected
// server's bundle.
//
// The point of the surface is what it is NOT. The console executes no SQL and
// gains no query engine here — it hands the operator a text file their own
// DuckDB runs, in their own process, on their own machine, against their own
// Parquet. That is why the "unrestricted SQL over the lake" the UI advertises
// costs nothing to secure: there is no sandbox to escape, no timeout to tune
// and no result cap to argue about, because none of it runs in the daemon.
//
// Deliberately NOT audited. ext.Record's contract covers surfaces that serve
// historical ROW DATA; this emits view definitions — paths and column names,
// with no row ever read — the same metadata-only class as `status`. Recording
// it would report a data access that did not happen.
func (s *Server) handleViewsSQL(w http.ResponseWriter, r *http.Request) {
	b := s.resolveOr(w, r)
	if b == nil {
		return
	}

	// An active data profile refuses this file, exactly as it refuses the
	// baseline listing (#1075). The reasoning is the same and it is not about
	// the bytes: RBAC redaction happens in the console's own read path, and this
	// file is a map straight past it — a ready-made schema over the unredacted
	// Parquet the profile exists to withhold. Whether the session ALSO has
	// filesystem or S3 access is not the console's judgement to make; handing
	// over the map is.
	if sessionRestricted(r) {
		recordProfileGateDeny(r, "views")
		writeJSONError(w, http.StatusForbidden,
			"the DuckDB view file is unavailable while an access-control profile is active: "+
				"it maps directly onto the unredacted Parquet files")
		return
	}
	if b.noArchive {
		writeJSONError(w, http.StatusNotFound, noArchiveMessage(b))
		return
	}

	includeLive, err := parseIncludeLive(r.URL.Query().Get("include_live"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	includeEvents, err := parseIncludeEvents(r.URL.Query().Get("include_events"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	// The same refusal the CLI gives, for the same reason: the live leg hangs
	// on the events view, so asking for it without the view is a request the
	// route cannot honour. Refused rather than quietly upgraded — the events
	// view is the expensive one and turning it on unasked is a cost the reader
	// pays on every query.
	pinSnapshot, err := parseStrictInclude("pin_snapshot",
		"bind the state views to the snapshot that exists now", r.URL.Query().Get("pin_snapshot"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	portableBaseline, err := parseStrictInclude("portable_baseline",
		"read the state views from this server's S3 snapshot prefix", r.URL.Query().Get("portable_baseline"))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	// Refused rather than quietly ignored. Silently falling back to the local
	// directory hands a laptop a file whose every state view names a path that
	// machine does not have, which is the failure this parameter exists to
	// avoid, delivered as a successful download.
	if portableBaseline && b.baselineFallbackSrc == "" {
		writeJSONError(w, http.StatusUnprocessableEntity,
			ViewsNoPortableBaselinePrefix+": portable_baseline needs a server "+
				"configured with BOTH a local snapshot directory and an S3 one, so there are two "+
				"locations to choose between")
		return
	}
	if includeLive && !includeEvents {
		writeJSONError(w, http.StatusBadRequest,
			"include_live adds a leg to the events view, which this file would not define: "+
				"pass include_events=1 with it")
		return
	}

	in, err := s.buildViewsInput(r.Context(), b, viewsRequest{
		PortableArchives: true,
		OmitEvents:       !includeEvents,
		PinSnapshot:      pinSnapshot,
		PortableBaseline: portableBaseline,
	})
	switch {
	case errors.Is(err, errNoViewSources):
		// Nothing to describe. A file of comments explaining that would be a
		// worse answer than the UI simply not offering the button, which is
		// what the matching capability arranges.
		writeJSONError(w, http.StatusNotFound, ViewsNothingToDescribe)
		return
	case err != nil:
		// Configured but unreadable is an upstream fault worth naming, and
		// the same 502 the baseline listing returns for it.
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}

	// The hot leg, only when the reader asked for it (#1480). Opt-in and never
	// the default: it names the index by host and port in a file meant to be
	// shared, and a query against the two-leg view reads the live capture
	// index. Resolved AFTER the layout, so a server with nothing to describe
	// still 404s on the cheaper answer.
	if includeLive {
		li, err := resolveConsoleLiveIndex(r.Context(), b)
		var cfgErr *liveLegConfigError
		switch {
		case errors.As(err, &cfgErr):
			// This server cannot carry the leg however it is asked for.
			writeJSONError(w, http.StatusUnprocessableEntity, err.Error())
			return
		case err != nil:
			// The index could not be asked. Same upstream-fault answer the
			// baseline listing gives, and never a file that silently drops
			// the half the reader ticked a box for.
			writeJSONError(w, http.StatusBadGateway, scrubDSNError(err, b.dsn))
			return
		}
		in.LiveIndex = li
		// A file that HAS the leg needs no note about how to add one.
		in.LiveLegHowTo = ""
	}

	// AFTER the live leg is resolved, since that leg can be the only thing
	// defining the events view. errNoViewSources above answers "this server has
	// nothing to describe"; this answers the narrower and newer case: sources
	// exist, but with the events view left out and no baseline snapshot to
	// build state views from, the file would carry no view at all. Served as a
	// 200 it looked like a successful download of an empty schema.
	if why := viewsLeftOutMessage(in); why != "" && !in.RendersAnyView() {
		writeJSONError(w, http.StatusNotFound, ViewsNoViewPrefix+": "+why)
		return
	}
	if !in.RendersAnyView() {
		writeJSONError(w, http.StatusNotFound,
			ViewsNoSnapshotNoViewPrefix+" to build "+
				"state views from, and the change log is not included. Take a snapshot, or "+
				"tick \"Include the change log\" to get a view over the archived changes")
		return
	}

	in.Comments = true
	sqlText := views.Generate(in)
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	// A distinct name for the portable file. Both are downloads of "the schema
	// for this server", and a browser saving views.sql twice into one folder
	// overwrites without asking, leaving the reader with whichever they fetched
	// last and no way to tell which that was.
	name := "views.sql"
	if portableBaseline {
		name = "views-portable.sql"
	}
	w.Header().Set("Content-Disposition", `attachment; filename="`+name+`"`)
	// The file names paths, not data, and it is regenerated from live state on
	// every request — a cached copy would quietly describe a layout that has
	// since rotated.
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte(sqlText)); err != nil {
		slog.Debug("console: client went away while receiving views.sql", "error", err)
	}
}

// consoleArchiveSources reads the selected server's archive registry. Returns
// (nil, nil) for a server whose connection is not open.
//
// A registry read failure is returned, not swallowed: the caller decides
// whether the baseline half can still carry the file (then the header names
// the failure where the operator reads it) or nothing honest is left to serve.
// It is also logged, because the file is what leaves the host and the log is
// what stays.
//
// portable picks query.PortableArchiveSources (S3 wherever registered, for a
// file that leaves this host) over the local-first ResolveArchiveSources.
func consoleArchiveSources(ctx context.Context, db *sql.DB, portable bool) ([]string, error) {
	if db == nil {
		return nil, nil
	}
	resolve := query.ResolveArchiveSources
	if portable {
		resolve = query.PortableArchiveSources
	}
	sources, err := resolve(ctx, db)
	if err != nil {
		slog.Warn("console: could not resolve archive sources",
			"error", err)
		return nil, err
	}
	return sources, nil
}

// viewsAvailable reports whether the selected server has a Parquet layout worth
// generating views over — the capability the UI gates the download button on.
//
// It runs the SAME checks the handler does, in the same order, so the advertised
// capability cannot over-promise: a button that only 404s is a lie, and this
// codebase already refuses that trade for reconstruct and verify.
func (s *Server) viewsAvailable(r *http.Request, b *bundle) bool {
	if b == nil || b.noArchive || sessionRestricted(r) {
		return false
	}
	if b.baselineSrc != "" {
		return true
	}
	// Either routing yields the same count; the portable read skips the
	// per-source filesystem walk, so it is the cheaper gate. A registry read
	// failure hides the button, as before: the handler would 502.
	sources, err := consoleArchiveSources(r.Context(), b.db, true)
	// sources is nil whenever err is set, so the err check is intent, not a
	// distinct branch: the gate must never say yes on a failed read.
	return err == nil && len(sources) > 0
}

// otherBaselineSource names the configured backup location that `picked` is
// NOT. Empty when the server has only one, or when the two are the same
// string. It exists so the generated views file can say that a newer
// snapshot lives somewhere it does not read (#1571).
func otherBaselineSource(b *bundle, picked string) string {
	for _, src := range baselineSourcesOf(b) {
		if src != "" && src != picked {
			return src
		}
	}
	return ""
}

// layoutBucketStores keeps the bucket stores of the buckets `in` reads.
func layoutBucketStores(in views.Input) map[string]storage.BucketStore {
	all := storage.BucketStores()
	out := map[string]storage.BucketStore{}
	for _, b := range layoutBuckets(in) {
		if st, ok := all[b]; ok {
			out[b] = st
		}
	}
	return out
}

// noArchiveMessage names why a server reads no Parquet, since the two causes
// have different remedies: the server's own setting, or a data profile the
// whole console runs under (its rules cannot filter a file read elsewhere).
func noArchiveMessage(b *bundle) string {
	if b.noArchiveProfile {
		return "this console runs under a data profile, which turns off reading the Parquet copy for every server: " +
			"a file read outside DBTrail could not be filtered by the profile, so there is no layout to describe"
	}
	return "archive access is disabled for this server, so there is no Parquet layout to describe"
}
