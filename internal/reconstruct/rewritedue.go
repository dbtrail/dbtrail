package reconstruct

import (
	"fmt"
	"math"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

// When a table's chain is due for a rewrite outside the refresh (#3681,
// step 4).
//
// The refresh ends a chain on two size rules (chainCompactReason): the
// upserts line and the share of the base. A job that rewrites the chain
// outside the refresh has to start before the refresh would rewrite it in
// line, so it asks the same two rules at a share of their lines
// (RewriteTriggerFraction). Both ask RewriteDue, the refresh at 1, so the two
// cannot disagree on what the lines are.

// RewriteTriggerFraction is the share of the refresh's size lines at which a
// chain is due for a rewrite outside the refresh (RewritePlan.Due): early
// enough that the stage is ready before the refresh would rewrite the table
// in line. Half, not more: preparing a 50M-row table took about 6.7 minutes
// from the start to the refresh that took it, and at 4,500 changes a second
// that table's chain grew from 70% of the line to the line in that same time
// (#3681), so a later start lost the race to the refresh.
const RewriteTriggerFraction = 0.5

// RewriteMinBase is the smallest table file a rewrite is staged for: below
// it the refresh rewrites the table in line, as it always has, because the
// rewrite is short and a stage would only add work. PlanRewrite refuses a
// smaller base. A var so tests can stage a fixture of a few rows.
var RewriteMinBase int64 = 512 << 20

// DefaultRewriteMaxLag is FullTableConfig.RewriteMaxLag and
// RewritePlanInput.MaxLag when they are zero.
const DefaultRewriteMaxLag = 15 * time.Minute

// ChainSize is what RewriteDue weighs about one table's chain.
type ChainSize struct {
	// Upserts is the size of the chain's upserts files together.
	Upserts int64
	// Pairs is the size of every file of the chain, position deletes and
	// upserts.
	Pairs int64
	// Base is the size of the table's file.
	Base int64
	// UpsertsLine is the upserts line that applies to the table:
	// FullTableConfig.MaxChainUpserts, or MaxResolvedChainUpserts for a table
	// read through its resolved pair (chainUpsertsLine). Zero or less: no
	// such rule.
	UpsertsLine int64
}

// RewriteDue says why the chain s describes is past fraction of the refresh's
// size lines, or "" when it is not. The two rules, in the refresh's order:
//
//   - its upserts are past fraction × UpsertsLine (when UpsertsLine > 0);
//   - its files are past fraction × half the base, once they are at least
//     the floor under which the share rule never applies (1 MiB).
//
// "Past" is strictly greater: a chain exactly at a line is not due. The
// refresh asks it with fraction 1 (chainCompactReason); the job that
// rewrites outside the refresh with RewriteTriggerFraction. A fraction
// outside (0, 1] (zero, negative, NaN, above 1) is taken as 1: a zero would
// make every chain due, and a rewrite outside the refresh that starts after
// the refresh's own line is never ready in time.
func RewriteDue(s ChainSize, fraction float64) string {
	if !(fraction > 0 && fraction <= 1) {
		fraction = 1
	}
	if s.UpsertsLine > 0 && float64(s.Upserts) > fraction*float64(s.UpsertsLine) {
		// #2210: keep the chain a statement over this table merges short, so
		// SQL on the copy reads it quickly from the newest copy.
		if fraction == 1 {
			return fmt.Sprintf("the changes beside the table (%d MB) passed %d MB, the most a refresh leaves beside a table for SQL on the copy",
				(s.Upserts+(1<<20)-1)>>20, s.UpsertsLine>>20)
		}
		return fmt.Sprintf("the changes beside the table (%d MB) passed %d%% of %d MB, the most a refresh leaves beside a table for SQL on the copy",
			(s.Upserts+(1<<20)-1)>>20, sharePercent(fraction), s.UpsertsLine>>20)
	}
	if s.Pairs >= tableDeltaMinCompactBytes && float64(s.Pairs) > fraction*tableDeltaMaxFraction*float64(s.Base) {
		if fraction == 1 {
			return fmt.Sprintf("the changes beside the table (%d bytes) passed %d%% of the table (%d bytes)",
				s.Pairs, int(tableDeltaMaxFraction*100), s.Base)
		}
		return fmt.Sprintf("the changes beside the table (%d bytes) passed %d%% of the %d%% of the table (%d bytes) a refresh allows",
			s.Pairs, sharePercent(fraction), int(tableDeltaMaxFraction*100), s.Base)
	}
	return ""
}

func sharePercent(f float64) int { return int(math.Round(f * 100)) }

// sizeOfChain is the ChainSize of prev over a base of baseSize bytes, under the
// upserts line line.
func sizeOfChain(prev *tableDelta, baseSize, line int64) ChainSize {
	return ChainSize{Upserts: prev.ChainUpsertsSize, Pairs: prev.PairSize, Base: baseSize, UpsertsLine: line}
}

// upsertsLineFor is chainUpsertsLine over its inputs: maxUpserts, or
// maxResolved when it is above maxUpserts (which is above zero) and the
// chain beside basePath is read as one pair: resolved answers for it, or it
// is one pair already (singlePairChain). The refresh (chainUpsertsLine) and
// PlanRewrite both ask it.
func upsertsLineFor(maxUpserts, maxResolved int64, resolved func(string, *baseline.TableDeltaChain) bool,
	basePath string, prev *tableDelta) (line int64, isResolved bool) {
	if prev == nil || maxUpserts <= 0 || maxResolved <= maxUpserts {
		return maxUpserts, false
	}
	if singlePairChain(prev.Chain) || (resolved != nil && resolved(basePath, prev.Chain)) {
		return maxResolved, true
	}
	return maxUpserts, false
}

// singlePairChain says whether chain is one numbered pair. A statement reads
// such a chain the way it reads a resolved pair (the views' one-pair state,
// #2231): its rows are the newest versions already, so it is held to the
// resolved pair's line, and no resolved pair is ever written for it
// (baseline.ResolvedTableDeltaPaths needs two). Without this, the chain a
// staged rewrite is adopted with (#3681), one pair holding the minutes the
// stage took, passed the ordinary line at once and the next refresh rewrote
// the table in line, which is what the stage was for. The older one-pair
// layout (Legacy) is read another way and keeps the ordinary line.
func singlePairChain(chain *baseline.TableDeltaChain) bool {
	return chain != nil && !chain.Legacy && len(chain.Files) == 1
}

// rewriteLagBound is the lag bound d asks for: d, or the default when d is
// zero or less.
func rewriteLagBound(d time.Duration) time.Duration {
	if d > 0 {
		return d
	}
	return rewriteMaxLag
}

// pairPastLag says whether a pair written at pairAt is older than bound at
// at, and by how much. A pair after at is not past it: the adoption refuses
// that on its own (checkStage), and a plan made just before a pair is
// written is not stale.
func pairPastLag(at, pairAt time.Time, bound time.Duration) (time.Duration, bool) {
	lag := at.Sub(pairAt)
	return lag, lag > bound
}

// pairAtFullRead says whether a chain's newest pair, whose anchor is pair,
// still names the full read the base is (resumesFromFullRead): its windows
// were empty, so a rewrite folded from it saves nothing and would end the
// refresh's resuming from the read (#3497). PlanRewrite refuses such a chain
// and the adoption (checkStage) such a stage, through this one function.
func pairAtFullRead(base, pair baseline.DumpMetadata) bool {
	return resumesFromFullRead(base, baseline.DumpMetadata{
		BinlogFile: pair.BinlogFile, BinlogPos: pair.BinlogPos, CutEventID: pair.CutEventID, EventMark: pair.EventMark,
	})
}
