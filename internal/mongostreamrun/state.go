package mongostreamrun

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/dbtrail/dbtrail/internal/event"
	"github.com/dbtrail/dbtrail/internal/mongocapture"
	"github.com/dbtrail/dbtrail/internal/query"
)

// State is what an index says of the capture that fills it.
type State struct {
	// Position: every change up to it is in the index, or was skipped.
	Position uint64
	Identity string
	Filters  event.Filters // the collections captured
	Scope    string        // the same, as text
	LostAt   string        // when capture last lost changes, "" for never
	// Skipped is where the last change of each collection ("db.coll") that
	// capture could not store was; "" is for those with no name kept.
	Skipped map[string]uint64
}

// ErrNotCaptured: the index holds no MongoDB capture.
var ErrNotCaptured = errors.New("no MongoDB capture has started on this index: run 'bintrail-mongo stream' first, and leave it running")

// ReadState reads the capture's state.
func ReadState(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) (State, error) {
	var (
		s                        State
		flavor                   string
		text, ident, lost, skips sql.NullString
		n                        int
	)
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.TABLES
		WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'stream_state'`).Scan(&n); err != nil {
		return s, fmt.Errorf("read the state of capture: %w", err)
	}
	if n == 0 {
		return s, ErrNotCaptured
	}
	err := db.QueryRowContext(ctx, `SELECT flavor, binlog_position, gtid_set, source_identity, CAST(gap_lost_at AS CHAR), capture_skips
		FROM stream_state WHERE id = 1`).Scan(&flavor, &s.Position, &text, &ident, &lost, &skips)
	if errors.Is(err, sql.ErrNoRows) || err == nil && flavor == query.FlavorMongoDB && s.Position == 0 {
		return s, ErrNotCaptured
	}
	if err != nil {
		return s, fmt.Errorf("read the state of capture: %w", err)
	}
	if flavor != query.FlavorMongoDB {
		return s, fmt.Errorf("this index holds the changes of a %s source, not of a MongoDB", flavor)
	}
	var p position
	if err := json.Unmarshal([]byte(text.String), &p); err != nil {
		return s, fmt.Errorf("read the state of capture: %w", err)
	}
	if s.Filters, err = mongocapture.ParseScope(p.Scope); err != nil {
		return s, err
	}
	if skips.String != "" {
		// parser.SkipStat, the parts used here.
		type where struct {
			Pos uint64 `json:"pos"`
		}
		var reasons map[string]struct {
			TableLast   map[string]where `json:"table_last"`
			UnnamedLast *where           `json:"unnamed_last"`
		}
		if err := json.Unmarshal([]byte(skips.String), &reasons); err != nil {
			return s, fmt.Errorf("read the changes capture skipped: %w", err)
		}
		s.Skipped = map[string]uint64{}
		for _, r := range reasons {
			for t, w := range r.TableLast {
				s.Skipped[t] = max(s.Skipped[t], w.Pos)
			}
			if r.UnnamedLast != nil {
				s.Skipped[""] = max(s.Skipped[""], r.UnnamedLast.Pos)
			}
		}
	}
	s.Identity, s.Scope, s.LostAt = ident.String, p.Scope, lost.String
	return s, nil
}
