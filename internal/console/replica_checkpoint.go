package console

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"github.com/dbtrail/dbtrail/internal/config"
	"github.com/dbtrail/dbtrail/internal/status"
)

// What one server's index says of its capture, for SHOW REPLICA STATUS on
// the MySQL port (#3257). The router reads it with its own connection to the
// index, as it reads the capture's distance for the copy; what capture is
// doing right now (running, stopped, failed) lives in the capture process
// and is asked of its web interface, not read here.

// ReplicaCheckpoint is a server's saved capture position and how far behind
// its source capture is.
type ReplicaCheckpoint struct {
	// Saved: the index holds a checkpoint. False for a server whose capture
	// has saved none yet, its index database included (a server that was
	// added and never started has none).
	Saved bool
	// Mode is "gtid" or "position".
	Mode       string
	BinlogFile string
	BinlogPos  uint64
	// GTIDSet is the executed GTID set capture resumes from, "" in position
	// mode.
	GTIDSet string
	// SourceIdentity is the source's @@server_uuid on MySQL,
	// "server_id:<n>" on MariaDB; "" when unknown (an index an older build
	// wrote).
	SourceIdentity string
	// SourceServerID is the source's server_id, read from the binlog file's
	// identity (fde:<time>:<server_id>) or MariaDB's identity; 0 when
	// unknown.
	SourceServerID uint32
	// Behind is how far capture is behind its source, BehindKnown false when
	// it cannot be said (nothing indexed and no caught-up stamp).
	Behind      time.Duration
	BehindKnown bool
}

// replicaCheckpointTimeout bounds one server's read, so an index that does
// not answer gives that server's row an error instead of holding the whole
// statement.
const replicaCheckpointTimeout = 5 * time.Second

// ErrReplicaUnknown: the server is not in this process's copy of the
// registry (yet: the router reads the file every DefaultFollowInterval).
var ErrReplicaUnknown = errors.New("this process does not know the server yet")

// ReplicaSourceSSL is the TLS the server's capture uses to its source, as
// its entry in this process's copy of the registry says, its empty mode
// read as the default one; ok false when the copy does not have the server.
func (s *Server) ReplicaSourceSSL(id string) (ssl config.SSL, ok bool) {
	if s.cm == nil || s.cm.reg == nil {
		return config.SSL{}, false
	}
	e, ok := s.cm.reg.Get(id)
	if !ok {
		return config.SSL{}, false
	}
	return e.SourceSSL(), true
}

// ReplicaCheckpoint reads server id's checkpoint from its index. The error
// never holds the index's credentials.
func (s *Server) ReplicaCheckpoint(ctx context.Context, id string) (ReplicaCheckpoint, error) {
	if s.cm == nil || s.cm.reg == nil {
		return ReplicaCheckpoint{}, ErrReplicaUnknown
	}
	e, ok := s.cm.reg.Get(id)
	if !ok {
		return ReplicaCheckpoint{}, ErrReplicaUnknown
	}
	if e.IsPostgres() {
		// Its capture position is a replication slot's, not a binlog's.
		return ReplicaCheckpoint{}, errors.New("a PostgreSQL source has no binary log position")
	}
	ctx, cancel := context.WithTimeout(ctx, replicaCheckpointTimeout)
	defer cancel()
	b, err := s.cm.Resolve(ctx, id)
	if errors.Is(err, ErrUnknownServer) {
		return ReplicaCheckpoint{}, ErrReplicaUnknown
	}
	if err != nil {
		return ReplicaCheckpoint{}, scrubbedFor(e, err)
	}
	cp, err := readReplicaCheckpoint(ctx, b.db, b.dbName, time.Now)
	if err != nil {
		return ReplicaCheckpoint{}, scrubbedFor(e, err)
	}
	return cp, nil
}

// scrubbedFor is err without e's index or source credentials: it goes to a
// MySQL client's SHOW REPLICA STATUS row.
func scrubbedFor(e ServerEntry, err error) error {
	return errors.New(config.ScrubDSNText(err.Error(), e.DSN, e.SourceDSN))
}

// mysqlErrNumber is the MySQL error number in err, 0 when none.
func mysqlErrNumber(err error) uint16 {
	var me *mysql.MySQLError
	if errors.As(err, &me) {
		return me.Number
	}
	return 0
}

// readReplicaCheckpoint reads the checkpoint from an index. An index database
// that is not there (1049) or has no stream_state yet (1146) has no
// checkpoint, which is not an error: capture creates both on its first
// start. Columns an older build did not write (1054) read as unknown: the
// router never migrates an index.
func readReplicaCheckpoint(ctx context.Context, db *sql.DB, dbName string, now func() time.Time) (ReplicaCheckpoint, error) {
	var cp ReplicaCheckpoint
	var gtid sql.NullString
	err := db.QueryRowContext(ctx, `SELECT mode, binlog_file, binlog_position, gtid_set FROM stream_state WHERE id = 1`).
		Scan(&cp.Mode, &cp.BinlogFile, &cp.BinlogPos, &gtid)
	switch n := mysqlErrNumber(err); {
	case errors.Is(err, sql.ErrNoRows), n == 1049, n == 1146:
		return ReplicaCheckpoint{}, nil
	case err != nil:
		return ReplicaCheckpoint{}, fmt.Errorf("read the checkpoint: %w", err)
	}
	cp.Saved = true
	if cp.Mode == "gtid" {
		cp.GTIDSet = gtid.String
	}
	var identity, fileIdentity sql.NullString
	err = db.QueryRowContext(ctx, `SELECT source_identity, binlog_file_identity FROM stream_state WHERE id = 1`).Scan(&identity, &fileIdentity)
	if err != nil && mysqlErrNumber(err) != 1054 {
		return ReplicaCheckpoint{}, fmt.Errorf("read the source's identity: %w", err)
	}
	cp.SourceIdentity = identity.String
	cp.SourceServerID = sourceServerIDOf(fileIdentity.String, identity.String)

	sample, err := readCaptureSample(ctx, db, dbName, now)
	if err != nil {
		return ReplicaCheckpoint{}, fmt.Errorf("read the capture's distance: %w", err)
	}
	if !sample.caughtUp.IsZero() {
		if d := sample.readAt.Sub(sample.caughtUp); d <= caughtUpWindow && d >= -caughtUpWindow {
			cp.BehindKnown = true
			return cp, nil
		}
	}
	newest, err := status.NewestIndexedEvent(ctx, db, dbName)
	if err != nil {
		return ReplicaCheckpoint{}, fmt.Errorf("read the newest indexed event: %w", err)
	}
	if newest.IsZero() {
		return cp, nil
	}
	cp.Behind, cp.BehindKnown = max(now().Sub(newest), 0), true
	return cp, nil
}

// sourceServerIDOf is the source's server_id from the checkpoint file's
// identity (fde:<time>:<server_id>, parser.BinlogFileIdentity) or else a
// MariaDB source identity (server_id:<n>); 0 when neither says it.
func sourceServerIDOf(fileIdentity, sourceIdentity string) uint32 {
	if rest, ok := strings.CutPrefix(fileIdentity, "fde:"); ok {
		if i := strings.LastIndexByte(rest, ':'); i >= 0 {
			if n, err := strconv.ParseUint(rest[i+1:], 10, 32); err == nil {
				return uint32(n)
			}
		}
	}
	if rest, ok := strings.CutPrefix(sourceIdentity, "server_id:"); ok {
		if n, err := strconv.ParseUint(rest, 10, 32); err == nil {
			return uint32(n)
		}
	}
	return 0
}

// ReplicaLoss is a loss of events recorded in a server's index that no
// operator has acknowledged.
type ReplicaLoss struct {
	// Lost: such a loss is on record.
	Lost bool
	// Detail is what capture wrote about it, "" when it wrote nothing.
	Detail string
}

// ReplicaUnacknowledgedLoss reads from server id's index whether a loss of
// events is on record that nobody acknowledged, by status.GapLossAcknowledged,
// the rule every other alarm applies. STOP REPLICA on the MySQL port reads it
// first (#3257): the web interface's Stop, which STOP calls, acknowledges
// such a loss, and STOP says so. The error never holds the index's
// credentials.
func (s *Server) ReplicaUnacknowledgedLoss(ctx context.Context, id string) (ReplicaLoss, error) {
	if s.cm == nil || s.cm.reg == nil {
		return ReplicaLoss{}, ErrReplicaUnknown
	}
	e, ok := s.cm.reg.Get(id)
	if !ok {
		return ReplicaLoss{}, ErrReplicaUnknown
	}
	ctx, cancel := context.WithTimeout(ctx, replicaCheckpointTimeout)
	defer cancel()
	b, err := s.cm.Resolve(ctx, id)
	if errors.Is(err, ErrUnknownServer) {
		return ReplicaLoss{}, ErrReplicaUnknown
	}
	if err != nil {
		return ReplicaLoss{}, scrubbedFor(e, err)
	}
	loss, err := readReplicaLoss(ctx, b.db)
	if err != nil {
		return ReplicaLoss{}, scrubbedFor(e, err)
	}
	return loss, nil
}

// readReplicaLoss reads the loss record from an index. An index with no
// database (1049), no stream_state (1146), no row, or no loss columns (1054:
// an index no capture of this version started, which records no loss) has
// no loss on record.
func readReplicaLoss(ctx context.Context, db *sql.DB) (ReplicaLoss, error) {
	var lostAt, ackedAt sql.NullTime
	var detail sql.NullString
	err := db.QueryRowContext(ctx,
		`SELECT gap_lost_at, gap_lost_detail, gap_acked_at FROM stream_state WHERE id = 1`).
		Scan(&lostAt, &detail, &ackedAt)
	switch n := mysqlErrNumber(err); {
	case errors.Is(err, sql.ErrNoRows), n == 1049, n == 1146, n == 1054:
		return ReplicaLoss{}, nil
	case err != nil:
		return ReplicaLoss{}, fmt.Errorf("read the record of lost events: %w", err)
	}
	if !lostAt.Valid || status.GapLossAcknowledged(lostAt, ackedAt) {
		return ReplicaLoss{}, nil
	}
	return ReplicaLoss{Lost: true, Detail: detail.String}, nil
}
