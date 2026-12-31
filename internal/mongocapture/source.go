package mongocapture

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"

	"github.com/dbtrail/dbtrail/internal/event"
)

// MinVersion is the oldest MongoDB capture reads from: the document before and
// after a change came in 6.0, and $changeStreamSplitLargeEvent in 6.0.9.
var MinVersion = [3]int{6, 0, 9}

// awaitTime is how long MongoDB holds a read that has nothing new.
const awaitTime = time.Second

// ErrHistoryLost: MongoDB no longer has the changes after the saved position.
var ErrHistoryLost = errors.New("MongoDB no longer holds the changes that follow the saved position")

// ErrAway: MongoDB did not answer, or answered that it is not ready for reads.
// It comes back by itself, so Reopen is worth trying again.
var ErrAway = errors.New("MongoDB is not answering")

// Config says what to read.
type Config struct {
	URI     string
	Filters event.Filters
	Logger  *slog.Logger
}

// Source is a connection to the MongoDB capture reads.
type Source struct {
	cfg    Config
	client *mongo.Client
	// Identity names the replica set, to notice a saved position used on
	// another one. "" when the server does not say (mongos).
	Identity string
	Sharded  bool
	now      bson.Timestamp // the cluster's time when Connect asked
}

type hello struct {
	SetName       string         `bson:"setName"`
	Msg           string         `bson:"msg"`
	OperationTime bson.Timestamp `bson:"operationTime"`
	// ClusterTime is the newest time the server has heard of from any other.
	ClusterTime struct {
		Time bson.Timestamp `bson:"clusterTime"`
	} `bson:"$clusterTime"`
}

// Connect opens the connection and refuses a server capture cannot read.
func Connect(ctx context.Context, cfg Config) (*Source, error) {
	client, err := mongo.Connect(options.Client().ApplyURI(cfg.URI).SetAppName("dbtrail"))
	if err != nil {
		// The driver's errors about a URI can repeat it, password included.
		return nil, errors.New("the MongoDB connection string is not valid; it has the form mongodb://user:password@host:27017/?replicaSet=rs0")
	}
	s := &Source{cfg: cfg, client: client}
	if err := s.check(ctx); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// Close ends the connection.
func (s *Source) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = s.client.Disconnect(ctx)
}

func (s *Source) check(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 40*time.Second)
	defer cancel()
	admin := s.client.Database("admin")
	var build struct {
		Version      string `bson:"version"`
		VersionArray []int  `bson:"versionArray"`
	}
	if err := admin.RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&build); err != nil {
		return fmt.Errorf("connect to MongoDB: %w", err)
	}
	if !versionOK(build.VersionArray) {
		return fmt.Errorf("MongoDB %s is not supported: capture needs %d.%d.%d or newer", build.Version, MinVersion[0], MinVersion[1], MinVersion[2])
	}
	var h hello
	if err := admin.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&h); err != nil {
		return fmt.Errorf("ask MongoDB what it is: %w", err)
	}
	switch {
	case h.SetName != "":
		s.Identity = "rs:" + h.SetName
	case h.Msg == "isdbgrid":
		s.Sharded = true
	default:
		return errors.New("this MongoDB is not a replica set, so it has no change stream to read. " +
			"Start mongod with --replSet and run rs.initiate(); a replica set of one member is enough")
	}
	s.now = h.OperationTime
	return nil
}

func versionOK(v []int) bool {
	for i, want := range MinVersion {
		if i >= len(v) {
			return false
		}
		if v[i] != want {
			return v[i] > want
		}
	}
	return true
}

// Collection is one collection in scope.
type Collection struct {
	DB, Name string
	Images   bool // changeStreamPreAndPostImages is on
}

// EnableImages is the mongosh command that turns the images on.
func EnableImages(db, coll string) string {
	return "db.getSiblingDB(" + quote(db) + ").runCommand({collMod: " + quote(coll) + ", changeStreamPreAndPostImages: {enabled: true}})"
}

// Collections lists the collections in scope. Views and time series have no
// changes to read and are left out.
func (s *Source) Collections(ctx context.Context) ([]Collection, error) {
	dbs := s.databases()
	if dbs == nil {
		var err error
		if dbs, err = s.client.ListDatabaseNames(ctx, bson.D{}); err != nil {
			return nil, fmt.Errorf("list the databases: %w", err)
		}
	}
	var out []Collection
	for _, db := range dbs {
		cur, err := s.client.Database(db).ListCollections(ctx, bson.D{{Key: "type", Value: "collection"}})
		if err != nil {
			return nil, fmt.Errorf("list the collections of %s: %w", db, err)
		}
		var specs []struct {
			Name    string `bson:"name"`
			Options struct {
				Images struct {
					Enabled bool `bson:"enabled"`
				} `bson:"changeStreamPreAndPostImages"`
			} `bson:"options"`
		}
		if err := cur.All(ctx, &specs); err != nil {
			return nil, fmt.Errorf("list the collections of %s: %w", db, err)
		}
		for _, c := range specs {
			if inScope(&s.cfg.Filters, db, c.Name) {
				out = append(out, Collection{DB: db, Name: c.Name, Images: c.Options.Images.Enabled})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		return out[i].DB < out[j].DB || out[i].DB == out[j].DB && out[i].Name < out[j].Name
	})
	return out, nil
}

// databases is the databases the filters name, nil when they do not limit them.
func (s *Source) databases() []string {
	set := map[string]bool{}
	for db := range s.cfg.Filters.Schemas {
		set[db] = true
	}
	if s.cfg.Filters.Schemas == nil {
		for t := range s.cfg.Filters.Tables {
			db, _, _ := strings.Cut(t, ".")
			set[db] = true
		}
	}
	if len(set) == 0 {
		return nil
	}
	out := make([]string, 0, len(set))
	for db := range set {
		out = append(out, db)
	}
	sort.Strings(out)
	return out
}

// Stream reads changes in order.
type Stream struct {
	src   *Source
	cs    *mongo.ChangeStream
	token bson.Raw // the position after the last whole change handed out
	pos   uint64   // the newest cluster position handed out, or where it started
	parts []bson.Raw
	last  uint64 // the cluster position of the last change handed out
	whole bool
}

// Start is where a stream begins.
type Start struct {
	// Token resumes right after the change it names.
	Token bson.Raw
	// After, used when there is no Token, resumes at the first change past a
	// cluster position. It says less than a token, as the changes of one
	// transaction share a position, but unlike a token it does not depend on
	// which collections were read. 0 with no Token starts from now.
	After uint64
}

// Open starts reading.
//
// The stream covers one database when the filters name only one, so the account
// needs no right on the others; otherwise it covers the whole deployment.
func (s *Source) Open(ctx context.Context, start Start) (*Stream, error) {
	st := &Stream{src: s, token: start.Token, pos: start.After}
	var at *bson.Timestamp
	switch {
	case start.Token != nil:
	case start.After != 0:
		next := start.After + 1 // may carry into the seconds
		at = &bson.Timestamp{T: uint32(next >> 32), I: uint32(next)}
	default:
		st.pos = clusterPosition(s.now.T, s.now.I)
		at = &bson.Timestamp{T: s.now.T, I: s.now.I + 1}
	}
	if err := st.open(ctx, at); err != nil {
		return nil, err
	}
	return st, nil
}

// open starts the change stream after st.token, or at a cluster time when there
// is none yet.
func (st *Stream) open(ctx context.Context, at *bson.Timestamp) error {
	opts := options.ChangeStream().
		SetFullDocument(options.WhenAvailable).
		SetFullDocumentBeforeChange(options.WhenAvailable).
		SetShowExpandedEvents(true).
		SetMaxAwaitTime(awaitTime)
	if st.token != nil {
		// Not resumeAfter, which refuses the token of an invalidate event.
		opts.SetStartAfter(st.token)
	} else {
		opts.SetStartAtOperationTime(at)
	}
	pipeline := mongo.Pipeline{}
	dbs := st.src.databases()
	if in := st.src.serverFilter(dbs); in != nil {
		pipeline = append(pipeline, bson.D{{Key: "$match", Value: bson.D{{Key: "$or", Value: in}}}})
	}
	pipeline = append(pipeline, bson.D{{Key: "$changeStreamSplitLargeEvent", Value: bson.D{}}})

	var err error
	if len(dbs) == 1 {
		st.cs, err = st.src.client.Database(dbs[0]).Watch(ctx, pipeline, opts)
	} else {
		st.cs, err = st.src.client.Watch(ctx, pipeline, opts)
	}
	if err != nil {
		return sourceError(err)
	}
	st.parts = nil
	return nil
}

// Reopen goes on after the last change handed out, with a new read of the server.
// The driver does this by itself once for each failure; an election or a restart
// can take longer than that.
func (st *Stream) Reopen(ctx context.Context) error {
	st.Close()
	next := st.pos + 1 // used only while there is no token
	return st.open(ctx, &bson.Timestamp{T: uint32(next >> 32), I: uint32(next)})
}

// serverFilter makes MongoDB send only the changes in scope, nil for all of them.
// Decode checks the scope again.
func (s *Source) serverFilter(dbs []string) bson.A {
	if len(dbs) == 0 {
		return nil
	}
	or := bson.A{bson.D{{Key: "operationType", Value: "invalidate"}}}
	for _, ns := range []string{"ns", "to"} { // "to" is a rename's new name
		if s.cfg.Filters.Tables == nil {
			or = append(or, bson.D{{Key: ns + ".db", Value: bson.D{{Key: "$in", Value: dbs}}}})
			continue
		}
		for t := range s.cfg.Filters.Tables {
			db, coll, _ := strings.Cut(t, ".")
			or = append(or, bson.D{{Key: ns + ".db", Value: db}, {Key: ns + ".coll", Value: coll}})
		}
	}
	return or
}

// Next returns the next change. ok is false when MongoDB has nothing new for
// now, after at most about a second: everything it had was returned.
func (st *Stream) Next(ctx context.Context) (c Change, ok bool, err error) {
	for {
		if !st.cs.TryNext(ctx) {
			if err := st.cs.Err(); err != nil {
				return Change{}, false, sourceError(err)
			}
			if ctx.Err() != nil {
				return Change{}, false, ctx.Err()
			}
			// The token moves on with a quiet collection too. Saving it is
			// what keeps the position from falling out of the oplog.
			if len(st.parts) == 0 {
				if t := st.cs.ResumeToken(); t != nil {
					st.token = clone(t)
					// The position moves on too: a copy has to know that
					// capture passed it, also when nothing changes.
					quiet := quietPosition(t)
					st.pos = max(st.pos, quiet)
					// A replica set hands out a transaction whole. mongos may
					// still wait for the part of another shard.
					st.whole = !st.src.Sharded || quiet >= st.last
				}
			}
			return Change{}, false, nil
		}
		raw := clone(st.cs.Current)
		of, split := raw.Lookup("splitEvent", "of").AsInt64OK()
		if split {
			st.parts = append(st.parts, raw)
			if int64(len(st.parts)) < of {
				continue
			}
			if raw, err = join(st.parts); err != nil {
				return Change{}, false, err
			}
			st.parts = nil
		}
		c, err := Decode(raw, &st.src.cfg.Filters)
		if err != nil {
			return Change{}, false, err
		}
		st.token = clone(st.cs.Current.Lookup("_id").Document())
		if t, i, ok := raw.Lookup("clusterTime").TimestampOK(); ok {
			st.pos = clusterPosition(t, i)
		}
		st.last, st.whole = st.pos, false
		if c.Invalidate {
			_ = st.cs.Close(ctx)
			if err := st.open(ctx, nil); err != nil {
				return Change{}, false, err
			}
			continue
		}
		return c, true, nil
	}
}

// quietPosition is a position up to which a token says there is nothing left to
// read, 0 when it does not tell. A token's _data is hex: 82, the type of a
// timestamp, and then the cluster time. There may still be changes at that same
// time, so the position is the one before.
func quietPosition(token bson.Raw) uint64 {
	data, ok := token.Lookup("_data").StringValueOK()
	if !ok || len(data) < 18 || data[:2] != "82" {
		return 0
	}
	n, err := strconv.ParseUint(data[2:18], 16, 64)
	if err != nil || n == 0 {
		return 0
	}
	return n - 1
}

// Position is where to resume after every change returned so far. token is nil
// until MongoDB gives the first one, right after Open.
func (st *Stream) Position() (token bson.Raw, pos uint64) { return st.token, st.pos }

// Whole tells, after a Next that had nothing new, that no change is left at the
// cluster time of the last one: that its transaction was read to its end.
func (st *Stream) Whole() bool { return st.whole }

// Close ends the stream.
func (st *Stream) Close() {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = st.cs.Close(ctx)
}

// join puts together the fragments of one event. MongoDB splits it between its
// top-level fields, never inside one.
func join(parts []bson.Raw) (bson.Raw, error) {
	var doc bson.D
	for _, p := range parts {
		elems, err := p.Elements()
		if err != nil {
			return nil, fmt.Errorf("join the fragments of a large change: %w", err)
		}
		for _, e := range elems {
			if k := e.Key(); k != "splitEvent" && k != "_id" {
				doc = append(doc, bson.E{Key: k, Value: e.Value()})
			}
		}
	}
	b, err := bson.Marshal(doc)
	if err != nil {
		return nil, fmt.Errorf("join the fragments of a large change: %w", err)
	}
	return b, nil
}

func clone(r bson.Raw) bson.Raw { return append(bson.Raw(nil), r...) }

// Server error codes, from MongoDB's error_codes.yml.
const (
	codeUnauthorized       = 13
	codeCappedPositionLost = 136
	codeHistoryLost        = 286
)

// awayCodes are the errors of a server that is stopping, starting or no longer
// the one to ask: the ones the change streams specification resumes from.
var awayCodes = []int{
	6,     // HostUnreachable
	7,     // HostNotFound
	63,    // StaleShardVersion
	89,    // NetworkTimeout
	91,    // ShutdownInProgress
	133,   // FailedToSatisfyReadPreference
	150,   // StaleEpoch
	189,   // PrimarySteppedDown
	234,   // RetryChangeStream
	262,   // ExceededTimeLimit
	9001,  // SocketException
	10107, // NotWritablePrimary
	11600, // InterruptedAtShutdown
	11602, // InterruptedDueToReplStateChange
	13388, // StaleConfig
	13435, // NotPrimaryNoSecondaryOk
	13436, // NotPrimaryOrSecondary
}

func away(se mongo.ServerError) bool {
	// With no code it is the driver's own error, about a connection.
	return !slices.ContainsFunc(se.ErrorCodes(), func(c int) bool { return c != 0 }) || se.HasErrorLabel("ResumableChangeStreamError") ||
		se.HasErrorLabel("NetworkError") || slices.ContainsFunc(awayCodes, se.HasErrorCode)
}

func sourceError(err error) error {
	var se mongo.ServerError
	if !errors.As(err, &se) {
		return fmt.Errorf("read the change stream: %w: %w", ErrAway, err)
	}
	switch {
	case se.HasErrorCode(codeHistoryLost), se.HasErrorCode(codeCappedPositionLost):
		return fmt.Errorf("%w: %w", ErrHistoryLost, err)
	case se.HasErrorCode(codeUnauthorized):
		return fmt.Errorf("the MongoDB account cannot read the change stream; it needs find and changeStream "+
			"on the databases captured, or on every database when more than one is: %w", err)
	case away(se):
		return fmt.Errorf("read the change stream: %w: %w", ErrAway, err)
	}
	return fmt.Errorf("read the change stream: %w", err)
}

const scopeAll = "all"

// ParseScope reads back what ScopeText wrote.
func ParseScope(text string) (event.Filters, error) {
	schemas, tables, ok := strings.Cut(strings.TrimPrefix(text, "schemas="), " tables=")
	if !ok || !strings.HasPrefix(text, "schemas=") {
		return event.Filters{}, fmt.Errorf("the saved scope of the capture cannot be read: %q", text)
	}
	set := func(s string) map[string]bool {
		if s == scopeAll {
			return nil
		}
		m := map[string]bool{}
		for v := range strings.SplitSeq(s, ",") {
			m[v] = true
		}
		return m
	}
	return event.Filters{Schemas: set(schemas), Tables: set(tables)}, nil
}

// ScopeText writes the filters in one fixed way, to tell whether they changed.
func ScopeText(f *event.Filters) string {
	list := func(m map[string]bool) string {
		if m == nil {
			return scopeAll
		}
		out := make([]string, 0, len(m))
		for k := range m {
			out = append(out, k)
		}
		sort.Strings(out)
		return strings.Join(out, ",")
	}
	return "schemas=" + list(f.Schemas) + " tables=" + list(f.Tables)
}
