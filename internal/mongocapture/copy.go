package mongocapture

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
)

// Now is the cluster's position at this moment.
func (s *Source) Now(ctx context.Context) (uint64, error) {
	var h hello
	if err := s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&h); err != nil {
		return 0, fmt.Errorf("ask MongoDB for its position: %w", err)
	}
	if h.OperationTime.T == 0 {
		return 0, errors.New("MongoDB did not say its position")
	}
	at := clusterPosition(h.OperationTime.T, h.OperationTime.I)
	if s.Sharded {
		// A shard can be ahead of what mongos last heard back from one.
		at = max(at, clusterPosition(h.ClusterTime.Time.T, h.ClusterTime.Time.I))
	}
	return at, nil
}

func (s *Source) collection(db, coll string) *mongo.Collection {
	// Majority: a document that a change of primary could undo must not be copied.
	return s.client.Database(db).Collection(coll, options.Collection().SetReadConcern(readconcern.Majority()))
}

// Count is about how many documents a collection has, from its metadata.
func (s *Source) Count(ctx context.Context, db, coll string) (int64, error) {
	n, err := s.client.Database(db).Collection(coll).EstimatedDocumentCount(ctx)
	if err != nil {
		return 0, fmt.Errorf("count %s.%s: %w", db, coll, err)
	}
	return n, nil
}

// Sample calls fn with up to n documents taken at random, and stops early once
// they pass maxBytes.
func (s *Source) Sample(ctx context.Context, db, coll string, n int, maxBytes int64, fn func(bson.Raw) error) error {
	cur, err := s.collection(db, coll).Aggregate(ctx, mongo.Pipeline{sampleStage(n)})
	if err != nil {
		return fmt.Errorf("sample %s.%s: %w", db, coll, err)
	}
	defer closeCursor(cur)
	for maxBytes > 0 && cur.Next(ctx) {
		if err := fn(cur.Current); err != nil {
			return fmt.Errorf("sample %s.%s: %w", db, coll, err)
		}
		maxBytes -= int64(len(cur.Current))
	}
	if err := cur.Err(); err != nil {
		return fmt.Errorf("sample %s.%s: %w", db, coll, err)
	}
	return nil
}

func sampleStage(n int) bson.D {
	return bson.D{{Key: "$sample", Value: bson.D{{Key: "size", Value: n}}}}
}

// Bounds splits a collection in up to n ranges of about as many documents each,
// and returns the _id between each two. MongoDB sorts them, as it is the one that
// knows how: _id values of different types have an order between them, and text
// follows the collection's collation.
func (s *Source) Bounds(ctx context.Context, db, coll string, n int) ([]bson.RawValue, error) {
	if n < 2 {
		return nil, nil
	}
	const perRange = 50
	cur, err := s.collection(db, coll).Aggregate(ctx, mongo.Pipeline{
		sampleStage(n * perRange),
		{{Key: "$project", Value: bson.D{{Key: "_id", Value: 1}}}},
		{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
	})
	if err != nil {
		return nil, fmt.Errorf("split %s.%s in ranges: %w", db, coll, err)
	}
	var docs []bson.Raw
	if err := cur.All(ctx, &docs); err != nil {
		return nil, fmt.Errorf("split %s.%s in ranges: %w", db, coll, err)
	}
	var out []bson.RawValue
	last := ""
	for i := 1; i < n; i++ {
		at := i * len(docs) / n
		if at == 0 {
			continue
		}
		id := docs[at].Lookup("_id")
		key, err := PKValue(id)
		if err != nil {
			return nil, fmt.Errorf("split %s.%s in ranges: %w", db, coll, err)
		}
		if key != last { // $sample can give a document twice
			out, last = append(out, id), key
		}
	}
	return out, nil
}

// readTries is how many times in a row a read is tried without getting one
// document further.
const readTries = 6

// ReadRange calls fn with each document whose _id is at or after from and before
// to, in _id order; a zero value is no limit. pk is its key (PKValue). doc is only
// good until fn returns.
//
// after is a cluster position the read must have reached, so a secondary that is
// behind it waits. The documents are not of one instant: one changed while the
// range is read is seen before or after the change. A connection that breaks, or
// a change of primary, continues after the last document handed out.
func (s *Source) ReadRange(ctx context.Context, db, coll string, from, to bson.RawValue, after uint64, fn func(pk string, doc bson.Raw) error) error {
	r := rangeRead{s: s, coll: s.collection(db, coll), to: to, next: from, after: after, fn: fn}
	last := ""
	return s.retry(ctx, "read "+db+"."+coll, func() (again bool, err error) {
		err = r.read(ctx)
		again = r.lastPK != last
		last = r.lastPK
		if r.fnErr != nil {
			return false, stop{r.fnErr}
		}
		return again, err
	})
}

// Retry runs f again when it fails, for the short questions before and after a
// collection is read. f has to be able to run twice.
func (s *Source) Retry(ctx context.Context, what string, f func() error) error {
	return s.retry(ctx, what, func() (bool, error) { return false, f() })
}

// stop is an error that trying again would not change.
type stop struct{ error }

func (e stop) Unwrap() error { return e.error }

// retry tries f up to readTries times in a row; f says whether it got further,
// which starts the count again.
func (s *Source) retry(ctx context.Context, what string, f func() (further bool, err error)) error {
	for tries := 1; ; tries++ {
		further, err := f()
		if err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		var st stop
		if errors.As(err, &st) {
			return st.error
		}
		var se mongo.ServerError
		if errors.As(err, &se) && se.HasErrorCode(codeUnauthorized) {
			return fmt.Errorf("%s: the MongoDB account has no right to: %w", what, err)
		}
		if further {
			tries = 1
		}
		if tries == readTries {
			return fmt.Errorf("%s, %d tries: %w", what, tries, err)
		}
		s.cfg.Logger.Warn("MongoDB failed or cut the connection; trying again from where it was", "doing", what, "error", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Second << (tries - 1)):
		}
	}
}

type rangeRead struct {
	s        *Source
	coll     *mongo.Collection
	next, to bson.RawValue
	lastPK   string // the key of the last document handed out; next is its _id
	after    uint64
	fn       func(string, bson.Raw) error
	fnErr    error
}

func (r *rangeRead) read(ctx context.Context) error {
	sess, err := r.s.client.StartSession(options.Session().SetCausalConsistency(true))
	if err != nil {
		return err
	}
	defer sess.EndSession(context.Background())
	if err := sess.AdvanceOperationTime(&bson.Timestamp{T: uint32(r.after >> 32), I: uint32(r.after)}); err != nil {
		return err
	}
	ctx = mongo.NewSessionContext(ctx, sess)

	// min and max, not a filter: they follow the index across _id values of
	// different types, and a comparison in a filter stays inside one type.
	opts := options.Find().SetHint(bson.D{{Key: "_id", Value: 1}})
	if !r.next.IsZero() {
		opts.SetMin(bson.D{{Key: "_id", Value: r.next}})
	}
	if !r.to.IsZero() {
		opts.SetMax(bson.D{{Key: "_id", Value: r.to}})
	}
	if r.next.IsZero() && r.to.IsZero() {
		opts.SetSort(bson.D{{Key: "_id", Value: 1}})
	}
	cur, err := r.coll.Find(ctx, bson.D{}, opts)
	if err != nil {
		return err
	}
	defer closeCursor(cur)
	for first := true; cur.Next(ctx); first = false {
		id := cur.Current.Lookup("_id")
		pk, err := PKValue(id)
		if err != nil {
			r.fnErr = err
			return err
		}
		if first && r.lastPK != "" && pk == r.lastPK { // min includes it
			continue
		}
		if r.fnErr = r.fn(pk, cur.Current); r.fnErr != nil {
			return r.fnErr
		}
		r.lastPK = pk
		r.next = bson.RawValue{Type: id.Type, Value: append(r.next.Value[:0:0], id.Value...)}
	}
	return cur.Err()
}

func closeCursor(cur *mongo.Cursor) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = cur.Close(ctx)
}
