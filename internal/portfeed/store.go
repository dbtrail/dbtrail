package portfeed

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	smithyhttp "github.com/aws/smithy-go/transport/http"

	"github.com/dbtrail/dbtrail/internal/baselineintegrity"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// Store is the bucket a feed publishes to. Keys are whole keys in the bucket.
// One method is one request (a listing is one per page), which is what the
// request counts in Result are made of.
type Store interface {
	// GetSmall reads at most max bytes of the object at key. A missing key is
	// found=false with no error.
	GetSmall(ctx context.Context, key string, max int64) (body []byte, found bool, err error)
	// Exists asks whether an object is at key.
	Exists(ctx context.Context, key string) (bool, error)
	// Stat is Exists with the time the object was last written, zero when
	// the store does not say.
	Stat(ctx context.Context, key string) (exists bool, modified time.Time, err error)
	// PutBytes writes body at key.
	PutBytes(ctx context.Context, key string, body []byte) error
	// PutFile sends the local file at path to key.
	PutFile(ctx context.Context, key, path string) error
	// Copy copies the object at src to dst inside the bucket, without the
	// bytes passing through this machine. An error wrapping ErrCopySourceGone
	// means src is not there.
	Copy(ctx context.Context, src, dst string) error
	// ListDirs names the "directories" directly under prefix (which ends in
	// "/"): the next segment of the keys there, each once.
	ListDirs(ctx context.Context, prefix string) ([]string, error)
	// ListKeys lists every key under prefix.
	ListKeys(ctx context.Context, prefix string) ([]string, error)
	// Delete removes the object at key. A missing key is not an error.
	Delete(ctx context.Context, key string) error
}

// ErrCopySourceGone: the object a copy was to start from is not in the bucket.
var ErrCopySourceGone = errors.New("the object to copy from is not in the bucket")

// s3Store is Store over one bucket.
type s3Store struct {
	client *s3.Client
	bucket string
}

// OpenS3 is the Store for bucket, with the client a console-registered store
// for that bucket gives (#1575), as the backup upload uses. Open one per
// round: see copymirror.OpenS3 for why a client is not kept.
func OpenS3(ctx context.Context, bucket string) (Store, error) {
	client, err := storage.NewS3ClientForBucket(ctx, bucket, "")
	if err != nil {
		return nil, err
	}
	return &s3Store{client: client, bucket: bucket}, nil
}

func (s *s3Store) GetSmall(ctx context.Context, key string, max int64) ([]byte, bool, error) {
	body, found, err := storage.GetSmallObject(ctx, s.client, s.bucket, key, max)
	if err == nil && !found {
		// storage.GetSmallObject reads every 404 as a missing key, and a
		// bucket that does not exist answers 404 too (NoSuchBucket). For
		// the feed that is not "nothing published": a reader (the routers'
		// /readyz, #3585) would call a misspelled bucket ready. Asked only
		// when the key is missing, one request more.
		if _, herr := s.client.HeadBucket(ctx, &s3.HeadBucketInput{Bucket: aws.String(s.bucket)}); herr != nil && bucketMissing(herr) {
			return nil, false, fmt.Errorf("get s3://%s/%s: the bucket does not exist: %w", s.bucket, key, herr)
		}
	}
	return body, found, err
}

// bucketMissing reports whether err from HeadBucket says the bucket is not
// there (404, NoSuchBucket or NotFound). Anything else (a refusal, a network
// error) is not taken as an answer: the key's own read decided.
func bucketMissing(err error) bool {
	var nb *types.NoSuchBucket
	var nf *types.NotFound
	if errors.As(err, &nb) || errors.As(err, &nf) {
		return true
	}
	var re *smithyhttp.ResponseError
	return errors.As(err, &re) && re.Response != nil && re.Response.StatusCode == 404
}

func (s *s3Store) Exists(ctx context.Context, key string) (bool, error) {
	return storage.S3ObjectExists(ctx, s.client, s.bucket, key)
}

func (s *s3Store) Stat(ctx context.Context, key string) (bool, time.Time, error) {
	out, err := s.client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(s.bucket), Key: aws.String(key)})
	if err != nil {
		if baselineintegrity.S3ObjectAbsent(err) {
			return false, time.Time{}, nil
		}
		return false, time.Time{}, fmt.Errorf("head s3://%s/%s: %w", s.bucket, key, err)
	}
	return true, aws.ToTime(out.LastModified), nil
}

func (s *s3Store) PutBytes(ctx context.Context, key string, body []byte) error {
	return storage.PutSmallObject(ctx, s.client, s.bucket, key, body)
}

func (s *s3Store) PutFile(ctx context.Context, key, path string) error {
	return storage.UploadFile(ctx, s.client, path, s.bucket, key)
}

// copySource spells bucket/key as CopyObject wants it: URL-encoded, each
// segment on its own so the separators stay separators.
func copySource(bucket, key string) string {
	segs := strings.Split(key, "/")
	for i, s := range segs {
		segs[i] = url.PathEscape(s)
	}
	return bucket + "/" + strings.Join(segs, "/")
}

func (s *s3Store) Copy(ctx context.Context, src, dst string) error {
	_, err := s.client.CopyObject(ctx, &s3.CopyObjectInput{
		Bucket:     aws.String(s.bucket),
		Key:        aws.String(dst),
		CopySource: aws.String(copySource(s.bucket, src)),
	})
	if err != nil {
		if baselineintegrity.S3ObjectAbsent(err) || copySourceMissing(err) {
			return fmt.Errorf("copy s3://%s/%s to %s: %w (%v)", s.bucket, src, dst, ErrCopySourceGone, err)
		}
		return fmt.Errorf("copy s3://%s/%s to %s: %w", s.bucket, src, dst, err)
	}
	return nil
}

// copySourceMissing: CopyObject answers a missing source with NoSuchKey, or,
// on some S3-compatible stores, a bare 404.
func copySourceMissing(err error) bool {
	var nsk *types.NoSuchKey
	if errors.As(err, &nsk) {
		return true
	}
	var re *smithyhttp.ResponseError
	return errors.As(err, &re) && re.Response != nil && re.Response.StatusCode == 404
}

func (s *s3Store) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	p := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket), Prefix: aws.String(prefix), Delimiter: aws.String("/"),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list s3://%s/%s: %w", s.bucket, prefix, err)
		}
		for _, cp := range page.CommonPrefixes {
			name := strings.TrimSuffix(strings.TrimPrefix(aws.ToString(cp.Prefix), prefix), "/")
			if name != "" {
				out = append(out, name)
			}
		}
	}
	return out, nil
}

func (s *s3Store) ListKeys(ctx context.Context, prefix string) ([]string, error) {
	var out []string
	p := s3.NewListObjectsV2Paginator(s.client, &s3.ListObjectsV2Input{
		Bucket: aws.String(s.bucket), Prefix: aws.String(prefix),
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("list s3://%s/%s: %w", s.bucket, prefix, err)
		}
		for _, o := range page.Contents {
			out = append(out, aws.ToString(o.Key))
		}
	}
	return out, nil
}

func (s *s3Store) Delete(ctx context.Context, key string) error {
	return storage.DeleteObject(ctx, s.client, s.bucket, key)
}

// timedStore bounds every request: a store that never answers ends the
// request with an error instead of holding the round, and with it every
// server's publish, for good.
type timedStore struct {
	Store
	stall time.Duration
}

func (t timedStore) ctx(ctx context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, d)
}

// timeoutErr says which wait ran out, when it did.
func timeoutErr(ctx, parent context.Context, d time.Duration, err error) error {
	if err != nil && ctx.Err() != nil && parent.Err() == nil {
		return fmt.Errorf("no answer from the bucket in %s: %w", d, err)
	}
	return err
}

func (t timedStore) GetSmall(parent context.Context, key string, max int64) ([]byte, bool, error) {
	ctx, cancel := t.ctx(parent, t.stall)
	defer cancel()
	b, ok, err := t.Store.GetSmall(ctx, key, max)
	return b, ok, timeoutErr(ctx, parent, t.stall, err)
}

func (t timedStore) Exists(parent context.Context, key string) (bool, error) {
	ctx, cancel := t.ctx(parent, t.stall)
	defer cancel()
	ok, err := t.Store.Exists(ctx, key)
	return ok, timeoutErr(ctx, parent, t.stall, err)
}

func (t timedStore) Stat(parent context.Context, key string) (bool, time.Time, error) {
	ctx, cancel := t.ctx(parent, t.stall)
	defer cancel()
	ok, mod, err := t.Store.Stat(ctx, key)
	return ok, mod, timeoutErr(ctx, parent, t.stall, err)
}

func (t timedStore) PutBytes(parent context.Context, key string, body []byte) error {
	ctx, cancel := t.ctx(parent, t.stall)
	defer cancel()
	return timeoutErr(ctx, parent, t.stall, t.Store.PutBytes(ctx, key, body))
}

// PutFile gets the stall timeout plus a second per MiB of the file, so a
// large file on a slow link is not cut while it is making progress.
func (t timedStore) PutFile(parent context.Context, key, path string) error {
	d := t.stall
	if fi, err := os.Stat(path); err == nil {
		d += time.Duration(fi.Size()/minUploadRate) * time.Second
	}
	ctx, cancel := t.ctx(parent, d)
	defer cancel()
	return timeoutErr(ctx, parent, d, t.Store.PutFile(ctx, key, path))
}

func (t timedStore) Copy(parent context.Context, src, dst string) error {
	ctx, cancel := t.ctx(parent, t.stall)
	defer cancel()
	return timeoutErr(ctx, parent, t.stall, t.Store.Copy(ctx, src, dst))
}

// A listing is a request per thousand keys: several waits.
func (t timedStore) ListDirs(parent context.Context, prefix string) ([]string, error) {
	ctx, cancel := t.ctx(parent, 10*t.stall)
	defer cancel()
	out, err := t.Store.ListDirs(ctx, prefix)
	return out, timeoutErr(ctx, parent, 10*t.stall, err)
}

func (t timedStore) ListKeys(parent context.Context, prefix string) ([]string, error) {
	ctx, cancel := t.ctx(parent, 10*t.stall)
	defer cancel()
	out, err := t.Store.ListKeys(ctx, prefix)
	return out, timeoutErr(ctx, parent, 10*t.stall, err)
}

func (t timedStore) Delete(parent context.Context, key string) error {
	ctx, cancel := t.ctx(parent, t.stall)
	defer cancel()
	return timeoutErr(ctx, parent, t.stall, t.Store.Delete(ctx, key))
}

// countingStore counts the requests of one round. Safe for the round's
// concurrent jobs; flush writes the counts into the round's Result.
type countingStore struct {
	Store
	n                                                          *Requests
	dataPuts, controlPuts, copies, gets, heads, lists, deletes atomic.Int64
}

func (c *countingStore) GetSmall(ctx context.Context, key string, max int64) ([]byte, bool, error) {
	c.gets.Add(1)
	return c.Store.GetSmall(ctx, key, max)
}

func (c *countingStore) Exists(ctx context.Context, key string) (bool, error) {
	c.heads.Add(1)
	return c.Store.Exists(ctx, key)
}

func (c *countingStore) Stat(ctx context.Context, key string) (bool, time.Time, error) {
	c.heads.Add(1)
	return c.Store.Stat(ctx, key)
}

func (c *countingStore) PutBytes(ctx context.Context, key string, body []byte) error {
	c.controlPuts.Add(1)
	return c.Store.PutBytes(ctx, key, body)
}

func (c *countingStore) PutFile(ctx context.Context, key, path string) error {
	c.dataPuts.Add(1)
	return c.Store.PutFile(ctx, key, path)
}

func (c *countingStore) Copy(ctx context.Context, src, dst string) error {
	c.copies.Add(1)
	return c.Store.Copy(ctx, src, dst)
}

func (c *countingStore) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	c.lists.Add(1)
	return c.Store.ListDirs(ctx, prefix)
}

func (c *countingStore) ListKeys(ctx context.Context, prefix string) ([]string, error) {
	c.lists.Add(1)
	return c.Store.ListKeys(ctx, prefix)
}

func (c *countingStore) Delete(ctx context.Context, key string) error {
	c.deletes.Add(1)
	return c.Store.Delete(ctx, key)
}

func (c *countingStore) flush() {
	*c.n = Requests{
		DataPuts: int(c.dataPuts.Load()), ControlPuts: int(c.controlPuts.Load()), Copies: int(c.copies.Load()),
		Gets: int(c.gets.Load()), Heads: int(c.heads.Load()), Lists: int(c.lists.Load()), Deletes: int(c.deletes.Load()),
	}
}
