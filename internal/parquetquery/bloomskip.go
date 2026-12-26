package parquetquery

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/parquet-go/parquet-go/bloom"
	"github.com/parquet-go/parquet-go/encoding/thrift"
	"github.com/parquet-go/parquet-go/format"
	"golang.org/x/sync/errgroup"

	"github.com/dbtrail/dbtrail/internal/query"
)

// ─── Skipping S3 archive downloads on the pk_values bloom filter (#3672) ────
//
// The default S3 read downloads each archive file whole before DuckDB opens
// it, so DuckDB's own use of the pk_values bloom filter (#3657) saves nothing
// there: the bytes are already transferred. For a read by key, this file asks
// the filters first, with ranged GETs (the footer, then per row group the
// filter header and, per key, the one 32-byte block of the filter the check
// reads), and a file whose every row group rules out every requested key is
// not downloaded. Such a file would return no row for the key, since the
// `pk_values = ?` (or `IN`) predicate is ANDed with every other filter.
//
// Anything short of a clear "excluded" downloads the file as before: a file
// without a filter (written before #3657), a row group without one, a footer
// or filter that does not parse, a ranged GET that fails, an object rewritten
// between two GETs. A skip on a wrong answer would silently drop history rows;
// a download on a wrong answer only costs what it cost before.

// s3ObjectGetter is the one S3 call the default read makes on an archive file.
// *s3.Client satisfies it; tests fake it.
type s3ObjectGetter interface {
	GetObject(ctx context.Context, in *s3.GetObjectInput, optFns ...func(*s3.Options)) (*s3.GetObjectOutput, error)
}

// errBloomSkip is what a gated download returns for a file the bloom filters
// rule out. The consumer reads it as a file that returned no rows.
var errBloomSkip = errors.New("archive file skipped: its bloom filters exclude every requested key")

const (
	// bloomFooterTail is the suffix range read first: the footer of an hour
	// file is a few tens of KB, so one GET usually brings all of it.
	bloomFooterTail = 64 << 10
	// bloomMaxFooter and bloomMaxFilterRegion bound what a corrupt length
	// could make the probe allocate. A filter at 10 bits per value for a
	// row group of 1,000,000 rows is 1.25 MB.
	bloomMaxFooter       = 16 << 20
	bloomMaxFilterRegion = 64 << 20
	// maxConcurrentBloomProbes bounds the files probed at once; each probe
	// reads up to maxConcurrentFilterGets row groups' filters at once.
	maxConcurrentBloomProbes = 16
	maxConcurrentFilterGets  = 8
)

// bloomKeys returns the keys a read is restricted to, as buildFilters emits
// them: PKValues when set, otherwise PKValuesIn. nil means the read is not
// restricted by key and no file can be skipped.
func bloomKeys(opts query.Options) []string {
	if opts.PKValues != "" {
		return []string{opts.PKValues}
	}
	if len(opts.PKValuesIn) > 0 {
		return opts.PKValuesIn
	}
	return nil
}

// bloomVerdict is one file's probe outcome. skip is written before done is
// closed and read only after, so the close orders the two.
type bloomVerdict struct {
	done chan struct{}
	skip bool
}

// bloomGatedDownload probes every file of files in the background, at most
// maxConcurrentBloomProbes at once and in list order, and returns a download
// function that waits for a file's verdict before downloading it: errBloomSkip
// when the filters rule it out, download(ctx, src) otherwise. The returned
// wait function blocks until every probe goroutine has returned; call it after
// canceling ctx.
func bloomGatedDownload(ctx context.Context, g s3ObjectGetter, files, keys []string, needQueryHash bool, download downloadFn) (downloadFn, func()) {
	verdicts := make(map[string]*bloomVerdict, len(files))
	var order []string
	for _, f := range files {
		if _, ok := verdicts[f]; !ok {
			verdicts[f] = &bloomVerdict{done: make(chan struct{})}
			order = append(order, f)
		}
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		sem := make(chan struct{}, maxConcurrentBloomProbes)
		for i, f := range order {
			select {
			case sem <- struct{}{}:
			case <-ctx.Done():
				// Never probed: no verdict means download, and the
				// download sees the canceled context.
				for _, rest := range order[i:] {
					close(verdicts[rest].done)
				}
				return
			}
			v := verdicts[f]
			wg.Add(1)
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				defer close(v.done)
				skip, err := probeBloomSkipSafe(ctx, g, f, keys, needQueryHash)
				if err != nil {
					slog.Debug("bloom probe failed; downloading the archive file", "file", f, "error", err)
					return
				}
				v.skip = skip
			}()
		}
	}()
	gated := func(ctx context.Context, src string) (string, error) {
		if v, ok := verdicts[src]; ok {
			select {
			case <-v.done:
				if v.skip {
					return "", errBloomSkip
				}
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		return download(ctx, src)
	}
	return gated, wg.Wait
}

// probeBloomSkipSafe is probeBloomSkip with a panic turned into an error: a
// footer that makes the decoder panic must cost a download, not the process
// (the console and the capture daemon share one in `watch`).
func probeBloomSkipSafe(ctx context.Context, g s3ObjectGetter, s3URL string, keys []string, needQueryHash bool) (skip bool, err error) {
	defer func() {
		if r := recover(); r != nil {
			skip, err = false, fmt.Errorf("bloom probe panicked: %v", r)
		}
	}()
	return probeBloomSkip(ctx, g, s3URL, keys, needQueryHash)
}

// probeBloomSkip reports whether the archive file at s3URL can be skipped for
// a read restricted to keys: true only when the file has at least one row
// group, every row group carries a split-block bloom filter on pk_values, and
// every filter rules out every key. needQueryHash (a read filtered by
// statement digest) also requires the file to have the query_hash column, so
// that skipping it cannot hide the digest-coverage warning a download would
// have printed for it (reportDigestCoverage).
//
// false with a nil error means "download it"; an error also means download.
func probeBloomSkip(ctx context.Context, g s3ObjectGetter, s3URL string, keys []string, needQueryHash bool) (bool, error) {
	if len(keys) == 0 {
		return false, nil
	}
	bucket, key, _ := strings.Cut(strings.TrimPrefix(s3URL, "s3://"), "/")
	if bucket == "" || key == "" {
		return false, fmt.Errorf("invalid S3 URL %q", s3URL)
	}

	tail, tailStart, total, etag, err := getSuffix(ctx, g, bucket, key, bloomFooterTail)
	if err != nil {
		return false, err
	}
	if total < 12 {
		return false, fmt.Errorf("object is %d bytes, too short for a parquet file", total)
	}
	if string(tail[len(tail)-4:]) != "PAR1" {
		return false, fmt.Errorf("no parquet magic at the end of the object")
	}
	footerLen := int64(binary.LittleEndian.Uint32(tail[len(tail)-8:]))
	if footerLen == 0 || footerLen > bloomMaxFooter || footerLen+12 > total {
		return false, fmt.Errorf("footer length %d does not fit an object of %d bytes", footerLen, total)
	}
	footerStart := total - 8 - footerLen
	if footerStart < tailStart {
		head, err := getRange(ctx, g, bucket, key, footerStart, tailStart-footerStart, etag)
		if err != nil {
			return false, err
		}
		tail = append(head, tail...)
		tailStart = footerStart
	}
	footer := tail[footerStart-tailStart : int64(len(tail))-8]

	var md format.FileMetaData
	if err := thrift.Unmarshal(&thrift.CompactProtocol{}, footer, &md); err != nil {
		return false, fmt.Errorf("decode footer: %w", err)
	}
	if len(md.RowGroups) == 0 {
		return false, nil
	}
	if needQueryHash && !slices.ContainsFunc(md.Schema, func(e format.SchemaElement) bool { return e.Name == "query_hash" }) {
		return false, nil
	}

	// Each filter region runs from the filter's offset to the next known
	// offset in the file (a page, an index, another filter) or to the footer.
	var bounds []int64
	for i := range md.RowGroups {
		for j := range md.RowGroups[i].Columns {
			c := &md.RowGroups[i].Columns[j]
			bounds = append(bounds, c.MetaData.DictionaryPageOffset, c.MetaData.DataPageOffset,
				c.MetaData.IndexPageOffset, c.MetaData.BloomFilterOffset, c.ColumnIndexOffset, c.OffsetIndexOffset)
		}
	}
	slices.Sort(bounds)

	type region struct{ off, n int64 }
	regions := make([]region, 0, len(md.RowGroups))
	for i := range md.RowGroups {
		idx := slices.IndexFunc(md.RowGroups[i].Columns, func(c format.ColumnChunk) bool {
			return slices.Equal(c.MetaData.PathInSchema, []string{"pk_values"})
		})
		if idx < 0 {
			return false, nil
		}
		c := &md.RowGroups[i].Columns[idx]
		off := c.MetaData.BloomFilterOffset
		if off <= 0 || c.FilePath != "" || c.MetaData.Type != format.ByteArray {
			return false, nil
		}
		end := footerStart
		if k, _ := slices.BinarySearch(bounds, off+1); k < len(bounds) && bounds[k] < end {
			end = bounds[k]
		}
		if end <= off || end-off > bloomMaxFilterRegion {
			return false, fmt.Errorf("row group %d: bloom filter region [%d, %d) out of bounds", i, off, end)
		}
		regions = append(regions, region{off, end - off})
	}

	hashes := make([]uint64, len(keys))
	for i, k := range keys {
		hashes[i] = bloom.XXH64{}.Sum64([]byte(k))
	}
	// read serves a range from the footer GET when it already holds it (a
	// small file), and with a ranged GET otherwise.
	read := func(ctx context.Context, off, n int64) ([]byte, error) {
		if off >= tailStart && off+n <= total {
			return tail[off-tailStart : off-tailStart+n], nil
		}
		return getRange(ctx, g, bucket, key, off, n, etag)
	}
	errMaybe := errors.New("a row group may hold a key")
	eg, egCtx := errgroup.WithContext(ctx)
	eg.SetLimit(maxConcurrentFilterGets)
	for i, r := range regions {
		eg.Go(func() (err error) {
			// Its own recover: a panic in this goroutine would not reach
			// probeBloomSkipSafe's.
			defer func() {
				if p := recover(); p != nil {
					err = fmt.Errorf("row group %d: bloom probe panicked: %v", i, p)
				}
			}()
			excluded, err := probeRowGroup(egCtx, read, r.off, r.n, hashes)
			if err != nil {
				return fmt.Errorf("row group %d: %w", i, err)
			}
			if !excluded {
				return errMaybe
			}
			return nil
		})
	}
	switch err := eg.Wait(); {
	case err == nil:
		return true, nil
	case errors.Is(err, errMaybe):
		return false, nil
	default:
		return false, err
	}
}

// bloomHeaderRead is how much of a filter region is read for its header: a
// split-block header is about 15 bytes.
const bloomHeaderRead = 64

// probeRowGroup reports whether one row group's filter, whose header starts
// at off in a region of regionLen bytes, rules out every hash. It reads the
// header and, for each hash, only the 32-byte block parquet-go's check reads.
//
// parquet-go writes the filter right before the row group's pages, so the
// region is usually exactly the header plus the bitset: the layout is guessed
// from regionLen and the blocks are read at the same time as the header. The
// header decides; when it does not match the guess, the blocks are read again
// at the offsets it gives.
func probeRowGroup(ctx context.Context, read func(context.Context, int64, int64) ([]byte, error), off, regionLen int64, hashes []uint64) (bool, error) {
	guessHdr, guessN, guessed := guessBloomLayout(regionLen)
	var hdrBuf []byte
	spec := make([][]byte, len(hashes))
	eg, egCtx := errgroup.WithContext(ctx)
	// Each read runs in its own goroutine, so each needs its own recover.
	goSafe := func(fn func() error) {
		eg.Go(func() (err error) {
			defer func() {
				if p := recover(); p != nil {
					err = fmt.Errorf("bloom probe panicked: %v", p)
				}
			}()
			return fn()
		})
	}
	goSafe(func() (err error) {
		hdrBuf, err = read(egCtx, off, min(regionLen, bloomHeaderRead))
		return err
	})
	if guessed {
		for i, x := range hashes {
			goSafe(func() error {
				// A failed guess is not an error: the block is read again
				// below if the header disagrees with it.
				spec[i], _ = read(egCtx, off+guessHdr+splitBlockOffset(guessN, x), bloom.BlockSize)
				return nil
			})
		}
	}
	if err := eg.Wait(); err != nil {
		return false, err
	}

	br := bytes.NewReader(hdrBuf)
	var h format.BloomFilterHeader
	if err := thrift.NewDecoder((&thrift.CompactProtocol{}).NewReader(br)).Decode(&h); err != nil {
		return false, fmt.Errorf("decode bloom filter header: %w", err)
	}
	_, block := h.Algorithm.Value.(*format.SplitBlockAlgorithm)
	_, xx := h.Hash.Value.(*format.XxHash)
	_, plain := h.Compression.Value.(*format.BloomFilterUncompressed)
	if !block || !xx || !plain {
		return false, errors.New("bloom filter is not an uncompressed split-block xxHash filter")
	}
	hdr := int64(len(hdrBuf) - br.Len())
	n := int64(h.NumBytes)
	if n <= 0 || n%bloom.BlockSize != 0 || hdr+n > regionLen {
		return false, fmt.Errorf("bloom filter of %d bytes does not fit its %d-byte region", n, regionLen-hdr)
	}
	useSpec := guessed && hdr == guessHdr && n == guessN
	for i, x := range hashes {
		bo := splitBlockOffset(n, x)
		block := spec[i]
		if !useSpec || len(block) != bloom.BlockSize {
			var err error
			if block, err = read(ctx, off+hdr+bo, bloom.BlockSize); err != nil {
				return false, err
			}
		}
		maybe, err := bloom.CheckSplitBlock(blockAt{off: bo, b: block}, n, x)
		if err != nil {
			return false, err
		}
		if maybe {
			return false, nil
		}
	}
	return true, nil
}

// guessBloomLayout returns the header length and bitset size of a split-block
// filter that fills regionLen bytes exactly, if one does.
func guessBloomLayout(regionLen int64) (hdr, n int64, ok bool) {
	for l := int64(1); l <= bloomHeaderRead && l < regionLen; l++ {
		n := regionLen - l
		if n%bloom.BlockSize != 0 || n > math.MaxInt32 {
			continue
		}
		b, err := thrift.Marshal(&thrift.CompactProtocol{}, &format.BloomFilterHeader{
			NumBytes:    int32(n),
			Algorithm:   format.BloomFilterAlgorithm{Value: &format.SplitBlockAlgorithm{}},
			Hash:        format.BloomFilterHash{Value: &format.XxHash{}},
			Compression: format.BloomFilterCompression{Value: &format.BloomFilterUncompressed{}},
		})
		if err == nil && int64(len(b)) == l {
			return l, n, true
		}
	}
	return 0, 0, false
}

// splitBlockOffset is the offset, inside a bitset of n bytes, of the block
// bloom.CheckSplitBlock reads for hash x. It asks CheckSplitBlock itself, so
// the block selection is parquet-go's, not a copy of it.
func splitBlockOffset(n int64, x uint64) int64 {
	var r offsetRecorder
	bloom.CheckSplitBlock(&r, n, x)
	return r.off
}

// offsetRecorder is an io.ReaderAt that records where it was read.
type offsetRecorder struct{ off int64 }

func (r *offsetRecorder) ReadAt(p []byte, off int64) (int, error) {
	r.off = off
	clear(p)
	return len(p), nil
}

// blockAt is an io.ReaderAt holding one block of a bitset at off.
type blockAt struct {
	off int64
	b   []byte
}

func (r blockAt) ReadAt(p []byte, off int64) (int, error) {
	if off != r.off || len(p) != len(r.b) {
		return 0, fmt.Errorf("bloom block read at %d+%d, holding %d+%d", off, len(p), r.off, len(r.b))
	}
	return copy(p, r.b), nil
}

// getSuffix reads the last n bytes of an object (all of it when shorter) and
// returns them with their offset, the object's size and its ETag.
func getSuffix(ctx context.Context, g s3ObjectGetter, bucket, key string, n int64) (body []byte, start, total int64, etag string, err error) {
	rng := "bytes=-" + strconv.FormatInt(n, 10)
	out, err := g.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key, Range: &rng})
	if err != nil {
		return nil, 0, 0, "", fmt.Errorf("ranged GET %s of s3://%s/%s: %w", rng, bucket, key, err)
	}
	defer out.Body.Close()
	body, err = readAtMost(out.Body, n)
	if err != nil {
		return nil, 0, 0, "", fmt.Errorf("ranged GET %s of s3://%s/%s: %w", rng, bucket, key, err)
	}
	if out.ContentRange == nil {
		// A 200 with the whole object: an object shorter than n.
		total = int64(len(body))
	} else {
		var first, last int64
		if first, last, total, err = parseContentRange(*out.ContentRange); err != nil {
			return nil, 0, 0, "", err
		}
		if last-first+1 != int64(len(body)) || last != total-1 {
			return nil, 0, 0, "", fmt.Errorf("ranged GET %s returned %d bytes for Content-Range %q", rng, len(body), *out.ContentRange)
		}
	}
	if out.ETag != nil {
		etag = *out.ETag
	}
	return body, total - int64(len(body)), total, etag, nil
}

// getRange reads n bytes at off. A non-empty etag is sent as If-Match, so an
// object rewritten since the footer was read fails here instead of being
// probed half old, half new.
func getRange(ctx context.Context, g s3ObjectGetter, bucket, key string, off, n int64, etag string) ([]byte, error) {
	rng := fmt.Sprintf("bytes=%d-%d", off, off+n-1)
	in := &s3.GetObjectInput{Bucket: &bucket, Key: &key, Range: &rng}
	if etag != "" {
		in.IfMatch = &etag
	}
	out, err := g.GetObject(ctx, in)
	if err != nil {
		return nil, fmt.Errorf("ranged GET %s of s3://%s/%s: %w", rng, bucket, key, err)
	}
	defer out.Body.Close()
	body, err := readAtMost(out.Body, n)
	if err != nil {
		return nil, fmt.Errorf("ranged GET %s of s3://%s/%s: %w", rng, bucket, key, err)
	}
	if int64(len(body)) != n {
		return nil, fmt.Errorf("ranged GET %s of s3://%s/%s returned %d bytes", rng, bucket, key, len(body))
	}
	return body, nil
}

// readAtMost reads r to the end, failing past n bytes: a store that ignores
// the Range header must not turn a probe into a second full download.
func readAtMost(r io.Reader, n int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, n+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > n {
		return nil, fmt.Errorf("response longer than the %d bytes asked for", n)
	}
	return b, nil
}

// parseContentRange parses "bytes first-last/total".
func parseContentRange(s string) (first, last, total int64, err error) {
	bad := func() (int64, int64, int64, error) { return 0, 0, 0, fmt.Errorf("unexpected Content-Range %q", s) }
	rest, ok := strings.CutPrefix(s, "bytes ")
	if !ok {
		return bad()
	}
	span, tot, ok := strings.Cut(rest, "/")
	if !ok {
		return bad()
	}
	a, b, ok := strings.Cut(span, "-")
	if !ok {
		return bad()
	}
	if first, err = strconv.ParseInt(a, 10, 64); err != nil {
		return bad()
	}
	if last, err = strconv.ParseInt(b, 10, 64); err != nil {
		return bad()
	}
	if total, err = strconv.ParseInt(tot, 10, 64); err != nil {
		return bad()
	}
	if first < 0 || last < first || total <= last {
		return bad()
	}
	return first, last, total, nil
}
