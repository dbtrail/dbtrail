package portfeed

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/copymirror"
)

// The round trip against a real bucket: three updates published by the real
// round through OpenS3, each mirrored back by the real copymirror over
// copymirror.OpenS3. Runs only when BINTRAIL_PORTFEED_TEST_S3 names a prefix
// the test may write under (s3://bucket/prefix); it deletes everything under
// that prefix when it ends.
func TestPublish_liveS3RoundTrip(t *testing.T) {
	url := os.Getenv("BINTRAIL_PORTFEED_TEST_S3")
	if url == "" {
		t.Skip("BINTRAIL_PORTFEED_TEST_S3 is not set")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	f, err := New(ctx, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	store, err := OpenS3(ctx, f.bucket)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		keys, err := store.ListKeys(ctx, f.prefix+"/")
		if err != nil {
			t.Errorf("cleanup list: %v", err)
			return
		}
		for _, k := range keys {
			if err := store.Delete(ctx, k); err != nil {
				t.Errorf("cleanup %s: %v", k, err)
			}
		}
		left, _ := store.ListKeys(ctx, f.prefix+"/")
		t.Logf("cleanup: deleted %d objects, %d left", len(keys), len(left))
	})
	root, err := f.Root("default")
	if err != nil {
		t.Fatal(err)
	}
	local := t.TempDir()
	dir := filepath.Join(t.TempDir(), "mirror")
	srcURL := "s3://" + f.bucket + "/" + root
	base := time.Now().UTC().Add(-time.Hour).Truncate(time.Second)
	files := func(v string) map[string]string {
		return map[string]string{
			"shop/orders.parquet": "orders-base", "sh[o]p/items.parquet": "items-" + v,
			"we ird/Ñandú.parquet": "unchanged", "public/t.000000.pgnew": "pg-" + v,
		}
	}
	var names []string
	for i, v := range []string{"v1", "v2", "v3"} {
		at := base.Add(time.Duration(i) * 5 * time.Minute)
		names = append(names, snap(t, local, at, files(v)))
		res, err := Publish(ctx, Config{LocalRoot: local, Store: store, Root: root, MinAge: -1})
		if err != nil {
			t.Fatalf("publish %s: %v (%+v)", v, err, res)
		}
		q := res.Requests
		t.Logf("publish %s: sent %d (%d bytes), copied %d, fallbacks %d, removed %v; put data %d, put control %d, copy %d, get %d, head %d, list %d, delete %d",
			v, res.FilesSent, res.BytesSent, res.FilesCopied, res.CopyFallbacks, res.Removed,
			q.DataPuts, q.ControlPuts, q.Copies, q.Gets, q.Heads, q.Lists, q.Deletes)
		if i > 0 && (res.FilesCopied != 2 || res.CopyFallbacks != 0) {
			t.Errorf("publish %s copied %d with %d fallbacks, want the 2 unchanged tables copied inside the bucket", v, res.FilesCopied, res.CopyFallbacks)
		}
		// What the routers poll (#3585, PR 5), through the same path.
		if name, found, err := ReadNewest(ctx, store, root); err != nil || !found || name != names[i] {
			t.Errorf("ReadNewest after %s = %q %v %v, want %s", v, name, found, err, names[i])
		}
		src, err := copymirror.OpenS3(ctx, srcURL, "")
		if err != nil {
			t.Fatal(err)
		}
		mr, err := copymirror.Sync(ctx, copymirror.Config{Dir: dir, Source: src, SourceName: srcURL, Headroom: -1, KeepTarget: true})
		if err != nil {
			t.Fatalf("mirror after %s: %v (%+v)", v, err, mr)
		}
		if mr.Downloaded != names[i] || (i > 0 && mr.FilesLinked != 2) {
			t.Errorf("mirror after %s = %+v", v, mr)
		}
		if got := readMirrored(t, dir, names[i], "sh[o]p/items.parquet"); got != "items-"+v {
			t.Errorf("items = %q", got)
		}
	}
	bucketRoot, _ := store.ListDirs(ctx, root+"/")
	if strings.Join(bucketRoot, ",") != strings.Join(names[1:], ",") {
		t.Errorf("the root holds %v, want %v", bucketRoot, names[1:])
	}
	// A root nothing was published to reads as nothing published; a bucket
	// that does not exist is an error, never "nothing published".
	if name, found, err := ReadNewest(ctx, store, root+"-nothing-here"); err != nil || found || name != "" {
		t.Errorf("ReadNewest on an empty root = %q %v %v, want not found", name, found, err)
	}
	if nb, err := OpenS3(ctx, "dbtrail-no-such-bucket-3585-"+strings.ToLower(time.Now().UTC().Format("20060102150405"))); err == nil {
		_, found, err := ReadNewest(ctx, nb, "feed/x")
		t.Logf("ReadNewest on a bucket that does not exist: found=%v err=%v", found, err)
		if err == nil {
			t.Error("a bucket that does not exist reads as nothing published")
		}
	}
	ptr, _, err := storageGet(ctx, store, root+"/_NEWEST")
	if err != nil || strings.TrimSpace(ptr) != names[2] {
		t.Errorf("_NEWEST = %q, %v", ptr, err)
	}
}

func storageGet(ctx context.Context, s Store, key string) (string, bool, error) {
	b, found, err := s.GetSmall(ctx, key, 256)
	return string(b), found, err
}
