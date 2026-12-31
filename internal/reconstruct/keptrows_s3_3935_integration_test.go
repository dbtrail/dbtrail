//go:build integration

package reconstruct

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/dbtrail/dbtrail/internal/baseline"
	"github.com/dbtrail/dbtrail/internal/duckdbutil"
	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// The kept rows on a real S3-compatible store (#3935): what a refresh keeps
// reaches the bucket, a file written again takes the place of the one it
// replaces, a new volume gets everything back, and the bucket's listing of
// snapshots does not take the kept rows for one.
//
// Skips without BINTRAIL_TEST_MINIO_ENDPOINT (CI starts the container).
func TestKeptRows_inABucket_MinIO_3935(t *testing.T) {
	endpoint := os.Getenv("BINTRAIL_TEST_MINIO_ENDPOINT")
	if endpoint == "" {
		t.Skip("BINTRAIL_TEST_MINIO_ENDPOINT not set")
	}
	access, secret := os.Getenv("BINTRAIL_TEST_MINIO_ACCESS_KEY"), os.Getenv("BINTRAIL_TEST_MINIO_SECRET_KEY")
	if access == "" {
		access = "bintrail"
	}
	if secret == "" {
		secret = "bintrail-it-secret"
	}
	t.Setenv("AWS_ACCESS_KEY_ID", access)
	t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_CONFIG_FILE", "/nonexistent/aws-config")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent/aws-credentials")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	t.Setenv("BINTRAIL_DUCKDB_NO_AWS_EXT", "")
	t.Setenv(storage.EnvS3PathStyle, "")
	t.Setenv(storage.EnvS3Endpoint, endpoint)
	ctx := context.Background()

	client, err := storage.NewS3Client(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	const bucket = "bintrail-it"
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		var owned *types.BucketAlreadyOwnedByYou
		var exists *types.BucketAlreadyExists
		if !errors.As(err, &owned) && !errors.As(err, &exists) {
			t.Fatalf("create bucket: %v", err)
		}
	}
	prefix := fmt.Sprintf("kept-3935/%d", time.Now().UnixNano())
	s3root := "s3://" + bucket + "/" + prefix
	bucketKeys := func() string {
		out, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix + "/")})
		if err != nil {
			t.Fatal(err)
		}
		var names []string
		for _, o := range out.Contents {
			names = append(names, strings.TrimPrefix(aws.ToString(o.Key), prefix+"/_kept/mydb/orders/"))
		}
		return strings.Join(names, " ")
	}
	t.Cleanup(func() {
		out, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix + "/")})
		if err != nil {
			return
		}
		for _, o := range out.Contents {
			_, _ = client.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: o.Key})
		}
	})

	// First window: three keys deleted.
	root := t.TempDir()
	const s1, s2 = "2026-01-01T00-00-00Z", "2026-01-01T00-05-00Z"
	stage3935(t, root, s1, []query.ResultRow{deleteEvent3935(1, 1, 1, "first"), deleteEvent3935(2, 2, 2, "stays"), deleteEvent3935(3, 3, 3, "old")})
	if _, err := CommitKeptRows(ctx, root, s1); err != nil {
		t.Fatal(err)
	}
	res, err := baseline.SyncKeptRows(ctx, root, s3root, "")
	if err != nil || res.Uploaded != 1 {
		t.Fatalf("first sync: %+v, %v", res, err)
	}
	if got := bucketKeys(); got != s1+".kept _pk" {
		t.Fatalf("bucket after the first sync: %q", got)
	}

	// Second window deletes key 1 again: the first file is written again.
	stage3935(t, root, s2, []query.ResultRow{deleteEvent3935(10, 10, 1, "second")})
	if _, err := CommitKeptRows(ctx, root, s2); err != nil {
		t.Fatal(err)
	}
	res, err = baseline.SyncKeptRows(ctx, root, s3root, "")
	if err != nil || res.Uploaded != 2 || res.Removed != 1 {
		t.Fatalf("second sync: %+v, %v", res, err)
	}
	want := s1 + "~" + s2 + ".kept " + s2 + ".kept _pk _removed"
	if got := bucketKeys(); got != want {
		t.Fatalf("bucket after the second sync: %q, want %q", got, want)
	}

	// The tables a reader of the bucket finds, and their rows through httpfs.
	kept, err := baseline.KeptTables(ctx, s3root, "")
	if err != nil || len(kept) != 1 || strings.Join(kept["mydb/orders"], ",") != "id" {
		t.Fatalf("KeptTables(bucket) = %v, %v", kept, err)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := duckdbutil.LoadHTTPFS(ctx, db); err != nil {
		t.Fatalf("load httpfs: %v", err)
	}
	if err := duckdbutil.EnableS3CredentialChain(ctx, db); err != nil {
		t.Fatalf("S3 credentials: %v", err)
	}
	var rows, keys int
	var v1 string
	if err := db.QueryRowContext(ctx, fmt.Sprintf(
		"SELECT count(*), count(DISTINCT id), max(v) FILTER (WHERE id = 1) FROM read_parquet('%s', union_by_name = true)",
		baseline.KeptGlob(s3root, "mydb", "orders"))).Scan(&rows, &keys, &v1); err != nil {
		t.Fatalf("read the kept rows from the bucket: %v", err)
	}
	if rows != 3 || keys != 3 || v1 != "second" {
		t.Fatalf("bucket's kept rows: %d rows, %d keys, key 1 = %q; want 3, 3, second", rows, keys, v1)
	}

	// A new volume: everything comes back, nothing is removed from the bucket.
	fresh := t.TempDir()
	res, err = baseline.SyncKeptRows(ctx, fresh, s3root, "")
	if err != nil || res.Downloaded != 2 || res.Uploaded != 0 || res.Removed != 0 {
		t.Fatalf("sync of a new volume: %+v, %v", res, err)
	}
	if got := len(readKept3935(t, fresh)); got != 3 {
		t.Fatalf("the new volume has %d kept rows, want 3", got)
	}
	if got := bucketKeys(); got != want {
		t.Fatalf("bucket after the new volume's sync: %q", got)
	}

	// The snapshots' own listing sees no snapshot in the kept rows.
	resetS3Inventories()
	t.Cleanup(resetS3Inventories)
	files, err := ListBaselines(ctx, s3root)
	if err != nil || len(files) != 0 {
		t.Fatalf("ListBaselines over a root with only kept rows = %d files, %v", len(files), err)
	}
}
