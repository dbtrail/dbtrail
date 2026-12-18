//go:build integration

package parquetquery

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/dbtrail/dbtrail/internal/query"
	"github.com/dbtrail/dbtrail/internal/storage"
)

// #3672 against an S3-compatible store: the probe's suffix and ranged GETs
// (Content-Range, If-Match) work on a real server, it rules out the hour file
// without the key and keeps the one with it, and Fetch returns the rows the
// local read of the same files returns. Skips without
// BINTRAIL_TEST_MINIO_ENDPOINT (CI starts the container).
func TestFetch_s3BloomSkip_MinIO_3672(t *testing.T) {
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

	dir := t.TempDir()
	rels := []string{
		writeKeyHour(t, dir, "10", 1, []string{"7", "x", "7"}, keyHourOpts{bloom: true, rowGroupSize: 2}),
		writeKeyHour(t, dir, "11", 100, []string{"8", "ñandú|2"}, keyHourOpts{bloom: true}),
		writeKeyHour(t, dir, "12", 200, []string{"7", "9"}, keyHourOpts{}),
	}
	prefix := fmt.Sprintf("bloomskip-3672/%d/", time.Now().UnixNano())
	var urls []string
	for _, rel := range rels {
		body, err := os.Open(filepath.Join(dir, rel))
		if err != nil {
			t.Fatal(err)
		}
		key := prefix + filepath.ToSlash(rel)
		_, err = client.PutObject(ctx, &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: body})
		body.Close()
		if err != nil {
			t.Fatalf("upload: %v", err)
		}
		urls = append(urls, "s3://"+bucket+"/"+key)
	}

	for _, tc := range []struct {
		url  string
		key  string
		skip bool
	}{
		{urls[0], "7", false},
		{urls[0], "8", true},
		{urls[1], "8", false},
		{urls[1], "7", true},
		{urls[1], "ñandú|2", false},
		{urls[2], "nope", false}, // no filter
	} {
		skip, err := probeBloomSkip(ctx, client, tc.url, []string{tc.key}, false)
		if err != nil || skip != tc.skip {
			t.Errorf("probe %s key %q: skip = %v, err = %v; want skip = %v", tc.url, tc.key, skip, err, tc.skip)
		}
	}

	for _, opts := range []query.Options{{PKValues: "7"}, {PKValues: "8"}, {PKValues: "nope"}, {PKValuesIn: []string{"8", "x"}}} {
		opts.Schema, opts.Table, opts.Limit = "mydb", "orders", 10_000
		rows, err := Fetch(ctx, opts, "s3://"+bucket+"/"+prefix)
		if err != nil {
			t.Fatalf("Fetch %+v: %v", opts, err)
		}
		if got, want := eventIDs(rows), fetchLocalIDs(t, dir, opts); !slices.Equal(got, want) {
			t.Errorf("Fetch %+v from S3: %v, want %v", opts, got, want)
		}
	}
}
