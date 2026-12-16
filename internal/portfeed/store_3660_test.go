package portfeed

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// fakeS3 answers a missing key with NoSuchKey, and HEAD on the bucket with
// 200 or with 404 as bucketThere says, the way S3 does for a bucket that
// does not exist.
func fakeS3(t *testing.T, bucketThere bool) *s3Store {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/bkt")
		switch {
		case r.Method == http.MethodHead && (key == "" || key == "/"):
			if bucketThere {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case !bucketThere:
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message></Error>`))
		default:
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			w.Write([]byte(`<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message></Error>`))
		}
	}))
	t.Cleanup(srv.Close)
	client := s3.New(s3.Options{
		BaseEndpoint: aws.String(srv.URL), UsePathStyle: true, Region: "us-east-1",
		Credentials: aws.AnonymousCredentials{},
	})
	return &s3Store{client: client, bucket: "bkt"}
}

// A bucket that does not exist answers 404, as a missing key does: the feed
// must call it an error, never "nothing published" (a router would report
// itself ready on a misspelled bucket).
func TestS3Store_aBucketThatDoesNotExistIsAnError_3660(t *testing.T) {
	ctx := context.Background()
	name, found, err := ReadNewest(ctx, fakeS3(t, false), "feed/a1")
	if err == nil || found || !strings.Contains(err.Error(), "does not exist") {
		t.Fatalf("missing bucket: %q %v %v, want an error saying the bucket does not exist", name, found, err)
	}
	name, found, err = ReadNewest(ctx, fakeS3(t, true), "feed/a1")
	if err != nil || found || name != "" {
		t.Fatalf("missing key in a bucket that is there: %q %v %v, want nothing published and no error", name, found, err)
	}
}
