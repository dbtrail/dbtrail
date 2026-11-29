package storage

import (
	"context"
	"errors"
	"testing"
)

// S3ObjectSize is what rotation and upload compare with the local archive
// before trusting an earlier upload, so each answer it can give is pinned.
func TestS3ObjectSize(t *testing.T) {
	ctx := context.Background()
	m := newMockS3()
	m.objects["k/events.parquet"] = []byte("0123456789")

	size, known, exists, err := S3ObjectSize(ctx, m, "bkt", "k/events.parquet")
	if err != nil || !exists || !known || size != 10 {
		t.Errorf("present object: size=%d known=%v exists=%v err=%v, want 10 true true nil", size, known, exists, err)
	}

	size, known, exists, err = S3ObjectSize(ctx, m, "bkt", "missing")
	if err != nil || exists || known || size != 0 {
		t.Errorf("missing object: size=%d known=%v exists=%v err=%v, want 0 false false nil", size, known, exists, err)
	}

	m.headNoLength = true
	_, known, exists, err = S3ObjectSize(ctx, m, "bkt", "k/events.parquet")
	if err != nil || !exists || known {
		t.Errorf("no length in the answer: known=%v exists=%v err=%v, want known false, exists true", known, exists, err)
	}
	m.headNoLength = false

	m.headErr = errors.New("access denied")
	if _, _, _, err := S3ObjectSize(ctx, m, "bkt", "k/events.parquet"); err == nil {
		t.Error("a HEAD that fails must return its error, not 'missing'")
	}
}
