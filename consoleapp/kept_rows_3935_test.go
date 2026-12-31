package consoleapp

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/dbtrail/dbtrail/internal/baseline"
)

func stubKeptSync3935(t *testing.T, fail *bool) *int {
	t.Helper()
	calls := 0
	prev := syncKeptRows
	syncKeptRows = func(context.Context, string, string) (baseline.KeptSyncResult, error) {
		calls++
		if *fail {
			return baseline.KeptSyncResult{}, errors.New("bucket unreachable")
		}
		return baseline.KeptSyncResult{}, nil
	}
	t.Cleanup(func() { syncKeptRows = prev })
	return &calls
}

// A cycle keeps deleted rows only with the option on, for a MySQL server
// with an S3 destination, and only once this process has brought the
// bucket's kept rows to the folder.
func TestPrepareKeptRows_3935(t *testing.T) {
	fail := false
	calls := stubKeptSync3935(t, &fail)
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	req := refreshRequest{ServerID: "s1", ServerName: "east", BaselineDir: t.TempDir(), BaselineS3: "s3://b/base"}

	if sup.prepareKeptRows(req) || *calls != 0 {
		t.Fatal("kept with the option off")
	}
	sup.keepDeleted = true
	for name, r := range map[string]refreshRequest{
		"no S3 destination": {ServerID: "s1", BaselineDir: req.BaselineDir},
		"PostgreSQL":        {ServerID: "s1", BaselineDir: req.BaselineDir, BaselineS3: req.BaselineS3, SourcePostgres: true},
	} {
		if sup.prepareKeptRows(r) || *calls != 0 {
			t.Fatalf("%s: kept", name)
		}
	}

	// The bucket cannot be read: nothing is kept, and the next cycle asks again.
	fail = true
	if sup.prepareKeptRows(req) || *calls != 1 {
		t.Fatalf("kept with the bucket unread (calls %d)", *calls)
	}
	fail = false
	if !sup.prepareKeptRows(req) || *calls != 2 {
		t.Fatalf("not kept once the bucket was read (calls %d)", *calls)
	}
	// Brought once per process and server.
	if !sup.prepareKeptRows(req) || *calls != 2 {
		t.Fatalf("the bucket was read again (calls %d)", *calls)
	}
	other := req
	other.ServerID = "s2"
	if !sup.prepareKeptRows(other) || *calls != 3 {
		t.Fatalf("another server did not read its bucket (calls %d)", *calls)
	}
}

// The fold is told to keep only what prepareKeptRows decided, and the rows
// are sent only by a cycle that kept.
func TestKeptRows_foldConfigAndSend_3935(t *testing.T) {
	fail := false
	calls := stubKeptSync3935(t, &fail)
	sup := newBaselineSupervisor(context.Background(), t.TempDir(), baseline.DefaultLockMode)
	req := refreshRequest{ServerID: "s1", BaselineDir: t.TempDir(), BaselineS3: "s3://b/base"}
	if refreshFoldConfig(req, time.Now(), nil).KeepDeletedRows {
		t.Fatal("the fold keeps without the request saying so")
	}
	sup.sendKeptRows(req)
	if *calls != 0 {
		t.Fatal("a cycle that kept nothing sent")
	}
	req.KeepDeletedRows = true
	if !refreshFoldConfig(req, time.Now(), nil).KeepDeletedRows {
		t.Fatal("the fold was not told to keep")
	}
	sup.sendKeptRows(req)
	fail = true
	sup.sendKeptRows(req) // a failure is a warning
	if *calls != 2 {
		t.Fatalf("sends: %d", *calls)
	}
}
