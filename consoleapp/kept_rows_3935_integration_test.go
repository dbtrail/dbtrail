//go:build integration

package consoleapp

import (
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
	"github.com/dbtrail/dbtrail/internal/console"
	"github.com/dbtrail/dbtrail/internal/storage"
	"github.com/dbtrail/dbtrail/internal/testutil"
)

// The daemon's refresh with --baseline-keep-deleted-rows, on a real capture,
// a real mydumper and a real S3-compatible store (#3935): the rows a window
// deleted are kept beside the snapshots and in the bucket, the published
// table does not have them, and a process that starts on an empty volume
// brings the bucket's kept rows down before it keeps more.
//
// Skips without BINTRAIL_TEST_MINIO_ENDPOINT (CI starts the container).
func TestRefresh_keepsDeletedRowsInTheBucket_3935(t *testing.T) {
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

	r := newRereadRig(t)
	ctx := r.ctx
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
	prefix := fmt.Sprintf("kept-daemon-3935/%d", time.Now().UnixNano())
	s3root := "s3://" + bucket + "/" + prefix
	keptKeys := func() []string {
		t.Helper()
		var names []string
		p := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{Bucket: aws.String(bucket),
			Prefix: aws.String(prefix + "/" + baseline.KeptDirName + "/")})
		for p.HasMorePages() {
			page, err := p.NextPage(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, o := range page.Contents {
				if strings.HasSuffix(aws.ToString(o.Key), "/"+baseline.KeptCoverageFileName) {
					continue // the root's own record, checked below
				}
				names = append(names, strings.TrimPrefix(aws.ToString(o.Key), prefix+"/"+baseline.KeptDirName+"/"+r.srcName+"/"))
			}
		}
		return names
	}
	// The first full read, where a server with an S3 destination has it.
	if _, err := baseline.Upload(ctx, r.local, s3root, "", false); err != nil {
		t.Fatalf("upload the first snapshot: %v", err)
	}

	req := r.req
	req.BaselineS3 = s3root
	// The older deletes are read from the history beside the refreshes.
	refresh := func(req refreshRequest) console.BaselineStatus {
		st := r.refresh(req)
		r.sup.postRefresh.Wait()
		return st
	}
	// A row deleted, and a snapshot without it published, before the option
	// is on: the first refresh with it on brings it from the history.
	deletedAt := time.Now()
	testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id = 11")
	r.captured(t)
	if st := refresh(req); st.State != "succeeded" {
		t.Fatalf("refresh with the option off: %+v", st)
	}

	r.sup.keepDeleted = true
	keptIDs := func(root string) string {
		t.Helper()
		db, err := sql.Open("duckdb", "")
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		var ids sql.NullString
		if err := db.QueryRow(fmt.Sprintf(
			`SELECT string_agg(id::VARCHAR || ':' || val, ' ' ORDER BY id) FROM read_parquet('%s', union_by_name = true)`,
			baseline.KeptGlob(root, r.srcName, "orders"))).Scan(&ids); err != nil {
			t.Fatalf("read the kept rows under %s: %v", root, err)
		}
		return ids.String
	}

	// A purge of three rows, an update and an insert.
	testutil.MustExec(t, r.src, "UPDATE orders SET val = 'changed' WHERE id = 2")
	testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id IN (1, 2, 3)")
	testutil.MustExec(t, r.src, "INSERT INTO orders VALUES (100, 'new', 0)")
	r.captured(t)
	if st := refresh(req); st.State != "succeeded" {
		t.Fatalf("refresh: %+v", st)
	}
	if got, want := keptIDs(r.local), "1:seed 2:changed 3:seed 11:seed"; got != want {
		t.Fatalf("kept rows on this machine: %q, want %q", got, want)
	}
	keys := keptKeys()
	if len(keys) != 3 || !strings.HasPrefix(keys[0], "orders/") || !strings.HasSuffix(keys[1], baseline.KeptFileSuffix) || keys[2] != "orders/"+baseline.KeptPKFileName {
		t.Fatalf("kept rows in the bucket: %v", keys)
	}
	// The table itself is as the source has it.
	r.wantSource(t)
	// The record of what the kept rows cover, on both sides.
	first, err := baseline.ReadKeptCoverage(r.local)
	if err != nil || first.From.IsZero() || first.From.After(deletedAt) || !first.Through.After(deletedAt) {
		t.Fatalf("coverage after the first refresh: %+v, %v", first, err)
	}

	// A new process on an empty volume: the folder's kept rows are gone, the
	// bucket's are not. Key 3 comes back and is deleted again, key 4 goes.
	if err := os.RemoveAll(baseline.KeptRoot(r.local)); err != nil {
		t.Fatal(err)
	}
	r.sup.mu.Lock()
	r.sup.keptSynced = nil
	r.sup.mu.Unlock()
	testutil.MustExec(t, r.src, "INSERT INTO orders VALUES (3, 'again', 0)")
	testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id IN (3, 4)")
	r.captured(t)
	if st := refresh(req); st.State != "succeeded" {
		t.Fatalf("second refresh: %+v", st)
	}
	if got, want := keptIDs(r.local), "1:seed 2:changed 3:again 4:seed 11:seed"; got != want {
		t.Fatalf("kept rows after the second refresh: %q, want %q", got, want)
	}
	// The bucket holds the same files as the folder, and the first file under
	// its new name only.
	local, err := os.ReadDir(baseline.KeptTableDir(r.local, r.srcName, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	var localNames []string
	for _, e := range local {
		localNames = append(localNames, "orders/"+e.Name())
	}
	if got := strings.Join(keptKeys(), " "); got != strings.Join(localNames, " ") {
		t.Fatalf("bucket holds %q, the folder %q", got, strings.Join(localNames, " "))
	}
	rewritten := 0
	for _, n := range localNames {
		if strings.Contains(n, baseline.KeptRewriteMark) {
			rewritten++
		}
	}
	if rewritten != 1 || len(localNames) != 4 {
		t.Fatalf("files: %v; want the older row's file, the rewritten first file, the second and the key columns", localNames)
	}
	// The record came back from the bucket and goes on from where it was: no
	// window was lost.
	second, err := baseline.ReadKeptCoverage(r.local)
	if err != nil || !second.From.Equal(first.From) || !second.Through.After(first.Through) {
		t.Fatalf("coverage after the second refresh: %+v, %v; first %+v", second, err, first)
	}
	r.wantSource(t)

	// The table is read again in full from the source: what was deleted since
	// the last refresh is in no window, and comes from the history. A column
	// renamed in between has its new name in every kept row.
	testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id = 5")
	testutil.MustExec(t, r.src, "ALTER TABLE orders RENAME COLUMN n TO amount, COMMENT 'x'")
	testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id = 6")
	r.captured(t)
	again := r.rereadReq("orders")
	again.BaselineS3 = s3root
	if st := refresh(again); st.State != "succeeded" {
		t.Fatalf("refresh with a full read of orders: %+v", st)
	}
	testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id = 7")
	r.captured(t)
	if st := refresh(req); st.State != "succeeded" {
		t.Fatalf("refresh after the full read: %+v", st)
	}
	if got, want := keptIDs(r.local), "1:seed 2:changed 3:again 4:seed 5:seed 6:seed 7:seed 11:seed"; got != want {
		t.Fatalf("kept rows after a full read: %q, want %q", got, want)
	}
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var named int
	if err := db.QueryRow(fmt.Sprintf(`SELECT count(amount) FROM read_parquet('%s', union_by_name = true)`,
		baseline.KeptGlob(r.local, r.srcName, "orders"))).Scan(&named); err != nil || named != 8 {
		t.Fatalf("%d kept rows have the renamed column (%v), want 8", named, err)
	}
	third, err := baseline.ReadKeptCoverage(r.local)
	if err != nil || !third.From.Equal(first.From) || !third.Through.After(second.Through) || third.Mark == "" {
		t.Fatalf("coverage after a full read: %+v, %v; first %+v", third, err, first)
	}

	// The option is off for one refresh and on again, with the table's changes
	// beside its file: what that refresh deleted is kept by the next one.
	r.sup.tableDeltas, req.TableDeltas = true, true
	for _, step := range []struct {
		id   int
		keep bool
	}{{8, true}, {9, false}, {10, true}} {
		r.sup.keepDeleted = step.keep
		testutil.MustExec(t, r.src, fmt.Sprintf("DELETE FROM orders WHERE id = %d", step.id))
		r.captured(t)
		if st := refresh(req); st.State != "succeeded" {
			t.Fatalf("refresh with the option %v: %+v", step.keep, st)
		}
	}
	if got, want := keptIDs(r.local), "1:seed 2:changed 3:again 4:seed 5:seed 6:seed 7:seed 8:seed 9:seed 10:seed 11:seed"; got != want {
		t.Fatalf("kept rows after a refresh with the option off: %q, want %q", got, want)
	}

	// Rows erased by request leave both sides and do not come back from the
	// history, which is read again after the record starts over.
	erase := console.EraseDeletedRowsRequest{ServerID: req.ServerID, ServerName: "shop", BaselineDir: r.local, BaselineS3: s3root,
		Schema: r.srcName, Table: "orders", Match: map[string]string{"val": "changed"}, DryRun: true}
	if n, err := r.sup.EraseDeletedRows(ctx, erase); err != nil || n != 1 {
		t.Fatalf("count the rows to erase: %d, %v", n, err)
	}
	erase.DryRun = false
	if n, err := r.sup.EraseDeletedRows(ctx, erase); err != nil || n != 1 {
		t.Fatalf("erase by value: %d, %v", n, err)
	}
	erase.Match, erase.Keys = nil, []string{"11"}
	if n, err := r.sup.EraseDeletedRows(ctx, erase); err != nil || n != 1 {
		t.Fatalf("erase by key: %d, %v", n, err)
	}
	const left = "1:seed 3:again 4:seed 5:seed 6:seed 7:seed 8:seed 9:seed 10:seed"
	if got := keptIDs(r.local); got != left {
		t.Fatalf("kept rows after the erase: %q, want %q", got, left)
	}
	local, err = os.ReadDir(baseline.KeptTableDir(r.local, r.srcName, "orders"))
	if err != nil {
		t.Fatal(err)
	}
	localNames = nil
	for _, e := range local {
		localNames = append(localNames, "orders/"+e.Name())
	}
	if got := strings.Join(keptKeys(), " "); got != strings.Join(localNames, " ") || !strings.Contains(got, baseline.KeptErasedFileName) {
		t.Fatalf("after the erase the bucket holds %q, the folder %q", got, strings.Join(localNames, " "))
	}
	cov, err := baseline.ReadKeptCoverage(r.local)
	if err != nil {
		t.Fatal(err)
	}
	cov.From = cov.Through
	if err := baseline.WriteKeptCoverage(r.local, cov); err != nil {
		t.Fatal(err)
	}
	testutil.MustExec(t, r.src, "DELETE FROM orders WHERE id = 12")
	r.captured(t)
	if st := refresh(req); st.State != "succeeded" {
		t.Fatalf("refresh after the erase: %+v", st)
	}
	if again, err := baseline.ReadKeptCoverage(r.local); err != nil || !again.From.Before(cov.From) {
		t.Fatalf("the history was not read again: %+v, %v", again, err)
	}
	if got := keptIDs(r.local); got != left+" 12:seed" {
		t.Fatalf("kept rows after the history was read again: %q, want %q", got, left+" 12:seed")
	}
}
