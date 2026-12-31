package baseline

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"
)

// fakeKeptBucket3935 is a bucket as a map, behind the sync's operations.
type fakeKeptBucket3935 struct {
	objects map[string][]byte
	failGet bool
}

func (b *fakeKeptBucket3935) ops() keptSyncOps {
	return keptSyncOps{
		list: func(_ context.Context, prefix string) ([]string, error) {
			var keys []string
			for k := range b.objects {
				if strings.HasPrefix(k, prefix) {
					keys = append(keys, k)
				}
			}
			sort.Strings(keys)
			return keys, nil
		},
		upload: func(_ context.Context, path, key string) error {
			body, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			b.objects[key] = body
			return nil
		},
		download: func(_ context.Context, key, path string) error {
			body, ok := b.objects[key]
			if !ok {
				return errors.New("no such key " + key)
			}
			return os.WriteFile(path, body, 0o644)
		},
		remove: func(_ context.Context, key string) error { delete(b.objects, key); return nil },
		get: func(_ context.Context, key string) ([]byte, bool, error) {
			if b.failGet {
				return nil, false, errors.New("bucket unreachable")
			}
			body, ok := b.objects[key]
			return body, ok, nil
		},
		put: func(_ context.Context, key string, body []byte) error { b.objects[key] = body; return nil },
	}
}

func (b *fakeKeptBucket3935) keys() string {
	var keys []string
	for k := range b.objects {
		keys = append(keys, strings.TrimPrefix(k, "base/_kept/shop/orders/"))
	}
	sort.Strings(keys)
	return strings.Join(keys, " ")
}

func writeKept3935(t *testing.T, root, name, body string) {
	t.Helper()
	dir := KeptTableDir(root, "shop", "orders")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
		t.Fatal(err)
	}
}

func localKept3935(t *testing.T, root string) string {
	t.Helper()
	entries, _ := os.ReadDir(KeptTableDir(root, "shop", "orders"))
	var names []string
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return strings.Join(names, " ")
}

func sync3935(t *testing.T, root string, b *fakeKeptBucket3935) KeptSyncResult {
	t.Helper()
	res, err := syncKeptRowsWith(context.Background(), root, "base", b.ops())
	if err != nil {
		t.Fatalf("sync: %v", err)
	}
	return res
}

// What a folder has and the bucket lacks is uploaded, once.
func TestSyncKeptRows_uploadsWhatTheBucketLacks_3935(t *testing.T) {
	root := t.TempDir()
	b := &fakeKeptBucket3935{objects: map[string][]byte{}}
	writeKept3935(t, root, "A.kept", "a")
	writeKept3935(t, root, KeptPKFileName, "id\n")
	// A run's staging is not the bucket's business.
	if err := os.MkdirAll(KeptStagingDir(root, "S"), 0o755); err != nil {
		t.Fatal(err)
	}
	if res := sync3935(t, root, b); res.Uploaded != 1 {
		t.Fatalf("first sync: %+v", res)
	}
	if got := b.keys(); got != "A.kept _pk" {
		t.Fatalf("bucket holds %q", got)
	}
	if res := sync3935(t, root, b); res != (KeptSyncResult{}) {
		t.Fatalf("second sync did something: %+v", res)
	}
}

// A new volume gets what an earlier one kept, and an empty folder never
// makes the bucket lose a file.
func TestSyncKeptRows_anEmptyFolderIsFilledNotObeyed_3935(t *testing.T) {
	root := t.TempDir()
	b := &fakeKeptBucket3935{objects: map[string][]byte{
		"base/_kept/shop/orders/A.kept":                 []byte("a"),
		"base/_kept/shop/orders/B.kept":                 []byte("b"),
		"base/_kept/shop/orders/_pk":                    []byte("id\n"),
		"base/2026-01-01T00-00-00Z/shop/orders.parquet": []byte("not ours"),
	}}
	if res := sync3935(t, root, b); res.Downloaded != 2 || res.Removed != 0 || res.Uploaded != 0 {
		t.Fatalf("sync: %+v", res)
	}
	if got := localKept3935(t, root); got != "A.kept B.kept _pk" {
		t.Fatalf("folder holds %q", got)
	}
	if len(b.objects) != 4 {
		t.Fatalf("the bucket changed: %v", b.keys())
	}
}

// A file that was written again under a new name: the old name goes away on
// both sides, because the new file's name says which one it stands for.
func TestSyncKeptRows_aReplacedFileIsRemovedOnBothSides_3935(t *testing.T) {
	root := t.TempDir()
	b := &fakeKeptBucket3935{objects: map[string][]byte{}}
	writeKept3935(t, root, "A.kept", "a")
	writeKept3935(t, root, KeptPKFileName, "id\n")
	sync3935(t, root, b)

	// The next run wrote A again without some keys.
	dir := KeptTableDir(root, "shop", "orders")
	again := KeptRewrittenName("A.kept", "B")
	if again != "A~B.kept" || KeptRewrittenName(again, "C") != "A~C.kept" {
		t.Fatalf("names: %s, %s", again, KeptRewrittenName(again, "C"))
	}
	writeKept3935(t, root, again, "a-less")
	writeKept3935(t, root, "B.kept", "b")
	if err := os.Remove(filepath.Join(dir, "A.kept")); err != nil {
		t.Fatal(err)
	}
	if res := sync3935(t, root, b); res.Uploaded != 2 || res.Removed != 1 || res.Downloaded != 0 {
		t.Fatalf("sync: %+v", res)
	}
	if got := b.keys(); got != "A~B.kept B.kept _pk" {
		t.Fatalf("bucket holds %q", got)
	}

	// Another machine comes back with the folder it had before: it still has
	// A.kept, and must neither send it again nor keep it.
	old := t.TempDir()
	writeKept3935(t, old, "A.kept", "a")
	writeKept3935(t, old, KeptPKFileName, "id\n")
	if res := sync3935(t, old, b); res.Uploaded != 0 || res.Removed != 1 || res.Downloaded != 2 {
		t.Fatalf("sync of the old folder: %+v", res)
	}
	if got := localKept3935(t, old); got != "A~B.kept B.kept _pk" {
		t.Fatalf("old folder holds %q", got)
	}
	if got := b.keys(); got != "A~B.kept B.kept _pk" {
		t.Fatalf("bucket holds %q after the old folder's sync", got)
	}
}

// A list of replaced files that cannot be read stops the table's sync
// before anything is sent: sending first could bring a replaced file back.
func TestSyncKeptRows_anUnreadableListStopsBeforeSending_3935(t *testing.T) {
	root := t.TempDir()
	b := &fakeKeptBucket3935{objects: map[string][]byte{"base/_kept/shop/orders/_removed": []byte("A.kept\n")}, failGet: true}
	writeKept3935(t, root, "A.kept", "a")
	if _, err := syncKeptRowsWith(context.Background(), root, "base", b.ops()); err == nil {
		t.Fatal("sync succeeded with the bucket's list unreadable")
	}
	if len(b.objects) != 1 {
		t.Fatalf("something was sent: %v", b.keys())
	}
}

func TestKeptTables_local_3935(t *testing.T) {
	root := t.TempDir()
	writeKept3935(t, root, "A.kept", "a")
	writeKept3935(t, root, KeptPKFileName, "tenant\nid\n")
	// A table with its key columns and no rows is not listed.
	if err := os.MkdirAll(KeptTableDir(root, "shop", "empty"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(KeptTableDir(root, "shop", "empty"), KeptPKFileName), []byte("id\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := KeptTables(context.Background(), root, "")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || strings.Join(got["shop/orders"], ",") != "tenant,id" {
		t.Fatalf("KeptTables = %v", got)
	}
	if g := KeptGlob("s3://b/base/", "shop", "orders"); g != "s3://b/base/_kept/shop/orders/*.kept" {
		t.Fatalf("S3 glob = %s", g)
	}
}

// A joined file replaces its parts on both sides, a file that went away with
// nothing in its place goes by the list, and the list is emptied of names a
// joined file covers.
func TestSyncKeptRows_joinedAndRemovedFiles_3935(t *testing.T) {
	root := t.TempDir()
	b := &fakeKeptBucket3935{objects: map[string][]byte{}}
	for _, n := range []string{"A.kept", "B.kept", "C.kept"} {
		writeKept3935(t, root, n, n)
	}
	writeKept3935(t, root, KeptPKFileName, "id\n")
	sync3935(t, root, b)
	old := t.TempDir()
	sync3935(t, old, b)

	dir := KeptTableDir(root, "shop", "orders")
	if err := WriteKeptRemoved(dir, map[string]bool{"B.kept": true}); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, "B.kept")); err != nil {
		t.Fatal(err)
	}
	sync3935(t, root, b)
	if got := b.keys(); got != "A.kept C.kept _pk _removed" {
		t.Fatalf("bucket holds %q", got)
	}

	writeKept3935(t, root, KeptJoinedName("A.kept", "C.kept"), "abc")
	for _, n := range []string{"A.kept", "C.kept"} {
		if err := os.Remove(filepath.Join(dir, n)); err != nil {
			t.Fatal(err)
		}
	}
	sync3935(t, root, b)
	if got := b.keys(); got != "A_C.kept _pk _removed" {
		t.Fatalf("bucket holds %q", got)
	}
	if removed, _ := ReadKeptRemoved(dir); len(removed) != 0 {
		t.Fatalf("the list still names %v, which the joined file covers", removed)
	}
	// The machine that comes back with all three.
	sync3935(t, old, b)
	if got := localKept3935(t, old); got != "A_C.kept _pk" {
		t.Fatalf("old folder holds %q", got)
	}
	if got := b.keys(); got != "A_C.kept _pk _removed" {
		t.Fatalf("bucket holds %q after the old folder's sync", got)
	}
}

func TestCurrentKeptFiles_3935(t *testing.T) {
	cur, old := CurrentKeptFiles([]string{"A.kept", "B.kept", "A_B.kept", "A_B~D.kept", "C.kept", "C~D.kept", "C~E.kept", "F.kept"})
	if fmt.Sprint(cur) != "[A_B~D.kept C~E.kept F.kept]" || len(old) != 5 {
		t.Fatalf("current %v, replaced %v", cur, old)
	}
	if n := KeptRewrittenName("A_B.kept", "D"); n != "A_B~D.kept" {
		t.Fatal(n)
	}
	if n := KeptJoinedName("A_B~D.kept", "C~E.kept"); n != "A_C.kept" {
		t.Fatal(n)
	}
}

// The side whose record reaches further is copied to the other.
func TestSyncKeptRows_coverage_3935(t *testing.T) {
	at := func(h int) time.Time { return time.Date(2026, 1, 1, h, 0, 0, 0, time.UTC) }
	b := &fakeKeptBucket3935{objects: map[string][]byte{}}
	root, old := t.TempDir(), t.TempDir()
	if err := WriteKeptCoverage(root, KeptCoverage{From: at(1), Through: at(5), Mark: `{"id":7,"binlog_file":"binlog.000003","end_pos":99}`}); err != nil {
		t.Fatal(err)
	}
	if err := WriteKeptCoverage(old, KeptCoverage{From: at(2), Through: at(3)}); err != nil {
		t.Fatal(err)
	}
	sync3935(t, root, b)
	sync3935(t, old, b)
	c, err := ReadKeptCoverage(old)
	if err != nil || !c.From.Equal(at(1)) || !c.Through.Equal(at(5)) {
		t.Fatalf("old folder's record: %+v, %v", c, err)
	}
	if c, err := ReadKeptCoverage(t.TempDir()); err != nil || !c.Through.IsZero() {
		t.Fatalf("a root with no record: %+v, %v", c, err)
	}
}

// Both sides get both lists of erased keys, the later erase of each, and a
// list that cannot be read stops the sync: without it an erased row could
// come back.
func TestSyncKeptRows_erasedKeys_3935(t *testing.T) {
	root := t.TempDir()
	b := &fakeKeptBucket3935{objects: map[string][]byte{}}
	writeKept3935(t, root, "A.kept", "a")
	sync3935(t, root, b)
	if strings.Contains(b.keys()+localKept3935(t, root), KeptErasedFileName) {
		t.Fatalf("a list with nothing erased: %s / %s", b.keys(), localKept3935(t, root))
	}
	one, two := KeptErasedHash("1"), KeptErasedHash("2")
	at := func(sec int64) time.Time { return time.Unix(sec, 0) }
	dir := KeptTableDir(root, "shop", "orders")
	if err := WriteKeptErased(dir, KeptErased{one: at(10)}); err != nil {
		t.Fatal(err)
	}
	b.objects["base/_kept/shop/orders/"+KeptErasedFileName] = KeptErased{one: at(20), two: at(5)}.encode()
	sync3935(t, root, b)
	want := string(KeptErased{one: at(20), two: at(5)}.encode())
	local, err := ReadKeptErased(dir)
	if err != nil || string(local.encode()) != want || string(b.objects["base/_kept/shop/orders/"+KeptErasedFileName]) != want {
		t.Fatalf("lists after the sync: %v (%v) and %q, want %q", local, err, b.objects["base/_kept/shop/orders/"+KeptErasedFileName], want)
	}
	b.objects["base/_kept/shop/orders/"+KeptErasedFileName] = []byte("what\n")
	if _, err := syncKeptRowsWith(context.Background(), root, "base", b.ops()); err == nil {
		t.Fatal("a list that cannot be read was taken as empty")
	}
}
