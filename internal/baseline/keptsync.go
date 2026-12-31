package baseline

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/dbtrail/dbtrail/internal/storage"
)

// The kept rows (kept.go) of a snapshots root that has an S3 destination
// live in both places: the local folder is where a refresh writes them, the
// bucket is where they survive the machine and where readers of the bucket
// find them (#3935). SyncKeptRows makes the two hold the same files.
//
// A kept-rows file never changes once it has its name (a file written again
// without some keys gets a new name, CommitKeptRows), so the two sides are
// compared by name alone:
//
//   - a file only the folder has is uploaded;
//   - a file only the bucket has is downloaded, so that a new volume gets
//     the rows an earlier one kept;
//   - a file another one stands for (CurrentKeptFiles: it was written again
//     without some keys, or joined with its neighbours), and a file named in
//     the table's KeptRemovedFileName, is removed on both sides, and nowhere
//     else is a file ever deleted. The list is merged with the bucket's, so
//     a machine that comes back with an old folder does not send again what
//     another one replaced. Files are sent before the ones they replace are
//     removed: a machine lost halfway leaves the bucket with a row twice in
//     two files whose names say which counts, never without it.
//
// Nothing here can make the bucket lose a row because a folder was empty.
//
// The record of what the kept rows cover (KeptCoverage) follows: the side
// whose record reaches further is copied to the other.

// KeptRemovedFileName lists, one per line, the kept-rows files of a table
// that went away with nothing in their place: every key of theirs was
// deleted again later.
const KeptRemovedFileName = "_removed"

// KeptSyncResult counts what one SyncKeptRows did.
type KeptSyncResult struct {
	Uploaded, Downloaded, Removed int
}

type keptSyncOps struct {
	list     func(ctx context.Context, prefix string) ([]string, error)
	upload   func(ctx context.Context, path, key string) error
	download func(ctx context.Context, key, path string) error
	remove   func(ctx context.Context, key string) error
	get      func(ctx context.Context, key string) ([]byte, bool, error)
	put      func(ctx context.Context, key string, body []byte) error
}

// SyncKeptRows makes the kept rows under localRoot and under s3URL (the
// snapshots root in the bucket) hold the same files. See the file comment.
func SyncKeptRows(ctx context.Context, localRoot, s3URL, region string) (KeptSyncResult, error) {
	bucket, prefix, err := storage.ParseS3URL(s3URL)
	if err != nil {
		return KeptSyncResult{}, fmt.Errorf("kept rows: %w", err)
	}
	client, err := storage.NewS3ClientForBucket(ctx, bucket, region)
	if err != nil {
		return KeptSyncResult{}, fmt.Errorf("kept rows: %w", err)
	}
	return syncKeptRowsWith(ctx, localRoot, prefix, newKeptSyncOps(client, bucket))
}

func newKeptSyncOps(client *s3.Client, bucket string) keptSyncOps {
	return keptSyncOps{
		list: func(ctx context.Context, prefix string) ([]string, error) {
			var keys []string
			p := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String(prefix)})
			for p.HasMorePages() {
				page, err := p.NextPage(ctx)
				if err != nil {
					return nil, err
				}
				for _, o := range page.Contents {
					keys = append(keys, aws.ToString(o.Key))
				}
			}
			return keys, nil
		},
		upload: func(ctx context.Context, path, key string) error {
			return storage.UploadFile(ctx, client, path, bucket, key)
		},
		download: func(ctx context.Context, key, path string) error {
			out, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			if err != nil {
				return err
			}
			defer out.Body.Close()
			tmp := path + ".part"
			f, err := os.Create(tmp)
			if err != nil {
				return err
			}
			if _, err := io.Copy(f, out.Body); err != nil {
				f.Close()
				_ = os.Remove(tmp)
				return err
			}
			if err := f.Close(); err != nil {
				_ = os.Remove(tmp)
				return err
			}
			return os.Rename(tmp, path)
		},
		remove: func(ctx context.Context, key string) error { return storage.DeleteObject(ctx, client, bucket, key) },
		get: func(ctx context.Context, key string) ([]byte, bool, error) {
			return storage.GetSmallObject(ctx, client, bucket, key, 16<<20)
		},
		put: func(ctx context.Context, key string, body []byte) error {
			return storage.PutSmallObject(ctx, client, bucket, key, body)
		},
	}
}

// keptTableFiles is one table's files on one side, by name.
type keptTableFiles struct {
	kept map[string]bool
	pk   bool
}

func keptRemotePrefix(prefix string) string {
	return path.Join(prefix, KeptDirName) + "/"
}

// localKeptTables lists the kept-rows files under root by "<schema>/<table>".
func localKeptTables(root string) (map[string]*keptTableFiles, error) {
	out := map[string]*keptTableFiles{}
	schemas, err := os.ReadDir(KeptRoot(root))
	if errors.Is(err, fs.ErrNotExist) {
		return out, nil
	}
	if err != nil {
		return nil, err
	}
	for _, s := range schemas {
		if !s.IsDir() || s.Name() == KeptStagingDirName || s.Name() == KeptFillingDirName {
			continue
		}
		tables, err := os.ReadDir(filepath.Join(KeptRoot(root), s.Name()))
		if err != nil {
			return nil, err
		}
		for _, t := range tables {
			if !t.IsDir() {
				continue
			}
			files, err := os.ReadDir(filepath.Join(KeptRoot(root), s.Name(), t.Name()))
			if err != nil {
				return nil, err
			}
			tf := &keptTableFiles{kept: map[string]bool{}}
			for _, f := range files {
				switch {
				case f.IsDir():
				case f.Name() == KeptPKFileName:
					tf.pk = true
				case strings.HasSuffix(f.Name(), KeptFileSuffix):
					tf.kept[f.Name()] = true
				}
			}
			out[s.Name()+"/"+t.Name()] = tf
		}
	}
	return out, nil
}

func readKeptRemoved(body []byte) map[string]bool {
	out := map[string]bool{}
	for _, line := range strings.Split(string(body), "\n") {
		if line = strings.TrimSpace(line); line != "" {
			out[line] = true
		}
	}
	return out
}

// ReadKeptRemoved reads a table folder's list of replaced files; a missing
// list is an empty one.
func ReadKeptRemoved(tableDir string) (map[string]bool, error) {
	body, err := os.ReadFile(filepath.Join(tableDir, KeptRemovedFileName))
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		return nil, err
	}
	return readKeptRemoved(body), nil
}

// WriteKeptRemoved writes the list whole, through a rename.
func WriteKeptRemoved(tableDir string, names map[string]bool) error {
	sorted := make([]string, 0, len(names))
	for n := range names {
		sorted = append(sorted, n)
	}
	sort.Strings(sorted)
	tmp := filepath.Join(tableDir, KeptRemovedFileName+".tmp")
	if err := os.WriteFile(tmp, []byte(strings.Join(sorted, "\n")+"\n"), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, filepath.Join(tableDir, KeptRemovedFileName))
}

func syncKeptRowsWith(ctx context.Context, localRoot, prefix string, ops keptSyncOps) (KeptSyncResult, error) {
	var res KeptSyncResult
	remotePrefix := keptRemotePrefix(prefix)
	keys, err := ops.list(ctx, remotePrefix)
	if err != nil {
		return res, fmt.Errorf("kept rows: list the bucket: %w", err)
	}
	remote := map[string]*keptTableFiles{}
	remoteRemoved, remoteErased := map[string]bool{}, map[string]bool{}
	remoteCoverage := false
	for _, k := range keys {
		if k == remotePrefix+KeptCoverageFileName {
			remoteCoverage = true
			continue
		}
		parts := strings.Split(strings.TrimPrefix(k, remotePrefix), "/")
		if len(parts) != 3 {
			continue
		}
		table := parts[0] + "/" + parts[1]
		tf := remote[table]
		if tf == nil {
			tf = &keptTableFiles{kept: map[string]bool{}}
			remote[table] = tf
		}
		switch {
		case parts[2] == KeptPKFileName:
			tf.pk = true
		case parts[2] == KeptRemovedFileName:
			remoteRemoved[table] = true
		case parts[2] == KeptErasedFileName:
			remoteErased[table] = true
		case strings.HasSuffix(parts[2], KeptFileSuffix):
			tf.kept[parts[2]] = true
		}
	}
	local, err := localKeptTables(localRoot)
	if err != nil {
		return res, fmt.Errorf("kept rows: list %s: %w", KeptRoot(localRoot), err)
	}
	tables := map[string]bool{}
	for t := range remote {
		tables[t] = true
	}
	for t := range local {
		tables[t] = true
	}
	names := make([]string, 0, len(tables))
	for t := range tables {
		names = append(names, t)
	}
	sort.Strings(names)
	for _, table := range names {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		l, r := local[table], remote[table]
		if l == nil {
			l = &keptTableFiles{kept: map[string]bool{}}
		}
		if r == nil {
			r = &keptTableFiles{kept: map[string]bool{}}
		}
		dir := filepath.Join(KeptRoot(localRoot), filepath.FromSlash(table))
		key := func(name string) string { return remotePrefix + table + "/" + name }

		if err := syncKeptErased(ctx, dir, key(KeptErasedFileName), remoteErased[table], ops); err != nil {
			return res, fmt.Errorf("kept rows of %s: the list of erased rows: %w", table, err)
		}
		// The files that went away: both sides' lists together, and every
		// file that another one, on either side or in the lists, stands for.
		removed, err := ReadKeptRemoved(dir)
		if err != nil {
			return res, fmt.Errorf("kept rows of %s: %w", table, err)
		}
		hadLocal := strings.Join(sortedKeptNames(removed), "\n")
		hadRemote := ""
		if remoteRemoved[table] {
			body, _, err := ops.get(ctx, key(KeptRemovedFileName))
			if err != nil {
				return res, fmt.Errorf("kept rows of %s: read the bucket's list of removed files: %w", table, err)
			}
			theirs := readKeptRemoved(body)
			hadRemote = strings.Join(sortedKeptNames(theirs), "\n")
			for n := range theirs {
				removed[n] = true
			}
		}
		all := map[string]bool{}
		for _, m := range []map[string]bool{l.kept, r.kept, removed} {
			for n := range m {
				all[n] = true
			}
		}
		_, replaced := CurrentKeptFiles(sortedKeptNames(all))
		gone := map[string]bool{}
		for _, n := range replaced {
			gone[n] = true
			// Its name is covered from now on, so the list does not grow
			// with the table's age.
			delete(removed, n)
		}
		for n := range removed {
			gone[n] = true
		}
		list := strings.Join(sortedKeptNames(removed), "\n")
		if list != hadLocal {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return res, err
			}
			if err := WriteKeptRemoved(dir, removed); err != nil {
				return res, fmt.Errorf("kept rows of %s: %w", table, err)
			}
		}

		for _, name := range sortedKeptNames(r.kept) {
			if l.kept[name] || gone[name] {
				continue
			}
			if err := os.MkdirAll(dir, 0o755); err != nil {
				return res, err
			}
			if err := ops.download(ctx, key(name), filepath.Join(dir, name)); err != nil {
				return res, fmt.Errorf("kept rows of %s: download %s: %w", table, name, err)
			}
			res.Downloaded++
		}
		if r.pk && !l.pk {
			if err := ops.download(ctx, key(KeptPKFileName), filepath.Join(dir, KeptPKFileName)); err != nil {
				return res, fmt.Errorf("kept rows of %s: download the key columns: %w", table, err)
			}
		}
		sent := 0
		for _, name := range sortedKeptNames(l.kept) {
			if r.kept[name] || gone[name] {
				continue
			}
			if err := ops.upload(ctx, filepath.Join(dir, name), key(name)); err != nil {
				return res, fmt.Errorf("kept rows of %s: upload %s: %w", table, name, err)
			}
			sent++
		}
		res.Uploaded += sent
		// The key columns after the rows: a reader that finds them finds rows.
		if l.pk && (!r.pk || sent > 0) {
			if err := ops.upload(ctx, filepath.Join(dir, KeptPKFileName), key(KeptPKFileName)); err != nil {
				return res, fmt.Errorf("kept rows of %s: upload the key columns: %w", table, err)
			}
		}
		if list != hadRemote {
			if err := ops.put(ctx, key(KeptRemovedFileName), []byte(list+"\n")); err != nil {
				return res, fmt.Errorf("kept rows of %s: write the bucket's list of removed files: %w", table, err)
			}
		}
		for _, name := range sortedKeptNames(gone) {
			if l.kept[name] {
				if err := os.Remove(filepath.Join(dir, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
					return res, fmt.Errorf("kept rows of %s: %w", table, err)
				}
				res.Removed++
			}
			if r.kept[name] {
				if err := ops.remove(ctx, key(name)); err != nil {
					return res, fmt.Errorf("kept rows of %s: remove %s from the bucket: %w", table, name, err)
				}
				res.Removed++
			}
		}
	}
	if err := syncKeptCoverage(ctx, localRoot, remotePrefix, remoteCoverage, ops); err != nil {
		return res, fmt.Errorf("kept rows: what they cover: %w", err)
	}
	return res, nil
}

// syncKeptErased gives both sides both lists of erased keys, before any file
// moves: whoever writes the next file has to know them.
func syncKeptErased(ctx context.Context, dir, key string, remoteHas bool, ops keptSyncOps) error {
	all, err := ReadKeptErased(dir)
	if err != nil {
		return err
	}
	local, remote := string(all.encode()), ""
	if remoteHas {
		body, found, err := ops.get(ctx, key)
		if err != nil {
			return err
		}
		if found {
			theirs, err := parseKeptErased(body)
			if err != nil {
				return err
			}
			remote = string(theirs.encode())
			for h, at := range theirs {
				all.Add(h, at)
			}
		}
	}
	both := all.encode()
	if string(both) != local {
		if err := WriteKeptErased(dir, all); err != nil {
			return err
		}
	}
	if string(both) != remote {
		return ops.put(ctx, key, both)
	}
	return nil
}

// syncKeptCoverage is last: a record that says a window was kept arrives
// after its rows.
func syncKeptCoverage(ctx context.Context, localRoot, remotePrefix string, remoteHas bool, ops keptSyncOps) error {
	local, err := ReadKeptCoverage(localRoot)
	if err != nil {
		return err
	}
	var remote KeptCoverage
	if remoteHas {
		body, found, err := ops.get(ctx, remotePrefix+KeptCoverageFileName)
		if err != nil {
			return err
		}
		if found {
			if remote, err = parseKeptCoverage(body); err != nil {
				return err
			}
		}
	}
	switch {
	case local == remote:
		return nil
	case local.Through.Before(remote.Through):
		return WriteKeptCoverage(localRoot, remote)
	default:
		return ops.put(ctx, remotePrefix+KeptCoverageFileName, local.encode())
	}
}

func sortedKeptNames(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for n := range m {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

// KeptTables lists the tables that have kept rows under root, a local folder
// or an s3:// URL, with their primary key columns, by "<schema>/<table>". A
// table with rows and no key columns file is left out.
func KeptTables(ctx context.Context, root, region string) (map[string][]string, error) {
	out := map[string][]string{}
	parsePK := func(body []byte) []string {
		var pk []string
		for _, line := range strings.Split(string(body), "\n") {
			if line = strings.TrimSpace(line); line != "" {
				pk = append(pk, line)
			}
		}
		return pk
	}
	if !strings.HasPrefix(root, "s3://") {
		local, err := localKeptTables(root)
		if err != nil {
			return nil, err
		}
		for table, tf := range local {
			if len(tf.kept) == 0 || !tf.pk {
				continue
			}
			body, err := os.ReadFile(filepath.Join(KeptRoot(root), filepath.FromSlash(table), KeptPKFileName))
			if err != nil {
				return nil, err
			}
			if pk := parsePK(body); len(pk) > 0 {
				out[table] = pk
			}
		}
		return out, nil
	}
	bucket, prefix, err := storage.ParseS3URL(root)
	if err != nil {
		return nil, err
	}
	client, err := storage.NewS3ClientForBucket(ctx, bucket, region)
	if err != nil {
		return nil, err
	}
	ops := newKeptSyncOps(client, bucket)
	remotePrefix := keptRemotePrefix(prefix)
	keys, err := ops.list(ctx, remotePrefix)
	if err != nil {
		return nil, err
	}
	has := map[string]bool{}
	var pks []string
	for _, k := range keys {
		parts := strings.Split(strings.TrimPrefix(k, remotePrefix), "/")
		if len(parts) != 3 {
			continue
		}
		table := parts[0] + "/" + parts[1]
		if strings.HasSuffix(parts[2], KeptFileSuffix) {
			has[table] = true
		}
		if parts[2] == KeptPKFileName {
			pks = append(pks, table)
		}
	}
	for _, table := range pks {
		if !has[table] {
			continue
		}
		body, found, err := ops.get(ctx, remotePrefix+table+"/"+KeptPKFileName)
		if err != nil {
			return nil, err
		}
		if pk := parsePK(body); found && len(pk) > 0 {
			out[table] = pk
		}
	}
	return out, nil
}
