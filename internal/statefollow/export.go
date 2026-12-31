// Package statefollow lets a second machine keep its own copy of what a MySQL
// router reads from the capture process's state folder (#3888): the small
// saved files (the server list, the port's settings and certificate) and each
// server's snapshots.
//
// Why: a router reads those from local disk, and on Kubernetes that disk is a
// volume one node mounts. Every router then runs on the capture pod's node,
// and losing that node closes the port. With this package a router on another
// node reads a folder of its own, which a follower beside it keeps current.
//
// Two halves:
//
//   - Export is served by the capture process. It lists and serves, read-only
//     and behind a token, the files named to it and each server's snapshot
//     folder. It serves nothing else: a name it was not given is refused, and
//     a snapshot path is opened below that server's folder only (os.Root), so
//     no request walks out of it.
//   - Follower runs beside a router. Each round it brings the small files that
//     changed and runs internal/copymirror for each server against the export
//     in place of a bucket. The mirror is what already keeps a local copy of
//     an S3 snapshot root: it brings the newest complete snapshot, links the
//     files the previous one already holds, and checks each file against the
//     snapshot's manifest.
//
// The saved files hold passwords (the server list carries each server's
// DSNs), so the export is meant to be served over TLS: the caller decides,
// see consoleapp.
package statefollow

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// Server is one server whose snapshots the export serves.
type Server struct {
	// ID is the server's id in the registry.
	ID string `json:"id"`
	// Name is its display name, for messages.
	Name string `json:"name"`
	// Dir is its snapshot folder on the exporting machine, an absolute
	// path. A follower keeps its copy at the same path, because the server
	// list it also brings names that path.
	Dir string `json:"dir"`
}

// File is one small saved file, as the state listing reports it.
type File struct {
	// Name is the logical name the exporter gave it, never a path.
	Name string `json:"name"`
	Size int64  `json:"size"`
	// SHA256 is the hex digest of its bytes.
	SHA256 string `json:"sha256"`
}

// State is the answer of /v1/state.
type State struct {
	Files   []File   `json:"files"`
	Servers []Server `json:"servers"`
}

// Object is one file of a snapshot folder, as /v1/copy/list reports it.
type Object struct {
	Key      string    `json:"key"`
	Size     int64     `json:"size"`
	Modified time.Time `json:"modified"`
}

// maxStateFile bounds a small file the export reads whole to hash and serve.
// The server list of a large installation is tens of kilobytes.
const maxStateFile = 16 << 20

// Export serves a state folder to followers.
type Export struct {
	// Token is the bearer token every request must carry. An Export with
	// an empty token answers 403 to everything.
	Token string
	// Files maps a logical name to the path of a small file, read at each
	// request. A file that does not exist is left out of the listing.
	Files func() map[string]string
	// Servers lists the servers whose snapshot folders are served, read at
	// each request.
	Servers func() []Server
	// Dir, when set, names a folder whose own regular files are all
	// served too, each under the name StateFilePrefix + its file name: for
	// a second capture process that waits to take this one's place, which
	// needs every saved file, not only what a router reads. Not its
	// folders, nor a file whose name starts with a dot (a lock, a file
	// half written), nor one larger than a saved file can be.
	Dir func() string
}

// StateFilePrefix starts the logical name of a file served from Export.Dir.
const StateFilePrefix = "state/"

// stateFileName reports whether base can be the name of a file of
// Export.Dir: a plain file name, not hidden.
func stateFileName(base string) bool {
	return base != "" && !strings.HasPrefix(base, ".") && !strings.ContainsAny(base, `/\`) && base == path.Base(base)
}

// Handler is the export's HTTP surface: GET /v1/state, /v1/file,
// /v1/copy/dirs, /v1/copy/list and /v1/copy/get.
func (e *Export) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/state", e.guard(e.state))
	mux.HandleFunc("GET /v1/file", e.guard(e.file))
	mux.HandleFunc("GET /v1/copy/dirs", e.guard(e.copyDirs))
	mux.HandleFunc("GET /v1/copy/list", e.guard(e.copyList))
	mux.HandleFunc("GET /v1/copy/get", e.guard(e.copyGet))
	return mux
}

func (e *Export) guard(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		got, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if e.Token == "" || !ok || subtle.ConstantTimeCompare([]byte(got), []byte(e.Token)) != 1 {
			http.Error(w, "forbidden", http.StatusForbidden)
			return
		}
		next(w, r)
	}
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func (e *Export) files() map[string]string {
	var out map[string]string
	if e.Files != nil {
		out = e.Files()
	}
	if e.Dir == nil {
		return out
	}
	dir := e.Dir()
	if dir == "" {
		return out
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return out
	}
	all := make(map[string]string, len(out)+len(entries))
	for k, v := range out {
		all[k] = v
	}
	for _, d := range entries {
		if !d.Type().IsRegular() || !stateFileName(d.Name()) {
			continue
		}
		if info, err := d.Info(); err != nil || info.Size() > maxStateFile {
			continue
		}
		all[StateFilePrefix+d.Name()] = filepath.Join(dir, d.Name())
	}
	return all
}

func (e *Export) servers() []Server {
	if e.Servers == nil {
		return nil
	}
	return e.Servers()
}

// readSmall reads a small file whole. ok is false when it does not exist.
func readSmall(p string) (b []byte, ok bool, err error) {
	f, err := os.Open(p)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	b, err = io.ReadAll(io.LimitReader(f, maxStateFile+1))
	if err != nil {
		return nil, false, err
	}
	if len(b) > maxStateFile {
		return nil, false, errors.New("larger than a saved file can be")
	}
	return b, true, nil
}

func (e *Export) state(w http.ResponseWriter, _ *http.Request) {
	st := State{Files: []File{}, Servers: []Server{}}
	for name, p := range e.files() {
		b, ok, err := readSmall(p)
		if err != nil {
			// Named, not skipped: a follower that saw the file missing
			// would keep an old one without a word.
			http.Error(w, "read "+name+": "+err.Error(), http.StatusInternalServerError)
			return
		}
		if !ok {
			continue
		}
		sum := sha256.Sum256(b)
		st.Files = append(st.Files, File{Name: name, Size: int64(len(b)), SHA256: hex.EncodeToString(sum[:])})
	}
	sort.Slice(st.Files, func(i, j int) bool { return st.Files[i].Name < st.Files[j].Name })
	st.Servers = append(st.Servers, e.servers()...)
	writeJSON(w, st)
}

func (e *Export) file(w http.ResponseWriter, r *http.Request) {
	p, known := e.files()[r.URL.Query().Get("name")]
	if !known {
		http.Error(w, "no such file", http.StatusNotFound)
		return
	}
	b, ok, err := readSmall(p)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if !ok {
		http.Error(w, "no such file", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	_, _ = w.Write(b)
}

// root opens the snapshot folder of the server a request names.
func (e *Export) root(w http.ResponseWriter, r *http.Request) *os.Root {
	id := r.URL.Query().Get("server")
	for _, s := range e.servers() {
		if s.ID != id || s.Dir == "" {
			continue
		}
		root, err := os.OpenRoot(s.Dir)
		if errors.Is(err, fs.ErrNotExist) {
			break
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return nil
		}
		return root
	}
	http.Error(w, "no such server", http.StatusNotFound)
	return nil
}

// cleanKey returns key as a path below a root, and false for one that is not:
// absolute, empty, or with a segment that walks. os.Root refuses those too;
// this answers 400 in place of an error that reads as a missing file.
func cleanKey(key string) (string, bool) {
	k := strings.TrimSuffix(key, "/")
	if k == "" || strings.HasPrefix(k, "/") || strings.ContainsAny(k, "\\\x00") || path.Clean(k) != k {
		return "", false
	}
	for _, seg := range strings.Split(k, "/") {
		if seg == "." || seg == ".." {
			return "", false
		}
	}
	return k, true
}

// copyDirs names the directories directly under prefix ("" is the snapshot
// folder itself). Links and files are left out: a snapshot is a directory,
// and the `current` pointer is not one to bring.
func (e *Export) copyDirs(w http.ResponseWriter, r *http.Request) {
	root := e.root(w, r)
	if root == nil {
		return
	}
	defer root.Close()
	dir := "."
	if p := r.URL.Query().Get("prefix"); p != "" {
		k, ok := cleanKey(p)
		if !ok {
			http.Error(w, "bad prefix", http.StatusBadRequest)
			return
		}
		dir = k
	}
	entries, err := fs.ReadDir(root.FS(), dir)
	if err != nil && !errors.Is(err, fs.ErrNotExist) {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	names := []string{}
	for _, d := range entries {
		if d.IsDir() {
			names = append(names, d.Name())
		}
	}
	writeJSON(w, map[string][]string{"dirs": names})
}

// copyList lists every regular file below prefix, with its size. Keys are
// relative to the snapshot folder, as a bucket listing's are to its prefix.
func (e *Export) copyList(w http.ResponseWriter, r *http.Request) {
	root := e.root(w, r)
	if root == nil {
		return
	}
	defer root.Close()
	k, ok := cleanKey(r.URL.Query().Get("prefix"))
	if !ok {
		http.Error(w, "bad prefix", http.StatusBadRequest)
		return
	}
	objs := []Object{}
	err := fs.WalkDir(root.FS(), k, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				// Removed while the walk ran (a snapshot past the count):
				// the listing is of what is there.
				return nil
			}
			return err
		}
		if isKeyIndexArtifact(p) {
			return nil
		}
		var info fs.FileInfo
		switch {
		case d.Type().IsRegular():
			info, err = d.Info()
		case d.Type()&fs.ModeSymlink != 0:
			// A file carried forward through the store (carrystore, #3747)
			// is a symbolic link in its snapshot. It is listed as the file
			// it names, which copyGet then opens through the same root: a
			// link that leaves the folder, or names anything but a file, is
			// not listed.
			if info, err = root.Stat(p); err != nil || !info.Mode().IsRegular() {
				return nil
			}
		default:
			return nil
		}
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil
			}
			return err
		}
		objs = append(objs, Object{Key: p, Size: info.Size(), Modified: info.ModTime().UTC()})
		return nil
	})
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	writeJSON(w, map[string][]Object{"objects": objs})
}

func (e *Export) copyGet(w http.ResponseWriter, r *http.Request) {
	root := e.root(w, r)
	if root == nil {
		return
	}
	defer root.Close()
	k, ok := cleanKey(r.URL.Query().Get("key"))
	if !ok {
		http.Error(w, "bad key", http.StatusBadRequest)
		return
	}
	f, err := root.Open(k)
	if errors.Is(err, fs.ErrNotExist) {
		http.Error(w, "no such file", http.StatusNotFound)
		return
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		http.Error(w, "no such file", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/octet-stream")
	// ServeContent: a Content-Length the follower's stall watch and size
	// check can rely on, and no directory listing or index.html handling.
	http.ServeContent(w, r, "", time.Time{}, f)
}

// keyIndexSuffix is internal/keyidx.Suffix, written out here so that this
// package does not link what that one does.
const keyIndexSuffix = ".keyidx"

// isKeyIndexArtifact reports a table's key index, or one being built. It is
// not snapshot data: only a refresh reads it, and a refresh runs where capture
// does. The snapshot's manifest does not record it, so a follower could never
// link it and would bring it again at every snapshot (60 MB per snapshot for a
// table of 5 million rows, measured). The upload to S3 leaves it out the same
// way (internal/baseline, isKeyIndexArtifact).
func isKeyIndexArtifact(name string) bool {
	return strings.HasSuffix(name, keyIndexSuffix) || strings.HasSuffix(name, keyIndexSuffix+".tmp")
}
