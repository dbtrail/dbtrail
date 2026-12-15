package portfeed

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dbtrail/dbtrail/internal/storage"
)

// memStore is a bucket in memory: the store a round writes to and, through
// view, the source copymirror reads from, so a test checks what the real
// mirror makes of what the round wrote.
type memStore struct {
	mu   sync.Mutex
	objs map[string][]byte
	// mod is when each object was written, by clock; zero when clock is nil.
	mod   map[string]time.Time
	clock func() time.Time
	ops   []string // "op key", in the order they were asked
	// fail, when set, is asked before every operation; an error fails it.
	fail func(op, key string) error
	// block, when set, is called before every PutFile (tests that hold a
	// round in the middle).
	block func(key string)
}

func newMemStore() *memStore {
	return &memStore{objs: map[string][]byte{}, mod: map[string]time.Time{}}
}

// stamp records when key was written. Callers hold mu.
func (m *memStore) stamp(key string) {
	if m.clock != nil {
		m.mod[key] = m.clock()
	}
}

func (m *memStore) Stat(_ context.Context, key string) (bool, time.Time, error) {
	if err := m.record("head", key); err != nil {
		return false, time.Time{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.objs[key]
	return ok, m.mod[key], nil
}

func (m *memStore) record(op, key string) error {
	m.mu.Lock()
	m.ops = append(m.ops, op+" "+key)
	f := m.fail
	m.mu.Unlock()
	if f != nil {
		return f(op, key)
	}
	return nil
}

func (m *memStore) GetSmall(_ context.Context, key string, max int64) ([]byte, bool, error) {
	if err := m.record("get", key); err != nil {
		return nil, false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objs[key]
	if !ok {
		return nil, false, nil
	}
	if int64(len(b)) > max {
		b = b[:max]
	}
	return bytes.Clone(b), true, nil
}

func (m *memStore) Exists(_ context.Context, key string) (bool, error) {
	if err := m.record("head", key); err != nil {
		return false, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.objs[key]
	return ok, nil
}

func (m *memStore) PutBytes(_ context.Context, key string, body []byte) error {
	if err := m.record("put", key); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objs[key] = bytes.Clone(body)
	m.stamp(key)
	return nil
}

func (m *memStore) PutFile(_ context.Context, key, path string) error {
	if m.block != nil {
		m.block(key)
	}
	if err := m.record("putfile", key); err != nil {
		return err
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.objs[key] = b
	m.stamp(key)
	return nil
}

func (m *memStore) Copy(_ context.Context, src, dst string) error {
	if err := m.record("copy", dst); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	b, ok := m.objs[src]
	if !ok {
		return fmt.Errorf("copy %s: %w", src, ErrCopySourceGone)
	}
	m.objs[dst] = bytes.Clone(b)
	m.stamp(dst)
	return nil
}

func (m *memStore) ListDirs(_ context.Context, prefix string) ([]string, error) {
	if err := m.record("listdirs", prefix); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for k := range m.objs {
		rest, ok := strings.CutPrefix(k, prefix)
		if !ok {
			continue
		}
		if d, _, isDir := strings.Cut(rest, "/"); isDir && d != "" && !seen[d] {
			seen[d] = true
			out = append(out, d)
		}
	}
	sort.Strings(out)
	return out, nil
}

func (m *memStore) ListKeys(_ context.Context, prefix string) ([]string, error) {
	if err := m.record("list", prefix); err != nil {
		return nil, err
	}
	return m.keys(prefix), nil
}

func (m *memStore) keys(prefix string) []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []string
	for k := range m.objs {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out
}

func (m *memStore) Delete(_ context.Context, key string) error {
	if err := m.record("delete", key); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.objs, key)
	return nil
}

func (m *memStore) has(key string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.objs[key]
	return ok
}

func (m *memStore) get(key string) string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return string(m.objs[key])
}

func (m *memStore) opsLog() []string {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]string(nil), m.ops...)
}

func (m *memStore) resetOps() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.ops = nil
}

// writes are the operations that change the bucket.
func writes(ops []string) []string {
	var out []string
	for _, o := range ops {
		if op, _, _ := strings.Cut(o, " "); op == "put" || op == "putfile" || op == "copy" || op == "delete" {
			out = append(out, o)
		}
	}
	return out
}

// view is one root of a memStore as copymirror.Source: keys relative to it.
type view struct {
	m    *memStore
	root string // with a trailing slash
}

func (v view) ListDirs(ctx context.Context, prefix string) ([]string, error) {
	return v.m.ListDirs(ctx, v.root+prefix)
}

func (v view) ListInfo(_ context.Context, prefix string) ([]storage.ObjectInfo, error) {
	v.m.mu.Lock()
	defer v.m.mu.Unlock()
	var out []storage.ObjectInfo
	for k, b := range v.m.objs {
		if rel, ok := strings.CutPrefix(k, v.root+prefix); ok {
			out = append(out, storage.ObjectInfo{Key: prefix + rel, Size: int64(len(b)), LastModified: time.Now()})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}

func (v view) Get(_ context.Context, key string) (io.ReadCloser, error) {
	v.m.mu.Lock()
	defer v.m.mu.Unlock()
	b, ok := v.m.objs[v.root+key]
	if !ok {
		return nil, errNoSuchKey
	}
	return io.NopCloser(bytes.NewReader(bytes.Clone(b))), nil
}

var errNoSuchKey = errors.New("no such key")
