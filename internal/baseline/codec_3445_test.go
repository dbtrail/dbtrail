package baseline

import (
	"bytes"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"sync"
	"testing"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/compress/zstd"
)

// #3445: every Parquet writer used to get a zstd codec of its own, and with it
// an empty pool of encoders, so each file built a new encoder (its history
// buffers are megabytes) that stayed reachable from that codec's pool until
// two collections later. The PostgreSQL port's tails write many small files
// between two collections: 530 MB of its heap at the measured peak was those
// buffers. One codec for the package reuses its pooled encoders across files.

func TestResolveCodec_oneZstdCodecForEveryWriter(t *testing.T) {
	first := resolveCodec("zstd")
	for _, name := range []string{"zstd", "", "ZSTD", "Zstd"} {
		if got := resolveCodec(name); got != first {
			t.Errorf("resolveCodec(%q) is a codec of its own (%p), want the shared one (%p)", name, got, first)
		}
	}
	if resolveCodec("snappy") == first || resolveCodec("gzip") == first {
		t.Errorf("another codec name returned the zstd codec")
	}
}

// zstdInputs are pages of the shapes a writer compresses: empty, a few bytes,
// text that compresses well, bytes that do not, and one past the encoder's
// block size.
func zstdInputs() [][]byte {
	r := rand.New(rand.NewSource(3445))
	random := make([]byte, 300<<10)
	r.Read(random)
	var text bytes.Buffer
	for i := 0; text.Len() < 3<<20; i++ {
		fmt.Fprintf(&text, "order_line|%d|%d|stock %d warehouse %d\n", i, i%97, r.Intn(100000), i%200)
	}
	return [][]byte{nil, []byte("x"), []byte("a short page, in a file of its own"), random, text.Bytes()}
}

// The shared codec compresses every input to the same bytes a codec of its
// own does, whatever it compressed before and from however many goroutines at
// once: reusing an encoder must not change a file.
func TestSharedZstd_sameBytesAsAFreshCodec(t *testing.T) {
	in := zstdInputs()
	want := make([][]byte, len(in))
	for i, b := range in {
		out, err := (&zstd.Codec{}).Encode(nil, b)
		if err != nil {
			t.Fatal(err)
		}
		want[i] = out
	}
	shared := resolveCodec("zstd")
	var wg sync.WaitGroup
	errs := make(chan string, 64)
	for g := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for round := range 6 {
				for k := range in {
					i := (k + g + round) % len(in) // a different order on each goroutine
					got, err := shared.Encode(nil, in[i])
					if err != nil {
						errs <- err.Error()
						return
					}
					if !bytes.Equal(got, want[i]) {
						errs <- fmt.Sprintf("goroutine %d round %d: input %d (%d bytes) compressed to %d bytes, a fresh codec gives %d", g, round, i, len(in[i]), len(got), len(want[i]))
						return
					}
					dec, err := shared.Decode(nil, got)
					if err != nil || !bytes.Equal(dec, in[i]) {
						errs <- fmt.Sprintf("input %d does not decode back: %v", i, err)
						return
					}
				}
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
}

func writeSmallZstdFile(t *testing.T, path string, rows int) {
	t.Helper()
	cols := []Column{
		{Name: "id", MySQLType: "int", ParquetType: parquet.Leaf(parquet.Int32Type)},
		{Name: "note", MySQLType: "varchar", ParquetType: parquet.Optional(parquet.String())},
	}
	w, err := NewWriter(path, cols, WriterConfig{Compression: "zstd", RowGroupSize: 1000})
	if err != nil {
		t.Fatal(err)
	}
	for i := range rows {
		if err := w.WriteRow([]string{strconv.Itoa(i), "row " + strconv.Itoa(i)}, []bool{false, false}); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
}

// Two writers given the same rows write the same file, byte for byte: the
// second reuses the encoder the first put back.
func TestWriter_sameRowsSameFileWithTheSharedCodec(t *testing.T) {
	dir := t.TempDir()
	a, b := filepath.Join(dir, "a.parquet"), filepath.Join(dir, "b.parquet")
	writeSmallZstdFile(t, a, 500)
	writeSmallZstdFile(t, b, 500)
	ba, _ := os.ReadFile(a)
	bb, _ := os.ReadFile(b)
	if len(ba) == 0 || !bytes.Equal(ba, bb) {
		t.Fatalf("the same rows gave two different files (%d and %d bytes)", len(ba), len(bb))
	}
}

// Many small files, one after the other, build the encoder's buffers once,
// not once per file. The same 80 files are written twice: once with a new
// codec before each file (what every writer had before #3445) and once with
// the shared one. Everything else a writer allocates is the same both times,
// so the difference is the encoders: with the shared codec at least a quarter
// of them must not be built again (it is most of them, but the race
// detector's pool drops a quarter of what is put back, at random).
func TestWriter_manySmallFilesShareTheEncoder(t *testing.T) {
	dir := t.TempDir()
	const files = 80
	saved := sharedZstd
	t.Cleanup(func() { sharedZstd = saved })
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	if e, err := (&zstd.Codec{}).Encode(nil, []byte("a page")); err != nil || len(e) == 0 {
		t.Fatal(err)
	}
	runtime.ReadMemStats(&b)
	encoder := b.TotalAlloc - a.TotalAlloc
	measure := func(name string, freshEach bool) uint64 {
		var a, b runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&a)
		for i := range files {
			if freshEach {
				sharedZstd = &zstd.Codec{}
			}
			writeSmallZstdFile(t, filepath.Join(dir, name+strconv.Itoa(i)+".parquet"), 10)
		}
		runtime.ReadMemStats(&b)
		return b.TotalAlloc - a.TotalAlloc
	}
	old := measure("old", true)
	sharedZstd = saved
	writeSmallZstdFile(t, filepath.Join(dir, "warm.parquet"), 10)
	shared := measure("shared", false)
	t.Logf("%d small files: %d KB with a codec each, %d KB with the shared one; one encoder %d KB", files, old>>10, shared>>10, encoder>>10)
	if shared > old || old-shared < files/4*encoder {
		t.Errorf("%d small files allocated %d KB with the shared codec against %d KB with a codec each, and one encoder is %d KB: the encoder is not reused", files, shared>>10, old>>10, encoder>>10)
	}
}
