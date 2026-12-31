package baseline

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// Rows erased for good from the kept rows (#3935), by request
// (EraseKeptRows in internal/reconstruct).
//
// Taking a row out of the files is not enough: the change history still holds
// its DELETE, and the history is read again when the kept rows have a gap or
// reach further back (FillKeptRows). So each table's folder also lists the
// keys that were erased and when, and no file is written with a row of such a
// key deleted before that. A key that was erased, inserted again and deleted
// again later is another row, and is kept.
//
// The list has each key's SHA-256 and not the key, which may be personal data
// itself (an e-mail address).

// KeptErasedFileName lists a table's erased keys, one "<sha256> <epoch
// seconds>" per line, in the folder and in the bucket.
const KeptErasedFileName = "_erased"

// KeptErasedMost bounds the list: it is read whole on every write.
const KeptErasedMost = 100_000

// KeptErasedHash is how a key (KeptPKColumn's text) is listed. DuckDB's
// sha256() of the same text gives the same.
func KeptErasedHash(pk string) string {
	sum := sha256.Sum256([]byte(pk))
	return hex.EncodeToString(sum[:])
}

// KeptErased is a table's erased keys: when each one's rows were erased.
type KeptErased map[string]time.Time

// Add lists hash as erased at at, unless a later erase is there.
func (e KeptErased) Add(hash string, at time.Time) {
	if at.After(e[hash]) {
		e[hash] = at
	}
}

func (e KeptErased) encode() []byte {
	hashes := make([]string, 0, len(e))
	for h := range e {
		hashes = append(hashes, h)
	}
	sort.Strings(hashes)
	var b bytes.Buffer
	for _, h := range hashes {
		fmt.Fprintf(&b, "%s %d\n", h, e[h].Unix())
	}
	return b.Bytes()
}

// parseKeptErased refuses a line it does not know: read as nothing, an
// erased row could come back.
func parseKeptErased(body []byte) (KeptErased, error) {
	out := KeptErased{}
	sc := bufio.NewScanner(bytes.NewReader(body))
	for sc.Scan() {
		hash, at, ok := strings.Cut(sc.Text(), " ")
		sec, err := strconv.ParseInt(at, 10, 64)
		if !ok || err != nil || len(hash) != sha256.Size*2 {
			return nil, fmt.Errorf("%s: a line is not a key's hash and a time: %q", KeptErasedFileName, sc.Text())
		}
		out.Add(hash, time.Unix(sec, 0))
	}
	return out, sc.Err()
}

// ReadKeptErased reads a table folder's list; a missing one is empty.
func ReadKeptErased(tableDir string) (KeptErased, error) {
	body, err := os.ReadFile(filepath.Join(tableDir, KeptErasedFileName))
	if errors.Is(err, fs.ErrNotExist) {
		return KeptErased{}, nil
	}
	if err != nil {
		return nil, err
	}
	return parseKeptErased(body)
}

// WriteKeptErased writes the list whole, through a rename.
func WriteKeptErased(tableDir string, e KeptErased) error {
	if err := os.MkdirAll(tableDir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(tableDir, KeptErasedFileName)
	if err := os.WriteFile(path+".tmp", e.encode(), 0o644); err != nil {
		return err
	}
	return os.Rename(path+".tmp", path)
}
