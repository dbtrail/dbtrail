package status

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/dbtrail/dbtrail/internal/duckdbext"
)

// TestStatusExtensionsSection (#3683): a caller that probed DuckDB extension
// files gets a section with one line per extension in text and a
// duckdb_extensions list in JSON; a caller that did not (the console, the
// MCP tool) gets neither.
func TestStatusExtensionsSection(t *testing.T) {
	p := "/h/.duckdb/extensions/v1.5.6/linux_arm64/spatial.duckdb_extension"
	r := duckdbext.Result{Name: "spatial", State: duckdbext.StateMissing, Path: p, From: duckdbext.FromHome}

	var buf bytes.Buffer
	(&StatusData{Extensions: []duckdbext.Result{r}}).Write(&buf)
	out := buf.String()
	for _, want := range []string{
		"=== DuckDB extensions (this machine) ===",
		"  spatial: not installed: looked for " + p + "; folder from HOME",
		"a statement that calls one of its ST_ functions",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("text lacks %q:\n%s", want, out)
		}
	}

	buf.Reset()
	if err := (&StatusData{Extensions: []duckdbext.Result{r}}).WriteJSON(&buf); err != nil {
		t.Fatal(err)
	}
	var got struct {
		Exts []duckdbext.Result `json:"duckdb_extensions"`
	}
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Exts) != 1 || got.Exts[0] != r {
		t.Fatalf("duckdb_extensions = %+v\n%s", got.Exts, buf.String())
	}
	if !strings.Contains(buf.String(), `"state": "missing"`) || !strings.Contains(buf.String(), `"from": "HOME"`) {
		t.Errorf("JSON field names:\n%s", buf.String())
	}

	buf.Reset()
	(&StatusData{}).Write(&buf)
	if strings.Contains(buf.String(), "DuckDB extensions") {
		t.Errorf("a caller that did not look printed the section:\n%s", buf.String())
	}
	buf.Reset()
	if err := (&StatusData{}).WriteJSON(&buf); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(buf.String(), "duckdb_extensions") {
		t.Errorf("a caller that did not look emitted the field:\n%s", buf.String())
	}
}

// TestStatusExtensionsJSONUnknown: a probe that could not decide where to
// look carries no path, and says where the value came from and why.
func TestStatusExtensionsJSONUnknown(t *testing.T) {
	r := duckdbext.Result{Name: "spatial", State: duckdbext.StateUnknown, From: "line 4 of /etc/dbtrail/dbtrail.cnf (duckdb-extension-dir)",
		Reason: `line 4 of /etc/dbtrail/dbtrail.cnf (duckdb-extension-dir) is "ext", a relative path`}
	var buf bytes.Buffer
	if err := (&StatusData{Extensions: []duckdbext.Result{r}}).WriteJSON(&buf); err != nil {
		t.Fatal(err)
	}
	var got struct {
		Exts []map[string]any `json:"duckdb_extensions"`
	}
	if err := json.Unmarshal(buf.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Exts) != 1 {
		t.Fatalf("%s", buf.String())
	}
	e := got.Exts[0]
	if _, hasPath := e["path"]; hasPath || e["state"] != "unknown" || e["from"] != r.From || e["reason"] != r.Reason {
		t.Fatalf("duckdb_extensions[0] = %v", e)
	}
	buf.Reset()
	(&StatusData{Extensions: []duckdbext.Result{r}}).Write(&buf)
	if !strings.Contains(buf.String(), "  spatial: not checked: "+r.Reason+"\n") {
		t.Fatalf("text:\n%s", buf.String())
	}
}
