package mongobaseline

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/dbtrail/dbtrail/internal/sqlsandbox"
)

// Query runs one read-only statement on the copy. Each database is a schema and
// each collection a table of it; schema is the one for names without it.
func (c *Copy) Query(ctx context.Context, r *sqlsandbox.Runner, schema, statement string, l sqlsandbox.Limits) (sqlsandbox.Result, error) {
	var refused error
	res, err := r.Run(ctx, sqlsandbox.Job{
		CopyDirs: []string{c.dir},
		SQL:      statement,
		Schema:   schema,
		Limits:   l,
		// The files under the views hold documents that were changed since.
		NoFileReaders: true,
		ViewsFor: func(refs sqlsandbox.Refs) (string, error) {
			var s string
			s, refused = c.views(refs, schema)
			return s, refused
		},
	})
	if refused != nil { // without the worker's words around it
		return res, refused
	}
	return res, err
}

// views is the script that makes the collections a statement names. One that
// cannot be read is an error when it is named, and is left out of a listing.
func (c *Copy) views(refs sqlsandbox.Refs, schema string) (string, error) {
	keys := make([]string, 0, len(c.Collections))
	for k := range c.Collections {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	named, all := map[string]bool{}, refs.Unsure
	for _, ref := range refs.Tables {
		db, found := ref.Schema, false
		if db == "" {
			db = schema
		}
		for _, k := range keys {
			t := c.Collections[k]
			if strings.EqualFold(ref.Name, t.Name) && (db == "" || strings.EqualFold(db, t.DB)) {
				named[k], found = true, true
			}
		}
		all = all || !found // information_schema, which lists them
	}
	var b strings.Builder
	var broken []error
	folded := map[string]int{}
	for _, k := range keys {
		folded[strings.ToLower(k)]++
	}
	for _, k := range keys {
		t := c.Collections[k]
		is := named[k]
		if !is && !all {
			continue
		}
		why := c.Unusable(t)
		if folded[strings.ToLower(k)] > 1 {
			why = "SQL does not tell upper from lower case in a name, and there is another collection with this one"
		}
		if why != "" {
			if is {
				broken = append(broken, fmt.Errorf("the copy of %s cannot be read: %s", k, why))
			}
			continue
		}
		if t.Base == "" && len(t.Changes) == 0 {
			if is {
				broken = append(broken, fmt.Errorf("%s has no documents in the copy: the collection was dropped", k))
			}
			continue
		}
		fmt.Fprintf(&b, "CREATE SCHEMA IF NOT EXISTS %s;\nCREATE VIEW %s.%s AS %s;\n", quoteName(t.DB), quoteName(t.DB), quoteName(t.Name), c.Select(t))
	}
	return b.String(), errors.Join(broken...)
}
