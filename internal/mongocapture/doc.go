// Package mongocapture turns a MongoDB change stream into DBTrail events. It is
// the only package, with internal/mongostreamrun and cmd/bintrail-mongo, that
// links the MongoDB driver (cliapp/mongofree_test.go).
//
// EXPERIMENTAL (#3940): what it writes may change between versions.
//
// A document becomes a row: database = schema, collection = table, the `_id` =
// the primary key (PKValue), and each top-level field = a column whose value is
// JSON (AppendValue).
package mongocapture
