package sqlsandbox

import "context"

// SourceCanRead asks whether the source lets the MySQL port's forwarding
// account read tables of the copy (#3377). Read routing sets one, with
// WithSourceCanRead, for a statement the copy answers without a plan of the
// source's: elsewhere the source's EXPLAIN, which needs the same privilege,
// already said so. The executor asks it before the views are installed, and
// its error refuses the statement. With one set, a statement that may read
// what it does not name (Refs.Unsure), or names what is no table of the copy
// (events, a system table), is refused too: what the source cannot be asked
// about is not answered.
//
// In the context and not in Session, which is compared as a value.
type SourceCanRead func(ctx context.Context, tables []TableRef) error

type sourceCanReadKey struct{}

// WithSourceCanRead returns ctx carrying check.
func WithSourceCanRead(ctx context.Context, check SourceCanRead) context.Context {
	return context.WithValue(ctx, sourceCanReadKey{}, check)
}

// SourceCanReadFrom is the check ctx carries, nil for none.
func SourceCanReadFrom(ctx context.Context) SourceCanRead {
	check, _ := ctx.Value(sourceCanReadKey{}).(SourceCanRead)
	return check
}
