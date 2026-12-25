package shim

import (
	"fmt"
	"io"

	"github.com/go-mysql-org/go-mysql/mysql"
	"github.com/go-mysql-org/go-mysql/server"
)

// packetWriter is the subset of *server.Conn the streaming full-table path
// needs: writing raw MySQL protocol packets. Declared as an interface (not the
// concrete *server.Conn) so streamWriter is unit-testable with an in-memory
// capture (only newCoalescer looks for the concrete type), and a
// nil conn on the Handler is an unambiguous "buffer instead of stream" signal.
//
// WritePacket's contract (go-mysql packet.Conn): data must have 4 reserved
// leading bytes; WritePacket fills them with the length+sequence header in
// place and splits payloads larger than the max packet size itself.
type packetWriter interface {
	WritePacket([]byte) error
}

// streamWriter incrementally emits a MySQL text-protocol resultset over a
// connection (#998): the column-count packet, one column-definition packet per
// field, and the intermediate EOF that closes the column-definition block, then
// one packet per row. This mirrors go-mysql/server's own writeFieldList
// byte-for-byte — the intermediate EOF is REQUIRED, because the server never
// advertises CLIENT_DEPRECATE_EOF (server_conf.go), so writeFieldList always
// sends it (see writeHeader). The caller finishes the resultset by returning a
// mysql.Result whose
// Resultset carries Streaming=StreamingSelect and StreamingDone=true, so
// go-mysql writes the trailing EOF and the packet sequence stays continuous.
//
// Header emission is LAZY — writeRow triggers it on the first row, and
// finish() emits it for an empty resultset — so a merge that fails BEFORE
// producing any row leaves nothing on the wire and the error surfaces as a
// clean first-packet ERR. Once ≥1 row (or the header) is out, a later failure
// surfaces as an ERR packet mid-resultset (no terminating EOF), which the
// client reads as an unambiguous query failure rather than a clean short
// result. wroteHeader records which side of that line we are on.
type streamWriter struct {
	conn        packetWriter
	fields      []*mysql.Field
	wroteHeader bool
	rows        int
	buf         []byte // reused per-row packet buffer (4-byte header + payload)
	// binary writes each row in the binary protocol's encoding (the answer
	// to a prepared statement) under the header's column types.
	binary bool
	// status is the session's status flags when the statement started
	// (Handler.SessionStatus), written in the EOF that closes the column
	// definitions.
	status uint16
}

// newStreamWriter builds a text-protocol streamer for the given column names.
// Every full-table cell is rendered to text bytes before emission
// (fullTableTextCell / resultsetValue), so VAR_STRING with the utf8 collation
// (33) is the accurate, uniform column type — byte-identical to what
// BuildSimpleTextResultset emits for a []byte/string column
// (fieldType→MYSQL_TYPE_VAR_STRING, formatField→Charset 33). Declaring it
// upfront sidesteps the buffered path's per-first-row type inference, which a
// streamer can't do without a full scan; the trade-off (numeric columns render
// as string-typed rather than typed) is documented on the streaming path. A
// binary column is declared after, by timeTravelFloats.declareBinary.
func newStreamWriter(conn packetWriter, cols []string) *streamWriter {
	fields := make([]*mysql.Field, len(cols))
	for i, c := range cols {
		fields[i] = &mysql.Field{
			Name:    []byte(c),
			Charset: 33,
			Type:    mysql.MYSQL_TYPE_VAR_STRING,
		}
	}
	return &streamWriter{conn: conn, fields: fields, buf: make([]byte, 4, 256)}
}

// newStreamWriterFields is newStreamWriter for a resultset whose column
// metadata is already known (a forwarded MySQL resultset, #2038): the fields
// go out as the source declared them.
func newStreamWriterFields(conn packetWriter, fields []*mysql.Field) *streamWriter {
	return &streamWriter{conn: conn, fields: fields, buf: make([]byte, 4, 256)}
}

// Header and Row make streamWriter a readrouter.RowSink.
func (w *streamWriter) Header(fields []*mysql.Field) error {
	w.fields = fields
	return w.writeHeader()
}

func (w *streamWriter) Row(values []any) error { return w.writeRow(values) }

// writeHeader emits the column-count packet, one packet per column definition,
// and the intermediate EOF that terminates the column-definition block. That
// trailing EOF is REQUIRED: go-mysql/server never advertises
// CLIENT_DEPRECATE_EOF, so its own writeFieldList always sends it, and a client
// (go-sql-driver, the mysql CLI) parses the first row packet as another column
// definition without it. Idempotent via wroteHeader so writeRow and finish can
// both call it safely.
func (w *streamWriter) writeHeader() error {
	if w.wroteHeader {
		return nil
	}
	data := make([]byte, 4, 64)
	data = append(data, mysql.PutLengthEncodedInt(uint64(len(w.fields)))...)
	if err := w.conn.WritePacket(data); err != nil {
		return fmt.Errorf("stream column count: %w", err)
	}
	for _, f := range w.fields {
		data = make([]byte, 4, 128)
		data = append(data, f.Dump()...)
		if err := w.conn.WritePacket(data); err != nil {
			return fmt.Errorf("stream column definition: %w", err)
		}
	}
	// Intermediate EOF (EOF_HEADER + warnings=0 + status). go-sql-driver's
	// readColumns loops until it sees this. Its status is the session's as
	// it was when the statement started: a client that tracks the flags
	// (#2110) must not be told "autocommit, no transaction" in the middle of
	// a transaction. The TRAILING EOF is written by go-mysql for the
	// StreamingDone result finish() returns, with the status the Session
	// puts on the connection once the statement is done.
	eof := make([]byte, 4, 9)
	eof = append(eof, mysql.EOF_HEADER, 0x00, 0x00, byte(w.status), byte(w.status>>8))
	if err := w.conn.WritePacket(eof); err != nil {
		return fmt.Errorf("stream column-list EOF: %w", err)
	}
	w.wroteHeader = true
	return nil
}

// writeRow encodes one already-coerced row (each cell a []byte text value or
// nil for NULL) as a text-protocol row packet and writes it, emitting the
// header first if this is the first row. The encoding mirrors
// BuildSimpleTextResultset: a length-encoded string per non-NULL cell, 0xfb
// for NULL — except that an empty Go string is an empty string here, where
// the builder would write NULL.
func (w *streamWriter) writeRow(cells []any) error {
	if err := w.writeHeader(); err != nil {
		return err
	}
	if w.binary {
		return w.writeBinaryRow(cells)
	}
	w.buf = w.buf[:4]
	for _, v := range cells {
		b, err := mysql.FormatTextValue(v)
		if err != nil {
			return fmt.Errorf("stream row %d: %w", w.rows, err)
		}
		if s, isString := v.(string); b == nil && isString && s == "" {
			// FormatTextValue renders a Go "" to a nil slice; it is an
			// empty string, not NULL.
			w.buf = append(w.buf, 0x00)
		} else if b == nil {
			w.buf = append(w.buf, 0xfb)
		} else {
			w.buf = append(w.buf, mysql.PutLengthEncodedString(b)...)
		}
	}
	if err := w.conn.WritePacket(w.buf); err != nil {
		return fmt.Errorf("stream row %d: %w", w.rows, err)
	}
	w.rows++
	return nil
}

// writeBinaryRow is writeRow for a prepared statement's answer: a zero byte,
// the NULL bitmap (offset 2) and each non-NULL cell encoded under its
// column's type. A cell that does not encode under the type the header
// already announced is an error: the client would decode it as something
// else.
func (w *streamWriter) writeBinaryRow(cells []any) error {
	if len(cells) != len(w.fields) {
		return fmt.Errorf("stream row %d: %d cells for %d columns", w.rows, len(cells), len(w.fields))
	}
	bitmapLen := (len(cells) + 7 + 2) >> 3
	w.buf = append(w.buf[:4], make([]byte, 1+bitmapLen)...)
	for c, v := range cells {
		if v == nil {
			w.buf[4+1+(c+2)/8] |= 1 << (uint(c+2) % 8)
			continue
		}
		enc, err := encodeBinaryValue(w.fields[c], v)
		if err != nil {
			return fmt.Errorf("stream row %d, column %s: %w", w.rows, w.fields[c].Name, err)
		}
		w.buf = append(w.buf, enc...)
	}
	if err := w.conn.WritePacket(w.buf); err != nil {
		return fmt.Errorf("stream row %d: %w", w.rows, err)
	}
	w.rows++
	return nil
}

// finish completes a resultset with no error: it emits the header if no row
// ever did (an empty table must still send its column definitions before the
// terminating EOF, or the client sees a malformed response) and returns the
// StreamingDone sentinel Result that makes go-mysql write the trailing EOF.
func (w *streamWriter) finish() (*mysql.Result, error) {
	if err := w.writeHeader(); err != nil {
		return nil, err
	}
	rs := mysql.NewResultset(0)
	rs.Fields = w.fields
	rs.Streaming = mysql.StreamingSelect
	rs.StreamingDone = true
	return &mysql.Result{Resultset: rs}, nil
}

// projectCell coerces one raw merged-row value to its text wire form for the
// stream, failing loud on a residual unchanged-TOAST marker (#592) or a
// not-captured marker (cellMarkerError) exactly as
// the buffered buildImagesResult does — serving the marker's JSON would be
// silently wrong data on the wire. schema/table/column identify the offending
// cell in the error. A FLOAT or DOUBLE cell is printed as MySQL prints it
// (floats, #2851; nil prints none), and one of a binary column as its bytes
// (#3740).
func (h *Handler) projectCell(floats *timeTravelFloats, schema, table, column string, raw any) (any, error) {
	if err := cellMarkerError(schema, table, column, raw); err != nil {
		return nil, err
	}
	if out, ok := floats.cell(column, raw); ok {
		return out, nil
	}
	return h.fullTableTextCell(schema, table, column, raw), nil
}

// coalesceBytes is how much of a streamed resultset is gathered before it
// is written to the connection.
const coalesceBytes = 64 << 10

// coalescer gathers the packets of a streamed resultset into writes of
// about coalesceBytes, where go-mysql writes each packet on its own: one
// write per row, three million for a result that size, each also its own
// TLS record on an encrypted connection. It frames each packet as go-mysql
// does (length, then the connection's sequence number, which it advances)
// and writes above TLS, to the connection go-mysql writes to.
//
// What it holds must reach the client before anything go-mysql writes
// itself (the EOF or error that closes the answer): Handler.flushWire, as
// each command returns. A packet too large for one frame, or a connection
// with protocol compression, goes through go-mysql as it always did.
type coalescer struct {
	seq      *uint8
	w        io.Writer
	fallback packetWriter
	buf      []byte
}

// newCoalescer returns a coalescer for go-mysql's server connection, nil
// for anything else (a test's capture, a compressed connection).
func newCoalescer(pw packetWriter) *coalescer {
	sc, ok := pw.(*server.Conn)
	if !ok || sc.Conn == nil || sc.Conn.Compression != mysql.MYSQL_COMPRESS_NONE {
		return nil
	}
	return &coalescer{seq: &sc.Conn.Sequence, w: sc.Conn, fallback: sc}
}

// WritePacket queues one packet (4 reserved bytes, then the payload, as
// go-mysql takes it) and writes the queue once it passes coalesceBytes.
func (c *coalescer) WritePacket(data []byte) error {
	length := len(data) - 4
	if length >= mysql.MaxPayloadLen {
		// Split across frames by go-mysql, in order after what is queued.
		if err := c.flush(); err != nil {
			return err
		}
		return c.fallback.WritePacket(data)
	}
	data[0], data[1], data[2], data[3] = byte(length), byte(length>>8), byte(length>>16), *c.seq
	*c.seq++
	c.buf = append(c.buf, data...)
	if len(c.buf) >= coalesceBytes {
		return c.flush()
	}
	return nil
}

// flush writes what is queued.
func (c *coalescer) flush() error {
	if len(c.buf) == 0 {
		return nil
	}
	n, err := c.w.Write(c.buf)
	if err == nil && n != len(c.buf) {
		err = io.ErrShortWrite
	}
	c.buf = c.buf[:0]
	if cap(c.buf) > 4*coalesceBytes {
		// One large row grew it: not kept for the connection's life.
		c.buf = nil
	}
	if err != nil {
		return fmt.Errorf("write to the client: %w", err)
	}
	return nil
}
