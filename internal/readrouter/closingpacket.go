package readrouter

import (
	"encoding/binary"
	"net"

	"github.com/go-mysql-org/go-mysql/client"
	"github.com/go-mysql-org/go-mysql/mysql"
)

// closingPacket is the source's connection as the client library reads it,
// keeping the start of the last packet that went by (#3457).
//
// Under CLIENT_DEPRECATE_EOF, which the library always asks for, the packet
// that ends a resultset is an OK under the EOF header, and the library (1.16,
// 1.17) reads its status and stops before the warning count. The count is
// nowhere else: a status flag does not say it, and asking for it
// (@@warning_count) is one more round trip per statement.
//
// It only watches. The library gets every byte and every error as they came,
// it does all the reading, and a packet this does not recognize leaves the
// library's own count. It sits above TLS, so it sees the protocol as it is,
// and needs a connection without protocol compression, which the port does
// not ask for. And it needs one result per statement: the connection never
// asks for CLIENT_MULTI_STATEMENTS or CLIENT_MULTI_RESULTS, so the last packet
// read is the end of the one result the statement answered with. With several
// results to a statement the count of one would be put on another
// (TestForwarder_asksForOneResultPerStatement_3457). Only the goroutine that
// runs the connection's statements reads the connection, so nothing here is
// locked; Close, from another goroutine (Forwarder.interrupt), touches none of
// it.
type closingPacket struct {
	net.Conn
	header  [4]byte // the frame header being read, headerN bytes of it
	headerN int
	left    int // payload bytes of the current frame still to come
	// start is the first bytes of the current frame's payload, startN of
	// them: enough for an OK up to its warning count (a header, two
	// length-encoded integers of nine bytes at most, the status, the count).
	start  [1 + 9 + 9 + 2 + 2]byte
	startN int
}

// watchClosingPacket puts a closingPacket under c. Call it between packets,
// before any other goroutine can reach c.
func watchClosingPacket(c *client.Conn) {
	c.Conn.Conn = &closingPacket{Conn: c.Conn.Conn}
}

func (p *closingPacket) Read(b []byte) (int, error) {
	n, err := p.Conn.Read(b)
	p.see(b[:n])
	return n, err
}

// see follows the packet frames (three bytes of length, one of sequence, the
// payload) through b, which may start and end anywhere in one.
func (p *closingPacket) see(b []byte) {
	if p.left == 0 && p.headerN == 0 {
		b = skipWhole(b)
	}
	for len(b) > 0 {
		if p.left > 0 {
			n := min(p.left, len(b))
			if p.startN < len(p.start) {
				p.startN += copy(p.start[p.startN:], b[:n])
			}
			p.left -= n
			if b = b[n:]; p.left == 0 {
				b = skipWhole(b)
			}
			continue
		}
		n := copy(p.header[p.headerN:], b)
		p.headerN += n
		b = b[n:]
		if p.headerN == len(p.header) {
			p.headerN, p.startN = 0, 0
			p.left = int(p.header[0]) | int(p.header[1])<<8 | int(p.header[2])<<16
		}
	}
}

// skipWhole drops the frames b starts with that are whole and not its last:
// the rows of a large result, read many at a time, cost a jump each.
func skipWhole(b []byte) []byte {
	for len(b) > 4 {
		end := 4 + (int(b[0]) | int(b[1])<<8 | int(b[2])<<16)
		if end >= len(b) {
			break
		}
		b = b[end:]
	}
	return b
}

// warnings is the warning count of the OK packet that ended a resultset, when
// that is the last packet that went by; status is what the library read from
// it. An EOF packet is not one (the library reads its count), nor is anything
// with another status.
func (p *closingPacket) warnings(status uint16) (uint16, bool) {
	if p.left != 0 || p.headerN != 0 || p.start[0] != mysql.EOF_HEADER {
		return 0, false
	}
	at := 1
	for range 2 { // affected rows, insert id
		switch p.start[at] {
		case 0xfc:
			at += 3
		case 0xfd:
			at += 4
		case 0xfe:
			at += 9
		default:
			at++
		}
	}
	if p.startN < at+4 || binary.LittleEndian.Uint16(p.start[at:]) != status {
		return 0, false
	}
	return binary.LittleEndian.Uint16(p.start[at+2:]), true
}

// closingWarnings sets the warning count of a resultset just read whole.
func (f *Forwarder) closingWarnings(res *mysql.Result) {
	f.mu.Lock()
	p, ok := f.raw.(*closingPacket)
	f.mu.Unlock()
	if !ok {
		return
	}
	if n, ok := p.warnings(res.Status); ok {
		res.Warnings = n
	}
}
