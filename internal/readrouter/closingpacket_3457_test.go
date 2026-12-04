package readrouter

import (
	"bytes"
	"context"
	"io"
	"net"
	"testing"
	"testing/iotest"

	"github.com/go-mysql-org/go-mysql/mysql"
)

// readerConn is a net.Conn whose reads come from r.
type readerConn struct {
	net.Conn
	r io.Reader
}

func (c readerConn) Read(b []byte) (int, error) { return c.r.Read(b) }

func frame(payload []byte) []byte {
	var out []byte
	for seq := byte(0); ; seq++ {
		n := min(len(payload), mysql.MaxPayloadLen)
		out = append(out, byte(n), byte(n>>8), byte(n>>16), seq)
		out = append(out, payload[:n]...)
		payload = payload[n:]
		if n < mysql.MaxPayloadLen {
			return out
		}
	}
}

func closingOK(affected, insertID uint64, status, warnings uint16, tail string) []byte {
	p := []byte{mysql.EOF_HEADER}
	p = append(p, mysql.PutLengthEncodedInt(affected)...)
	p = append(p, mysql.PutLengthEncodedInt(insertID)...)
	p = append(p, byte(status), byte(status>>8), byte(warnings), byte(warnings>>8))
	return append(p, tail...)
}

func TestClosingPacket_3457(t *testing.T) {
	const status = 0x4002
	long := bytes.Repeat([]byte{mysql.EOF_HEADER}, 300)
	cases := []struct {
		name    string
		packets [][]byte
		want    uint16
		known   bool
	}{
		{"nothing read", nil, 0, false},
		{"no warnings", [][]byte{{1}, closingOK(0, 0, status, 0, "")}, 0, true},
		{"one", [][]byte{{1}, []byte("\x011"), closingOK(0, 0, status, 1, "")}, 1, true},
		{"the most", [][]byte{closingOK(0, 0, status, 65535, "")}, 65535, true},
		{"after a row longer than the bytes kept", [][]byte{long, closingOK(0, 0, status, 3, "")}, 3, true},
		{"after rows that read like frames", [][]byte{bytes.Repeat([]byte{3, 0, 0, 0}, 20), bytes.Repeat([]byte{3, 0, 0, 0}, 5), closingOK(0, 0, status, 3, "")}, 3, true},
		{"after an empty packet", [][]byte{{}, closingOK(0, 0, status, 3, "")}, 3, true},
		{"after a row of several frames", [][]byte{bytes.Repeat([]byte{mysql.EOF_HEADER}, mysql.MaxPayloadLen+10), closingOK(0, 0, status, 3, "")}, 3, true},
		{"after a row of exactly one full frame", [][]byte{bytes.Repeat([]byte{mysql.EOF_HEADER}, mysql.MaxPayloadLen), closingOK(0, 0, status, 3, "")}, 3, true},
		{"counts of three bytes", [][]byte{closingOK(251, 65535, status, 4, "")}, 4, true},
		{"counts of four bytes", [][]byte{closingOK(65536, 1<<24-1, status, 5, "")}, 5, true},
		{"counts of nine bytes", [][]byte{closingOK(1<<24, 1<<63, status, 6, "")}, 6, true},
		{"with an info and session changes", [][]byte{closingOK(0, 0, status, 2, "\x04info\x07\x00\x05\x01a\x02ON")}, 2, true},
		{"the count of the last one, not the first", [][]byte{closingOK(0, 0, status, 9, ""), {1}, closingOK(0, 0, status, 0, "")}, 0, true},
		{"another status", [][]byte{closingOK(0, 0, status|8, 1, "")}, 0, false},
		{"an EOF", [][]byte{{mysql.EOF_HEADER, 7, 0, 2, 0x40}}, 0, false},
		{"an OK", [][]byte{append([]byte{mysql.OK_HEADER}, closingOK(0, 0, status, 1, "")[1:]...)}, 0, false},
		{"an error", [][]byte{append([]byte{mysql.ERR_HEADER}, closingOK(0, 0, status, 1, "")[1:]...)}, 0, false},
		{"cut before the count", [][]byte{closingOK(1<<24, 1, status, 1, "")[:13]}, 0, false},
		{"lengths of nine bytes and nothing after", [][]byte{{mysql.EOF_HEADER, 0xfe, 0, 0, 0, 0, 0, 0, 0, 0, 0xfe}}, 0, false},
		{"a packet after it", [][]byte{closingOK(0, 0, status, 1, ""), {1}}, 0, false},
	}
	for _, c := range cases {
		var wire []byte
		for _, p := range c.packets {
			wire = append(wire, frame(p)...)
		}
		readers := map[string]func() io.Reader{
			"whole": func() io.Reader { return bytes.NewReader(wire) },
			"data with the error": func() io.Reader {
				return iotest.DataErrReader(bytes.NewReader(wire))
			},
		}
		if len(wire) < 1<<20 {
			readers["a byte at a time"] = func() io.Reader { return iotest.OneByteReader(bytes.NewReader(wire)) }
		}
		for how, reader := range readers {
			p := &closingPacket{Conn: readerConn{r: reader()}}
			got, err := io.ReadAll(p)
			if err != nil || !bytes.Equal(got, wire) {
				t.Fatalf("%s, %s: the bytes read are not the bytes sent (%v)", c.name, how, err)
			}
			if n, known := p.warnings(status); n != c.want || known != c.known {
				t.Errorf("%s, %s: %d %v, want %d %v", c.name, how, n, known, c.want, c.known)
			}
		}
		// In two reads, whatever the second starts in the middle of.
		if len(wire) < 1<<20 {
			for cut := range wire {
				p := &closingPacket{}
				p.see(wire[:cut])
				p.see(wire[cut:])
				if n, known := p.warnings(status); n != c.want || known != c.known {
					t.Errorf("%s: in two reads, cut at %d: %d %v, want %d %v", c.name, cut, n, known, c.want, c.known)
				}
			}
		}
		// Every cut inside the last packet is a packet still on its way.
		if c.known {
			last := len(frame(c.packets[len(c.packets)-1]))
			for cut := len(wire) - last + 1; cut < len(wire); cut++ {
				p := &closingPacket{}
				p.see(wire[:cut])
				if n, known := p.warnings(status); known {
					t.Errorf("%s: cut at %d of %d: %d, want unknown", c.name, cut, len(wire), n)
				}
			}
		}
	}
}

// What it costs on a large result of small rows, read in 64 KiB pieces.
func BenchmarkClosingPacket_3457(b *testing.B) {
	row := frame([]byte("\x07example\x031.5"))
	piece := bytes.Repeat(row, 65536/len(row))
	rows := len(piece) / len(row)
	p := &closingPacket{}
	b.SetBytes(int64(len(piece)))
	for b.Loop() {
		p.see(piece)
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*rows), "ns/row")
}

// The count is read off the last packet of what one statement answered,
// which holds only while a statement answers with one result: the connection
// to the source never asks for several (closingPacket). Tracked or not.
func TestForwarder_asksForOneResultPerStatement_3457(t *testing.T) {
	for _, track := range []bool{false, true} {
		f, src := newTrackForwarder(t, "8.4.9", "")
		f.TrackSession = track
		if _, err := f.Forward(context.Background(), "SELECT 1", &BufferSink{}); err != nil {
			t.Fatal(err)
		}
		src.mu.Lock()
		asked := src.mc.Capability()
		src.mu.Unlock()
		if asked&mysql.CLIENT_PROTOCOL_41 == 0 {
			t.Fatalf("tracked %v: the handshake's capabilities were not read (%#x)", track, asked)
		}
		for _, c := range []uint32{mysql.CLIENT_MULTI_STATEMENTS, mysql.CLIENT_MULTI_RESULTS, mysql.CLIENT_PS_MULTI_RESULTS} {
			if asked&c != 0 {
				t.Errorf("tracked %v: the connection asks for %s", track, mysql.CapNames[c])
			}
		}
	}
}
