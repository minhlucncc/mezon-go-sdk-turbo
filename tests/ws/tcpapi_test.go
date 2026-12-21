package ws_test

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// Mezon's API over the TLS "abridged" TCP transport the official bot SDK uses.

type tcpSeen struct {
	token string
	cid   uint64
	index uint64
	name  string
	body  []byte
}

func readLen(t *testing.T, r *bufio.Reader, lead byte) int {
	if lead < 0x7f {
		return int(lead) * 4
	}
	l := make([]byte, 3)
	if _, err := io.ReadFull(r, l); err != nil {
		t.Error(err)
	}
	return (int(l[0]) | int(l[1])<<8 | int(l[2])<<16) * 4
}

func tcpRaw(cid uint16, status uint16, fin bool, payload []byte) []byte {
	f := make([]byte, 11)
	f[0] = 0xff
	binary.BigEndian.PutUint16(f[1:3], cid)
	code := uint32(status) << 16
	if fin {
		code |= 0xff
	}
	binary.BigEndian.PutUint32(f[3:7], code)
	binary.BigEndian.PutUint32(f[7:11], uint32(len(payload)))
	return append(f, payload...)
}

// fakeTCPNode accepts one connection, reads the handshake and one API
// request, and answers with a pong, an unrelated event frame, then the answer
// in two raw frames (the last zero-padded).
func fakeTCPNode(t *testing.T, seen chan<- tcpSeen, status uint16, answer []byte) string {
	t.Helper()
	s := httptest.NewUnstartedServer(nil)
	s.StartTLS()
	cert := s.TLS.Certificates[0]
	s.Close()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	prev := ws.TLSConfig
	ws.TLSConfig = func(string) *tls.Config { return &tls.Config{InsecureSkipVerify: true} }
	t.Cleanup(func() { ws.TLSConfig = prev })
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		r := bufio.NewReader(c)
		var got tcpSeen
		if b, _ := r.ReadByte(); b != 0xef {
			t.Errorf("handshake lead = %x", b)
			return
		}
		lead, _ := r.ReadByte()
		tok := make([]byte, readLen(t, r, lead))
		_, _ = io.ReadFull(r, tok)
		got.token = strings.TrimRight(string(tok), "\x00")
		lead, _ = r.ReadByte()
		env := make([]byte, readLen(t, r, lead))
		_, _ = io.ReadFull(r, env)
		for b := env; len(b) > 0 && b[0] != 0; {
			num, typ, n := protowire.ConsumeTag(b)
			b = b[n:]
			if typ == protowire.VarintType {
				v, vn := protowire.ConsumeVarint(b)
				b = b[vn:]
				if num == 1 {
					got.cid = v
				}
				continue
			}
			v, vn := protowire.ConsumeBytes(b)
			b = b[vn:]
			if num != 92 {
				continue
			}
			for e := v; len(e) > 0; {
				f, ft, fn := protowire.ConsumeTag(e)
				e = e[fn:]
				if ft == protowire.VarintType {
					x, xn := protowire.ConsumeVarint(e)
					e = e[xn:]
					got.index = x
					continue
				}
				x, xn := protowire.ConsumeBytes(e)
				e = e[xn:]
				if f == 2 {
					got.name = string(x)
				} else if f == 3 {
					got.body = append([]byte(nil), x...)
				}
			}
		}
		seen <- got
		cid := uint16(got.cid)
		half := len(answer) / 2
		out := []byte{0x00, 0x00, 0x07}     // a pong
		out = append(out, 0x01, 1, 2, 3, 4) // an unrelated event frame (4 bytes)
		out = append(out, tcpRaw(cid, status, false, answer[:half])...)
		out = append(out, tcpRaw(cid, status, true, append(append([]byte(nil), answer[half:]...), 0, 0))...)
		_, _ = c.Write(out)
		time.Sleep(200 * time.Millisecond)
	}()
	return ln.Addr().String()
}

func TestCallAPITCP(t *testing.T) {
	answer := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), "0/1840_chart.png")
	answer = protowire.AppendString(protowire.AppendTag(answer, 2, protowire.BytesType), "https://s3.test/put?sig=x")
	seen := make(chan tcpSeen, 1)
	addr := fakeTCPNode(t, seen, 0, answer)

	got, err := ws.CallAPITCP(context.Background(), addr, "sess-token", "UploadAttachmentFile", []byte("\x0a\x01a"), 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(answer) {
		t.Fatalf("answer = %x, want %x", got, answer)
	}
	s := <-seen
	if s.token != "sess-token" || s.index != 62 || s.name != "UploadAttachmentFile" || string(s.body) != "\x0a\x01a" || s.cid != 1 {
		t.Fatalf("request = %+v", s)
	}
}

func TestCallAPITCPReportsTheStatus(t *testing.T) {
	seen := make(chan tcpSeen, 1)
	addr := fakeTCPNode(t, seen, 9, []byte{0x08})
	_, err := ws.CallAPITCP(context.Background(), addr, "tok", "UploadAttachmentFile", nil, 3*time.Second)
	var apiErr *ws.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != 9 {
		t.Fatalf("err = %v, want status 9", err)
	}
}

func TestTCPFraming(t *testing.T) {
	if h := ws.TCPHandshake("abcde"); h[0] != 0xef || h[1] != 2 || len(h) != 2+8 {
		t.Fatalf("short handshake = %x", h)
	}
	long := strings.Repeat("x", 600) // 150 words: the extended length form
	if h := ws.TCPHandshake(long); h[1] != 0x7f || int(h[2])|int(h[3])<<8|int(h[4])<<16 != 150 {
		t.Fatalf("long handshake header = %x", h[:5])
	}
	f := ws.TCPEnvelopeFrame([]byte{0xe2, 0x05, 0x00}, 5)
	if int(f[0])*4 != len(f)-1 || len(f[1:])%4 != 0 {
		t.Fatalf("envelope frame = %x", f)
	}
	for in, want := range map[string]string{
		"tcp.mezon.ai:7443":         "tcp.mezon.ai|7443",
		"tcp.mezon.ai":              "tcp.mezon.ai|443",
		"https://tcp.mezon.ai:8443": "tcp.mezon.ai|8443",
	} {
		h, p, err := ws.TCPAddr(in)
		if err != nil || h+"|"+p != want {
			t.Errorf("TCPAddr(%q) = %q %q %v", in, h, p, err)
		}
	}
	if _, _, err := ws.TCPAddr(""); err == nil {
		t.Error("an empty tcp_url was accepted")
	}
}

// c0239 — a failed call reports what the server sent first, so a wrong port
// (an HTTP server) is told apart from silence.
func TestCallAPITCPTraceKeepsTheFirstBytes(t *testing.T) {
	s := httptest.NewUnstartedServer(nil)
	s.StartTLS()
	cert := s.TLS.Certificates[0]
	s.Close()
	ln, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	prev := ws.TLSConfig
	ws.TLSConfig = func(string) *tls.Config { return &tls.Config{InsecureSkipVerify: true} }
	defer func() { ws.TLSConfig = prev }()
	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		_, _ = c.Read(make([]byte, 512))
		_, _ = c.Write([]byte("HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n" + strings.Repeat("x", 100)))
	}()
	_, at, err := ws.CallAPITCPTrace(context.Background(), ln.Addr().String(), "tok", "UploadAttachmentFile", nil, 3*time.Second)
	if err == nil {
		t.Fatal("an HTTP answer was accepted")
	}
	if at.Addr != ln.Addr().String() || !strings.HasPrefix(string(at.FirstBytes), "HTTP/1.1 400") || len(at.FirstBytes) != ws.TCPFirstBytes {
		t.Fatalf("attempt = %+v", at)
	}
}
