package ws

import (
	"bufio"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/url"
	"strings"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
)

// Mezon's API over the "abridged" TLS TCP transport — what the official bot
// SDK (mezon-sdk transport/abridged_tcp_adapter.ts) uses for both events and
// API calls. The websocket gateway relays messages but does not answer an
// api_request_event (live: no reply at all), so API calls a bot's session may
// not make over HTTP (UploadAttachmentFile) go here.
//
// Client → server:
//   - handshake: 0xef, len/4 (u8; or 0x7f + u24 LE when ≥ 0x7f), then the
//     session token zero-padded to a multiple of 4;
//   - an Envelope: len/4 (u8; or 0x7f + u24 LE), then the Envelope bytes with
//     its cid written LAST (field 1, int32) and zero-padded to a multiple of 4.
//
// Server → client frames, by their first byte:
//   - 0x00: pong, + cid u16;
//   - 0xff: API answer, + cid u16 BE, code u32 BE (status<<16 | 0xff on the
//     last frame), length u32 BE, payload;
//   - < 0x7f or 0x7f: an Envelope frame (as above) — skipped here;
//   - 0x82: an unmasked websocket frame — skipped here.

const (
	tcpPrefixExtended = 0x7f
	tcpRawHeaderLen   = 11
	tcpMaxAnswer      = 16 << 20
)

// TCPAddr turns a session's tcp_url ("host:port", "host" or a URL) into a
// dial address; port 443 when none is given.
func TCPAddr(tcpURL string) (string, string, error) {
	raw := strings.TrimSpace(tcpURL)
	if raw == "" {
		return "", "", fmt.Errorf("tcp api: no tcp_url")
	}
	if strings.Contains(raw, "://") {
		u, err := url.Parse(raw)
		if err != nil {
			return "", "", err
		}
		port := u.Port()
		if port == "" {
			port = "443"
		}
		return u.Hostname(), port, nil
	}
	if host, port, err := net.SplitHostPort(raw); err == nil {
		return host, port, nil
	}
	return raw, "443", nil
}

func lengthHeader(div4 int) []byte {
	if div4 < tcpPrefixExtended {
		return []byte{byte(div4)}
	}
	return []byte{tcpPrefixExtended, byte(div4), byte(div4 >> 8), byte(div4 >> 16)}
}

func padTo4(b []byte) []byte {
	if pad := (4 - len(b)%4) % 4; pad > 0 {
		b = append(b, make([]byte, pad)...)
	}
	return b
}

// TCPHandshake is the first frame on the connection: the session token.
func TCPHandshake(token string) []byte {
	payload := padTo4([]byte(token))
	return append(append([]byte{0xef}, lengthHeader(len(payload)/4)...), payload...)
}

// TCPEnvelopeFrame frames an Envelope (without a cid) with cid appended last.
func TCPEnvelopeFrame(env []byte, cid uint32) []byte {
	b := append([]byte(nil), env...)
	b = protowire.AppendVarint(protowire.AppendTag(b, 1, protowire.VarintType), uint64(int32(cid)))
	b = padTo4(b)
	return append(lengthHeader(len(b)/4), b...)
}

// readTCPAnswer reads frames until the last raw frame for cid and returns
// its status and the joined payload.
func readTCPAnswer(r *bufio.Reader, cid uint16) (int, []byte, error) {
	var body []byte
	for {
		lead, err := r.ReadByte()
		if err != nil {
			return 0, nil, err
		}
		switch {
		case lead == 0x00:
			if _, err := io.CopyN(io.Discard, r, 2); err != nil {
				return 0, nil, err
			}
		case lead == rawPrefix:
			hdr := make([]byte, tcpRawHeaderLen-1)
			if _, err := io.ReadFull(r, hdr); err != nil {
				return 0, nil, err
			}
			fcid := binary.BigEndian.Uint16(hdr[0:2])
			code := binary.BigEndian.Uint32(hdr[2:6])
			n := binary.BigEndian.Uint32(hdr[6:10])
			if n > tcpMaxAnswer {
				return 0, nil, fmt.Errorf("tcp api: answer of %d bytes", n)
			}
			payload := make([]byte, n)
			if _, err := io.ReadFull(r, payload); err != nil {
				return 0, nil, err
			}
			if fcid != cid {
				continue
			}
			body = append(body, payload...)
			if code&0xffff == rawFin {
				return int(code >> 16), body, nil
			}
		case lead < tcpPrefixExtended:
			if _, err := io.CopyN(io.Discard, r, int64(lead)*4); err != nil {
				return 0, nil, err
			}
		case lead == tcpPrefixExtended:
			l := make([]byte, 3)
			if _, err := io.ReadFull(r, l); err != nil {
				return 0, nil, err
			}
			n := int64(l[0]) | int64(l[1])<<8 | int64(l[2])<<16
			if _, err := io.CopyN(io.Discard, r, n*4); err != nil {
				return 0, nil, err
			}
		case lead == 0x82:
			b1, err := r.ReadByte()
			if err != nil {
				return 0, nil, err
			}
			n := int64(b1 & 0x7f)
			switch n {
			case 126:
				l := make([]byte, 2)
				if _, err := io.ReadFull(r, l); err != nil {
					return 0, nil, err
				}
				n = int64(binary.BigEndian.Uint16(l))
			case 127:
				l := make([]byte, 8)
				if _, err := io.ReadFull(r, l); err != nil {
					return 0, nil, err
				}
				n = int64(binary.BigEndian.Uint64(l))
			}
			if _, err := io.CopyN(io.Discard, r, n); err != nil {
				return 0, nil, err
			}
		default:
			return 0, nil, fmt.Errorf("tcp api: unexpected lead byte 0x%02x", lead)
		}
	}
}

// TLSConfig is used by CallAPITCP; tests replace it to trust a local server.
var TLSConfig = func(host string) *tls.Config { return &tls.Config{ServerName: host} }

// CallAPITCP opens a TLS connection to tcpURL as the session token, makes one
// Mezon API call and returns its protobuf answer. One connection per call:
// these calls are rare (an upload slot per reply image).
func CallAPITCP(ctx context.Context, tcpURL, token, method string, body []byte, timeout time.Duration) ([]byte, error) {
	answer, _, err := CallAPITCPTrace(ctx, tcpURL, token, method, body, timeout)
	return answer, err
}

// TCPFirstBytes is how much of the server's answer a TCPAttempt keeps.
const TCPFirstBytes = 64

// TCPAttempt is what one CallAPITCPTrace saw, for a diagnostic log line. It
// never holds the token.
type TCPAttempt struct {
	Addr       string // host:port dialed ("" when tcp_url did not parse)
	FirstBytes []byte // the first TCPFirstBytes bytes the server sent
	TimedOut   bool   // the deadline passed before the answer was complete
}

// firstBytes keeps the first TCPFirstBytes bytes read through it.
type firstBytes struct {
	r   io.Reader
	got []byte
}

func (f *firstBytes) Read(p []byte) (int, error) {
	n, err := f.r.Read(p)
	if room := TCPFirstBytes - len(f.got); room > 0 && n > 0 {
		f.got = append(f.got, p[:min(n, room)]...)
	}
	return n, err
}

// CallAPITCPTrace is CallAPITCP that also reports the address it dialed and
// the first bytes the server answered, so a failure can be told apart: no
// TLS, nothing at all (wrong port), an HTTP answer, or a Mezon frame.
func CallAPITCPTrace(ctx context.Context, tcpURL, token, method string, body []byte, timeout time.Duration) ([]byte, TCPAttempt, error) {
	var at TCPAttempt
	env, err := BuildAPIRequestEnvelope(method, body)
	if err != nil {
		return nil, at, err
	}
	host, port, err := TCPAddr(tcpURL)
	if err != nil {
		return nil, at, err
	}
	at.Addr = net.JoinHostPort(host, port)
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	d := tls.Dialer{Config: TLSConfig(host)}
	conn, err := d.DialContext(ctx, "tcp", at.Addr)
	if err != nil {
		at.TimedOut = ctx.Err() != nil
		return nil, at, fmt.Errorf("tcp api: dial %s: %w", at.Addr, err)
	}
	defer conn.Close()
	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	const cid = 1
	frame := append(TCPHandshake(token), TCPEnvelopeFrame(env, cid)...)
	if _, err := conn.Write(frame); err != nil {
		return nil, at, fmt.Errorf("tcp api: write: %w", err)
	}
	seen := &firstBytes{r: conn}
	status, answer, err := readTCPAnswer(bufio.NewReader(seen), cid)
	at.FirstBytes = seen.got
	if err != nil {
		var ne net.Error
		if ctx.Err() != nil || (errors.As(err, &ne) && ne.Timeout()) {
			at.TimedOut = true
			return nil, at, fmt.Errorf("%s: %w", method, ErrNoAck)
		}
		return nil, at, fmt.Errorf("tcp api: %s: %w", method, err)
	}
	if status != 0 {
		return nil, at, &APIError{Method: method, Code: status}
	}
	return trimZeroPadding(answer), at, nil
}
