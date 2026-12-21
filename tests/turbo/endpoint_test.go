package turbo_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"encoding/json"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/rest"
	"github.com/mezon/mezon-go-sdk-turbo/lib/tier"
	turbo "github.com/mezon/mezon-go-sdk-turbo/lib/turbo"
	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// c0239 — live, an upload over TLS TCP to the login answer's tcp_url
// (sock3.mezon.ai, no port, so :443) timed out. The official bot SDK, when its
// connection fails, asks the gateway GET /v2/healthy/endpoint (Bearer
// session_id) and dials the tcp_url that names. These tests model that.

const (
	epAPIKey    = "raw-api-key-SECRET"
	epToken     = "session-jwt-SECRET"
	epSessionID = "session-id-SECRET"
)

// gateway fakes login, the healthy endpoint and the presigned PUT.
type gateway struct {
	loginTCP, healthyTCP string
	mu                   sync.Mutex
	healthyAsks          int
	healthyBearer        string
	puts                 int
}

func (g *gateway) serve(t *testing.T) *httptest.Server {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		g.mu.Lock()
		defer g.mu.Unlock()
		switch {
		case r.URL.Path == "/v2/apps/authenticate/token":
			_ = json.NewEncoder(w).Encode(map[string]string{
				"token": epToken, "session_id": epSessionID, "api_url": "http://" + r.Host,
				"ws_url": "sock.test", "tcp_url": g.loginTCP,
			})
		case r.URL.Path == "/v2/healthy/endpoint":
			g.healthyAsks++
			g.healthyBearer = r.Header.Get("Authorization")
			_ = json.NewEncoder(w).Encode(map[string]string{
				"tcp_url": g.healthyTCP, "session_id": epSessionID, "token": epToken,
			})
		case r.Method == http.MethodPut && r.URL.Path == "/put":
			g.puts++
		default:
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

// refusedAddr is a local address nothing listens on: a dial is refused.
func refusedAddr(t *testing.T) string {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

// uploadNode is a TLS node that answers every API request with an upload
// slot whose PUT URL is putURL; tokens records the handshake tokens. Like
// Mezon's node it keeps nothing that came with the handshake, answers pings,
// and (c0242) refuses the first `refuse` handshakes with HTTP 401 and a close.
func uploadNode(t *testing.T, putURL string, tokens chan<- string, refuse ...int) string {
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
	answer := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), "0/1/chart.png")
	answer = protowire.AppendString(protowire.AppendTag(answer, 2, protowire.BytesType), putURL)
	var mu sync.Mutex
	refusals := 0
	if len(refuse) > 0 {
		refusals = refuse[0]
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				buf := make([]byte, 4096)
				n, _ := c.Read(buf)
				if n > 2 && buf[0] == 0xef {
					tokens <- strings.TrimRight(string(buf[2:2+int(buf[1])*4]), "\x00")
				}
				mu.Lock()
				refused := refusals > 0
				if refused {
					refusals--
				}
				mu.Unlock()
				if refused {
					_, _ = c.Write([]byte("HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n"))
					return
				}
				r := bufio.NewReader(c)
				for {
					lead, err := r.ReadByte()
					if err != nil {
						return
					}
					if lead == 0x00 {
						cid := make([]byte, 2)
						if _, err := io.ReadFull(r, cid); err != nil {
							return
						}
						_, _ = c.Write(append([]byte{0x00}, cid...))
						continue
					}
					if _, err := io.CopyN(io.Discard, r, int64(lead)*4); err != nil {
						return
					}
					f := make([]byte, 11)
					f[0] = 0xff
					binary.BigEndian.PutUint16(f[1:3], 1)
					binary.BigEndian.PutUint32(f[3:7], 0xff)
					binary.BigEndian.PutUint32(f[7:11], uint32(len(answer)))
					_, _ = c.Write(append(f, answer...))
				}
			}(c)
		}
	}()
	return ln.Addr().String()
}

func newUploadEngine(t *testing.T, srvURL string) *turbo.Engine {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	cfg := turbo.Config{Tier: tier.Config{MaxHot: 1, Tick: time.Second}, PollRPS: 10, PollWorkers: 1,
		StateTTL: time.Hour, DedupCap: 16}
	return turbo.New(cfg, rdb, rest.New(srvURL), func(types.BotRef, types.Message) {})
}

var epBot = types.BotRef{KeyID: "k1", BotUserID: "2133083055798095872", BotToken: epAPIKey}

func captureLog(t *testing.T) *bytes.Buffer {
	var buf bytes.Buffer
	prevOut, prevFlags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	t.Cleanup(func() { log.SetOutput(prevOut); log.SetFlags(prevFlags) })
	return &buf
}

func TestUploadAsksTheGatewayWhenTheSessionNodeFails(t *testing.T) {
	g := &gateway{loginTCP: refusedAddr(t)}
	srv := g.serve(t)
	tokens := make(chan string, 4)
	g.healthyTCP = uploadNode(t, srv.URL+"/put", tokens)
	logs := captureLog(t)
	e := newUploadEngine(t, srv.URL)

	url, err := e.UploadAttachment(context.Background(), epBot, "2133083433100906496", "chart.png", "image", []byte("png"), 1, 1)
	if err != nil {
		t.Fatalf("upload: %v\nlog:\n%s", err, logs)
	}
	if url != rest.CDNMezon+"/0/1/chart.png" {
		t.Fatalf("url = %q", url)
	}
	if tok := <-tokens; tok != epToken {
		t.Fatalf("handshake token = %q, want the session token", tok)
	}
	g.mu.Lock()
	asks, bearer, puts := g.healthyAsks, g.healthyBearer, g.puts
	g.mu.Unlock()
	if asks != 1 || bearer != "Bearer "+epSessionID || puts != 1 {
		t.Fatalf("healthy asks=%d bearer=%q puts=%d", asks, bearer, puts)
	}
	if !strings.Contains(logs.String(), "dialed "+g.loginTCP) {
		t.Fatalf("the failed first attempt was not logged:\n%s", logs)
	}

	// The gateway's answer is cached: the next upload goes straight there.
	logs.Reset()
	if _, err := e.UploadAttachment(context.Background(), epBot, "2133083433100906496", "b.png", "image", []byte("png"), 1, 1); err != nil {
		t.Fatal(err)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.healthyAsks != 1 || g.puts != 2 {
		t.Fatalf("second upload: healthy asks=%d puts=%d", g.healthyAsks, g.puts)
	}
	if strings.Contains(logs.String(), "failed") {
		t.Fatalf("second upload logged a failure:\n%s", logs)
	}
}

func TestUploadLogsEachFailedAttemptWithoutCredentials(t *testing.T) {
	g := &gateway{loginTCP: refusedAddr(t), healthyTCP: refusedAddr(t)}
	srv := g.serve(t)
	logs := captureLog(t)
	e := newUploadEngine(t, srv.URL)

	_, err := e.UploadAttachment(context.Background(), epBot, "1", "chart.png", "image", []byte("png"), 1, 1)
	if err == nil {
		t.Fatal("upload succeeded with no node answering")
	}
	out := logs.String()
	lines := 0
	for _, l := range strings.Split(out, "\n") {
		if strings.Contains(l, "tcp api: UploadAttachmentFile failed") {
			lines++
			if !strings.Contains(l, "sent the session token") {
				t.Errorf("line names no token kind: %s", l)
			}
		}
	}
	if lines != 2 {
		t.Fatalf("failed-attempt lines = %d, want 2:\n%s", lines, out)
	}
	for _, addr := range []string{g.loginTCP, g.healthyTCP} {
		if !strings.Contains(out, "dialed "+addr) {
			t.Errorf("no attempt at %s logged", addr)
		}
	}
	if !strings.Contains(out, `tcp_url="`+g.healthyTCP+`"`) || !strings.Contains(out, "session_id=<") {
		t.Errorf("the healthy endpoint answer is not in the log, redacted:\n%s", out)
	}
	// c0243 — the error alone says where each attempt went and what came
	// back, so the worker's upload probe can report it without the log.
	for _, addr := range []string{g.loginTCP, g.healthyTCP} {
		if !strings.Contains(err.Error(), "dialed "+addr) {
			t.Errorf("the error does not name the attempt at %s: %v", addr, err)
		}
	}
	if !strings.Contains(err.Error(), "server: ") {
		t.Errorf("the error does not say what the node answered: %v", err)
	}
	for _, secret := range []string{epAPIKey, epToken, epSessionID} {
		if strings.Contains(out, secret) || strings.Contains(err.Error(), secret) {
			t.Fatalf("a credential reached the log or error:\n%s\n%v", out, err)
		}
	}
}

// c0242 — a node that refuses the session token (HTTP 401, then a close) gets
// a fresh session and one more try at the same node.
func TestUploadExchangesTheSessionWhenTheNodeRefusesItsToken(t *testing.T) {
	g := &gateway{}
	srv := g.serve(t)
	tokens := make(chan string, 4)
	g.loginTCP = uploadNode(t, srv.URL+"/put", tokens, 1)
	logs := captureLog(t)
	e := newUploadEngine(t, srv.URL)

	if _, err := e.UploadAttachment(context.Background(), epBot, "1", "chart.png", "image", []byte("png"), 1, 1); err != nil {
		t.Fatalf("upload after a refused token: %v\nlog:\n%s", err, logs)
	}
	if len(tokens) != 2 {
		t.Fatalf("handshakes = %d, want 2 (refused, then the fresh session)", len(tokens))
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.healthyAsks != 0 || g.puts != 1 {
		t.Fatalf("healthy asks=%d puts=%d: a refused token is not a dead node", g.healthyAsks, g.puts)
	}
	if !strings.Contains(logs.String(), "HTTP/1.1 401") {
		t.Fatalf("the refusal was not logged:\n%s", logs)
	}
}
