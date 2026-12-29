package ws_test

import (
	"encoding/binary"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// Mezon's API over the socket, as the current clients call it: the HTTP route
// answers a bot's session 403 for UploadAttachmentFile.

type apiCall struct {
	cid   uint64
	index uint64
	name  string
	body  []byte
}

func rawFrame(cid uint16, status uint16, fin bool, payload []byte) []byte {
	f := make([]byte, 7, 7+len(payload))
	f[0] = 0xff
	binary.BigEndian.PutUint16(f[1:3], cid)
	code := uint32(status) << 16
	if fin {
		code |= 0xff
	}
	binary.BigEndian.PutUint32(f[3:7], code)
	return append(f, payload...)
}

// fakeAPI answers every api_request_event with answer(call) split into two
// raw frames, the last one padded with zeros as the server pads them.
func fakeAPI(t *testing.T, calls chan<- apiCall, status uint16, answer []byte, silent bool) *httptest.Server {
	up := websocket.Upgrader{Subprotocols: []string{"protobuf"}}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			_, data, err := c.ReadMessage()
			if err != nil {
				return
			}
			var call apiCall
			found := false
			for b := data; len(b) > 0; {
				num, typ, n := protowire.ConsumeTag(b)
				b = b[n:]
				if typ == protowire.VarintType {
					v, vn := protowire.ConsumeVarint(b)
					b = b[vn:]
					if num == 1 {
						call.cid = v
					}
					continue
				}
				v, vn := protowire.ConsumeBytes(b)
				b = b[vn:]
				if num != 92 {
					continue
				}
				found = true
				for e := v; len(e) > 0; {
					f, ft, fn := protowire.ConsumeTag(e)
					e = e[fn:]
					if ft == protowire.VarintType {
						x, xn := protowire.ConsumeVarint(e)
						e = e[xn:]
						call.index = x
						continue
					}
					x, xn := protowire.ConsumeBytes(e)
					e = e[xn:]
					if f == 2 {
						call.name = string(x)
					} else if f == 3 {
						call.body = append([]byte(nil), x...)
					}
				}
			}
			if !found {
				continue
			}
			calls <- call
			if silent {
				continue
			}
			key := uint16(call.cid)
			half := len(answer) / 2
			_ = c.WriteMessage(websocket.BinaryMessage, rawFrame(key, status, false, answer[:half]))
			_ = c.WriteMessage(websocket.BinaryMessage, rawFrame(key, status, true, append(append([]byte(nil), answer[half:]...), 0, 0)))
		}
	}))
}

func TestCallAPIOverTheSocket(t *testing.T) {
	answer := protowire.AppendString(protowire.AppendTag(nil, 1, protowire.BytesType), "0/1840_chart.png")
	answer = protowire.AppendString(protowire.AppendTag(answer, 2, protowire.BytesType), "https://s3.test/put?sig=x")
	calls := make(chan apiCall, 1)
	srv := fakeAPI(t, calls, 0, answer, false)
	defer srv.Close()
	c := dial(t, srv)

	got, err := c.CallAPI("UploadAttachmentFile", []byte{0x0a, 0x01, 'a'}, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(answer) {
		t.Fatalf("answer = %x, want %x (chunks joined, padding trimmed)", got, answer)
	}
	call := <-calls
	if call.index != 62 || call.name != "UploadAttachmentFile" || string(call.body) != "\x0a\x01a" || call.cid == 0 {
		t.Fatalf("request = %+v", call)
	}
}

func TestCallAPIReportsTheServersStatus(t *testing.T) {
	calls := make(chan apiCall, 1)
	srv := fakeAPI(t, calls, 7, []byte{0x08}, false)
	defer srv.Close()
	c := dial(t, srv)
	_, err := c.CallAPI("GetAccount", nil, 2*time.Second)
	var apiErr *ws.APIError
	if !errors.As(err, &apiErr) || apiErr.Code != 7 {
		t.Fatalf("err = %v, want status 7", err)
	}
}

// Mezon ignores an edit sent as a channel_message_update event: it takes one
// only as the UpdateChannelMessage call its own clients make.
func TestAnEditIsAnAPICall(t *testing.T) {
	calls := make(chan apiCall, 1)
	srv := fakeAPI(t, calls, 0, nil, false)
	defer srv.Close()
	c := dial(t, srv)
	if err := c.UpdateContent("22", "11", "333", 2, true, cardBlob, 2*time.Second); err != nil {
		t.Fatal(err)
	}
	call := <-calls
	if call.name != "UpdateChannelMessage" || call.index != 181 {
		t.Fatalf("call = %s (%d)", call.name, call.index)
	}
	env := protowire.AppendBytes(protowire.AppendTag(nil, 9, protowire.BytesType), call.body)
	if got := innerString(t, env, 4); got != cardBlob {
		t.Fatalf("content = %q", got)
	}
}

func TestCallAPITimesOutWithoutAnAnswer(t *testing.T) {
	calls := make(chan apiCall, 1)
	srv := fakeAPI(t, calls, 0, nil, true)
	defer srv.Close()
	c := dial(t, srv)
	if _, err := c.CallAPI("GetAccount", nil, 200*time.Millisecond); !errors.Is(err, ws.ErrNoAck) {
		t.Fatalf("err = %v, want ErrNoAck", err)
	}
}

func TestAnUnknownMethodIsRefusedLocally(t *testing.T) {
	if _, err := ws.BuildAPIRequestEnvelope("NoSuchMethod", nil); !errors.Is(err, ws.ErrUnknownAPI) {
		t.Fatalf("err = %v", err)
	}
}
