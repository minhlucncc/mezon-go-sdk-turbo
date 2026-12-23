package ws

import (
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"google.golang.org/protobuf/encoding/protowire"
)

// Mezon's API over the socket.
//
// Current Mezon clients (the web client's mezon-js transport and the bot
// mezon-sdk alike) no longer call /mezon.api.Mezon/<Method> over HTTP: they
// send an api_request_event (Envelope field 92) on the open socket and read
// the answer as raw frames. The HTTP route refuses a bot's session with 403
// for calls such as UploadAttachmentFile and GetAccount, while the same call
// over the socket is served.
//
// Request: Envelope{1 cid, 92 ApiRequestEvent{1 api_index i32, 2 api_name,
// 3 body (the method's protobuf request), 4 region i32}}.
//
// Answer: one or more raw frames, each [0xff][cid u16 BE][code u32 BE]
// [payload]: code's high 16 bits are the status (0 = ok), its low 16 bits are
// 0xff on the last frame. The payloads, concatenated and stripped of trailing
// zero padding, are the method's protobuf response.

const (
	envAPIRequest = 92

	rawPrefix    = 0xff
	rawHeaderLen = 7
	rawFin       = 0xff
)

// apiIndex is each method's index in Mezon's ApiNameEnum (the same in
// mezon-js transport.ts and mezon-sdk constants/api_name_enum.ts).
var apiIndex = map[string]int32{
	"ListChannelDescs":        0,
	"GetAccount":              1,
	"ListClanDescs":           2,
	"GetListEmojisByUserId":   16,
	"GetListStickersByUserId": 25,
	"UploadAttachmentFile":    62,
	"UpdateChannelMessage":    181,
}

// ErrUnknownAPI is a method the socket API table does not name.
var ErrUnknownAPI = errors.New("ws: unknown socket API")

// APIError is a socket API call the server answered with a non-zero status.
type APIError struct {
	Method  string
	Code    int
	Message string // Mezon's own words, when its answer carried them (c0244)
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("%s: status %d: %s", e.Method, e.Code, e.Message)
	}
	return fmt.Sprintf("%s: status %d", e.Method, e.Code)
}

type apiResult struct {
	code int
	body []byte
}

// BuildAPIRequestEnvelope is the api_request_event for one method call.
func BuildAPIRequestEnvelope(method string, body []byte) ([]byte, error) {
	idx, ok := apiIndex[method]
	if !ok {
		return nil, fmt.Errorf("%w: %s", ErrUnknownAPI, method)
	}
	var ev []byte
	if idx > 0 {
		ev = protowire.AppendVarint(protowire.AppendTag(ev, 1, protowire.VarintType), uint64(idx))
	}
	ev = appendStringField(ev, 2, method)
	if len(body) > 0 {
		ev = protowire.AppendBytes(protowire.AppendTag(ev, 3, protowire.BytesType), body)
	}
	return appendMessageField(nil, envAPIRequest, ev), nil
}

// parseRawFrame reads a raw API frame: its cid, status, last-frame flag and
// payload. ok is false for anything else (an Envelope).
func parseRawFrame(frame []byte) (cid uint16, code int, fin bool, payload []byte, ok bool) {
	if len(frame) < rawHeaderLen || frame[0] != rawPrefix {
		return 0, 0, false, nil, false
	}
	cid = binary.BigEndian.Uint16(frame[1:3])
	c := binary.BigEndian.Uint32(frame[3:7])
	return cid, int(c >> 16), c&0xffff == rawFin, frame[rawHeaderLen:], true
}

func trimZeroPadding(b []byte) []byte {
	end := len(b)
	for end > 0 && b[end-1] == 0 {
		end--
	}
	return b[:end]
}

// handleRaw collects a raw API frame; the last one resolves its caller.
func (c *Conn) handleRaw(frame []byte) bool {
	cid, code, fin, payload, ok := parseRawFrame(frame)
	if !ok {
		return false
	}
	c.apiMu.Lock()
	defer c.apiMu.Unlock()
	ch, waiting := c.apiPending[cid]
	if !waiting {
		return true // an answer nobody waits for any more (timed out)
	}
	c.apiChunks[cid] = append(c.apiChunks[cid], payload...)
	if !fin {
		return true
	}
	body := c.apiChunks[cid]
	delete(c.apiChunks, cid)
	delete(c.apiPending, cid)
	ch <- apiResult{code: code, body: body}
	return true
}

// CallAPI calls one Mezon API method over this socket and returns its
// protobuf response. body is the method's protobuf request (nil for none).
func (c *Conn) CallAPI(method string, body []byte, timeout time.Duration) ([]byte, error) {
	env, err := BuildAPIRequestEnvelope(method, body)
	if err != nil {
		return nil, err
	}
	// The answer names the request by the low 16 bits of its cid; skip 0.
	cid := c.pingCid.Add(1)
	for uint16(cid) == 0 {
		cid = c.pingCid.Add(1)
	}
	key := uint16(cid)
	ch := make(chan apiResult, 1)
	c.apiMu.Lock()
	if c.apiPending == nil {
		c.apiPending = make(map[uint16]chan apiResult)
		c.apiChunks = make(map[uint16][]byte)
	}
	c.apiPending[key] = ch
	c.apiMu.Unlock()
	// A refused call may be answered with an Error envelope, not a raw frame.
	refused := make(chan Ack, 1)
	c.ackMu.Lock()
	if c.pending == nil {
		c.pending = make(map[uint64]chan Ack)
	}
	c.pending[cid] = refused
	c.ackMu.Unlock()
	defer func() {
		c.ackMu.Lock()
		delete(c.pending, cid)
		c.ackMu.Unlock()
		c.apiMu.Lock()
		delete(c.apiPending, key)
		delete(c.apiChunks, key)
		c.apiMu.Unlock()
	}()
	if err := c.send(WithCid(cid, env)); err != nil {
		return nil, err
	}
	select {
	case r := <-ch:
		if r.code != 0 {
			return nil, &APIError{Method: method, Code: r.code}
		}
		return trimZeroPadding(r.body), nil
	case a := <-refused:
		if a.Err {
			return nil, &APIError{Method: method, Code: int(a.ErrCode), Message: a.ErrMessage}
		}
		return nil, nil
	case <-time.After(timeout):
		return nil, fmt.Errorf("%s: %w", method, ErrNoAck)
	}
}
