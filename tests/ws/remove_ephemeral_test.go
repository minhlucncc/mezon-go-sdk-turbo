package ws_test

import (
	"bytes"
	"testing"

	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// The two envelopes the official JS SDK sends for Message.delete() and
// TextChannel.sendEphemeral() (socket.removeChatMessage / writeEphemeralMessage).
// The expected bytes are written by hand from its compiled protobuf
// (dist/esm/rtapi/realtime.js), not produced by running it:
//
//	Envelope:             10 channel_message_remove, 79 ephemeral_message_send
//	ChannelMessageRemove: 1 clan_id i64, 2 channel_id i64, 3 message_id i64,
//	                      4 mode i32, 5 is_public bool
//	EphemeralMessageSend: 1 message ChannelMessageSend, 2 receiver_ids []i64 (packed)
//	ChannelMessageSend:   1 clan_id, 2 channel_id, 3 content, 7 mode, 11 is_public
//
// Small ids keep every varint one byte, so each byte below can be read off the
// proto: tag = field<<3 | wire type (0 varint, 2 length-delimited).

func TestBuildRemoveEnvelopeMatchesTheJSProto(t *testing.T) {
	got := ws.BuildRemoveEnvelope("5", "6", "7", 2, true)
	want := []byte{
		0x52, 0x0a, // Envelope field 10 (channel_message_remove), 10 bytes
		0x08, 0x05, // 1 clan_id = 5
		0x10, 0x06, // 2 channel_id = 6
		0x18, 0x07, // 3 message_id = 7
		0x20, 0x02, // 4 mode = 2 (STREAM_MODE_CHANNEL)
		0x28, 0x01, // 5 is_public = true
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("remove envelope\n got % x\nwant % x", got, want)
	}
}

// In a DM there is no clan (0, omitted) and the channel is private (omitted).
func TestBuildRemoveEnvelopeInADM(t *testing.T) {
	got := ws.BuildRemoveEnvelope("", "6", "7", 4, false)
	want := []byte{0x52, 0x06, 0x10, 0x06, 0x18, 0x07, 0x20, 0x04}
	if !bytes.Equal(got, want) {
		t.Fatalf("dm remove envelope\n got % x\nwant % x", got, want)
	}
}

func TestBuildEphemeralEnvelopeMatchesTheJSProto(t *testing.T) {
	got := ws.BuildEphemeralEnvelopeRaw([]string{"8", "9"}, "6", "5", 2, true, `{"t":"hi"}`, ws.SendOpts{})
	content := []byte(`{"t":"hi"}`) // 10 bytes
	inner := append([]byte{0x08, 0x05, 0x10, 0x06, 0x1a, byte(len(content))}, content...)
	inner = append(inner, 0x38, 0x02, 0x58, 0x01)                // 7 mode = 2, 11 is_public = true
	body := append([]byte{0x0a, byte(len(inner))}, inner...)     // 1 message
	body = append(body, 0x12, 0x02, 0x08, 0x09)                  // 2 receiver_ids, packed [8, 9]
	want := append([]byte{0xfa, 0x04, byte(len(body))}, body...) // field 79: tag 634 = fa 04
	if !bytes.Equal(got, want) {
		t.Fatalf("ephemeral envelope\n got % x\nwant % x", got, want)
	}
}

// The text form wraps the text in the same content blob a send does.
func TestBuildEphemeralEnvelopeCarriesTheSendContent(t *testing.T) {
	plain := ws.BuildSendEnvelope("6", "5", 2, true, "hi **there**", ws.SendOpts{})
	eph := ws.BuildEphemeralEnvelope([]string{"8"}, "6", "5", 2, true, "hi **there**", ws.SendOpts{})
	// The send envelope is field 8 around the message; the ephemeral one nests
	// the same message bytes as its field 1.
	msg := plain[2:] // tag 0x42 + one-byte length
	if !bytes.Contains(eph, msg) {
		t.Fatalf("ephemeral message differs from the send message\n eph % x\nsend % x", eph, plain)
	}
}
