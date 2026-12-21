package ws_test

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// liveButtonClick builds a MessageButtonClicked with the live layout (mezon-sdk
// 1.8.3): 1 message_id i64, 2 channel_id i64, 3 button_id str, 4 sender_id i64,
// 5 user_id i64, 6 extra_data str. With strIDs the ids are strings, the pinned
// codegen's (v0.0.34) layout.
func liveButtonClick(strIDs bool) []byte {
	str := func(b []byte, num protowire.Number, v string) []byte {
		return protowire.AppendString(protowire.AppendTag(b, num, protowire.BytesType), v)
	}
	id := func(b []byte, num protowire.Number, v uint64, s string) []byte {
		if strIDs {
			return str(b, num, s)
		}
		return protowire.AppendVarint(protowire.AppendTag(b, num, protowire.VarintType), v)
	}
	var m []byte
	m = id(m, 1, 333, "333")
	m = id(m, 2, 222, "222")
	m = str(m, 3, "mq:ab12cd:0:B")
	m = id(m, 4, 999, "999")
	m = id(m, 5, 555, "555")
	m = str(m, 6, "42")
	return protowire.AppendBytes(protowire.AppendTag(nil, 60, protowire.BytesType), m)
}

func TestDecodeButtonClick(t *testing.T) {
	for _, strIDs := range []bool{false, true} {
		c, ok, err := ws.DecodeButtonClick(liveButtonClick(strIDs))
		if err != nil || !ok {
			t.Fatalf("strIDs=%v: expected a click, ok=%v err=%v", strIDs, ok, err)
		}
		if c.MessageID != "333" || c.ChannelID != "222" || c.ButtonID != "mq:ab12cd:0:B" ||
			c.SenderID != "999" || c.UserID != "555" || c.ExtraData != "42" {
			t.Fatalf("strIDs=%v: decoded %+v", strIDs, c)
		}
	}
}

func TestDecodeButtonClickIgnoresOtherFrames(t *testing.T) {
	if _, ok, err := ws.DecodeButtonClick(reactionFrame(0, "🇦", 555, false)); ok || err != nil {
		t.Fatalf("a reaction frame decoded as a click: ok=%v err=%v", ok, err)
	}
}

func TestAButtonClickAsAMessageIsFromTheClicker(t *testing.T) {
	c, _, _ := ws.DecodeButtonClick(liveButtonClick(false))
	m := c.AsMessage()
	if m.SenderID != "555" || m.MessageID != "333" || m.ChannelID != "222" || m.Button == nil || m.Button.ButtonID != "mq:ab12cd:0:B" {
		t.Fatalf("as message: %+v", m)
	}
}
