package ws

import (
	"strconv"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
)

// envMessageButtonClicked is Envelope field 60 (mezon-sdk 1.8.3 realtime.proto).
const envMessageButtonClicked = 60

// DecodeButtonClick scans a raw Envelope frame and, if it carries a
// message_button_clicked (field 60), decodes it with the live layout:
// 1 message_id i64, 2 channel_id i64, 3 button_id str, 4 sender_id i64,
// 5 user_id i64, 6 extra_data str. String-typed ids (the pinned codegen's
// layout) are accepted too. ok=false means the frame is something else.
func DecodeButtonClick(frame []byte) (types.ButtonClick, bool, error) {
	b := frame
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return types.ButtonClick{}, false, protowire.ParseError(n)
		}
		b = b[n:]
		if num == envMessageButtonClicked && typ == protowire.BytesType {
			sub, sn := protowire.ConsumeBytes(b)
			if sn < 0 {
				return types.ButtonClick{}, false, protowire.ParseError(sn)
			}
			c, err := decodeButtonFields(sub)
			if err != nil {
				return types.ButtonClick{}, false, err
			}
			return c, true, nil
		}
		vn := protowire.ConsumeFieldValue(num, typ, b)
		if vn < 0 {
			return types.ButtonClick{}, false, protowire.ParseError(vn)
		}
		b = b[vn:]
	}
	return types.ButtonClick{}, false, nil
}

func decodeButtonFields(b []byte) (types.ButtonClick, error) {
	var c types.ButtonClick
	set := func(num protowire.Number, v string) {
		switch num {
		case 1:
			c.MessageID = v
		case 2:
			c.ChannelID = v
		case 3:
			c.ButtonID = v
		case 4:
			c.SenderID = v
		case 5:
			c.UserID = v
		case 6:
			c.ExtraData = v
		}
	}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return c, protowire.ParseError(n)
		}
		b = b[n:]
		switch typ {
		case protowire.BytesType:
			v, n := protowire.ConsumeString(b)
			if n < 0 {
				return c, protowire.ParseError(n)
			}
			b = b[n:]
			set(num, v)
		case protowire.VarintType:
			v, n := protowire.ConsumeVarint(b)
			if n < 0 {
				return c, protowire.ParseError(n)
			}
			b = b[n:]
			if num != 3 && num != 6 {
				set(num, strconv.FormatUint(v, 10))
			}
		default:
			n = protowire.ConsumeFieldValue(num, typ, b)
			if n < 0 {
				return c, protowire.ParseError(n)
			}
			b = b[n:]
		}
	}
	return c, nil
}

// BuildButtonClickEnvelope encodes a click with the live layout — what Mezon
// sends a bot, for fakes and probes. userID is who clicked.
func BuildButtonClickEnvelope(messageID, channelID, buttonID, userID string) []byte {
	var m []byte
	m = appendVarintField(m, 1, id(messageID))
	m = appendVarintField(m, 2, id(channelID))
	m = appendStringField(m, 3, buttonID)
	m = appendVarintField(m, 5, id(userID))
	return appendMessageField(nil, envMessageButtonClicked, m)
}
