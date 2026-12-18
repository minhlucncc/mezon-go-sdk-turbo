package ws

import (
	"strconv"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
)

// DecodeReaction scans a raw Envelope frame and, if it carries a
// message_reaction_event (field 26), decodes it with the live MessageReaction
// layout (see BuildReactionEnvelope). ok=false means the frame is something
// else. Ids arrive as int64 varints live; a string-typed id (the pinned
// codegen's layout) is accepted too.
func DecodeReaction(frame []byte) (types.Reaction, bool, error) {
	b := frame
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return types.Reaction{}, false, protowire.ParseError(n)
		}
		b = b[n:]
		if num == envMessageReactionEvent && typ == protowire.BytesType {
			sub, sn := protowire.ConsumeBytes(b)
			if sn < 0 {
				return types.Reaction{}, false, protowire.ParseError(sn)
			}
			r, err := decodeReactionFields(sub)
			if err != nil {
				return types.Reaction{}, false, err
			}
			return r, true, nil
		}
		vn := protowire.ConsumeFieldValue(num, typ, b)
		if vn < 0 {
			return types.Reaction{}, false, protowire.ParseError(vn)
		}
		b = b[vn:]
	}
	return types.Reaction{}, false, nil
}

func decodeReactionFields(b []byte) (types.Reaction, error) {
	var r types.Reaction
	setID := func(num protowire.Number, v string) {
		switch num {
		case 2:
			r.EmojiID = v
		case 4:
			r.SenderID = v
		case 9:
			r.ChannelID = v
		case 10:
			r.MessageID = v
		case 11:
			r.ClanID = v
		case 13:
			r.MessageSenderID = v
		}
	}
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 {
			return r, protowire.ParseError(n)
		}
		b = b[n:]
		switch typ {
		case protowire.BytesType:
			v, n := protowire.ConsumeString(b)
			if n < 0 {
				return r, protowire.ParseError(n)
			}
			b = b[n:]
			switch num {
			case 1:
				r.ID = v
			case 3:
				r.Emoji = v
			case 5:
				r.SenderName = v
			case 6:
				r.SenderAvatar = v
			default:
				setID(num, v)
			}
		case protowire.VarintType:
			v, n := protowire.ConsumeVarint(b)
			if n < 0 {
				return r, protowire.ParseError(n)
			}
			b = b[n:]
			switch num {
			case 7:
				r.Removed = v != 0
			case 8:
				r.Count = int32(v)
			case 12:
				r.Mode = int32(v)
			case 14:
				r.IsPublic = v != 0
			default:
				if v != 0 {
					setID(num, strconv.FormatUint(v, 10))
				}
			}
		default:
			n = protowire.ConsumeFieldValue(num, typ, b)
			if n < 0 {
				return r, protowire.ParseError(n)
			}
			b = b[n:]
		}
	}
	return r, nil
}
