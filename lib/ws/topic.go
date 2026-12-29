package ws

import (
	"strconv"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
)

// envSdTopicEvent carries SdTopicEvent{1 id, 2 clan_id, 3 channel_id,
// 4 message_id, 5 user_id, …}, captured live when a member opened a topic.
const envSdTopicEvent = 66

// DecodeTopicOpened reads a raw Envelope frame as a topic being opened. ok is
// false for any other frame.
func DecodeTopicOpened(frame []byte) (types.TopicOpened, bool) {
	var o types.TopicOpened
	found := false
	walkVarints(frame, func(num protowire.Number, _ uint64, sub []byte) {
		if num != envSdTopicEvent || sub == nil {
			return
		}
		found = true
		walkVarints(sub, func(f protowire.Number, v uint64, b []byte) {
			if b != nil {
				return
			}
			id := strconv.FormatUint(v, 10)
			switch f {
			case 1:
				o.TopicID = id
			case 2:
				o.ClanID = id
			case 3:
				o.ChannelID = id
			case 4:
				o.MessageID = id
			case 5:
				o.UserID = id
			}
		})
	})
	return o, found && o.TopicID != "" && o.MessageID != ""
}
