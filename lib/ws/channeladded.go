package ws

import (
	"strconv"

	"google.golang.org/protobuf/encoding/protowire"
)

// envUserChannelAdded is Envelope.user_channel_added_event (mezon-js
// realtime.ts: tag 290 = field 36, length-delimited). Mezon sends it when users
// are added to a channel, a DM opened with the bot included.
//
// UserChannelAdded: 1 channel_desc (api.ChannelDescription), 2 users
// (repeated UserProfileRedis{1 user_id i64}), 4 clan_id i64.
// api.ChannelDescription: 1 clan_id, 3 channel_id, 6 type, 9 channel_private.
const envUserChannelAdded = 36

// ChannelAdded is a user_channel_added_event: users added to a channel.
type ChannelAdded struct {
	ClanID      string // "0" for a DM
	ChannelID   string
	ChannelType int32 // 3 = DM, 2 = group, 1 = text
	Private     bool
	UserIDs     []string
}

// Includes reports whether userID is among the users added.
func (a ChannelAdded) Includes(userID string) bool {
	for _, u := range a.UserIDs {
		if u == userID {
			return true
		}
	}
	return false
}

// DecodeChannelAdded reads a raw Envelope frame as a user_channel_added_event.
// ok is false for any other frame, or one that names no channel.
func DecodeChannelAdded(frame []byte) (ChannelAdded, bool) {
	var a ChannelAdded
	found := false
	var clan, descClan uint64
	walkVarints(frame, func(num protowire.Number, _ uint64, sub []byte) {
		if num != envUserChannelAdded || sub == nil {
			return
		}
		found = true
		walkVarints(sub, func(f protowire.Number, v uint64, b []byte) {
			switch {
			case f == 1 && b != nil: // channel_desc
				walkVarints(b, func(df protowire.Number, dv uint64, db []byte) {
					if db != nil {
						return
					}
					switch df {
					case 1:
						descClan = dv
					case 3:
						a.ChannelID = strconv.FormatUint(dv, 10)
					case 6:
						a.ChannelType = int32(dv)
					case 9:
						a.Private = dv != 0
					}
				})
			case f == 2 && b != nil: // users
				walkVarints(b, func(uf protowire.Number, uv uint64, ub []byte) {
					if uf == 1 && ub == nil {
						a.UserIDs = append(a.UserIDs, strconv.FormatUint(uv, 10))
					}
				})
			case f == 4 && b == nil:
				clan = v
			}
		})
	})
	if clan == 0 {
		clan = descClan
	}
	a.ClanID = strconv.FormatUint(clan, 10)
	return a, found && a.ChannelID != "" && a.ChannelID != "0"
}

// BuildChannelJoinTypedEnvelope assembles ChannelJoin with an explicit channel
// type: 1 clan_id, 2 channel_id, 3 channel_type, 4 is_public. A DM is clan 0
// (omitted) and channel_type 3.
func BuildChannelJoinTypedEnvelope(clanID, channelID string, channelType int32, isPublic bool) []byte {
	var inner []byte
	inner = appendVarintField(inner, 1, id(clanID))
	inner = appendVarintField(inner, 2, id(channelID))
	inner = appendVarintField(inner, 3, uint64(uint32(channelType)))
	if isPublic {
		inner = appendVarintField(inner, 4, 1)
	}
	return appendMessageField(nil, envChannelJoin, inner)
}
