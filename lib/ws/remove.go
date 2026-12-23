package ws

import (
	"time"

	"google.golang.org/protobuf/encoding/protowire"
)

// Deleting a message and sending one only some users see — what the official
// SDK's Message.delete() and TextChannel.sendEphemeral() put on the socket
// (socket.removeChatMessage / writeEphemeralMessage). Field numbers are the
// official JS SDK's compiled realtime protobuf (dist/esm/rtapi/realtime.js),
// with ids as int64 varints like every other live envelope (see wire.go).

const (
	envChannelMessageRemove = 10
	envEphemeralMessageSend = 79
)

// BuildRemoveEnvelope deletes a message.
//
// Live ChannelMessageRemove: 1 clan_id i64, 2 channel_id i64, 3 message_id
// i64, 4 mode i32, 5 is_public bool (has_attachment, topic_id, mentions and
// references are not needed to delete and are omitted).
func BuildRemoveEnvelope(clanID, channelID, messageID string, mode int32, isPublic bool) []byte {
	var msg []byte
	msg = appendVarintField(msg, 1, id(clanID))
	msg = appendVarintField(msg, 2, id(channelID))
	msg = appendVarintField(msg, 3, id(messageID))
	msg = appendVarintField(msg, 4, uint64(uint32(mode)))
	if isPublic {
		msg = appendVarintField(msg, 5, 1)
	}
	return appendMessageField(nil, envChannelMessageRemove, msg)
}

// BuildEphemeralEnvelope sends text that only receiverIDs see in the channel.
// The text becomes a content blob exactly as BuildSendEnvelope makes it.
func BuildEphemeralEnvelope(receiverIDs []string, channelID, clanID string, mode int32, isPublic bool, text string, opts SendOpts) []byte {
	return BuildEphemeralEnvelopeRaw(receiverIDs, channelID, clanID, mode, isPublic, BuildContentWith(text, opts.Emojis), opts)
}

// BuildEphemeralEnvelopeRaw is BuildEphemeralEnvelope with a PRE-BUILT content
// blob, sent as is.
//
// Live EphemeralMessageSend: 1 message ChannelMessageSend, 2 receiver_ids
// []i64 (packed).
func BuildEphemeralEnvelopeRaw(receiverIDs []string, channelID, clanID string, mode int32, isPublic bool, content string, opts SendOpts) []byte {
	var msg []byte
	msg = appendMessageField(msg, 1, sendMessage(channelID, clanID, mode, isPublic, content, opts))
	var ids []byte
	for _, r := range receiverIDs {
		ids = protowire.AppendVarint(ids, id(r))
	}
	msg = appendMessageField(msg, 2, ids)
	return appendMessageField(nil, envEphemeralMessageSend, msg)
}

// RemoveMessage deletes a message and waits up to timeout for the server to
// confirm. ErrNoAck means unconfirmed (the delete may have happened).
func (c *Conn) RemoveMessage(clanID, channelID, messageID string, mode int32, isPublic bool, timeout time.Duration) error {
	_, err := c.request(BuildRemoveEnvelope(clanID, channelID, messageID, mode, isPublic), timeout)
	return err
}

// SendEphemeral sends text only receiverIDs see, and waits up to timeout for
// the server's acknowledgement. The id is the message's when the server gave
// one ("" otherwise); ErrNoAck means unconfirmed.
func (c *Conn) SendEphemeral(receiverIDs []string, channelID, clanID string, mode int32, isPublic bool, text string, opts SendOpts, timeout time.Duration) (string, error) {
	a, err := c.request(BuildEphemeralEnvelope(receiverIDs, channelID, clanID, mode, isPublic, text, opts), timeout)
	if err != nil {
		return "", err
	}
	return a.MessageID, nil
}
