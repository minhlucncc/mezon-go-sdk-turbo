package ws

import (
	"strconv"

	"google.golang.org/protobuf/encoding/protowire"
)

// Request/acknowledge: a frame sent with a cid (Envelope field 1) is answered
// by the server with an Envelope carrying the same cid and either a
// channel_message_ack (field 7) or an error (field 12). The ack is the only
// place the server tells us the id of a message we sent — which is what a
// later edit of that message needs.

const (
	envChannelMessageAck    = 7
	envChannelMessageUpdate = 9
)

// Ack is one server reply to a cid'd request.
type Ack struct {
	Cid       uint64
	MessageID string // the sent/edited message's id, when the server gave one
	Err       bool   // the server answered with an Error envelope
	// ErrCode/ErrMessage are the Error envelope's code and message (live
	// Error: 1 code i32, 2 message str) — why the server refused, which a
	// bare "rejected" hides.
	ErrCode    int32
	ErrMessage string
}

// DecodeAck reports whether frame is a reply to a cid'd request. It reads only
// the Envelope's cid, channel_message_ack and error fields.
//
// Live ChannelMessageAck: 1 channel_id, 2 message_id. Ids are int64 varints on
// the live server (see wire.go); a string-encoded id is accepted too, so a
// server that moves to the codegen's string ids does not silently lose acks.
func DecodeAck(frame []byte) (Ack, bool) {
	var a Ack
	var hasCid, hasReply bool
	walkVarints(frame, func(num protowire.Number, v uint64, sub []byte) {
		switch {
		case num == 1 && sub == nil:
			a.Cid, hasCid = v, true
		case num == 1 && sub != nil:
			if n, err := strconv.ParseUint(string(sub), 10, 64); err == nil {
				a.Cid, hasCid = n, true
			}
		case num == envChannelMessageAck && sub != nil:
			hasReply = true
			walkVarints(sub, func(f protowire.Number, fv uint64, fs []byte) {
				if f != 2 {
					return
				}
				if fs == nil {
					a.MessageID = strconv.FormatUint(fv, 10)
				} else {
					a.MessageID = string(fs)
				}
			})
		case num == envError && sub != nil:
			hasReply, a.Err = true, true
			walkVarints(sub, func(f protowire.Number, fv uint64, fs []byte) {
				switch {
				case f == 1 && fs == nil:
					a.ErrCode = int32(fv)
				case f == 2 && fs != nil:
					a.ErrMessage = string(fs)
				}
			})
		}
	})
	return a, hasCid && hasReply
}

// WithCid prefixes an envelope with a request cid, so the server acknowledges
// it. The envelopes built in wire.go carry no cid; an Envelope's fields may
// appear in any order, so prefixing is equivalent to setting field 1.
func WithCid(cid uint64, env []byte) []byte {
	return append(appendVarintField(nil, 1, cid), env...)
}

// BuildUpdateEnvelope edits a message this bot sent earlier.
//
// Live ChannelMessageUpdate: 1 clan_id i64, 2 channel_id i64, 3 message_id
// i64, 4 content str, 6 attachments []MessageAttachment, 7 mode i32, 8 is_public bool, 9 hide_editted bool.
// hide_editted is set: the edit replaces a "working on it" placeholder with
// the answer it promised, and an "(edited)" badge on that would be noise.
func BuildUpdateEnvelope(channelID, clanID, messageID string, mode int32, isPublic bool, text string) []byte {
	return BuildUpdateEnvelopeOpts(channelID, clanID, messageID, mode, isPublic, text, SendOpts{})
}

// BuildUpdateEnvelopeOpts is BuildUpdateEnvelope with the message's custom
// emoji and attachments (ChannelMessageUpdate field 6). Ref, Mentions and
// MentionEveryone are not part of an edit and are ignored.
func BuildUpdateEnvelopeOpts(channelID, clanID, messageID string, mode int32, isPublic bool, text string, opts SendOpts) []byte {
	return buildUpdate(channelID, clanID, messageID, mode, isPublic, BuildContentWith(text, opts.Emojis), opts)
}

// BuildUpdateEnvelopeContent edits a message into a PRE-BUILT content blob,
// sent as is (c0242: a card with an embed and buttons).
func BuildUpdateEnvelopeContent(channelID, clanID, messageID string, mode int32, isPublic bool, content string) []byte {
	return buildUpdate(channelID, clanID, messageID, mode, isPublic, content, SendOpts{})
}

func buildUpdate(channelID, clanID, messageID string, mode int32, isPublic bool, content string, opts SendOpts) []byte {
	return appendMessageField(nil, envChannelMessageUpdate, updateBody(channelID, clanID, messageID, mode, isPublic, content, opts))
}

// updateBody is the ChannelMessageUpdate itself, as UpdateChannelMessage takes it.
func updateBody(channelID, clanID, messageID string, mode int32, isPublic bool, content string, opts SendOpts) []byte {
	var msg []byte
	msg = appendVarintField(msg, 1, id(clanID))
	msg = appendVarintField(msg, 2, id(channelID))
	msg = appendVarintField(msg, 3, id(messageID))
	msg = appendStringField(msg, 4, content)
	for _, a := range opts.Attachments {
		msg = appendAttachment(msg, 6, a)
	}
	msg = appendVarintField(msg, 7, uint64(uint32(mode)))
	if isPublic {
		msg = appendVarintField(msg, 8, 1)
	}
	msg = appendVarintField(msg, 9, 1)
	return msg
}
