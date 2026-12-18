package ws_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// liveReaction builds a MessageReaction with the live layout: 1 id str,
// 2 emoji_id i64, 3 emoji str, 4 sender_id i64, 5 sender_name str,
// 6 sender_avatar str, 7 action bool (true = DELETE, mezon-js `action_delete`),
// 8 count i32, 9 channel_id i64, 10 message_id i64, 11 clan_id i64, 12 mode i32,
// 13 message_sender_id i64, 14 is_public bool.
func liveReaction(emojiID uint64, emoji string, sender uint64, removed bool) []byte {
	str := func(b []byte, num protowire.Number, v string) []byte {
		return protowire.AppendString(protowire.AppendTag(b, num, protowire.BytesType), v)
	}
	vint := func(b []byte, num protowire.Number, v uint64) []byte {
		return protowire.AppendVarint(protowire.AppendTag(b, num, protowire.VarintType), v)
	}
	var r []byte
	r = str(r, 1, "rx-1")
	if emojiID != 0 {
		r = vint(r, 2, emojiID)
	}
	r = str(r, 3, emoji)
	r = vint(r, 4, sender)
	r = str(r, 5, "Bình")
	r = str(r, 6, "https://cdn/av.png")
	if removed {
		r = vint(r, 7, 1)
	}
	r = vint(r, 8, 1)
	r = vint(r, 9, 222)
	r = vint(r, 10, 333)
	r = vint(r, 11, 111)
	r = vint(r, 12, 2)
	r = vint(r, 13, 999)
	r = vint(r, 14, 1)
	return r
}

func reactionFrame(emojiID uint64, emoji string, sender uint64, removed bool) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, 26, protowire.BytesType),
		liveReaction(emojiID, emoji, sender, removed))
}

func TestDecodeReactionReadsTheLiveLayout(t *testing.T) {
	r, ok, err := ws.DecodeReaction(reactionFrame(0, "🇦", 555, false))
	if err != nil || !ok {
		t.Fatalf("expected a reaction, ok=%v err=%v", ok, err)
	}
	want := types.Reaction{
		ID: "rx-1", Emoji: "🇦", SenderID: "555", SenderName: "Bình",
		SenderAvatar: "https://cdn/av.png", Count: 1, ChannelID: "222", MessageID: "333",
		ClanID: "111", Mode: 2, MessageSenderID: "999", IsPublic: true,
	}
	if r != want {
		t.Fatalf("decoded %+v\nwant    %+v", r, want)
	}
	if r.Removed {
		t.Fatal("an add must not read as a removal")
	}
}

func TestDecodeReactionCustomEmojiAndRemoval(t *testing.T) {
	r, ok, _ := ws.DecodeReaction(reactionFrame(7363, "pepe_joy", 555, true))
	if !ok {
		t.Fatal("expected a reaction")
	}
	if r.EmojiID != "7363" || r.Emoji != "pepe_joy" {
		t.Fatalf("custom emoji: id=%q emoji=%q", r.EmojiID, r.Emoji)
	}
	if !r.Removed {
		t.Fatal("action=true is mezon-js action_delete: a removal")
	}
}

func TestDecodeReactionIgnoresOtherFrames(t *testing.T) {
	if _, ok, _ := ws.DecodeReaction(channelMsgFrame(t)); ok {
		t.Fatal("a channel message is not a reaction")
	}
	if _, ok, _ := ws.DecodeReaction([]byte{0xff, 0xff}); ok {
		t.Fatal("a malformed frame is not a reaction")
	}
}

// The send side writes the same field: adding a reaction must NOT set the
// delete flag (field 7), removing one must.
func TestBuildReactionEnvelopeActionIsTheDeleteFlag(t *testing.T) {
	add, ok, err := ws.DecodeReaction(ws.BuildReactionEnvelope("111", "222", "333", "", "🇦", true, 2, true))
	if err != nil || !ok {
		t.Fatalf("round trip: ok=%v err=%v", ok, err)
	}
	if add.Removed {
		t.Fatal("SendReaction(action=true) adds: the wire delete flag must be unset")
	}
	if add.Count != 1 {
		t.Fatalf("an add carries count 1 like the Mezon client, got %d", add.Count)
	}
	rm, _, _ := ws.DecodeReaction(ws.BuildReactionEnvelope("111", "222", "333", "", "🇦", false, 2, true))
	if !rm.Removed {
		t.Fatal("SendReaction(action=false) removes: the wire delete flag must be set")
	}
}

func TestReactionAsMessage(t *testing.T) {
	r := types.Reaction{ClanID: "1", ChannelID: "2", MessageID: "3", SenderID: "4",
		SenderName: "Bình", Emoji: "🇦", Mode: 2, IsPublic: true}
	m := r.AsMessage()
	if m.Reaction == nil || m.Reaction.Emoji != "🇦" {
		t.Fatal("the message carries the reaction")
	}
	if m.ClanID != "1" || m.ChannelID != "2" || m.MessageID != "3" || m.SenderID != "4" ||
		m.DisplayName != "Bình" || m.Mode != 2 || !m.IsPublic {
		t.Fatalf("message fields: %+v", m)
	}
}

// pusher is a fake gateway that writes the given frames once a client connects.
func pusher(frames ...[]byte) *httptest.Server {
	up := websocket.Upgrader{Subprotocols: []string{"protobuf"}}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for _, f := range frames {
			_ = c.WriteMessage(websocket.BinaryMessage, f)
		}
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
		}
	}))
}

func TestDialWithReactionsDeliversReactionsButNotTheBotsOwn(t *testing.T) {
	srv := pusher(
		reactionFrame(0, "👍", 42, false),  // the bot's own reaction: skipped
		reactionFrame(0, "🇦", 555, false), // a user's
		channelMsgFrame(t),                // still a message
		reactionFrame(0, "🇧", 555, true),  // a removal is delivered too (consumer decides)
	)
	defer srv.Close()

	var mu sync.Mutex
	var reactions []types.Reaction
	var msgs []types.Message
	done := make(chan struct{}, 8)
	host := strings.TrimPrefix(srv.URL, "http://")
	c, err := ws.DialWithReactions(host, false, "tok", "42", nil,
		func(m types.Message) { mu.Lock(); msgs = append(msgs, m); mu.Unlock(); done <- struct{}{} },
		func(r types.Reaction) { mu.Lock(); reactions = append(reactions, r); mu.Unlock(); done <- struct{}{} },
		nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	for i := 0; i < 3; i++ {
		select {
		case <-done:
		case <-time.After(2 * time.Second):
			t.Fatalf("only %d deliveries", i)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(msgs) != 1 {
		t.Fatalf("messages: %d", len(msgs))
	}
	if len(reactions) != 2 || reactions[0].Emoji != "🇦" || reactions[1].Emoji != "🇧" || !reactions[1].Removed {
		t.Fatalf("reactions: %+v", reactions)
	}
}

func TestDialWithoutAReactionHandlerIgnoresReactions(t *testing.T) {
	srv := pusher(reactionFrame(0, "🇦", 555, false), channelMsgFrame(t))
	defer srv.Close()
	got := make(chan types.Message, 2)
	host := strings.TrimPrefix(srv.URL, "http://")
	c, err := ws.Dial(host, false, "tok", "42", nil, func(m types.Message) { got <- m }, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	select {
	case m := <-got:
		if m.Reaction != nil || m.MessageID != "333" {
			t.Fatalf("a reaction leaked into onMessage: %+v", m)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("the message never arrived")
	}
}
