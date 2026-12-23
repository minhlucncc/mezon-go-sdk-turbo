package turbo_test

import (
	"context"
	"encoding/base64"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/rest"
	"github.com/mezon/mezon-go-sdk-turbo/lib/tier"
	turbo "github.com/mezon/mezon-go-sdk-turbo/lib/turbo"
	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
)

func varint(b []byte, num protowire.Number, v uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(b, num, protowire.VarintType), v)
}

func envelope(num protowire.Number, inner []byte) string {
	return base64.StdEncoding.EncodeToString(
		protowire.AppendBytes(protowire.AppendTag(nil, num, protowire.BytesType), inner))
}

// message is a live ChannelMessage frame; topic 0 is the channel itself.
func message(channel, topic, id uint64) string {
	m := varint(varint(varint(varint(nil, 1, 777), 2, channel), 3, id), 5, 555)
	m = protowire.AppendString(protowire.AppendTag(m, 8, protowire.BytesType), `{"t":"hi"}`)
	if topic != 0 {
		m = varint(m, 25, topic)
	}
	return envelope(6, m)
}

func hotEngine(t *testing.T, onMessage func(types.BotRef, types.Message), setup func(*turbo.Engine)) *fakeMezon {
	t.Helper()
	fake := &fakeMezon{
		t: t, apiKey: "raw-api-key", appID: "600", session: "session-jwt-token",
		clanID: "777", replyCh: make(chan []byte, 4),
	}
	srv := httptest.NewServer(fake.handler())
	t.Cleanup(srv.Close)
	rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { rdb.Close() })
	engine := turbo.New(turbo.Config{
		Tier:    tier.Config{MaxHot: 5, Tick: 20 * time.Millisecond},
		PollRPS: 100, PollWorkers: 2, StateTTL: time.Hour, DedupCap: 128,
	}, rdb, rest.New(srv.URL), onMessage)
	if setup != nil {
		setup(engine)
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go engine.Run(ctx)
	engine.Register(types.BotRef{KeyID: "k1", BotUserID: "600", BotToken: "raw-api-key", TenantID: "t1"})
	waitFor(t, 5*time.Second, "hot socket open", func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.conn != nil
	})
	return fake
}

// Mezon numbers messages per channel, and per topic: the same id in another
// channel or topic is another message, and only a true repeat is dropped.
func TestTheSameMessageIDInAnotherChannelOrTopicIsNotARepeat(t *testing.T) {
	got := make(chan types.Message, 8)
	fake := hotEngine(t, func(_ types.BotRef, m types.Message) { got <- m }, nil)
	for _, f := range []string{
		message(222, 0, 333), message(223, 0, 333), message(222, 9, 333), message(222, 10, 333),
		message(222, 0, 333), // the repeat
	} {
		if err := fake.push(f); err != nil {
			t.Fatal(err)
		}
	}
	time.Sleep(300 * time.Millisecond)
	if n := len(got); n != 4 {
		t.Fatalf("delivered %d messages, want 4", n)
	}
}

// Opening a topic tells the bot which message it hangs under, before the
// topic's first message.
func TestATopicOpenedOnAMessageReachesTheHandler(t *testing.T) {
	got := make(chan types.TopicOpened, 1)
	fake := hotEngine(t, func(types.BotRef, types.Message) {}, func(e *turbo.Engine) {
		e.SetTopicHandler(func(b types.BotRef, o types.TopicOpened) {
			if b.KeyID == "k1" {
				got <- o
			}
		})
	})
	ev := varint(varint(varint(varint(varint(nil, 1, 9001), 2, 777), 3, 222), 4, 333), 5, 555)
	if err := fake.push(envelope(66, ev)); err != nil {
		t.Fatal(err)
	}
	select {
	case o := <-got:
		if o != (types.TopicOpened{TopicID: "9001", ClanID: "777", ChannelID: "222", MessageID: "333", UserID: "555"}) {
			t.Fatalf("topic opened = %+v", o)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the topic event never reached the handler")
	}
}
