package turbo_test

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/rest"
	"github.com/mezon/mezon-go-sdk-turbo/lib/tier"
	turbo "github.com/mezon/mezon-go-sdk-turbo/lib/turbo"
	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
)

// startDMFake runs an engine with one hot bot (user 600, clan 777) against the
// fake Mezon server.
func startDMFake(t *testing.T) (*fakeMezon, func()) {
	t.Helper()
	fake := &fakeMezon{t: t, apiKey: "raw-api-key", appID: "600", session: "session-jwt-token",
		clanID: "777", replyCh: make(chan []byte, 4)}
	srv := httptest.NewServer(fake.handler())
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	engine := turbo.New(turbo.Config{WSSSL: false, Tier: tier.Config{MaxHot: 5, Tick: 20 * time.Millisecond},
		PollRPS: 100, PollWorkers: 2, StateTTL: time.Hour, DedupCap: 128},
		rdb, rest.New(srv.URL), func(types.BotRef, types.Message) {})
	ctx, cancel := context.WithCancel(context.Background())
	go engine.Run(ctx)
	engine.Register(types.BotRef{KeyID: "k1", BotUserID: "600", BotToken: "raw-api-key", TenantID: "t1"})
	return fake, func() { cancel(); _ = rdb.Close(); srv.Close() }
}

// A socket joins its clans first and the DM space last, as ClanJoin{clan 0,
// is_last_field: true} — what mezon-js sends at login. Sent first and without
// is_last_field, the DM space delivered no direct message (MathBot Dev,
// 2026-12-28: DMs never became runs while its channel messages did).
func TestDialJoinsTheDMSpaceLastWithIsLastField(t *testing.T) {
	fake, stop := startDMFake(t)
	defer stop()
	log := func() []string {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return append([]string(nil), fake.joinLog...)
	}
	waitFor(t, 5*time.Second, "clan joins", func() bool { return len(log()) >= 2 })
	time.Sleep(50 * time.Millisecond)
	if got := strings.Join(log(), ","); got != "777,0+last" {
		t.Fatalf("clan joins = %s, want 777,0+last (real clans, then the DM space with is_last_field)", got)
	}
}

// userChannelAddedFrame builds Envelope.user_channel_added_event (36):
// 1 channel_desc{1 clan_id, 3 channel_id, 6 type, 9 channel_private},
// 2 users{1 user_id}, 4 clan_id.
func userChannelAddedFrame(channelID uint64, channelType uint64, users ...uint64) []byte {
	var desc []byte
	desc = protowire.AppendVarint(protowire.AppendTag(desc, 3, protowire.VarintType), channelID)
	desc = protowire.AppendVarint(protowire.AppendTag(desc, 6, protowire.VarintType), channelType)
	desc = protowire.AppendVarint(protowire.AppendTag(desc, 9, protowire.VarintType), 1)
	var ev []byte
	ev = protowire.AppendBytes(protowire.AppendTag(ev, 1, protowire.BytesType), desc)
	for _, u := range users {
		user := protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), u)
		ev = protowire.AppendBytes(protowire.AppendTag(ev, 2, protowire.BytesType), user)
	}
	return protowire.AppendBytes(protowire.AppendTag(nil, 36, protowire.BytesType), ev)
}

// A user opening a DM with the bot sends user_channel_added_event naming the
// bot; the socket joins that DM channel (clan 0, type DM, private), as
// mezon-js does. An event that does not name the bot joins nothing.
func TestChannelAddedEventJoinsTheDM(t *testing.T) {
	fake, stop := startDMFake(t)
	defer stop()
	waitFor(t, 5*time.Second, "clan joins", func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return len(fake.joinLog) >= 2
	})
	fake.mu.Lock()
	conn := fake.conn
	fake.mu.Unlock()
	if err := conn.WriteMessage(websocket.BinaryMessage, userChannelAddedFrame(5151, 3, 42, 43)); err != nil {
		t.Fatal(err)
	}
	if err := conn.WriteMessage(websocket.BinaryMessage, userChannelAddedFrame(4343, 3, 42, 600)); err != nil {
		t.Fatal(err)
	}
	joins := func() []string {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return append([]string(nil), fake.typedJoins...)
	}
	waitFor(t, 5*time.Second, "DM channel joined", func() bool { return len(joins()) >= 1 })
	time.Sleep(50 * time.Millisecond)
	if got := strings.Join(joins(), ","); got != "0/4343/3/false" {
		t.Fatalf("typed channel joins = %s, want 0/4343/3/false only", got)
	}
}
