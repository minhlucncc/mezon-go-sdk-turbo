package turbo_test

import (
	"context"
	"encoding/base64"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"

	"github.com/mezon/mezon-go-sdk-turbo/lib/rest"
	"github.com/mezon/mezon-go-sdk-turbo/lib/tier"
	turbo "github.com/mezon/mezon-go-sdk-turbo/lib/turbo"
	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// A reaction on a hot socket reaches the engine's reaction handler with the
// bot it arrived for; without a handler the engine ignores it.
func TestHotSocketDeliversReactionsToTheHandler(t *testing.T) {
	fake := &fakeMezon{
		t: t, apiKey: "raw-api-key", appID: "600", session: "session-jwt-token",
		clanID: "777", replyCh: make(chan []byte, 4),
	}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()
	rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	defer rdb.Close()

	cfg := turbo.Config{
		Tier:    tier.Config{MaxHot: 5, Tick: 20 * time.Millisecond},
		PollRPS: 100, PollWorkers: 2, StateTTL: time.Hour, DedupCap: 128,
	}
	engine := turbo.New(cfg, rdb, rest.New(srv.URL), func(types.BotRef, types.Message) {})
	got := make(chan types.Reaction, 2)
	var gotBot types.BotRef
	engine.SetReactionHandler(func(b types.BotRef, r types.Reaction) { gotBot = b; got <- r })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go engine.Run(ctx)
	engine.Register(types.BotRef{KeyID: "k1", BotUserID: "600", BotToken: "raw-api-key", TenantID: "t1"})
	waitFor(t, 5*time.Second, "hot socket open", func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.conn != nil
	})

	frame := ws.BuildReactionEnvelope("777", "222", "333", "", "🇦", true, 2, true)
	if err := fake.push(base64.StdEncoding.EncodeToString(frame)); err != nil {
		t.Fatal(err)
	}
	select {
	case r := <-got:
		// BuildReactionEnvelope carries no sender: an empty sender is not the bot.
		if r.Emoji != "🇦" || r.MessageID != "333" || r.Removed || gotBot.KeyID != "k1" {
			t.Fatalf("reaction %+v bot %+v", r, gotBot)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reaction never reached the handler")
	}
}

// A button click on a hot socket reaches the engine's button handler with the
// bot it arrived for.
func TestHotSocketDeliversButtonClicksToTheHandler(t *testing.T) {
	fake := &fakeMezon{
		t: t, apiKey: "raw-api-key", appID: "600", session: "session-jwt-token",
		clanID: "777", replyCh: make(chan []byte, 4),
	}
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()
	rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	defer rdb.Close()

	cfg := turbo.Config{
		Tier:    tier.Config{MaxHot: 5, Tick: 20 * time.Millisecond},
		PollRPS: 100, PollWorkers: 2, StateTTL: time.Hour, DedupCap: 128,
	}
	engine := turbo.New(cfg, rdb, rest.New(srv.URL), func(types.BotRef, types.Message) {})
	got := make(chan types.ButtonClick, 2)
	var gotBot types.BotRef
	engine.SetButtonHandler(func(b types.BotRef, c types.ButtonClick) { gotBot = b; got <- c })
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go engine.Run(ctx)
	engine.Register(types.BotRef{KeyID: "k1", BotUserID: "600", BotToken: "raw-api-key", TenantID: "t1"})
	waitFor(t, 5*time.Second, "hot socket open", func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.conn != nil
	})

	frame := ws.BuildButtonClickEnvelope("333", "222", "mq:1:A", "555")
	if err := fake.push(base64.StdEncoding.EncodeToString(frame)); err != nil {
		t.Fatal(err)
	}
	select {
	case c := <-got:
		if c.ButtonID != "mq:1:A" || c.MessageID != "333" || c.UserID != "555" || gotBot.KeyID != "k1" {
			t.Fatalf("click %+v bot %+v", c, gotBot)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("click never reached the handler")
	}
}
