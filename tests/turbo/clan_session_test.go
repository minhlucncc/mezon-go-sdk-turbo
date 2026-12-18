package turbo_test

import (
	"context"
	"errors"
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

// c0235 — live, a bot joined a clan a minute after its platform was created
// and stayed unenrolled (and deaf and mute there) for 30 minutes: the session
// exchanged before the join kept listing the clans the bot had then, and it
// was reused until its TTL ran out. These tests model that server.

const addedClan = "2061345416372293632"

func staleFake(t *testing.T) *fakeMezon {
	return &fakeMezon{
		t: t, apiKey: "raw-api-key", appID: "2133875190893907968",
		session: "session-jwt-token", clanID: "1780431535405535232",
		replyCh: make(chan []byte, 8), staleSessions: true,
	}
}

func newClanEngine(t *testing.T, srvURL string, sessionAge time.Duration) (*turbo.Engine, context.Context) {
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	cfg := turbo.Config{
		Tier: tier.Config{MaxHot: 5, Tick: 20 * time.Millisecond}, PollRPS: 100,
		PollWorkers: 2, StateTTL: time.Hour, DedupCap: 128, ClanSyncSessionAge: sessionAge,
	}
	engine := turbo.New(cfg, rdb, rest.New(srvURL), func(types.BotRef, types.Message) {})
	ctx, cancel := testContext(t)
	t.Cleanup(cancel)
	return engine, ctx
}

func hasClan(clans []turbo.ClanSnapshot, id string) (turbo.ClanSnapshot, bool) {
	for _, c := range clans {
		if c.ID == id {
			return c, true
		}
	}
	return turbo.ClanSnapshot{}, false
}

func (f *fakeMezon) joined(id uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, j := range f.joins {
		if j == id {
			return true
		}
	}
	return false
}

// A clan joined after the socket's session was exchanged is enrolled and
// joined live on the next sync pass — not when the session expires.
func TestSyncClansSeesAClanJoinedAfterTheSessionWasExchanged(t *testing.T) {
	fake := staleFake(t)
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()
	engine, ctx := newClanEngine(t, srv.URL, 50*time.Millisecond)
	go engine.Run(ctx)

	bot := types.BotRef{KeyID: "k1", BotUserID: fake.appID, BotToken: fake.apiKey, TenantID: "t1"}
	engine.Register(bot)
	waitFor(t, 5*time.Second, "socket open", func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return len(fake.joins) >= 2
	})

	fake.mu.Lock()
	fake.extraClans = append(fake.extraClans, addedClan)
	fake.mu.Unlock()
	time.Sleep(80 * time.Millisecond) // the socket's session is now older than the sync age

	clans, err := engine.SyncClans(ctx, bot)
	if err != nil {
		t.Fatalf("sync clans: %v", err)
	}
	snap, ok := hasClan(clans, addedClan)
	if !ok {
		t.Fatalf("clans = %+v: the clan joined after the session exchange is missing", clans)
	}
	if !snap.Joined {
		t.Fatalf("snapshot %+v: the live socket must have joined it", snap)
	}
	waitFor(t, 5*time.Second, "live ClanJoin of the new clan", func() bool { return fake.joined(2061345416372293632) })
}

// A restart (Deregister) and a token rotation each drop the cached session.
func TestDeregisterAndKeyRotationDropTheCachedSession(t *testing.T) {
	fake := staleFake(t)
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()
	engine, ctx := newClanEngine(t, srv.URL, time.Hour) // never stale by age here
	auths := func() int {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return fake.auths
	}

	bot := types.BotRef{KeyID: "k1", BotUserID: fake.appID, BotToken: fake.apiKey, TenantID: "t1"}
	if _, err := engine.SyncClans(ctx, bot); err != nil {
		t.Fatal(err)
	}
	if _, err := engine.SyncClans(ctx, bot); err != nil {
		t.Fatal(err)
	}
	if n := auths(); n != 1 {
		t.Fatalf("a fresh session is reused within its age: %d exchanges, want 1", n)
	}

	fake.mu.Lock()
	fake.extraClans = append(fake.extraClans, addedClan)
	fake.mu.Unlock()
	engine.Deregister("k1")
	clans, err := engine.SyncClans(ctx, bot)
	if err != nil {
		t.Fatal(err)
	}
	if n := auths(); n != 2 {
		t.Fatalf("after Deregister: %d exchanges, want 2", n)
	}
	if _, ok := hasClan(clans, addedClan); !ok {
		t.Fatalf("after a restart the new clan must be listed: %+v", clans)
	}

	// Token reset: same key id, new API key.
	fake.mu.Lock()
	fake.apiKey = "rotated-api-key"
	fake.mu.Unlock()
	bot.BotToken = "rotated-api-key"
	if _, err := engine.SyncClans(ctx, bot); err != nil {
		t.Fatalf("sync after rotation: %v", err)
	}
	if n := auths(); n != 3 {
		t.Fatalf("after a key rotation: %d exchanges, want 3", n)
	}
}

// A clan sync failure is returned, never an empty success.
func TestSyncClansReportsAFailedExchange(t *testing.T) {
	fake := staleFake(t)
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()
	engine, ctx := newClanEngine(t, srv.URL, time.Hour)
	bot := types.BotRef{KeyID: "k1", BotUserID: fake.appID, BotToken: "wrong-key", TenantID: "t1"}
	if clans, err := engine.SyncClans(ctx, bot); err == nil {
		t.Fatalf("a refused exchange returned %+v and no error", clans)
	}
}

// A post into a clan the bot is not in is refused before anything is sent;
// a post into a clan it joined after the socket opened joins it first.
func TestSendToAckChecksClanMembership(t *testing.T) {
	fake := staleFake(t)
	srv := httptest.NewServer(fake.handler())
	defer srv.Close()
	engine, ctx := newClanEngine(t, srv.URL, 50*time.Millisecond)
	go engine.Run(ctx)

	bot := types.BotRef{KeyID: "k1", BotUserID: fake.appID, BotToken: fake.apiKey, TenantID: "t1"}
	engine.Register(bot)
	waitFor(t, 5*time.Second, "socket open", func() bool {
		fake.mu.Lock()
		defer fake.mu.Unlock()
		return len(fake.joins) >= 2
	})

	_, err := engine.SendToAck(bot, "77", "999", 2, true, "hello", ws.SendOpts{}, 200*time.Millisecond)
	if !errors.Is(err, turbo.ErrNotMember) || !errors.Is(err, ws.ErrRejected) {
		t.Fatalf("send to a clan the bot is not in: err = %v, want ErrNotMember", err)
	}
	fake.mu.Lock()
	sent := len(fake.replies)
	fake.mu.Unlock()
	if sent != 0 {
		t.Fatalf("%d message(s) sent to a clan the bot is not in", sent)
	}

	fake.mu.Lock()
	fake.extraClans = append(fake.extraClans, addedClan)
	fake.mu.Unlock()
	time.Sleep(80 * time.Millisecond)
	// The fake never acknowledges a send: the send is made, then unconfirmed.
	_, err = engine.SendToAck(bot, "77", addedClan, 2, true, "hello", ws.SendOpts{}, 200*time.Millisecond)
	if !errors.Is(err, ws.ErrNoAck) {
		t.Fatalf("send to a newly joined clan: err = %v, want the send made (ErrNoAck from the fake)", err)
	}
	if !fake.joined(2061345416372293632) {
		t.Fatal("the socket must join the clan before posting into it")
	}
}
