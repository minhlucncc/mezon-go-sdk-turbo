// Package turbo is the top-level engine of mezon-go-sdk-turbo. It ties together
// the lean WebSocket client (hot tier), the cursor-based REST poller (warm/cold
// tiers), the Redis-offloaded per-bot state, and the hot/warm/cold tiering
// manager. Consumers register bots, supply an OnMessage callback, and the engine
// transparently runs sockets or polls per the resource budget.
package turbo

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/mezon/mezon-go-sdk-turbo/lib/poller"
	"github.com/mezon/mezon-go-sdk-turbo/lib/rest"
	"github.com/mezon/mezon-go-sdk-turbo/lib/state"
	"github.com/mezon/mezon-go-sdk-turbo/lib/tier"
	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// Config tunes the engine.
type Config struct {
	WSHost        string // Mezon WS host (e.g. "api.mezon.ai")
	WSSSL         bool
	Tier          tier.Config
	PollRPS       int
	PollWorkers   int
	PollPageLimit int32
	StateTTL      time.Duration
	DedupCap      int64
	PingInterval  time.Duration
	// ClanSyncSessionAge is the oldest session clan sync and the pre-send clan
	// check list clans with (0: clanSyncSessionAge).
	ClanSyncSessionAge time.Duration
}

// Authenticator exchanges a bot's API key for a session (rest.Client
// satisfies it). Mezon's WS handshake and message-list endpoints only accept
// SESSION tokens — the raw key fails with "bad handshake"/401.
type Authenticator interface {
	Authenticate(ctx context.Context, appID, apiKey string) (rest.Session, error)
}

// ClanLister fetches the clans a bot has joined (rest.Client satisfies it).
// The socket only delivers messages for clans the connection explicitly
// JOINS after dialing — without ClanJoin frames a connected bot hears nothing.
type ClanLister interface {
	ListClanIDs(ctx context.Context, baseURL, sessionToken string) ([]string, error)
}

// ClanDirectory lists a bot's clans with names, and a clan's text channels
// (rest.Client satisfies it). It backs SyncClans.
type ClanDirectory interface {
	ListClans(ctx context.Context, baseURL, sessionToken string) ([]rest.Clan, error)
	ListChannels(ctx context.Context, baseURL, sessionToken, clanID string) ([]rest.Channel, error)
}

// MediaLister lists the custom emoji and stickers a bot can use (rest.Client
// satisfies it). It backs ClanMedia.
type MediaLister interface {
	ListEmojis(ctx context.Context, baseURL, sessionToken string) ([]rest.ClanEmoji, error)
	ListStickers(ctx context.Context, baseURL, sessionToken string) ([]rest.ClanSticker, error)
}

// Uploader puts a file on Mezon's CDN (rest.Client satisfies it). It backs
// UploadAttachment.
type Uploader interface {
	RequestUpload(ctx context.Context, baseURL, sessionToken string, r rest.UploadAttachmentRequest) (rest.UploadSlot, error)
	PutUpload(ctx context.Context, uploadURL string, data []byte) error
}

// ClanSnapshot is one clan the bot has joined, with its text channels.
// ChannelsKnown is false when the channel listing failed — Channels is then
// empty for that reason, not because the clan has none.
type ClanSnapshot struct {
	ID            string
	Name          string
	Channels      []rest.Channel
	ChannelsKnown bool
	// Joined is whether the bot's live socket has joined the clan after this
	// pass; false when the bot has no live socket (c0235).
	Joined bool
}

// AccountFetcher fetches the bot's own account (rest.Client satisfies it). The
// session carries only the user id, but the typing indicator must carry the
// bot's username/display name or clients render the raw id.
type AccountFetcher interface {
	GetAccount(ctx context.Context, baseURL, sessionToken string) (rest.Account, error)
}

// channelsBackoff is how long a bot whose channel listing was refused (403)
// goes without asking again.
const channelsBackoff = 6 * time.Hour

// sessionTTL bounds how long an exchanged session token is reused before
// re-authenticating. Dial failures also drop the cached session immediately.
const sessionTTL = 30 * time.Minute

// clanSyncSessionAge is the oldest session SyncClans and the pre-send clan
// check will list clans with. Live, a session exchanged before the bot joined a
// clan kept listing the clans it had then: a bot added to a clan right after
// its platform was created stayed unenrolled — and every channel post to the
// clan was lost — until its session aged out (c0235). Clan sync runs every few
// minutes, so this is about one exchange per bot per pass.
const clanSyncSessionAge = time.Minute

// ErrNotMember is a send to a clan the bot is not a member of, by Mezon's own
// fresh clan listing. It wraps ws.ErrRejected: the send is definitively not
// made, so it must not be counted as delivered.
var ErrNotMember = fmt.Errorf("%w: the bot is not a member of the clan", ws.ErrRejected)

type cachedSession struct {
	keyHash string // which API key it was exchanged for (a rotation drops it)
	token   string
	wsHost  string // session-provided socket host (e.g. sock.mezon.ai)
	apiURL  string // session-provided REST host
	tcpURL  string // session-provided node for API calls over TLS TCP (may be empty)
	// sessionID is what the gateway's healthy endpoint is asked with (empty:
	// the token is used, as the official SDK does).
	sessionID string
	clanIDs   []string // joined clans + "0" (DM space) — ClanJoin targets
	// bot's own account names (typing indicator); empty if the lookup failed
	username    string
	displayName string
	fetched     time.Time
}

// Engine is the resource-aware Mezon client.
type Engine struct {
	cfg       Config
	store     state.Store
	poller    *poller.Poller
	mgr       *tier.Manager
	pw        *ws.PingWheel
	onMessage func(types.BotRef, types.Message)
	// onReaction receives message-reaction events from hot sockets (nil: the
	// sockets skip them). See SetReactionHandler.
	onReaction func(types.BotRef, types.Reaction)
	// onButton (c0242) receives button clicks from hot sockets (nil: skipped).
	onButton func(types.BotRef, types.ButtonClick)
	// onTopic receives topics being opened, from hot sockets (nil: skipped).
	onTopic   func(types.BotRef, types.TopicOpened)
	auth      Authenticator    // nil → raw tokens (tests/legacy)
	clans     ClanLister       // nil → dial joins no clans
	dir       ClanDirectory    // nil → SyncClans unsupported
	accounts  AccountFetcher   // nil → typing carries only names set on BotRef
	media     MediaLister      // nil → ClanMedia unsupported
	uploader  Uploader         // nil → UploadAttachment unsupported
	endpoints EndpointResolver // nil → the session's tcp_url only
	// privateChannels lists the private channels a bot is known to be in;
	// every socket joins them on dial (nil → none). See SetPrivateChannels.
	privateChannels func(keyID string) []ChannelRef

	mu sync.Mutex
	// noChannels holds bots whose token may not list channels (a 403) and when
	// that was learned; SyncClans skips the listing for channelsBackoff.
	noChannels map[string]time.Time
	hot        map[string]*ws.Conn
	opening    map[string]struct{}
	sessions   map[string]cachedSession // keyID → exchanged session
	// nodes caches the gateway's healthy-endpoint answer per bot (c0239).
	nodes map[string]cachedNode
}

// New builds an engine. lister is the REST capability (rest.New(apiBase)
// satisfies it); onMessage receives every new inbound message (from a socket or
// a poll) — it is the consumer's turn entrypoint. When lister also implements
// Authenticator (rest.Client does), bot API keys are exchanged for session
// tokens before any dial or poll.
func New(cfg Config, rdb redis.Cmdable, lister poller.Lister, onMessage func(types.BotRef, types.Message)) *Engine {
	e := &Engine{
		cfg:        cfg,
		store:      state.NewRedisStore(rdb, cfg.StateTTL, cfg.DedupCap),
		pw:         ws.NewPingWheel(cfg.PingInterval),
		onMessage:  onMessage,
		hot:        make(map[string]*ws.Conn),
		noChannels: make(map[string]time.Time),
		opening:    make(map[string]struct{}),
		sessions:   make(map[string]cachedSession),
		nodes:      make(map[string]cachedNode),
	}
	if auth, ok := lister.(Authenticator); ok {
		e.auth = auth
	}
	if cl, ok := lister.(ClanLister); ok {
		e.clans = cl
	}
	if d, ok := lister.(ClanDirectory); ok {
		e.dir = d
	}
	if af, ok := lister.(AccountFetcher); ok {
		e.accounts = af
	}
	if ml, ok := lister.(MediaLister); ok {
		e.media = ml
	}
	if up, ok := lister.(Uploader); ok {
		e.uploader = up
	}
	if er, ok := lister.(EndpointResolver); ok {
		e.endpoints = er
	}
	e.poller = poller.New(lister, e.store, e.onPollMessage, cfg.PollRPS, cfg.PollWorkers, cfg.PollPageLimit)
	e.mgr = tier.New(cfg.Tier, e) // Engine implements tier.Actuator
	return e
}

// session returns the bot's session token and the WS host to dial, exchanging
// (and caching) its API key on first use or after expiry. The session response
// ROUTES the socket: live, gw.mezon.ai authenticates but sock.mezon.ai serves
// the WS — dialing the auth host gets "bad handshake". Falls back to the raw
// token + configured host when no Authenticator is wired or the exchange
// fails, so the subsequent dial fails loudly instead of silently dropping.
func (e *Engine) session(bot types.BotRef) (token, wsHost string, clanIDs []string) {
	if e.auth == nil {
		return bot.BotToken, e.cfg.WSHost, nil
	}
	s, err := e.sessionWithin(bot, sessionTTL)
	if err != nil {
		log.Printf("authenticate failed (bot=%s key=%s): %v — using raw token", bot.BotUserID, bot.KeyID, err)
		return bot.BotToken, e.cfg.WSHost, nil
	}
	return s.token, s.wsHost, s.clanIDs
}

func keyHash(apiKey string) string {
	sum := sha256.Sum256([]byte(apiKey))
	return hex.EncodeToString(sum[:8])
}

// sessionWithin returns the bot's cached session when it was exchanged for the
// bot's CURRENT API key less than maxAge ago, and exchanges a new one
// otherwise. A session from a rotated key is never reused (c0235): the key id
// stays the same across a token reset, so keying the cache by it alone kept
// the old session for up to sessionTTL.
func (e *Engine) sessionWithin(bot types.BotRef, maxAge time.Duration) (cachedSession, error) {
	if e.auth == nil {
		return cachedSession{}, fmt.Errorf("no authenticator configured")
	}
	kh := keyHash(bot.BotToken)
	e.mu.Lock()
	old, ok := e.sessions[bot.KeyID]
	e.mu.Unlock()
	if ok && old.keyHash == kh && time.Since(old.fetched) < maxAge {
		return old, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	sess, err := e.auth.Authenticate(ctx, bot.BotUserID, bot.BotToken)
	if err != nil {
		return cachedSession{}, err
	}
	wsHost := strings.TrimPrefix(strings.TrimPrefix(sess.WSURL, "wss://"), "ws://")
	if wsHost == "" {
		wsHost = e.cfg.WSHost
	}
	// "0" is the DM space (official SDK convention); clan messages need an
	// explicit ClanJoin per joined clan or the socket stays silent.
	clanIDs := []string{"0"}
	if e.clans != nil {
		ids, err := e.clans.ListClanIDs(ctx, sess.APIURL, sess.Token)
		if err != nil {
			log.Printf("list clans failed (bot=%s key=%s): %v — joining DM space only", bot.BotUserID, bot.KeyID, err)
		} else {
			clanIDs = append(clanIDs, ids...)
		}
	}
	cs := cachedSession{keyHash: kh, token: sess.Token, wsHost: wsHost, apiURL: sess.APIURL, tcpURL: sess.TCPURL,
		sessionID: sess.SessionID, clanIDs: clanIDs, fetched: time.Now()}
	if ok && old.keyHash == kh {
		// A refresh keeps the names it already had if the lookup now fails.
		cs.username, cs.displayName = old.username, old.displayName
	}
	if e.accounts != nil && (cs.username == "" && cs.displayName == "") {
		acc, err := e.accounts.GetAccount(ctx, sess.APIURL, sess.Token)
		if err != nil {
			log.Printf("get account failed (bot=%s key=%s): %v — typing will show the bot id", bot.BotUserID, bot.KeyID, err)
		} else {
			cs.username, cs.displayName = acc.Username, acc.DisplayName
		}
	}
	e.mu.Lock()
	e.sessions[bot.KeyID] = cs
	e.mu.Unlock()
	return cs, nil
}

// SyncClans lists the clans the bot has joined, with each clan's text
// channels, and joins any clan the live socket has not joined yet.
//
// The clan list is otherwise read once, at dial: a clan the bot is added to
// while its socket is open delivers nothing until a redial — so it is never
// answered in and never enrolled. Calling this periodically closes that gap;
// the snapshot is what the consumer enrolls.
func (e *Engine) SyncClans(ctx context.Context, bot types.BotRef) ([]ClanSnapshot, error) {
	if e.dir == nil || e.auth == nil {
		return nil, fmt.Errorf("sync clans: no clan directory configured")
	}
	// A recent session, not just an unexpired one: an older session may list
	// the clans the bot had when it was exchanged (c0235).
	s, err := e.sessionWithin(bot, e.clanSessionAge())
	if err != nil {
		return nil, fmt.Errorf("sync clans: authenticate: %w", err)
	}
	if s.apiURL == "" {
		return nil, fmt.Errorf("sync clans: the session for bot %s names no api_url", bot.BotUserID)
	}
	clans, err := e.dir.ListClans(ctx, s.apiURL, s.token)
	var herr *rest.HTTPError
	if errors.As(err, &herr) && herr.Status == http.StatusUnauthorized {
		// Revoked server-side before our TTL: exchange again, once.
		e.dropSession(bot.KeyID)
		if s, err = e.sessionWithin(bot, e.clanSessionAge()); err != nil {
			return nil, fmt.Errorf("sync clans: authenticate: %w", err)
		}
		clans, err = e.dir.ListClans(ctx, s.apiURL, s.token)
	}
	if err != nil {
		return nil, fmt.Errorf("sync clans: %w", err)
	}

	e.mu.Lock()
	forbiddenAt, forbidden := e.noChannels[bot.KeyID]
	e.mu.Unlock()
	listChannels := !forbidden || time.Since(forbiddenAt) > channelsBackoff

	out := make([]ClanSnapshot, 0, len(clans))
	for _, cl := range clans {
		snap := ClanSnapshot{ID: cl.ID, Name: cl.Name}
		if listChannels {
			chans, err := e.dir.ListChannels(ctx, s.apiURL, s.token, cl.ID)
			var herr *rest.HTTPError
			switch {
			case err == nil:
				snap.Channels, snap.ChannelsKnown = chans, true
			case errors.As(err, &herr) && herr.Status == http.StatusForbidden:
				// Live, bot tokens may not list channels at all. Stop asking —
				// for every clan now and for a while — rather than log a 403
				// per clan per pass; channels are then learned from messages.
				log.Printf("channel listing not permitted (bot=%s) — channels will be learned from messages", bot.BotUserID)
				e.mu.Lock()
				e.noChannels[bot.KeyID] = time.Now()
				e.mu.Unlock()
				listChannels = false
			default:
				log.Printf("list channels failed (bot=%s clan=%s): %v", bot.BotUserID, cl.ID, err)
			}
		}
		out = append(out, snap)
	}

	// Remember every clan so a redial inside the session TTL joins it, and
	// join on the live socket whatever it has not joined yet.
	e.mu.Lock()
	if cur, ok := e.sessions[bot.KeyID]; ok {
		known := make(map[string]bool, len(cur.clanIDs))
		for _, id := range cur.clanIDs {
			known[id] = true
		}
		for _, cl := range clans {
			if !known[cl.ID] {
				cur.clanIDs = append(cur.clanIDs, cl.ID)
			}
		}
		e.sessions[bot.KeyID] = cur
	}
	conn := e.hot[bot.KeyID]
	e.mu.Unlock()
	if conn != nil && !conn.Closed() {
		for _, cl := range clans {
			if conn.HasJoined(cl.ID) {
				continue
			}
			if err := conn.JoinClan(cl.ID); err != nil {
				log.Printf("join clan failed (bot=%s clan=%s): %v", bot.BotUserID, cl.ID, err)
			} else {
				log.Printf("joined new clan (bot=%s clan=%s)", bot.BotUserID, cl.ID)
			}
		}
		for i := range out {
			out[i].Joined = conn.HasJoined(out[i].ID)
		}
	}
	return out, nil
}

// ensureMember makes sure c has joined clanID before a send into it. A clan
// the socket has not joined is looked up in a fresh clan listing: joined when
// the bot is a member, ErrNotMember when it is not. A listing that fails lets
// the send go ahead — the acknowledgement still decides (c0235).
func (e *Engine) ensureMember(bot types.BotRef, c *ws.Conn, clanID string) error {
	if clanID == "" || clanID == "0" || c.HasJoined(clanID) || e.dir == nil || e.auth == nil {
		return nil
	}
	s, err := e.sessionWithin(bot, e.clanSessionAge())
	if err != nil || s.apiURL == "" {
		log.Printf("clan check skipped (bot=%s clan=%s): %v", bot.BotUserID, clanID, err)
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	clans, err := e.dir.ListClans(ctx, s.apiURL, s.token)
	if err != nil {
		log.Printf("clan check skipped (bot=%s clan=%s): %v", bot.BotUserID, clanID, err)
		return nil
	}
	for _, cl := range clans {
		if cl.ID != clanID {
			continue
		}
		e.mu.Lock()
		if cur, ok := e.sessions[bot.KeyID]; ok && !containsID(cur.clanIDs, clanID) {
			cur.clanIDs = append(cur.clanIDs, clanID)
			e.sessions[bot.KeyID] = cur
		}
		e.mu.Unlock()
		if err := c.JoinClan(clanID); err != nil {
			return err
		}
		log.Printf("joined clan before sending (bot=%s clan=%s)", bot.BotUserID, clanID)
		return nil
	}
	return fmt.Errorf("%w (bot=%s clan=%s)", ErrNotMember, bot.BotUserID, clanID)
}

func (e *Engine) clanSessionAge() time.Duration {
	if e.cfg.ClanSyncSessionAge > 0 {
		return e.cfg.ClanSyncSessionAge
	}
	return clanSyncSessionAge
}

func containsID(ids []string, id string) bool {
	for _, x := range ids {
		if x == id {
			return true
		}
	}
	return false
}

// ClanMedia lists every custom emoji and sticker the bot can use, across all
// its clans (each row carries its clan id). Either list may be empty when its
// call failed; err is set only when both failed.
func (e *Engine) ClanMedia(ctx context.Context, bot types.BotRef) ([]rest.ClanEmoji, []rest.ClanSticker, error) {
	if e.media == nil || e.auth == nil {
		return nil, nil, fmt.Errorf("clan media: no media lister configured")
	}
	e.session(bot)
	e.mu.Lock()
	s, ok := e.sessions[bot.KeyID]
	e.mu.Unlock()
	if !ok || s.apiURL == "" {
		return nil, nil, fmt.Errorf("clan media: no session for bot %s", bot.BotUserID)
	}
	// Over the socket first, as current Mezon clients do; HTTP as a fallback.
	emojis, eerr := e.socketList(bot, "GetListEmojisByUserId", rest.DecodeEmojis)
	if eerr != nil {
		emojis, eerr = e.media.ListEmojis(ctx, s.apiURL, s.token)
	}
	stickers, serr := e.socketListStickers(bot)
	if serr != nil {
		stickers, serr = e.media.ListStickers(ctx, s.apiURL, s.token)
	}
	if eerr != nil && serr != nil {
		return nil, nil, fmt.Errorf("clan media: %v; %v", eerr, serr)
	}
	if eerr != nil {
		log.Printf("list emojis failed (bot=%s): %v", bot.BotUserID, eerr)
	}
	if serr != nil {
		log.Printf("list stickers failed (bot=%s): %v", bot.BotUserID, serr)
	}
	return emojis, stickers, nil
}

// UploadAttachment puts data on Mezon's CDN as the bot, the way the official
// client uploads a file before posting it, and returns the URL to attach.
// Mezon's clients render an image only through Mezon's image proxy, which
// fetches from Mezon's own CDNs and nowhere else: an image attachment that
// points at any other host shows as an empty placeholder.
//
// filetype is the upload category ("image", "video", "audio", "doc"), not the
// MIME type the attachment then carries.
func (e *Engine) UploadAttachment(ctx context.Context, bot types.BotRef, channelID, filename, filetype string, data []byte, width, height int) (string, error) {
	if e.uploader == nil || e.auth == nil {
		return "", fmt.Errorf("upload: no uploader configured")
	}
	e.session(bot)
	e.mu.Lock()
	s, ok := e.sessions[bot.KeyID]
	e.mu.Unlock()
	if !ok || s.apiURL == "" {
		return "", fmt.Errorf("upload: no session for bot %s", bot.BotUserID)
	}
	// Not over HTTP: that route refuses a bot's session with 403 for this call.
	body := rest.EncodeUploadRequest(rest.UploadAttachmentRequest{
		Filename: filename, Filetype: filetype, Size: len(data), Width: width, Height: height, ChannelID: channelID,
	})
	// Over the TLS TCP transport the official bot SDK uses, at the node the
	// session — or, once that failed, the gateway — names (c0239). The
	// websocket gateway does not answer API calls (live: no reply), so it is
	// only the fallback when neither names a node.
	payload, err := e.callAPITCP(ctx, bot, s, "UploadAttachmentFile", body)
	if errors.Is(err, errNoNode) {
		payload, err = e.callAPI(bot, "UploadAttachmentFile", body)
		if err != nil {
			return "", fmt.Errorf("upload attachment (socket; no tcp_url from the session or the gateway): %w", err)
		}
	} else if err != nil {
		return "", fmt.Errorf("upload attachment: %w", err)
	}
	slot, err := rest.DecodeUploadSlot(payload)
	if err != nil {
		return "", err
	}
	if err := e.uploader.PutUpload(ctx, slot.UploadURL, data); err != nil {
		return "", err
	}
	return slot.PublicURL, nil
}

// apiTimeout bounds one Mezon API call over the socket.
const apiTimeout = 15 * time.Second

// callAPI calls one Mezon API method over the bot's socket (hot, or a
// transient one), the way current Mezon clients call the API.
func (e *Engine) callAPI(bot types.BotRef, method string, body []byte) ([]byte, error) {
	var payload []byte
	err := e.withConn(bot, func(c *ws.Conn) error {
		var err error
		payload, err = c.CallAPI(method, body, apiTimeout)
		return err
	})
	return payload, err
}

func (e *Engine) socketList(bot types.BotRef, method string, decode func([]byte) ([]rest.ClanEmoji, error)) ([]rest.ClanEmoji, error) {
	payload, err := e.callAPI(bot, method, nil)
	if err != nil {
		return nil, err
	}
	return decode(payload)
}

func (e *Engine) socketListStickers(bot types.BotRef) ([]rest.ClanSticker, error) {
	payload, err := e.callAPI(bot, "GetListStickersByUserId", nil)
	if err != nil {
		return nil, err
	}
	return rest.DecodeStickers(payload)
}

// dropSession forgets a bot's cached session (e.g. after a failed dial — the
// token may have expired server-side before our TTL).
func (e *Engine) dropSession(keyID string) {
	e.mu.Lock()
	delete(e.sessions, keyID)
	e.mu.Unlock()
}

// Register adds a bot. New bots are treated as just-active so the next
// rebalance opens their socket (budget permitting) — see Manager.Add for the
// cold-start rationale; idle bots then decay to warm/cold polling.
func (e *Engine) Register(bot types.BotRef) { e.mgr.Add(bot) }

// AddChannel registers a channel id to poll for a bot. Channels are normally
// learned from inbound messages; seed them explicitly for a cold bot that must
// be polled before any live activity (e.g. from tenant_clans.indexed_channel_ids).
func (e *Engine) AddChannel(keyID, channelID string) error {
	return e.store.AddChannel(context.Background(), keyID, channelID)
}

// Deregister removes a bot and closes its socket if hot.
// Its cached session goes too: a restart (or a re-register after a token
// rotation) exchanges a new one instead of reusing the old for up to
// sessionTTL (c0235).
func (e *Engine) Deregister(keyID string) {
	e.mgr.Remove(keyID)
	e.CloseHot(keyID)
	e.dropSession(keyID)
}

// Run starts the ping-wheel and the tiering loop; blocks until ctx is cancelled.
func (e *Engine) Run(ctx context.Context) {
	go e.pw.Run(ctx)
	e.mgr.Run(ctx)
}

// ── inbound delivery ────────────────────────────────────────────────────────

// onHotMessage handles a socket frame — it must dedup (the socket has no prior
// dedup), then deliver.
func (e *Engine) onHotMessage(bot types.BotRef, msg types.Message) {
	if seen, _ := e.store.Seen(context.Background(), bot.KeyID, msg.Key()); seen {
		return
	}
	e.deliver(bot, msg)
}

// onPollMessage handles a polled message — already deduped by the poller.
func (e *Engine) onPollMessage(bot types.BotRef, msg types.Message) {
	e.deliver(bot, msg)
}

func (e *Engine) deliver(bot types.BotRef, msg types.Message) {
	ctx := context.Background()
	_ = e.store.AddChannel(ctx, bot.KeyID, msg.ChannelID) // learn channels to poll
	e.mgr.Touch(bot.KeyID)                                // bump activity -> maybe promote
	if e.onMessage != nil {
		defer func() { _ = recover() }()
		e.onMessage(bot, msg)
	}
}

// SetReactionHandler registers where message-reaction events go: adds and
// removals (Reaction.Removed), never the bot's own. Only a hot socket sees
// them — a REST poll lists messages, not reactions — so a warm or cold bot
// misses reactions until it is promoted. Call before Run.
func (e *Engine) SetReactionHandler(fn func(types.BotRef, types.Reaction)) {
	e.onReaction = fn
}

func (e *Engine) deliverReaction(bot types.BotRef, r types.Reaction) {
	e.mgr.Touch(bot.KeyID) // a reaction is activity: keep the socket hot
	if e.onReaction != nil {
		defer func() { _ = recover() }()
		e.onReaction(bot, r)
	}
}

// SetButtonHandler (c0242) registers where button clicks on the bot's messages
// go, never the bot's own. Like reactions, only a hot socket sees them. Call
// before Run.
func (e *Engine) SetButtonHandler(fn func(types.BotRef, types.ButtonClick)) {
	e.onButton = fn
}

func (e *Engine) deliverButton(bot types.BotRef, c types.ButtonClick) {
	e.mgr.Touch(bot.KeyID) // a click is activity: keep the socket hot
	if e.onButton != nil {
		defer func() { _ = recover() }()
		e.onButton(bot, c)
	}
}

// SetTopicHandler registers where a topic being opened under a message goes.
// Only a hot socket sees it. Call before Run.
func (e *Engine) SetTopicHandler(fn func(types.BotRef, types.TopicOpened)) {
	e.onTopic = fn
}

func (e *Engine) deliverTopic(bot types.BotRef, o types.TopicOpened) {
	e.mgr.Touch(bot.KeyID) // opening a topic is activity: keep the socket hot
	defer func() { _ = recover() }()
	e.onTopic(bot, o)
}

// ── tier.Actuator ───────────────────────────────────────────────────────────

// ChannelRef names one channel of a clan.
type ChannelRef struct {
	ClanID    string
	ChannelID string
}

// SetPrivateChannels registers where the engine learns a bot's private
// channels. Mezon delivers a private channel only to a socket that was open
// when the bot was added to it, so every new socket (hot, or transient for a
// send) joins these with ChannelJoin. Call before Run.
func (e *Engine) SetPrivateChannels(fn func(keyID string) []ChannelRef) {
	e.privateChannels = fn
}

// joinPrivateChannels sends ChannelJoin for the bot's known private channels
// on a freshly dialed socket. Best-effort: a failed join is logged, never
// fatal — the socket still serves the clan's public channels.
func (e *Engine) joinPrivateChannels(bot types.BotRef, conn *ws.Conn) {
	if e.privateChannels == nil {
		return
	}
	joined := 0
	for _, r := range e.privateChannels(bot.KeyID) {
		if r.ClanID == "" || r.ChannelID == "" {
			continue
		}
		if err := conn.JoinChannel(r.ClanID, r.ChannelID, false); err != nil {
			log.Printf("private channel join failed (bot=%s channel=%s): %v", bot.BotUserID, r.ChannelID, err)
			continue
		}
		joined++
	}
	if joined > 0 {
		log.Printf("joined %d private channel(s) (bot=%s key=%s)", joined, bot.BotUserID, bot.KeyID)
	}
}

// OpenHot opens a live socket for a bot (non-blocking enough for the manager;
// on dial failure the bot is demoted back to Warm).
func (e *Engine) OpenHot(bot types.BotRef) {
	e.mu.Lock()
	if existing := e.hot[bot.KeyID]; existing != nil && !existing.Closed() {
		e.mu.Unlock()
		return
	}
	if _, exists := e.opening[bot.KeyID]; exists {
		e.mu.Unlock()
		return
	}
	e.opening[bot.KeyID] = struct{}{}
	e.mu.Unlock()

	go func() {
		token, wsHost, clanIDs := e.session(bot)
		// onClose evicts the dead conn and re-arms the tier manager so the
		// next rebalance re-dials — without it the bot stays "Hot" with a
		// zombie socket and is permanently deaf (silent: read loops don't log).
		onClose := func() {
			// Distinguish UNEXPECTED death (server drop, network blip — the
			// conn is still registered) from an intentional CloseHot
			// (deregister/demote already removed it): only the former re-arms,
			// otherwise a demoted bot Touch-refreshes itself and oscillates.
			e.mu.Lock()
			c := e.hot[bot.KeyID]
			unexpected := c != nil && c.Closed()
			if unexpected {
				delete(e.hot, bot.KeyID)
				e.pw.Remove(c)
			}
			e.mu.Unlock()
			if !unexpected {
				return
			}
			log.Printf("hot socket closed (bot=%s key=%s) — re-dialing", bot.BotUserID, bot.KeyID)
			e.dropSession(bot.KeyID) // session may have been invalidated server-side
			e.mgr.ForceTier(bot.KeyID, types.Warm)
			e.mgr.Touch(bot.KeyID) // fresh activity → immediate re-promotion → re-dial
		}
		var onReaction func(types.Reaction)
		if e.onReaction != nil {
			onReaction = func(r types.Reaction) { e.deliverReaction(bot, r) }
		}
		var onButton func(types.ButtonClick)
		if e.onButton != nil {
			onButton = func(c types.ButtonClick) { e.deliverButton(bot, c) }
		}
		var onTopic func(types.TopicOpened)
		if e.onTopic != nil {
			onTopic = func(o types.TopicOpened) { e.deliverTopic(bot, o) }
		}
		conn, err := ws.DialWithEvents(wsHost, e.cfg.WSSSL, token, bot.BotUserID, clanIDs, ws.Handlers{
			OnMessage:  func(m types.Message) { e.onHotMessage(bot, m) },
			OnReaction: onReaction,
			OnButton:   onButton,
			OnTopic:    onTopic,
			OnChannelAdded: func(a ws.ChannelAdded) {
				log.Printf("joined a channel the bot was added to (bot=%s key=%s clan=%s channel=%s type=%d)",
					bot.BotUserID, bot.KeyID, a.ClanID, a.ChannelID, a.ChannelType)
			},
		}, onClose)
		if err != nil {
			// Loud on purpose: a bad token or unreachable WS host otherwise
			// looks identical to a healthy idle bot from the outside.
			log.Printf("hot dial failed (bot=%s key=%s host=%s): %v — demoting to warm",
				bot.BotUserID, bot.KeyID, wsHost, err)
			e.dropSession(bot.KeyID) // may have expired server-side
			e.mu.Lock()
			delete(e.opening, bot.KeyID)
			e.mu.Unlock()
			e.mgr.ForceTier(bot.KeyID, types.Warm)
			return
		}
		log.Printf("hot socket open (bot=%s key=%s clans=%v)", bot.BotUserID, bot.KeyID, clanIDs)
		e.joinPrivateChannels(bot, conn)

		e.mu.Lock()
		if _, stillWanted := e.opening[bot.KeyID]; !stillWanted {
			e.mu.Unlock()
			_ = conn.Close()
			return
		}
		delete(e.opening, bot.KeyID)
		if existing := e.hot[bot.KeyID]; existing != nil && !existing.Closed() {
			e.mu.Unlock()
			_ = conn.Close()
			return
		}
		e.hot[bot.KeyID] = conn
		e.pw.Add(conn)
		e.mu.Unlock()
	}()
}

// CloseHot tears down a bot's live socket.
func (e *Engine) CloseHot(keyID string) {
	e.mu.Lock()
	conn := e.hot[keyID]
	delete(e.hot, keyID)
	delete(e.opening, keyID)
	e.mu.Unlock()
	if conn != nil {
		e.pw.Remove(conn)
		_ = conn.Close()
	}
}

// Poll runs one REST poll for a warm/cold bot.
func (e *Engine) Poll(bot types.BotRef) {
	token, _, _ := e.session(bot)
	e.poller.Submit(context.Background(), bot, token, nil)
}

// ── outbound (used by the consumer's turn handler) ──────────────────────────

// Send replies to a message. If the bot is hot it goes over the live socket;
// otherwise a transient lean socket is opened to send, then closed.
func (e *Engine) Send(bot types.BotRef, in types.Message, text string, asReply bool) error {
	var ref *ws.Ref
	if asReply && !in.IsDM() {
		username := in.ClanNick
		if username == "" {
			username = in.DisplayName
		}
		if username == "" {
			username = in.Username
		}
		ref = &ws.Ref{
			RefMessageID: in.MessageID, SenderID: in.SenderID,
			SenderUsername: username, SenderAvatar: in.Avatar, Content: in.Content,
		}
	}
	return e.SendTo(bot, in.ChannelID, in.ClanID, in.Mode, in.IsPublic, text, ws.SendOpts{Ref: ref})
}

// SendTo posts to an explicit channel — no inbound message required. Used for
// scheduler-produced outbound deliveries, where the caller supplies the
// channel coordinates (and mode/is_public from the channel-meta cache) plus
// any mention decorations. Hot socket when available, transient otherwise.
func (e *Engine) SendTo(bot types.BotRef, channelID, clanID string, mode int32, isPublic bool, text string, opts ws.SendOpts) error {
	e.mu.Lock()
	conn := e.hot[bot.KeyID]
	e.mu.Unlock()
	if conn != nil && !conn.Closed() {
		return conn.SendTextOpts(channelID, clanID, mode, isPublic, text, opts)
	}
	// Fallback: transient socket (rare — only when hot slots are saturated).
	token, wsHost, clanIDs := e.session(bot)
	tmp, err := ws.Dial(wsHost, e.cfg.WSSSL, token, bot.BotUserID, clanIDs, func(types.Message) {}, nil)
	if err != nil {
		return err
	}
	defer tmp.Close()
	e.joinPrivateChannels(bot, tmp)
	return tmp.SendTextOpts(channelID, clanID, mode, isPublic, text, opts)
}

// SendAck replies like Send and returns the id the server gave the new
// message, so the caller can edit it later (a "working on it" placeholder
// that becomes the answer). Waits up to timeout for the acknowledgement.
func (e *Engine) SendAck(bot types.BotRef, in types.Message, text string, asReply bool, timeout time.Duration) (string, error) {
	var ref *ws.Ref
	if asReply && !in.IsDM() {
		username := in.ClanNick
		if username == "" {
			username = in.DisplayName
		}
		if username == "" {
			username = in.Username
		}
		ref = &ws.Ref{
			RefMessageID: in.MessageID, SenderID: in.SenderID,
			SenderUsername: username, SenderAvatar: in.Avatar, Content: in.Content,
		}
	}
	var id string
	err := e.withConn(bot, func(c *ws.Conn) error {
		var err error
		id, err = c.SendTextAck(in.ChannelID, in.ClanID, in.Mode, in.IsPublic, text, ws.SendOpts{Ref: ref}, timeout)
		return err
	})
	return id, err
}

// SendToAck posts to an explicit channel like SendTo, then waits up to timeout
// for the server's acknowledgement and returns the new message's id. A delivery
// that must not be counted until Mezon has it (outbound streams) uses this:
// ws.ErrNoAck means unconfirmed, ws.ErrRejected means refused.
func (e *Engine) SendToAck(bot types.BotRef, channelID, clanID string, mode int32, isPublic bool, text string, opts ws.SendOpts, timeout time.Duration) (string, error) {
	var id string
	err := e.withConn(bot, func(c *ws.Conn) error {
		// Mezon may take a post into a clan this socket never joined and
		// deliver it nowhere: check membership first (c0235).
		if err := e.ensureMember(bot, c, clanID); err != nil {
			return err
		}
		var err error
		id, err = c.SendTextAck(channelID, clanID, mode, isPublic, text, opts, timeout)
		return err
	})
	return id, err
}

// SendContentToAck (c0242) is SendToAck with a PRE-BUILT content blob, sent as
// is: a card with an embed and buttons. opts' reference and mentions apply.
func (e *Engine) SendContentToAck(bot types.BotRef, channelID, clanID string, mode int32, isPublic bool, content string, opts ws.SendOpts, timeout time.Duration) (string, error) {
	var id string
	err := e.withConn(bot, func(c *ws.Conn) error {
		if err := e.ensureMember(bot, c, clanID); err != nil {
			return err
		}
		var err error
		id, err = c.SendContentAck(channelID, clanID, mode, isPublic, content, opts, timeout)
		return err
	})
	return id, err
}

// UpdateContentTo (c0242) edits a message the bot sent into a pre-built content
// blob and waits up to timeout for the server to confirm.
func (e *Engine) UpdateContentTo(bot types.BotRef, channelID, clanID, messageID string, mode int32, isPublic bool, content string, timeout time.Duration) error {
	return e.withConn(bot, func(c *ws.Conn) error {
		return c.UpdateContent(channelID, clanID, messageID, mode, isPublic, content, timeout)
	})
}

// UpdateTo replaces the content of a message the bot sent earlier and waits up
// to timeout for the server to confirm. ws.ErrNoAck means unconfirmed.
func (e *Engine) UpdateTo(bot types.BotRef, channelID, clanID, messageID string, mode int32, isPublic bool, text string, timeout time.Duration) error {
	return e.UpdateToOpts(bot, channelID, clanID, messageID, mode, isPublic, text, ws.SendOpts{}, timeout)
}

// UpdateToOpts is UpdateTo with custom emoji and attachments (ws.SendOpts;
// a reference or mention is not part of an edit).
func (e *Engine) UpdateToOpts(bot types.BotRef, channelID, clanID, messageID string, mode int32, isPublic bool, text string, opts ws.SendOpts, timeout time.Duration) error {
	return e.withConn(bot, func(c *ws.Conn) error {
		return c.UpdateTextOpts(channelID, clanID, messageID, mode, isPublic, text, opts, timeout)
	})
}

// RemoveFrom deletes a message in a channel and waits up to timeout for the
// server to confirm. ws.ErrNoAck means unconfirmed, ws.ErrRejected refused.
func (e *Engine) RemoveFrom(bot types.BotRef, channelID, clanID, messageID string, mode int32, isPublic bool, timeout time.Duration) error {
	return e.withConn(bot, func(c *ws.Conn) error {
		return c.RemoveMessage(clanID, channelID, messageID, mode, isPublic, timeout)
	})
}

// SendEphemeralTo posts text in a channel that only receiverIDs see, like
// SendToAck (membership checked first). The id is "" when the server gave none.
func (e *Engine) SendEphemeralTo(bot types.BotRef, receiverIDs []string, channelID, clanID string, mode int32, isPublic bool, text string, opts ws.SendOpts, timeout time.Duration) (string, error) {
	var id string
	err := e.withConn(bot, func(c *ws.Conn) error {
		if err := e.ensureMember(bot, c, clanID); err != nil {
			return err
		}
		var err error
		id, err = c.SendEphemeral(receiverIDs, channelID, clanID, mode, isPublic, text, opts, timeout)
		return err
	})
	return id, err
}

// withConn runs fn on the bot's hot socket, or on a transient one when the bot
// is not hot — the same fallback SendTo uses. A transient socket stays open
// until fn returns, so an acknowledgement it is waiting for can arrive.
func (e *Engine) withConn(bot types.BotRef, fn func(*ws.Conn) error) error {
	e.mu.Lock()
	conn := e.hot[bot.KeyID]
	e.mu.Unlock()
	if conn != nil && !conn.Closed() {
		return fn(conn)
	}
	token, wsHost, clanIDs := e.session(bot)
	tmp, err := ws.Dial(wsHost, e.cfg.WSSSL, token, bot.BotUserID, clanIDs, func(types.Message) {}, nil)
	if err != nil {
		return err
	}
	defer tmp.Close()
	e.joinPrivateChannels(bot, tmp)
	return fn(tmp)
}

// SendTyping emits a typing indicator if the bot is hot (no-op otherwise).
// The indicator carries the bot's name — BotRef's when set, else the account
// names cached with the session (a hot bot always has one: OpenHot resolved it).
func (e *Engine) SendTyping(bot types.BotRef, in types.Message) {
	e.mu.Lock()
	conn := e.hot[bot.KeyID]
	s := e.sessions[bot.KeyID]
	e.mu.Unlock()
	if conn == nil || conn.Closed() {
		return
	}
	username, displayName := bot.BotUsername, bot.BotDisplayName
	if username == "" {
		username = s.username
	}
	if displayName == "" {
		displayName = s.displayName
	}
	_ = conn.SendTyping(in.ChannelID, in.ClanID, bot.BotUserID, username, displayName, in.Mode, in.IsPublic)
}

// SendReaction adds (or removes) an emoji reaction on a message. emoji is a
// Unicode glyph or a custom shortcode (e.g. "pepe_joy"). emojiID is the numeric
// ID for custom clan emojis (empty for Unicode). action=true adds, false removes.
func (e *Engine) SendReaction(bot types.BotRef, in types.Message, emojiID, emoji string, action bool) error {
	e.mu.Lock()
	conn := e.hot[bot.KeyID]
	e.mu.Unlock()
	if conn != nil && !conn.Closed() {
		return conn.SendReaction(in.ClanID, in.ChannelID, in.MessageID, emojiID, emoji, action, in.Mode, in.IsPublic)
	}
	// Fallback: transient socket.
	token, wsHost, clanIDs := e.session(bot)
	tmp, err := ws.Dial(wsHost, e.cfg.WSSSL, token, bot.BotUserID, clanIDs, func(types.Message) {}, nil)
	if err != nil {
		return err
	}
	defer tmp.Close()
	e.joinPrivateChannels(bot, tmp)
	return tmp.SendReaction(in.ClanID, in.ChannelID, in.MessageID, emojiID, emoji, action, in.Mode, in.IsPublic)
}

// SendSticker sends a sticker as a message attachment. stickerShortcode is the
// sticker's shortcode (e.g. "froge_no"). stickerURL is the CDN image URL.
func (e *Engine) SendSticker(bot types.BotRef, in types.Message, stickerShortcode, stickerURL string) error {
	e.mu.Lock()
	conn := e.hot[bot.KeyID]
	e.mu.Unlock()
	if conn != nil && !conn.Closed() {
		return conn.SendSticker(in.ChannelID, in.ClanID, in.Mode, in.IsPublic, stickerShortcode, stickerURL)
	}
	// Fallback: transient socket.
	token, wsHost, clanIDs := e.session(bot)
	tmp, err := ws.Dial(wsHost, e.cfg.WSSSL, token, bot.BotUserID, clanIDs, func(types.Message) {}, nil)
	if err != nil {
		return err
	}
	defer tmp.Close()
	e.joinPrivateChannels(bot, tmp)
	return tmp.SendSticker(in.ChannelID, in.ClanID, in.Mode, in.IsPublic, stickerShortcode, stickerURL)
}
