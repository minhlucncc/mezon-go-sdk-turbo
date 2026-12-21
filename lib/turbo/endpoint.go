package turbo

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"time"

	"github.com/mezon/mezon-go-sdk-turbo/lib/rest"
	"github.com/mezon/mezon-go-sdk-turbo/lib/types"
	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// c0239 — where a bot's API calls over TLS TCP go.
//
// The official bot SDK (mezon-sdk MezonClientCore) dials the session's
// tcp_url, port 443 when it names none, and sends the session token. When that
// connection fails it asks the gateway GET /v2/healthy/endpoint (Bearer: the
// session's session_id, else its token) at most every 15 s, and dials the
// tcp_url that names instead; a 401/403 there means the session must be
// exchanged again. This does the same for one API call, and remembers the
// gateway's answer per bot for nodeTTL so the next call goes straight there.

// EndpointResolver asks Mezon's gateway which node a session should use
// (rest.Client satisfies it).
type EndpointResolver interface {
	HealthyEndpoint(ctx context.Context, credential string) (rest.Endpoint, error)
}

const (
	// nodeTTL is how long the gateway's answer is used before it is asked again.
	nodeTTL = 5 * time.Minute
	// nodeAskInterval is the least time between two asks for one bot (the
	// official SDK's HEALTHY_ENDPOINT_MIN_INTERVAL_MS).
	nodeAskInterval = 15 * time.Second
	// tcpAttemptTimeout bounds one connection attempt: two fit in the
	// consumer's upload budget.
	tcpAttemptTimeout = 10 * time.Second
)

type cachedNode struct {
	keyHash  string // the API key the answer was asked for
	tcpURL   string // "" when the gateway named none
	redacted string // the answer as logged
	asked    time.Time
}

// errNoNode means neither the session nor the gateway named a TCP node.
var errNoNode = errors.New("no tcp node")

func (e *Engine) node(bot types.BotRef) (cachedNode, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	n, ok := e.nodes[bot.KeyID]
	if !ok || n.keyHash != keyHash(bot.BotToken) {
		return cachedNode{}, false
	}
	return n, true
}

func (e *Engine) forgetNode(bot types.BotRef) {
	e.mu.Lock()
	if n, ok := e.nodes[bot.KeyID]; ok {
		// Keep when it was asked, so a failing node is not asked about in a loop.
		e.nodes[bot.KeyID] = cachedNode{keyHash: n.keyHash, asked: n.asked}
	}
	e.mu.Unlock()
}

// askNode asks the gateway for the bot's node, and returns the session to
// call it with (a new one after a 401/403). ok is false when nothing new was
// learned: no resolver, asked too recently, or the gateway did not answer.
func (e *Engine) askNode(ctx context.Context, bot types.BotRef, s cachedSession) (cachedNode, cachedSession, bool) {
	if e.endpoints == nil {
		return cachedNode{}, s, false
	}
	kh := keyHash(bot.BotToken)
	e.mu.Lock()
	prev, had := e.nodes[bot.KeyID]
	if had && prev.keyHash == kh && time.Since(prev.asked) < nodeAskInterval {
		e.mu.Unlock()
		return prev, s, prev.tcpURL != ""
	}
	e.nodes[bot.KeyID] = cachedNode{keyHash: kh, asked: time.Now()}
	e.mu.Unlock()

	cred, credKind := s.sessionID, "session_id"
	if cred == "" {
		cred, credKind = s.token, "session token"
	}
	actx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	ep, err := e.endpoints.HealthyEndpoint(actx, cred)
	if err != nil {
		log.Printf("tcp api: healthy endpoint asked as %s (bot=%s key=%s): %v; answer %s",
			credKind, bot.BotUserID, bot.KeyID, err, ep.Redacted)
		if ep.Status == http.StatusUnauthorized || ep.Status == http.StatusForbidden {
			// The session is no longer good: exchange it, and use the node
			// the new session names (the official SDK does the same).
			e.dropSession(bot.KeyID)
			fresh, ferr := e.sessionWithin(bot, sessionTTL)
			if ferr != nil {
				return cachedNode{}, s, false
			}
			return cachedNode{tcpURL: fresh.tcpURL, redacted: "(new session)"}, fresh, fresh.tcpURL != ""
		}
		return cachedNode{}, s, false
	}
	n := cachedNode{keyHash: kh, tcpURL: ep.TCPURL, redacted: ep.Redacted, asked: time.Now()}
	e.mu.Lock()
	e.nodes[bot.KeyID] = n
	if ep.SessionID != "" {
		if cs, ok := e.sessions[bot.KeyID]; ok && cs.keyHash == kh {
			cs.sessionID = ep.SessionID
			e.sessions[bot.KeyID] = cs
		}
	}
	e.mu.Unlock()
	if ep.SessionID != "" {
		s.sessionID = ep.SessionID
	}
	return n, s, n.tcpURL != ""
}

// callAPITCP makes one API call over TLS TCP: at the gateway's cached node
// when there is one, else the session's tcp_url; after a failure that is not
// Mezon's own refusal, it asks the gateway and tries its node once. Every
// failed attempt is logged on one line without any credential.
func (e *Engine) callAPITCP(ctx context.Context, bot types.BotRef, s cachedSession, method string, body []byte) ([]byte, error) {
	addr, source, answer := s.tcpURL, "login", ""
	if n, ok := e.node(bot); ok && n.tcpURL != "" && time.Since(n.asked) < nodeTTL {
		addr, source, answer = n.tcpURL, "healthy endpoint", n.redacted
	}
	if addr == "" {
		n, fresh, ok := e.askNode(ctx, bot, s)
		if !ok {
			return nil, errNoNode
		}
		addr, source, answer, s = n.tcpURL, "healthy endpoint", n.redacted, fresh
	}
	payload, err := e.tcpAttempt(ctx, bot, s, method, body, addr, source, answer)
	if err == nil {
		return payload, nil
	}
	var apiErr *ws.APIError
	if errors.As(err, &apiErr) {
		return nil, err // the node answered: asking elsewhere would not help
	}
	// c0242 — the node refused the session token (HTTP 401/403, then a
	// close): the node is fine, the session is not. Exchange it and try the
	// same node once more.
	var refused *ws.NodeHTTPError
	if errors.As(err, &refused) && refused.TokenRefused() {
		e.dropSession(bot.KeyID)
		fresh, ferr := e.sessionWithin(bot, sessionTTL)
		if ferr != nil {
			return nil, fmt.Errorf("%w (and a new session: %v)", err, ferr)
		}
		if source == "login" && fresh.tcpURL != "" {
			addr = fresh.tcpURL
		}
		return e.tcpAttempt(ctx, bot, fresh, method, body, addr, source, answer)
	}
	if source == "healthy endpoint" {
		e.forgetNode(bot)
	}
	n, fresh, ok := e.askNode(ctx, bot, s)
	if !ok || (n.tcpURL == addr && fresh.token == s.token) {
		return nil, err
	}
	payload, err2 := e.tcpAttempt(ctx, bot, fresh, method, body, n.tcpURL, "healthy endpoint", n.redacted)
	if err2 != nil {
		e.forgetNode(bot)
		return nil, fmt.Errorf("%w (and before it, at %s: %v)", err2, addr, err)
	}
	return payload, nil
}

func (e *Engine) tcpAttempt(ctx context.Context, bot types.BotRef, s cachedSession, method string, body []byte, addr, source, answer string) ([]byte, error) {
	payload, at, err := ws.CallAPITCPTrace(ctx, addr, s.token, method, body, tcpAttemptTimeout)
	if err != nil {
		log.Print(attemptLine(bot, method, addr, source, answer, at, err))
		// c0243 — the error says where the attempt went and what came back,
		// so a caller (the worker's upload probe) can report it without the
		// log. %w keeps APIError and NodeHTTPError matchable.
		return payload, fmt.Errorf("%w [dialed %s from %s; server: %s]", err, at.Addr, source, serverSaw(at))
	}
	return payload, err
}

// serverSaw says what a TCP attempt got back from the node, without any
// credential: the first bytes or none, and whether a ping was answered.
func serverSaw(at ws.TCPAttempt) string {
	got := "no bytes"
	switch {
	case len(at.FirstBytes) > 0:
		got = fmt.Sprintf("first %d bytes % x", len(at.FirstBytes), at.FirstBytes)
	case at.TimedOut:
		got = "no bytes before the timeout"
	}
	// c0242 — whether the node answered a ping before the request went: a
	// node that pongs and then ignores the request is not a dead node.
	if at.Ready {
		got += " (answered a ping before the request)"
	} else if at.Addr != "" {
		got += " (answered no ping)"
	}
	return got
}

// attemptLine is the one log line for a failed TCP API attempt. It names the
// token kind sent, never the token.
func attemptLine(bot types.BotRef, method, tcpURL, source, answer string, at ws.TCPAttempt, err error) string {
	got := serverSaw(at)
	if answer == "" {
		answer = "(not asked)"
	}
	return fmt.Sprintf("tcp api: %s failed (bot=%s key=%s): tcp_url %q from %s, dialed %s, sent the session token; server: %s; healthy endpoint: %s; error: %v",
		method, bot.BotUserID, bot.KeyID, tcpURL, source, at.Addr, got, answer, err)
}
