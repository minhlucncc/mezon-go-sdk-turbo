package rest

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
)

// Endpoint is the gateway's answer to "which node should this session use",
// GET {gateway}/v2/healthy/endpoint. The official bot SDK (mezon-sdk
// MezonClientCore._resolveHealthyEndpoint) asks it when a connection to the
// session's node fails, and dials the tcp_url it names instead. Any field may
// be empty.
type Endpoint struct {
	APIURL    string
	WSURL     string
	TCPURL    string
	SessionID string
	// Status is the HTTP status (0 when the request did not complete).
	Status int
	// Redacted is the answer for a log line: URLs kept, every other value
	// replaced by its length, so no token or session id is ever printed.
	Redacted string
}

// HealthyEndpoint asks the gateway (this client's base path, where bots log
// in) for a node, as credential — the session's session_id, else its token,
// as the official SDK does. A non-200 answer is returned with its Status and
// an error; a 401/403 means the session must be exchanged again.
func (c *Client) HealthyEndpoint(ctx context.Context, credential string) (Endpoint, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.basePath+"/v2/healthy/endpoint", nil)
	if err != nil {
		return Endpoint{}, err
	}
	req.Header.Set("Authorization", "Bearer "+credential)
	res, err := c.http.Do(req)
	if err != nil {
		return Endpoint{}, fmt.Errorf("healthy endpoint: %w", err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	ep := Endpoint{Status: res.StatusCode, Redacted: RedactEndpoint(raw)}
	if res.StatusCode != http.StatusOK {
		return ep, fmt.Errorf("healthy endpoint: HTTP %d", res.StatusCode)
	}
	var p map[string]any
	if err := json.Unmarshal(raw, &p); err != nil {
		return ep, fmt.Errorf("healthy endpoint: bad response: %w", err)
	}
	ep.APIURL = str(p, "api_url", "apiUrl")
	ep.WSURL = str(p, "ws_url", "wsUrl")
	ep.TCPURL = str(p, "tcp_url", "tcpUrl")
	ep.SessionID = str(p, "session_id", "sessionId")
	return ep, nil
}

func str(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok && strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// RedactEndpoint renders a healthy-endpoint answer for a log: the value of a
// key naming a URL is kept; every other value becomes "<N chars>". An answer
// that is not a JSON object is shown by its length only.
func RedactEndpoint(raw []byte) string {
	var p map[string]any
	if err := json.Unmarshal(raw, &p); err != nil {
		return fmt.Sprintf("<%d bytes, not a JSON object>", len(raw))
	}
	keys := make([]string, 0, len(p))
	for k := range p {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		v := p[k]
		s, isStr := v.(string)
		switch lk := strings.ToLower(k); {
		case isStr && strings.HasSuffix(lk, "url"):
			// A query string could carry a credential; the address cannot.
			if i := strings.IndexAny(s, "?#"); i >= 0 {
				s = s[:i] + "<query dropped>"
			}
			parts = append(parts, fmt.Sprintf("%s=%q", k, s))
		case isStr:
			parts = append(parts, fmt.Sprintf("%s=<%d chars>", k, len(s)))
		default:
			parts = append(parts, fmt.Sprintf("%s=<%T>", k, v))
		}
	}
	return "{" + strings.Join(parts, " ") + "}"
}
