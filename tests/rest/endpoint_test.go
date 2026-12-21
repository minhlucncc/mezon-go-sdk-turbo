package rest_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/mezon/mezon-go-sdk-turbo/lib/rest"
)

func TestHealthyEndpoint(t *testing.T) {
	var bearer string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v2/healthy/endpoint" || r.Method != http.MethodGet {
			http.NotFound(w, r)
			return
		}
		bearer = r.Header.Get("Authorization")
		if bearer == "Bearer expired" {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"code":16,"message":"Auth token required"}`))
			return
		}
		_, _ = w.Write([]byte(`{"api_url":"https://api.test","ws_url":"sock.test","tcp_url":"tcp3.test:8443","session_id":"sid-SECRET"}`))
	}))
	defer srv.Close()
	c := rest.New(srv.URL)

	ep, err := c.HealthyEndpoint(context.Background(), "sid")
	if err != nil {
		t.Fatal(err)
	}
	if bearer != "Bearer sid" || ep.TCPURL != "tcp3.test:8443" || ep.APIURL != "https://api.test" ||
		ep.WSURL != "sock.test" || ep.SessionID != "sid-SECRET" || ep.Status != 200 {
		t.Fatalf("endpoint = %+v (bearer %q)", ep, bearer)
	}
	if strings.Contains(ep.Redacted, "SECRET") || !strings.Contains(ep.Redacted, `tcp_url="tcp3.test:8443"`) {
		t.Fatalf("redacted = %s", ep.Redacted)
	}

	ep, err = c.HealthyEndpoint(context.Background(), "expired")
	if err == nil || ep.Status != http.StatusUnauthorized {
		t.Fatalf("401: err=%v status=%d", err, ep.Status)
	}
}

func TestRedactEndpoint(t *testing.T) {
	got := rest.RedactEndpoint([]byte(`{"tcp_url":"a.test:1?token=SECRET","token":"SECRET","n":3}`))
	if strings.Contains(got, "SECRET") {
		t.Fatalf("redacted = %s", got)
	}
	if want := `{n=<float64> tcp_url="a.test:1<query dropped>" token=<6 chars>}`; got != want {
		t.Fatalf("redacted = %s, want %s", got, want)
	}
	if got := rest.RedactEndpoint([]byte("Auth token required")); got != "<19 bytes, not a JSON object>" {
		t.Fatalf("non-JSON = %s", got)
	}
}
