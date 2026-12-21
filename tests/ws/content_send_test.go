package ws_test

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// field returns the first string value of field num inside the envelope's
// single top-level message field.
func innerString(t *testing.T, env []byte, num protowire.Number) string {
	t.Helper()
	_, _, n := protowire.ConsumeTag(env)
	inner, m := protowire.ConsumeBytes(env[n:])
	if m < 0 {
		t.Fatal("bad envelope")
	}
	for len(inner) > 0 {
		f, typ, n := protowire.ConsumeTag(inner)
		inner = inner[n:]
		if f == num && typ == protowire.BytesType {
			v, _ := protowire.ConsumeString(inner)
			return v
		}
		inner = inner[protowire.ConsumeFieldValue(f, typ, inner):]
	}
	return ""
}

const cardBlob = `{"t":"","embed":[{"title":"Câu 1","color":"#4fb3ff"}],"components":[{"components":[{"id":"mq:1:A","type":1,"component":{"label":"A. 72","style":1}}]}]}`

// A pre-built content blob goes out exactly as given: no markdown pass, no
// re-wrapping in {"t": ...}.
func TestSendContentAckSendsTheBlobAsIs(t *testing.T) {
	env := ws.BuildSendEnvelopeRaw("222", "111", 2, true, cardBlob, ws.SendOpts{})
	if got := innerString(t, env, 3); got != cardBlob {
		t.Fatalf("send content = %q", got)
	}
	upd := ws.BuildUpdateEnvelopeContent("222", "111", "333", 2, true, cardBlob)
	if got := innerString(t, upd, 4); got != cardBlob {
		t.Fatalf("update content = %q", got)
	}
}
