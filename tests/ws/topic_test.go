package ws_test

import (
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

func topicOf(t *testing.T, env []byte) uint64 {
	t.Helper()
	_, _, n := protowire.ConsumeTag(env)
	inner, _ := protowire.ConsumeBytes(env[n:])
	for len(inner) > 0 {
		num, typ, n := protowire.ConsumeTag(inner)
		inner = inner[n:]
		if num == 13 && typ == protowire.VarintType {
			v, _ := protowire.ConsumeVarint(inner)
			return v
		}
		inner = inner[protowire.ConsumeFieldValue(num, typ, inner):]
	}
	return 0
}

func TestBuildSendEnvelopeCarriesTheTopic(t *testing.T) {
	if got := topicOf(t, ws.BuildSendEnvelope("222", "777", 2, true, "hi", ws.SendOpts{TopicID: "9001"})); got != 9001 {
		t.Fatalf("topic_id = %d", got)
	}
	if got := topicOf(t, ws.BuildSendEnvelope("222", "777", 2, true, "hi", ws.SendOpts{})); got != 0 {
		t.Fatalf("a channel message carries topic_id %d", got)
	}
}
