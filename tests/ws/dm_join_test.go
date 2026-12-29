package ws_test

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

// The DM space join is mezon-js's joinClanChat("0", true): Envelope.clan_join
// (3) holding only is_last_field (2) = true; clan 0 is omitted.
func TestDMSpaceJoinIsClanZeroWithIsLastField(t *testing.T) {
	want := []byte{0x1a, 0x02, 0x10, 0x01}
	if got := ws.BuildDMSpaceJoinEnvelope(); !bytes.Equal(got, want) {
		t.Fatalf("DM space join = % x, want % x", got, want)
	}
}

// A DM channel join is ChannelJoin{2 channel_id, 3 channel_type: 3}; clan 0
// and is_public false are omitted.
func TestDMChannelJoinCarriesTheDMType(t *testing.T) {
	inner := protowire.AppendVarint(protowire.AppendTag(nil, 2, protowire.VarintType), 4343)
	inner = protowire.AppendVarint(protowire.AppendTag(inner, 3, protowire.VarintType), 3)
	want := protowire.AppendBytes(protowire.AppendTag(nil, 4, protowire.BytesType), inner)
	if got := ws.BuildDMChannelJoinEnvelope("4343"); !bytes.Equal(got, want) {
		t.Fatalf("DM channel join = % x, want % x", got, want)
	}
}

func TestDecodeChannelAddedReadsTheChannelAndUsers(t *testing.T) {
	var desc []byte
	desc = protowire.AppendVarint(protowire.AppendTag(desc, 3, protowire.VarintType), 4343)
	desc = protowire.AppendVarint(protowire.AppendTag(desc, 6, protowire.VarintType), 3)
	desc = protowire.AppendVarint(protowire.AppendTag(desc, 9, protowire.VarintType), 1)
	ev := protowire.AppendBytes(protowire.AppendTag(nil, 1, protowire.BytesType), desc)
	for _, u := range []uint64{42, 600} {
		ev = protowire.AppendBytes(protowire.AppendTag(ev, 2, protowire.BytesType),
			protowire.AppendVarint(protowire.AppendTag(nil, 1, protowire.VarintType), u))
	}
	frame := protowire.AppendBytes(protowire.AppendTag(nil, 36, protowire.BytesType), ev)

	a, ok := ws.DecodeChannelAdded(frame)
	if !ok || a.ClanID != "0" || a.ChannelID != "4343" || a.ChannelType != 3 || !a.Private ||
		!a.Includes("600") || a.Includes("7") {
		t.Fatalf("decoded %+v ok=%v", a, ok)
	}
	if _, ok := ws.DecodeChannelAdded(ws.BuildDMSpaceJoinEnvelope()); ok {
		t.Fatal("a clan join decoded as a channel-added event")
	}
}
