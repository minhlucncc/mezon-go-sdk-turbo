package rest_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/rest"
)

func vfield(b []byte, n protowire.Number, v uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(b, n, protowire.VarintType), v)
}

func sfield(b []byte, n protowire.Number, s string) []byte {
	return protowire.AppendString(protowire.AppendTag(b, n, protowire.BytesType), s)
}

func listServer(t *testing.T, method string, items ...[]byte) *httptest.Server {
	var resp []byte
	for _, it := range items {
		resp = protowire.AppendBytes(protowire.AppendTag(resp, 1, protowire.BytesType), it)
	}
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/mezon.api.Mezon/"+method || r.Header.Get("Authorization") != "Bearer tok" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(resp)
	}))
}

// The emoji list is read by the live ClanEmoji field numbers.
func TestListEmojis(t *testing.T) {
	e := vfield(nil, 1, 7312345678901234567)
	e = sfield(e, 2, "https://cdn.mezon.ai/emojis/7312345678901234567.webp")
	e = sfield(e, 3, "pepe_joy")
	e = sfield(e, 4, "Clan")
	e = vfield(e, 5, 99)
	e = vfield(e, 6, 2061345416372293632)
	e = vfield(e, 9, 1)
	srv := listServer(t, "GetListEmojisByUserId", e)
	defer srv.Close()
	got, err := rest.New(srv.URL).ListEmojis(t.Context(), srv.URL, "tok")
	if err != nil {
		t.Fatal(err)
	}
	want := rest.ClanEmoji{ID: "7312345678901234567", Shortname: "pepe_joy",
		URL: "https://cdn.mezon.ai/emojis/7312345678901234567.webp", Category: "Clan",
		ClanID: "2061345416372293632", ForSale: true}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("emojis = %+v, want %+v", got, want)
	}
}

// The sticker list is read by the live ClanSticker field numbers (clan_id is
// 7 here, not 6 as on an emoji).
func TestListStickers(t *testing.T) {
	s := vfield(nil, 1, 7300000000000000001)
	s = sfield(s, 2, "https://cdn.mezon.ai/stickers/7300000000000000001.webp")
	s = sfield(s, 3, "cat_wave")
	s = sfield(s, 4, "Mèo")
	s = vfield(s, 6, 1700000000)
	s = vfield(s, 7, 2061345416372293632)
	s = vfield(s, 10, 1)
	srv := listServer(t, "GetListStickersByUserId", s)
	defer srv.Close()
	got, err := rest.New(srv.URL).ListStickers(t.Context(), srv.URL, "tok")
	if err != nil {
		t.Fatal(err)
	}
	want := rest.ClanSticker{ID: "7300000000000000001", Shortname: "cat_wave",
		URL: "https://cdn.mezon.ai/stickers/7300000000000000001.webp", Category: "Mèo",
		ClanID: "2061345416372293632", MediaType: 1}
	if len(got) != 1 || got[0] != want {
		t.Fatalf("stickers = %+v, want %+v", got, want)
	}
}
