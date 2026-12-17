package ws_test

import (
	"encoding/json"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/ws"
)

type attachmentWire struct {
	filename, url, filetype string
	size                    uint64
	width, height           uint64
}

// messageAttachments returns the attachments of the first ChannelMessageSend
// (envelope 8, field 5) or ChannelMessageUpdate (envelope 9, field 6), and the
// content blob.
func messageAttachments(tb testing.TB, env []byte) (string, []attachmentWire) {
	tb.Helper()
	var content string
	var out []attachmentWire
	walk(tb, env, func(num protowire.Number, typ protowire.Type, v []byte, _ uint64) {
		if typ != protowire.BytesType || (num != 8 && num != 9) {
			return
		}
		contentField, attField := protowire.Number(3), protowire.Number(5)
		if num == 9 {
			contentField, attField = 4, 6
		}
		walk(tb, v, func(f protowire.Number, _ protowire.Type, v []byte, _ uint64) {
			switch f {
			case contentField:
				content = string(v)
			case attField:
				var a attachmentWire
				walk(tb, v, func(f protowire.Number, _ protowire.Type, v []byte, u uint64) {
					switch f {
					case 1:
						a.filename = string(v)
					case 2:
						a.size = u
					case 3:
						a.url = string(v)
					case 4:
						a.filetype = string(v)
					case 5:
						a.width = u
					case 6:
						a.height = u
					}
				})
				out = append(out, a)
			}
		})
	})
	return content, out
}

// A reply image is a real attachment: Mezon renders an image/* attachment
// inline from its url, where a bare URL in the text is only a link.
func TestASendCarriesImageAttachments(t *testing.T) {
	env := ws.BuildSendEnvelope("22", "11", 2, true, "Here it is", ws.SendOpts{Attachments: []ws.Attachment{
		{Filename: "chart.png", URL: "https://x.test/a.png", Filetype: "image/png", Size: 1234, Width: 640, Height: 480},
		{Filename: "b.webp", URL: "https://x.test/b.webp", Filetype: "image/webp"},
	}})
	content, atts := messageAttachments(t, env)
	if decodeBlob(t, content).T != "Here it is" {
		t.Fatalf("content = %q", content)
	}
	want := []attachmentWire{
		{filename: "chart.png", url: "https://x.test/a.png", filetype: "image/png", size: 1234, width: 640, height: 480},
		{filename: "b.webp", url: "https://x.test/b.webp", filetype: "image/webp"},
	}
	if len(atts) != len(want) || atts[0] != want[0] || atts[1] != want[1] {
		t.Fatalf("attachments = %+v, want %+v", atts, want)
	}
}

// A sticker goes out the way the official client's sticker panel sends it:
// empty text, one attachment named by the sticker id, filetype "sticker".
func TestAStickerIsAnAttachmentNamedByItsID(t *testing.T) {
	env := ws.BuildSendEnvelope("22", "11", 2, true, "", ws.SendOpts{
		Attachments: []ws.Attachment{ws.StickerAttachment("7300000000000000001", "https://cdn.mezon.ai/stickers/7300000000000000001.webp")},
	})
	content, atts := messageAttachments(t, env)
	if content != `{"t":""}` {
		t.Fatalf("content = %q, want {\"t\":\"\"}", content)
	}
	if len(atts) != 1 || atts[0].filename != "7300000000000000001" || atts[0].filetype != "sticker" ||
		atts[0].url != "https://cdn.mezon.ai/stickers/7300000000000000001.webp" {
		t.Fatalf("attachments = %+v", atts)
	}
}

// An edit (the placeholder becoming the answer) carries the images too, on
// ChannelMessageUpdate field 6.
func TestAnEditCarriesAttachments(t *testing.T) {
	env := ws.BuildUpdateEnvelopeOpts("22", "11", "33", 2, true, "done", ws.SendOpts{
		Attachments: []ws.Attachment{{Filename: "a.png", URL: "https://x.test/a.png", Filetype: "image/png"}},
	})
	_, atts := messageAttachments(t, env)
	if len(atts) != 1 || atts[0].url != "https://x.test/a.png" {
		t.Fatalf("attachments = %+v", atts)
	}
}

type emojiBlob struct {
	T  string `json:"t"`
	EJ []struct {
		EmojiID string `json:"emojiid"`
		S       int    `json:"s"`
		E       int    `json:"e"`
	} `json:"ej"`
}

// A clan emoji named in the text is sent as one: an "ej" entity with its id
// over the UTF-16 span of ":name:", the shape Mezon clients render.
func TestAKnownShortnameBecomesACustomEmoji(t *testing.T) {
	emojis := map[string]string{"pepe_joy": "7312345678901234567", "ok": "42"}
	raw := ws.BuildContentWith("😀 **Chào** bạn :pepe_joy: nhé :unknown: `:ok:`", emojis)
	var blob emojiBlob
	if err := json.Unmarshal([]byte(raw), &blob); err != nil {
		t.Fatal(err)
	}
	if len(blob.EJ) != 1 {
		t.Fatalf("ej = %+v, want only pepe_joy (unknown stays text, code stays code)", blob.EJ)
	}
	e := blob.EJ[0]
	if e.EmojiID != "7312345678901234567" || sliceUTF16(blob.T, e.S, e.E) != ":pepe_joy:" {
		t.Fatalf("ej = %+v over %q", e, sliceUTF16(blob.T, e.S, e.E))
	}
}

// Without emojis the content is exactly what BuildContent makes: the wire
// goldens and every existing sender are unchanged.
func TestNoEmojisLeavesTheContentAsBefore(t *testing.T) {
	for _, text := range []string{"plain", "**b** https://x.test/a :pepe:", ""} {
		if got, want := ws.BuildContentWith(text, nil), ws.BuildContent(text); got != want {
			t.Errorf("BuildContentWith(%q) = %s, want %s", text, got, want)
		}
	}
}

// A shortname stored with its colons is found by its bare name.
func TestEmojiKeyIgnoresColonsAndCase(t *testing.T) {
	if ws.EmojiKey(":Pepe_Joy:") != "pepe_joy" || ws.EmojiKey("pepe_joy") != "pepe_joy" {
		t.Fatal("EmojiKey does not normalize")
	}
}
