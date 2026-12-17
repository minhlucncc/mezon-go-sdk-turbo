package ws

import (
	"encoding/json"
	"regexp"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
)

// Attachment is one MessageAttachment on a sent or edited message.
//
// Live MessageAttachment (mezon-js-protobuf api.MessageAttachment.encode):
// 1 filename str, 2 size i64, 3 url str, 4 filetype str, 5 width i32,
// 6 height i32. An image renders inline from its url (any host) when the
// filetype is image/*. A clan sticker is an attachment with filetype
// "sticker", filename = the sticker's id and url = its image (what the
// official client's sticker panel sends, with an empty {"t":""} content).
type Attachment struct {
	Filename string
	URL      string
	Filetype string
	Size     int64
	Width    int32
	Height   int32
}

// StickerFiletype is the filetype of a sticker attachment.
const StickerFiletype = "sticker"

// StickerAttachment is the attachment the official client sends for a clan
// sticker: filename is the sticker id, filetype "sticker".
func StickerAttachment(stickerID, url string) Attachment {
	return Attachment{Filename: stickerID, URL: url, Filetype: StickerFiletype}
}

func appendAttachment(b []byte, num protowire.Number, a Attachment) []byte {
	var att []byte
	att = appendStringField(att, 1, a.Filename)
	if a.Size > 0 {
		att = appendVarintField(att, 2, uint64(a.Size))
	}
	att = appendStringField(att, 3, a.URL)
	att = appendStringField(att, 4, a.Filetype)
	if a.Width > 0 {
		att = appendVarintField(att, 5, uint64(uint32(a.Width)))
	}
	if a.Height > 0 {
		att = appendVarintField(att, 6, uint64(uint32(a.Height)))
	}
	return appendMessageField(b, num, att)
}

// emojiSpan is one custom emoji in a content blob ("ej"): the emoji's id over
// the UTF-16 span of its ":shortname:" in "t" — what Mezon clients render a
// clan emoji from (processEntitiesDirectly: MessageEntityCustomEmoji).
type emojiSpan struct {
	EmojiID string `json:"emojiid"`
	S       int    `json:"s"`
	E       int    `json:"e"`
}

var shortnameRE = regexp.MustCompile(`:([A-Za-z0-9_+\-]{1,64}):`)

// EmojiKey normalizes a clan emoji shortname for lookup: Mezon stores some
// with their colons (":pepe_joy:"), some without.
func EmojiKey(shortname string) string {
	return strings.ToLower(strings.Trim(strings.TrimSpace(shortname), ":"))
}

// BuildContentWith is BuildContent plus clan custom emoji: every ":name:" in
// the text whose EmojiKey is in emojis (key → emoji id) gets an "ej" entity.
// A name that is not there stays plain text. Code spans and links are left
// alone.
func BuildContentWith(text string, emojis map[string]string) string {
	clean, marks := markdownSpans(text)
	links := linkSpans(clean)
	out := map[string]any{"t": clean}
	for _, link := range links {
		marks = append(marks, markSpan{S: link.S, E: link.E, Type: "lk"})
	}
	if len(marks) > 0 {
		out["mk"] = marks
	}
	if ej := emojiSpans(clean, marks, emojis); len(ej) > 0 {
		out["ej"] = ej
	}
	blob, _ := json.Marshal(out)
	return string(blob)
}

func emojiSpans(clean string, marks []markSpan, emojis map[string]string) []emojiSpan {
	if len(emojis) == 0 || !strings.Contains(clean, ":") {
		return nil
	}
	var out []emojiSpan
	for _, loc := range shortnameRE.FindAllStringSubmatchIndex(clean, -1) {
		id, ok := emojis[EmojiKey(clean[loc[2]:loc[3]])]
		if !ok || id == "" {
			continue
		}
		s := utf16Len(clean[:loc[0]])
		e := s + utf16Len(clean[loc[0]:loc[1]])
		if overlapsMark(s, e, marks) {
			continue
		}
		out = append(out, emojiSpan{EmojiID: id, S: s, E: e})
	}
	return out
}

// overlapsMark reports whether [s,e) overlaps a code span or a link — text
// that renders verbatim, where an emoji image would be wrong.
func overlapsMark(s, e int, marks []markSpan) bool {
	for _, m := range marks {
		if m.Type == "b" {
			continue
		}
		if s < m.E && m.S < e {
			return true
		}
	}
	return false
}
