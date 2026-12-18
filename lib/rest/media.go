package rest

import (
	"context"
	"fmt"
	"strconv"

	"google.golang.org/protobuf/encoding/protowire"
)

// ClanEmoji is one custom emoji a bot can use.
type ClanEmoji struct {
	ID        string
	Shortname string
	URL       string // the image ("src"); empty on some rows
	Category  string
	ClanID    string
	ForSale   bool
}

// ClanSticker is one sticker a bot can send.
type ClanSticker struct {
	ID        string
	Shortname string
	URL       string // the image ("source")
	Category  string
	ClanID    string
	ForSale   bool
	// MediaType is 0 for a sticker, 1 for a sound clip (the same list holds both).
	MediaType int
}

// ListEmojis returns every custom emoji the bot can use, across its clans:
// POST /mezon.api.Mezon/GetListEmojisByUserId, empty request. Live
// EmojiListedResponse{1 repeated ClanEmoji{1 id i64, 2 src, 3 shortname,
// 4 category, 5 creator_id i64, 6 clan_id i64, 7 logo, 8 clan_name,
// 9 is_for_sale bool}} (mezon-js-protobuf ClanEmoji.encode).
func (c *Client) ListEmojis(ctx context.Context, baseURL, sessionToken string) ([]ClanEmoji, error) {
	payload, err := c.rpc(ctx, baseURL, sessionToken, "GetListEmojisByUserId", nil)
	if err != nil {
		return nil, fmt.Errorf("list emojis: %w", err)
	}
	return DecodeEmojis(payload)
}

// DecodeEmojis reads an EmojiListedResponse.
func DecodeEmojis(payload []byte) ([]ClanEmoji, error) {
	var out []ClanEmoji
	err := eachRepeated(payload, func(item []byte) {
		var e ClanEmoji
		walk(item, func(num protowire.Number, v uint64, b []byte) {
			switch num {
			case 1:
				e.ID = strconv.FormatUint(v, 10)
			case 2:
				e.URL = string(b)
			case 3:
				e.Shortname = string(b)
			case 4:
				e.Category = string(b)
			case 6:
				e.ClanID = strconv.FormatUint(v, 10)
			case 9:
				e.ForSale = v != 0
			}
		})
		if e.ID != "" && e.ID != "0" && e.Shortname != "" {
			out = append(out, e)
		}
	})
	if err != nil {
		return nil, fmt.Errorf("list emojis: %w", err)
	}
	return out, nil
}

// ListStickers returns every sticker (and sound clip) the bot can send:
// POST /mezon.api.Mezon/GetListStickersByUserId, empty request. Live
// StickerListedResponse{1 repeated ClanSticker{1 id i64, 2 source,
// 3 shortname, 4 category, 5 creator_id i64, 6 create_time_seconds u32,
// 7 clan_id i64, 8 logo, 9 clan_name, 10 media_type i32, 11 is_for_sale bool}}
// (mezon-js-protobuf ClanSticker.encode).
func (c *Client) ListStickers(ctx context.Context, baseURL, sessionToken string) ([]ClanSticker, error) {
	payload, err := c.rpc(ctx, baseURL, sessionToken, "GetListStickersByUserId", nil)
	if err != nil {
		return nil, fmt.Errorf("list stickers: %w", err)
	}
	return DecodeStickers(payload)
}

// DecodeStickers reads a StickerListedResponse.
func DecodeStickers(payload []byte) ([]ClanSticker, error) {
	var out []ClanSticker
	err := eachRepeated(payload, func(item []byte) {
		var s ClanSticker
		walk(item, func(num protowire.Number, v uint64, b []byte) {
			switch num {
			case 1:
				s.ID = strconv.FormatUint(v, 10)
			case 2:
				s.URL = string(b)
			case 3:
				s.Shortname = string(b)
			case 4:
				s.Category = string(b)
			case 7:
				s.ClanID = strconv.FormatUint(v, 10)
			case 10:
				s.MediaType = int(v)
			case 11:
				s.ForSale = v != 0
			}
		})
		if s.ID != "" && s.ID != "0" {
			out = append(out, s)
		}
	})
	if err != nil {
		return nil, fmt.Errorf("list stickers: %w", err)
	}
	return out, nil
}
