package rest

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"google.golang.org/protobuf/encoding/protowire"
)

// Mezon's media CDNs, by UploadAttachment.type_cdn (the web client's
// ETypesCDN: 1 MEZON, 2 CLOUDFLARE; production NX_MEZON_CDN_URL and
// NX_CLOUDFLARE_CDN_URL).
const (
	CDNMezon      = "https://cdn.mezon.ai"
	CDNCloudflare = "https://cdn.komu.vn"
)

// UploadAttachmentRequest asks Mezon for a place to put one file.
// Live UploadAttachmentRequest (mezon-js-protobuf): 1 filename, 2 filetype
// (a category: "image", "video", "audio" or "doc"), 3 size i32, 4 width i32,
// 5 height i32, 6 part_count i32, 7 channel_id i64, 8 transcode_hls bool.
type UploadAttachmentRequest struct {
	Filename  string
	Filetype  string
	Size      int
	Width     int
	Height    int
	ChannelID string
}

// UploadSlot is Mezon's answer: PUT the bytes to UploadURL, then the file is
// served at PublicURL. Live UploadAttachment: 1 filename (the object key),
// 2 url (presigned PUT), 3 type_cdn i32.
type UploadSlot struct {
	Key       string
	UploadURL string
	PublicURL string
}

// RequestUpload calls POST /mezon.api.Mezon/UploadAttachmentFile over HTTP.
// Live, that route refuses a bot's session with 403: turbo.Engine asks over
// the socket instead (EncodeUploadRequest / DecodeUploadSlot).
func (c *Client) RequestUpload(ctx context.Context, baseURL, sessionToken string, r UploadAttachmentRequest) (UploadSlot, error) {
	payload, err := c.rpc(ctx, baseURL, sessionToken, "UploadAttachmentFile", EncodeUploadRequest(r))
	if err != nil {
		return UploadSlot{}, fmt.Errorf("upload attachment: %w", err)
	}
	return DecodeUploadSlot(payload)
}

// EncodeUploadRequest is the protobuf UploadAttachmentRequest.
func EncodeUploadRequest(r UploadAttachmentRequest) []byte {
	var req []byte
	req = protowire.AppendString(protowire.AppendTag(req, 1, protowire.BytesType), r.Filename)
	req = protowire.AppendString(protowire.AppendTag(req, 2, protowire.BytesType), r.Filetype)
	for _, f := range []struct {
		num protowire.Number
		v   int
	}{{3, r.Size}, {4, r.Width}, {5, r.Height}} {
		if f.v > 0 {
			req = protowire.AppendVarint(protowire.AppendTag(req, f.num, protowire.VarintType), uint64(f.v))
		}
	}
	if id, err := strconv.ParseUint(r.ChannelID, 10, 64); err == nil && id > 0 {
		req = protowire.AppendVarint(protowire.AppendTag(req, 7, protowire.VarintType), id)
	}
	return req
}

// DecodeUploadSlot reads an UploadAttachment answer.
func DecodeUploadSlot(payload []byte) (UploadSlot, error) {
	var slot UploadSlot
	cdn := uint64(0)
	walk(payload, func(num protowire.Number, v uint64, b []byte) {
		switch num {
		case 1:
			slot.Key = string(b)
		case 2:
			slot.UploadURL = string(b)
		case 3:
			cdn = v
		}
	})
	if slot.Key == "" || slot.UploadURL == "" {
		return UploadSlot{}, fmt.Errorf("upload attachment: no upload slot in the answer")
	}
	base := CDNMezon
	if cdn == 2 {
		base = CDNCloudflare
	}
	slot.PublicURL = base + "/" + strings.TrimLeft(slot.Key, "/")
	return slot, nil
}

// PutUpload PUTs data to a presigned upload URL. Any non-2xx is a failure:
// a PUT that did not land must never be posted (imgproxy caches the miss).
func (c *Client) PutUpload(ctx context.Context, uploadURL string, data []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, uploadURL, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.ContentLength = int64(len(data))
	res, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("upload put: %w", err)
	}
	defer res.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(res.Body, 64<<10))
	if res.StatusCode < 200 || res.StatusCode > 299 {
		return fmt.Errorf("upload put: HTTP %d", res.StatusCode)
	}
	return nil
}
