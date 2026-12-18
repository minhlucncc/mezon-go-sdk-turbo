package rest_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"google.golang.org/protobuf/encoding/protowire"

	"github.com/mezon/mezon-go-sdk-turbo/lib/rest"
)

// A reply image goes to Mezon's CDN the way the client uploads one: ask
// UploadAttachmentFile for a slot, PUT the bytes there, attach the CDN URL.
func TestRequestUploadThenPut(t *testing.T) {
	var got struct {
		filename, filetype string
		size, w, h         uint64
		channel            uint64
		put                []byte
	}
	var srv *httptest.Server
	srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/mezon.api.Mezon/UploadAttachmentFile":
			body, _ := io.ReadAll(r.Body)
			for len(body) > 0 {
				num, typ, n := protowire.ConsumeTag(body)
				body = body[n:]
				if typ == protowire.BytesType {
					v, n := protowire.ConsumeString(body)
					body = body[n:]
					if num == 1 {
						got.filename = v
					} else if num == 2 {
						got.filetype = v
					}
					continue
				}
				v, n := protowire.ConsumeVarint(body)
				body = body[n:]
				switch num {
				case 3:
					got.size = v
				case 4:
					got.w = v
				case 5:
					got.h = v
				case 7:
					got.channel = v
				}
			}
			var resp []byte
			resp = protowire.AppendString(protowire.AppendTag(resp, 1, protowire.BytesType), "0/1840_chart.png")
			resp = protowire.AppendString(protowire.AppendTag(resp, 2, protowire.BytesType), srv.URL+"/put/1840_chart.png?sig=x")
			resp = protowire.AppendVarint(protowire.AppendTag(resp, 3, protowire.VarintType), 1)
			_, _ = w.Write(resp)
		case r.Method == http.MethodPut && r.URL.Path == "/put/1840_chart.png":
			got.put, _ = io.ReadAll(r.Body)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	c := rest.New(srv.URL)
	slot, err := c.RequestUpload(t.Context(), srv.URL, "tok", rest.UploadAttachmentRequest{
		Filename: "chart.png", Filetype: "image", Size: 3, Width: 64, Height: 32, ChannelID: "2133083433100906496",
	})
	if err != nil {
		t.Fatal(err)
	}
	if slot.PublicURL != "https://cdn.mezon.ai/0/1840_chart.png" {
		t.Fatalf("public url = %q", slot.PublicURL)
	}
	if got.filename != "chart.png" || got.filetype != "image" || got.size != 3 || got.w != 64 || got.h != 32 ||
		got.channel != 2133083433100906496 {
		t.Fatalf("request = %+v", got)
	}
	if err := c.PutUpload(t.Context(), slot.UploadURL, []byte("png")); err != nil {
		t.Fatal(err)
	}
	if string(got.put) != "png" {
		t.Fatalf("put body = %q", got.put)
	}
}

// A PUT the store refused is a failure, never a URL to post.
func TestAFailedPutIsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	if err := rest.New(srv.URL).PutUpload(t.Context(), srv.URL+"/x", []byte("a")); err == nil {
		t.Fatal("a 403 PUT was reported as uploaded")
	}
}
