package daemon

import (
	"context"
	"encoding/json"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

type quoteMediaConnector struct {
	fakeConnector
	mediaSent []connectors.MediaSendRequest
}

func (f *quoteMediaConnector) SendMedia(_ context.Context, req connectors.MediaSendRequest) (string, error) {
	f.mediaSent = append(f.mediaSent, req)
	b, err := io.ReadAll(req.Body)
	if err != nil || string(b) != "synthetic file" {
		return "", io.ErrUnexpectedEOF
	}
	return "whatsapp:MEDIA-SENT", nil
}
func (f *quoteMediaConnector) DownloadMedia(context.Context, string) (io.ReadCloser, int64, error) {
	return io.NopCloser(strings.NewReader("synthetic file")), 14, nil
}

func TestWhatsAppReplyStoreEvidence(t *testing.T) {
	for _, self := range []bool{false, true} {
		t.Run(map[bool]string{false: "inbound", true: "own"}[self], func(t *testing.T) {
			d, err := New(Config{DBPath: ":memory:", MediaRoot: t.TempDir()})
			if err != nil {
				t.Fatal(err)
			}
			defer d.store.Close()
			fc := &quoteMediaConnector{fakeConnector: fakeConnector{name: event.PlatformWhatsApp}}
			d.Register(fc)
			ctx := context.Background()
			target := event.Message{ID: "whatsapp:ORIGINAL", Platform: event.PlatformWhatsApp, ChatID: "whatsapp:100@s.whatsapp.net", Sender: event.Sender{IsSelf: self, PlatformUserID: "200@lid"}, TS: time.Now().UTC(), Kind: event.KindText, Text: "original", Raw: json.RawMessage(`{"synthetic":"evidence"}`)}
			if _, err := d.store.Append(ctx, target, nil); err != nil {
				t.Fatal(err)
			}
			if _, err := d.Send(ctx, connectors.SendRequest{ChatID: target.ChatID, ReplyTo: "ORIGINAL", Text: "reply"}); err != nil {
				t.Fatal(err)
			}
			got := fc.sent[0].ReplyTarget
			if got == nil || got.ID != target.ID || got.Text != target.Text || got.Sender != target.Sender || string(got.Raw) != string(target.Raw) {
				t.Fatalf("store evidence missing: %+v", got)
			}
			if _, err := d.store.EnqueueMedia(ctx, []store.MediaItem{{ID: "synthetic", EventID: "whatsapp:FILE", ChatID: target.ChatID, Platform: event.PlatformWhatsApp, Type: "document", FetchRef: "synthetic", MsgTS: target.TS}}); err != nil {
				t.Fatal(err)
			}
			if _, err := d.SendMedia(ctx, api.SendMediaBody{ChatID: target.ChatID, MediaID: "synthetic", ReplyTo: target.ID}); err != nil {
				t.Fatal(err)
			}
			if len(fc.mediaSent) != 1 || fc.mediaSent[0].ReplyTarget == nil || fc.mediaSent[0].ReplyTarget.ID != target.ID {
				t.Fatal("media store evidence missing")
			}
		})
	}
}

func TestWhatsAppReplyCrossChatFailsClosed(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", MediaRoot: t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	defer d.store.Close()
	fc := &quoteMediaConnector{fakeConnector: fakeConnector{name: event.PlatformWhatsApp}}
	d.Register(fc)
	ctx := context.Background()
	target := event.Message{ID: "whatsapp:ORIGINAL", Platform: event.PlatformWhatsApp, ChatID: "whatsapp:100@lid", TS: time.Now().UTC(), Kind: event.KindText, Text: "original"}
	if _, err := d.store.Append(ctx, target, nil); err != nil {
		t.Fatal(err)
	}
	for _, replyTo := range []string{target.ID, "ORIGINAL", "whatsapp:MISSING", "telegram:ORIGINAL"} {
		// Even an externally prefilled target cannot bypass authoritative lookup.
		if _, err := d.Send(ctx, connectors.SendRequest{ChatID: "whatsapp:100@s.whatsapp.net", ReplyTo: replyTo, ReplyTarget: &target}); err == nil {
			t.Fatalf("accepted cross-chat/unknown target %s", replyTo)
		}
		if _, err := d.SendMedia(ctx, api.SendMediaBody{ChatID: "whatsapp:100@s.whatsapp.net", MediaID: "unused", ReplyTo: replyTo}); err == nil || !strings.Contains(err.Error(), "reply target") {
			t.Fatalf("media did not reject reply before resolving bytes: %v", err)
		}
	}
	if len(fc.sent) != 0 || len(fc.mediaSent) != 0 {
		t.Fatal("connector called")
	}
	rows, err := d.store.Read(ctx, "whatsapp:100@s.whatsapp.net", time.Time{}, 10)
	if err != nil || len(rows) != 0 {
		t.Fatal("failed reply was recorded as sent")
	}
}

func TestWhatsAppReplyUnknownFailsClosed(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	defer d.store.Close()
	fc := &fakeConnector{name: event.PlatformWhatsApp}
	d.Register(fc)
	_, err = d.Send(context.Background(), connectors.SendRequest{ChatID: "whatsapp:100@s.whatsapp.net", Text: "reply", ReplyTo: "whatsapp:MISSING"})
	if err == nil {
		t.Fatal("unknown reply target was sent as a standalone message")
	}
	if len(fc.sent) != 0 {
		t.Fatal("connector called for unknown reply target")
	}
}
