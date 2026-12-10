package whatsapp

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"go.mau.fi/whatsmeow"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/store"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"google.golang.org/protobuf/proto"
)

type quoteTransport struct {
	sent    *waE2E.Message
	chat    types.JID
	uploads int
}

func (s *quoteTransport) SendMessage(_ context.Context, chat types.JID, msg *waE2E.Message, _ ...whatsmeow.SendRequestExtra) (whatsmeow.SendResponse, error) {
	s.sent = proto.Clone(msg).(*waE2E.Message)
	s.chat = chat
	return whatsmeow.SendResponse{ID: "SENT"}, nil
}
func (s *quoteTransport) UploadReader(context.Context, io.Reader, io.ReadWriteSeeker, whatsmeow.MediaType) (whatsmeow.UploadResponse, error) {
	s.uploads++
	return whatsmeow.UploadResponse{}, nil
}

func quoteOriginal(t *testing.T) event.Message {
	t.Helper()
	original := &events.Message{Info: types.MessageInfo{MessageSource: types.MessageSource{Chat: types.NewJID("100", types.DefaultUserServer), Sender: types.NewJID("200", types.HiddenUserServer)}, ID: "ORIGINAL"}, Message: &waE2E.Message{ImageMessage: &waE2E.ImageMessage{Caption: proto.String("original caption"), Mimetype: proto.String("image/png"), JPEGThumbnail: []byte{1, 2, 3}}}}
	raw, err := json.Marshal(original)
	if err != nil {
		t.Fatal(err)
	}
	return event.Message{ID: "whatsapp:ORIGINAL", Platform: event.PlatformWhatsApp, ChatID: "whatsapp:100@s.whatsapp.net", Sender: event.Sender{PlatformUserID: "200@lid"}, Kind: event.KindMedia, Text: "original caption", Raw: raw}
}

func TestSendReplyEvidenceValidation(t *testing.T) {
	cases := []struct {
		name   string
		mutate func(*event.Message)
	}{
		{"wrong_chat", func(m *event.Message) { m.ChatID = "whatsapp:999@s.whatsapp.net" }},
		{"pn_lid_not_guessed", func(m *event.Message) { m.ChatID = "whatsapp:100@lid" }},
		{"wrong_id", func(m *event.Message) { m.ID = "whatsapp:OTHER" }},
		{"wrong_platform", func(m *event.Message) { m.Platform = event.PlatformTelegram }},
		{"deleted", func(m *event.Message) { m.Deleted = true }},
		{"unknown_sender", func(m *event.Message) { m.Raw = nil; m.Sender = event.Sender{} }},
		{"own_without_identity", func(m *event.Message) { m.Raw = nil; m.Sender = event.Sender{IsSelf: true} }},
		{"invalid_sender", func(m *event.Message) { m.Raw = nil; m.Sender.PlatformUserID = "100@g.us" }},
		{"no_content", func(m *event.Message) { m.Raw = nil; m.Text = "" }},
		{"raw_wrong_chat", func(m *event.Message) {
			var raw events.Message
			_ = json.Unmarshal(m.Raw, &raw)
			raw.Info.Chat = types.NewJID("999", types.DefaultUserServer)
			m.Raw, _ = json.Marshal(&raw)
		}},
		{"raw_wrong_id", func(m *event.Message) {
			var raw events.Message
			_ = json.Unmarshal(m.Raw, &raw)
			raw.Info.ID = "OTHER"
			m.Raw, _ = json.Marshal(&raw)
		}},
		{"reaction_not_original", func(m *event.Message) { m.Kind = event.KindReaction }},
	}
	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			target := quoteOriginal(t)
			tt.mutate(&target)
			transport := &quoteTransport{}
			c := &Connector{outbound: transport}
			if _, err := c.Send(context.Background(), connectors.SendRequest{ChatID: "whatsapp:100@s.whatsapp.net", ReplyTo: "whatsapp:ORIGINAL", ReplyTarget: &target}); err == nil || transport.sent != nil {
				t.Fatalf("invalid quote sent: %v", err)
			}
			if _, err := c.SendMedia(context.Background(), connectors.MediaSendRequest{ChatID: "whatsapp:100@s.whatsapp.net", ReplyTo: "whatsapp:ORIGINAL", ReplyTarget: &target, Body: strings.NewReader("synthetic")}); err == nil || transport.sent != nil || transport.uploads != 0 {
				t.Fatalf("invalid media quote uploaded/sent: %v", err)
			}
		})
	}
}

func TestSendQuotedReplyFallbacks(t *testing.T) {
	for _, mode := range []string{"text", "malformed_raw", "raw_wrapper", "raw_sender", "group", "own_raw", "phone_sender", "empty_raw_message"} {
		t.Run(mode, func(t *testing.T) {
			target := quoteOriginal(t)
			var original events.Message
			if err := json.Unmarshal(target.Raw, &original); err != nil {
				t.Fatal(err)
			}
			want := original.Message
			participant := "200@lid"
			switch mode {
			case "text", "malformed_raw":
				target.Raw = nil
				if mode == "malformed_raw" {
					target.Raw = json.RawMessage(`{bad`)
				}
				target.Sender.PlatformUserID = "whatsapp:200:7@lid"
				want = &waE2E.Message{Conversation: proto.String(target.Text)}
			case "raw_wrapper":
				original.RawMessage = original.Message
				original.Message = nil
			case "raw_sender":
				target.Sender.PlatformUserID = "999@s.whatsapp.net"
			case "group":
				target.ChatID = "whatsapp:100@g.us"
				original.Info.Chat = types.NewJID("100", types.GroupServer)
				original.Info.IsGroup = true
			case "own_raw":
				target.Sender = event.Sender{IsSelf: true}
				original.Info.IsFromMe = true
			case "phone_sender":
				original.Info.Sender = types.NewJID("200", types.DefaultUserServer)
				participant = "200@s.whatsapp.net"
			case "empty_raw_message":
				original.Message = &waE2E.Message{}
				want = &waE2E.Message{Conversation: proto.String(target.Text)}
			}
			if mode != "text" && mode != "malformed_raw" {
				target.Raw, _ = json.Marshal(&original)
			}
			transport := &quoteTransport{}
			c := &Connector{outbound: transport}
			_, err := c.Send(context.Background(), connectors.SendRequest{ChatID: target.ChatID, ReplyTo: "ORIGINAL", Text: "reply", ReplyTarget: &target})
			if err != nil {
				t.Fatal(err)
			}
			ci := transport.sent.GetExtendedTextMessage().GetContextInfo()
			if ci.GetParticipant() != participant || !proto.Equal(ci.QuotedMessage, want) {
				t.Fatalf("quote not preserved: %v", ci)
			}
		})
	}
}

func TestSendWithoutReplyUnchanged(t *testing.T) {
	transport := &quoteTransport{}
	c := &Connector{outbound: transport}
	if _, err := c.Send(context.Background(), connectors.SendRequest{ChatID: "whatsapp:100@s.whatsapp.net", Text: "plain"}); err != nil {
		t.Fatal(err)
	}
	if transport.sent.GetConversation() != "plain" || transport.sent.ExtendedTextMessage != nil {
		t.Fatal("plain send changed")
	}
	for _, forwarded := range []bool{false, true} {
		if _, err := c.SendMedia(context.Background(), connectors.MediaSendRequest{ChatID: "whatsapp:100@s.whatsapp.net", Text: "caption", MIME: "text/plain", Name: "synthetic.txt", MarkForwarded: forwarded, Body: strings.NewReader("synthetic")}); err != nil {
			t.Fatal(err)
		}
		doc := transport.sent.GetDocumentMessage()
		ci := doc.GetContextInfo()
		if doc.GetCaption() != "caption" || doc.GetFileName() != "synthetic.txt" || doc.GetMimetype() != "text/plain" {
			t.Fatal("plain media changed")
		}
		if forwarded {
			if !ci.GetIsForwarded() || ci.QuotedMessage != nil || ci.GetStanzaID() != "" {
				t.Fatal("forward context changed")
			}
		} else if ci != nil {
			t.Fatal("plain media gained context")
		}
	}
}

func TestSendMediaNativeQuotedReply(t *testing.T) {
	target := quoteOriginal(t)
	for _, valid := range []bool{true, false} {
		t.Run(fmt.Sprint(valid), func(t *testing.T) {
			transport := &quoteTransport{}
			c := &Connector{outbound: transport}
			req := connectors.MediaSendRequest{ChatID: target.ChatID, Text: "caption", ReplyTo: target.ID, ReplyTarget: &target, MarkForwarded: true, Body: strings.NewReader("synthetic")}
			if !valid {
				req.ReplyTarget = nil
			}
			_, err := c.SendMedia(context.Background(), req)
			if !valid {
				if err == nil || transport.sent != nil || transport.uploads != 0 {
					t.Fatalf("unknown media quote did not fail before upload: %v uploads=%d", err, transport.uploads)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			ci := transport.sent.GetDocumentMessage().GetContextInfo()
			if ci.GetParticipant() != "200@lid" || ci.GetQuotedMessage().GetImageMessage().GetCaption() != target.Text || ci.GetStanzaID() != "ORIGINAL" {
				t.Fatalf("native media quote missing: %v", ci)
			}
			if !ci.GetIsForwarded() || ci.GetForwardingScore() != 1 {
				t.Fatal("forward marker lost")
			}
		})
	}
}

func TestSendOwnNativeQuotedReply(t *testing.T) {
	for _, chat := range []string{"100@s.whatsapp.net", "100@lid"} {
		t.Run(chat, func(t *testing.T) {
			self := types.NewJID("300", types.DefaultUserServer)
			transport := &quoteTransport{}
			c := &Connector{outbound: transport, client: whatsmeow.NewClient(&store.Device{ID: &self, LID: types.NewJID("400", types.HiddenUserServer)}, nil)}
			target := event.Message{ID: "whatsapp:OWN", Platform: event.PlatformWhatsApp, ChatID: "whatsapp:" + chat, Sender: event.Sender{IsSelf: true}, Kind: event.KindText, Text: "own original"}
			_, err := c.Send(context.Background(), connectors.SendRequest{ChatID: target.ChatID, Text: "reply", ReplyTo: "OWN", ReplyTarget: &target})
			if err != nil {
				t.Fatal(err)
			}
			ci := transport.sent.GetExtendedTextMessage().GetContextInfo()
			want := self.String()
			if strings.HasSuffix(chat, "@lid") {
				want = "400@lid"
			}
			if ci.GetParticipant() != want || ci.GetQuotedMessage().GetConversation() != target.Text {
				t.Fatalf("own quote: %v", ci)
			}
		})
	}
}

func TestSendNativeQuotedReply(t *testing.T) {
	target := quoteOriginal(t)
	transport := &quoteTransport{}
	c := &Connector{outbound: transport}
	id, err := c.Send(context.Background(), connectors.SendRequest{ChatID: target.ChatID, Text: "response", ReplyTo: target.ID, ReplyTarget: &target})
	if err != nil || id != "whatsapp:SENT" {
		t.Fatalf("send: %s %v", id, err)
	}
	ci := transport.sent.GetExtendedTextMessage().GetContextInfo()
	if ci.GetStanzaID() != "ORIGINAL" {
		t.Fatalf("stanza: %q", ci.GetStanzaID())
	}
	if ci.GetParticipant() != "200@lid" {
		t.Errorf("native quote participant = %q; original sender missing", ci.GetParticipant())
	}
	if ci.GetQuotedMessage().GetImageMessage().GetCaption() != "original caption" {
		t.Error("native quote original protobuf missing")
	}
	if transport.sent.GetExtendedTextMessage().GetText() != "response" {
		t.Fatal("response replaced by quote")
	}
}
