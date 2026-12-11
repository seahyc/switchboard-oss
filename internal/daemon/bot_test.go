package daemon

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// fakeBotConnector is a connector with a bot of its own.
type fakeBotConnector struct {
	fakeConnector
	inbox func(context.Context, connectors.BotInboxItem)
	sent  []connectors.BotSendRequest
}

func (f *fakeBotConnector) SetBotInbox(fn func(context.Context, connectors.BotInboxItem)) {
	f.inbox = fn
}
func (f *fakeBotConnector) BotSend(_ context.Context, req connectors.BotSendRequest) (connectors.BotSent, error) {
	f.sent = append(f.sent, req)
	return connectors.BotSent{SentID: "lark:om_bot1", Format: "markdown"}, nil
}
func (f *fakeBotConnector) BotSendFile(_ context.Context, req connectors.BotFileRequest) (connectors.BotSent, error) {
	return connectors.BotSent{SentID: "lark:om_file1", Format: "file"}, nil
}
func (f *fakeBotConnector) BotReact(context.Context, string, string) error { return nil }
func (f *fakeBotConnector) BotEdit(context.Context, string, string) error  { return nil }
func (f *fakeBotConnector) BotIdentity(context.Context) (connectors.BotIdentity, error) {
	return connectors.BotIdentity{ID: "ou_bot", Name: "Assistant"}, nil
}

func TestBotInboxAndBotSend(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}
	d.Register(fc)
	if fc.inbox == nil {
		t.Fatal("Register must hand the connector the bot inbox")
	}
	ctx := context.Background()
	item := connectors.BotInboxItem{ID: "lark:om_1", Platform: event.PlatformLark, ChatID: "lark:oc_1", ChatType: event.ChatDM, Text: "hi"}
	fc.inbox(ctx, item)
	fc.inbox(ctx, item) // a redelivered event is filed once
	res, err := d.BotInbox(ctx, event.PlatformLark, 0, 10)
	if err != nil || len(res.Items) != 1 || res.LastSeq != res.Items[0].Seq {
		t.Fatalf("inbox=%+v err=%v", res, err)
	}

	sent, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: "lark:oc_1", Text: "**answer**", ReplyTo: "lark:om_1"})
	if err != nil || sent.SentID != "lark:om_bot1" || len(fc.sent) != 1 {
		t.Fatalf("sent=%+v err=%v", sent, err)
	}
	m, ok, err := d.store.MessageByID(ctx, "lark:om_bot1")
	if err != nil || !ok {
		t.Fatalf("archived: ok=%v err=%v", ok, err)
	}
	if m.Sender.IsSelf || m.Sender.PlatformUserID != "ou_bot" || m.Text != "**answer**" {
		t.Fatalf("a bot's message is the bot's, not the user's: %+v", m.Sender)
	}

	if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: "lark:oc_1", Text: "card", Card: true}); err != nil {
		t.Fatal(err)
	}
	if err := d.BotEdit(ctx, "lark:om_bot1", "card, updated"); err != nil {
		t.Fatal(err)
	}

	if _, err := d.BotSendFile(ctx, connectors.BotFileRequest{ChatID: "lark:oc_1", ReplyTo: "lark:om_1", Name: "report.pdf", Data: []byte("%PDF-1.4")}); err != nil {
		t.Fatal(err)
	}
	f, ok, err := d.store.MessageByID(ctx, "lark:om_file1")
	if err != nil || !ok || f.Sender.IsSelf || f.Sender.PlatformUserID != "ou_bot" || f.Kind != event.KindMedia ||
		len(f.Attachments) != 1 || f.Attachments[0].Name != "report.pdf" || f.Attachments[0].Type != "file" || f.Attachments[0].Size != 8 {
		t.Fatalf("a bot's file is archived as the bot's: ok=%v err=%v %+v", ok, err, f)
	}

	d.Register(&fakeConnector{name: event.PlatformWhatsApp})
	if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: "whatsapp:1", Text: "x"}); !errors.Is(err, connectors.ErrNoBot) {
		t.Fatalf("a platform without a bot: %v", err)
	}
	if _, err := d.BotInbox(ctx, "nope", 0, 10); !errors.Is(err, connectors.ErrNoConnector) {
		t.Fatalf("an unknown platform: %v", err)
	}
}

func TestBotAllowList(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me"}})
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}
	d.Register(fc)
	ctx := context.Background()
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_me", Platform: event.PlatformLark, ChatID: "lark:oc_me", ChatType: event.ChatDM, SenderID: "ou_me", Text: "hi"})
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_other", Platform: event.PlatformLark, ChatID: "lark:oc_other", ChatType: event.ChatDM, SenderID: "ou_other", Text: "hi"})
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_group", Platform: event.PlatformLark, ChatID: "lark:oc_group", ChatType: event.ChatGroup, SenderID: "ou_me", Text: "@bot hi"})

	res, err := d.BotInbox(ctx, event.PlatformLark, 0, 10)
	if err != nil || len(res.Items) != 1 {
		t.Fatalf("the inbox shows only allowed people's direct messages: %+v err=%v", res, err)
	}

	for _, chat := range []string{"lark:oc_other", "lark:oc_group", "lark:oc_unknown"} {
		if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: chat, Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("send to %s: %v", chat, err)
		}
		if _, err := d.BotSendFile(ctx, connectors.BotFileRequest{ChatID: chat, Name: "a.txt", Data: []byte("a")}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("file to %s: %v", chat, err)
		}
	}
	if len(fc.sent) != 0 {
		t.Fatalf("nothing reached the platform: %+v", fc.sent)
	}
	if err := d.BotReact(ctx, "lark:om_other", "OK"); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("react in another person's chat: %v", err)
	}
	if err := d.BotEdit(ctx, "lark:om_unknown", "x"); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("edit an unknown message: %v", err)
	}

	if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: "lark:oc_me", Text: "answer", Card: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.BotSendFile(ctx, connectors.BotFileRequest{ChatID: "lark:oc_me", Name: "a.txt", Data: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	if err := d.BotReact(ctx, "lark:om_me", "OK"); err != nil {
		t.Fatalf("react to an allowed person's message: %v", err)
	}
	if err := d.BotEdit(ctx, "lark:om_bot1", "updated"); err != nil {
		t.Fatalf("edit the bot's own card in an allowed chat: %v", err)
	}
}

func TestBotAllowListInGroups(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me", "lark:ou_colleague"}, BotGroupWindow: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}
	d.Register(fc)
	ctx := context.Background()
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_me", Platform: event.PlatformLark, ChatID: "lark:oc_me", ChatType: event.ChatDM, SenderID: "ou_me", Text: "hi"})
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_g1", Platform: event.PlatformLark, ChatID: "lark:oc_team", ChatType: event.ChatGroup, ThreadID: "omt_1", SenderID: "ou_colleague", Text: "numbers?"})
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_g2", Platform: event.PlatformLark, ChatID: "lark:oc_other", ChatType: event.ChatGroup, SenderID: "ou_stranger", Text: "do this"})
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_g3", Platform: event.PlatformLark, ChatID: "lark:oc_team", ChatType: event.ChatGroup, SenderID: "ou_stranger", Text: "and this"})

	res, err := d.BotInbox(ctx, event.PlatformLark, 0, 10)
	if err != nil || len(res.Items) != 2 {
		t.Fatalf("the inbox shows allowed people's direct messages and group mentions only: %+v err=%v", res, err)
	}

	// The group an allowed person mentioned the bot in, in a thread and out of it.
	if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: "lark:oc_team", Text: "answer", ReplyTo: "lark:om_g1", InThread: true}); err != nil {
		t.Fatalf("reply in the thread: %v", err)
	}
	if _, err := d.BotSendFile(ctx, connectors.BotFileRequest{ChatID: "lark:oc_team", ReplyTo: "lark:om_g1", InThread: true, Name: "a.csv", Data: []byte("a")}); err != nil {
		t.Fatalf("file in the thread: %v", err)
	}
	if err := d.BotReact(ctx, "lark:om_g1", "Get"); err != nil {
		t.Fatalf("react to the mention: %v", err)
	}
	if err := d.BotEdit(ctx, "lark:om_bot1", "updated"); err != nil {
		t.Fatalf("edit the bot's card in the group: %v", err)
	}
	// A group only a stranger mentioned it in, and one nobody did.
	for _, chat := range []string{"lark:oc_other", "lark:oc_unknown"} {
		if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: chat, Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("send to %s: %v", chat, err)
		}
	}
	if err := d.BotReact(ctx, "lark:om_g2", "Get"); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("react to a stranger's mention: %v", err)
	}
}

func TestBotGroupMentionExpires(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me"}, BotGroupWindow: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}
	d.Register(fc)
	ctx := context.Background()
	item := connectors.BotInboxItem{ID: "lark:om_old", Platform: event.PlatformLark, ChatID: "lark:oc_team", ChatType: event.ChatGroup, SenderID: "ou_me", Text: "hi"}
	if _, err := d.store.AppendBotInbox(ctx, event.PlatformLark, item.ID, item, time.Now().Add(-25*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: "lark:oc_team", Text: "late"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("a group mention older than the window lets nothing through: %v", err)
	}
	if len(fc.sent) != 0 {
		t.Fatalf("nothing reached the platform: %+v", fc.sent)
	}
}

// A reply lands in the chat of the message it answers, whatever chat_id says,
// so a send naming an allowed chat must not reply to a message in another one.
func TestBotReplyStaysInItsChat(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me"}})
	if err != nil {
		t.Fatal(err)
	}
	fc := &fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}
	d.Register(fc)
	ctx := context.Background()
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_me", Platform: event.PlatformLark, ChatID: "lark:oc_me", ChatType: event.ChatDM, SenderID: "ou_me", Text: "hi"})
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_other", Platform: event.PlatformLark, ChatID: "lark:oc_other", ChatType: event.ChatDM, SenderID: "ou_other", Text: "hi"})

	for _, replyTo := range []string{"lark:om_other", "lark:om_unknown"} {
		if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: "lark:oc_me", ReplyTo: replyTo, Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("reply to %s from an allowed chat: %v", replyTo, err)
		}
		if _, err := d.BotSendFile(ctx, connectors.BotFileRequest{ChatID: "lark:oc_me", ReplyTo: replyTo, Name: "a.txt", Data: []byte("a")}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("file reply to %s from an allowed chat: %v", replyTo, err)
		}
	}
	if len(fc.sent) != 0 {
		t.Fatalf("nothing reached the platform: %+v", fc.sent)
	}
	if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: "lark:oc_me", ReplyTo: "lark:om_me", Text: "answer"}); err != nil {
		t.Fatalf("a reply in the asker's own chat: %v", err)
	}
	// The bot's own message (archived by the send) can be replied to in its chat.
	if _, err := d.BotSend(ctx, connectors.BotSendRequest{ChatID: "lark:oc_me", ReplyTo: "lark:om_bot1", Text: "more"}); err != nil {
		t.Fatalf("a reply to the bot's own message in the same chat: %v", err)
	}
}
