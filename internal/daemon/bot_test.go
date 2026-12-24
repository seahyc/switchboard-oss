package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// fakeBotConnector is a connector with a bot of its own.
type fakeBotConnector struct {
	fakeConnector
	sent []connectors.BotSendRequest
}

func (f *fakeBotConnector) BotSend(_ context.Context, req connectors.BotSendRequest) (connectors.BotSent, error) {
	f.sent = append(f.sent, req)
	return connectors.BotSent{SentID: "lark:om_bot1", Format: "markdown"}, nil
}
func (f *fakeBotConnector) BotSendFile(_ context.Context, req connectors.BotFileRequest) (connectors.BotSent, error) {
	return connectors.BotSent{SentID: "lark:om_file1", Format: "file"}, nil
}
func (f *fakeBotConnector) BotReact(context.Context, string, string) error           { return nil }
func (f *fakeBotConnector) BotEdit(context.Context, connectors.BotEditRequest) error { return nil }
func (f *fakeBotConnector) BotIdentity(context.Context) (connectors.BotIdentity, error) {
	return connectors.BotIdentity{ID: "ou_bot", Name: "Assistant"}, nil
}
func (f *fakeBotConnector) BotDocText(context.Context, string, string) (string, string, error) {
	return "Chaos Monkey Dry Run (18 Dec)", "Access: ssh <you>@203.0.113.10; sudo -u flink -i", nil
}

// itemBotConnector is a bot account's connector whose view of the archive
// returns the inbox item filed for a message (fileItem), with every field a
// real connector derives from the platform's event.
type itemBotConnector struct {
	viewBotConnector
	items map[string]connectors.BotInboxItem
}

func newItemBot() *itemBotConnector {
	return &itemBotConnector{viewBotConnector: viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}},
		items: map[string]connectors.BotInboxItem{}}
}

func (c *itemBotConnector) BotInboxItemFromArchive(ctx context.Context, m event.Message) (connectors.BotInboxItem, bool) {
	if item, ok := c.items[m.ID]; ok {
		return item, true
	}
	return c.viewBotConnector.BotInboxItemFromArchive(ctx, m)
}

// botAccount is the bot account the fakes read and send as.
const botAccount = "lark:ou_bot"

// fileItem archives a message addressed to the bot as its account sighted it,
// at the item's time (now when it has none). A message already archived (from
// the user's account) gets the bot account's sighting too.
func fileItem(t *testing.T, d *Daemon, c *itemBotConnector, item connectors.BotInboxItem) {
	t.Helper()
	ts := time.Now()
	if item.TS != "" {
		if at, err := time.Parse(time.RFC3339, item.TS); err == nil {
			ts = at
		}
	}
	m := event.Message{Platform: event.PlatformLark, AccountID: botAccount, ChatID: item.ChatID, ChatType: item.ChatType,
		Sender: event.Sender{PlatformUserID: item.SenderID}, TS: ts, Kind: event.KindText, Text: item.Text,
		ThreadID: item.ThreadID, Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
	m.ID = item.ID
	if item.ChatType == event.ChatGroup && item.Via != "thread" {
		m.Mentions = []string{"ou_bot"} // a group message reaches the bot by mentioning it
	}
	if _, err := d.pipe.Ingest(context.Background(), m); err != nil {
		t.Fatal(err)
	}
	c.items[item.ID] = item
}

// fromStart is the inbox cursor before the bot account's first sighting.
const fromStart = botViewBase

func TestSendAsTheBotAccountIsFiledAsTheBots(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	fc := newItemBot()
	d.Register(fc)
	ctx := context.Background()
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_1", Platform: event.PlatformLark, ChatID: "lark:oc_1", ChatType: event.ChatDM, Text: "hi"})
	res, err := d.InboxAs(ctx, botAccount, fromStart, 10)
	if err != nil || len(res.Items) != 1 || res.LastSeq != res.Items[0].Seq {
		t.Fatalf("inbox=%+v err=%v", res, err)
	}

	sent, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_1", Text: "**answer**", ReplyTo: "lark:om_1"})
	if err != nil || sent.SentID != "lark:om_bot1" || len(fc.sent) != 1 {
		t.Fatalf("sent=%+v err=%v", sent, err)
	}
	m, ok, err := d.store.MessageByID(ctx, "lark:om_bot1")
	if err != nil || !ok {
		t.Fatalf("archived: ok=%v err=%v", ok, err)
	}
	if m.Sender.IsSelf || m.Sender.PlatformUserID != "ou_bot" || m.Text != "**answer**" || m.AccountID != botAccount {
		t.Fatalf("a bot's message is the bot's, not the user's: %+v", m)
	}

	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_1", Text: "card", Card: true}); err != nil {
		t.Fatal(err)
	}
	if err := d.EditAs(ctx, botAccount, connectors.BotEditRequest{MessageID: "lark:om_bot1", Text: "card, updated"}); err != nil {
		t.Fatal(err)
	}

	if _, err := d.SendFileAs(ctx, botAccount, connectors.BotFileRequest{ChatID: "lark:oc_1", ReplyTo: "lark:om_1", Name: "report.pdf", Data: []byte("%PDF-1.4")}); err != nil {
		t.Fatal(err)
	}
	f, ok, err := d.store.MessageByID(ctx, "lark:om_file1")
	if err != nil || !ok || f.Sender.IsSelf || f.Sender.PlatformUserID != "ou_bot" || f.Kind != event.KindMedia ||
		len(f.Attachments) != 1 || f.Attachments[0].Name != "report.pdf" || f.Attachments[0].Type != "file" || f.Attachments[0].Size != 8 {
		t.Fatalf("a bot's file is archived as the bot's: ok=%v err=%v %+v", ok, err, f)
	}
	if _, err := d.SendAs(ctx, "whatsapp:1", connectors.BotSendRequest{ChatID: "whatsapp:1", Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("an account no bot reads as: %v", err)
	}
}

func TestBotAccountAllowList(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me"}})
	if err != nil {
		t.Fatal(err)
	}
	fc := newItemBot()
	d.Register(fc)
	ctx := context.Background()
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_me", Platform: event.PlatformLark, ChatID: "lark:oc_me", ChatType: event.ChatDM, SenderID: "ou_me", Text: "hi"})
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_other", Platform: event.PlatformLark, ChatID: "lark:oc_other", ChatType: event.ChatDM, SenderID: "ou_other", Text: "hi"})
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_group", Platform: event.PlatformLark, ChatID: "lark:oc_group", ChatType: event.ChatGroup, SenderID: "ou_me", Text: "@bot hi"})

	res, err := d.InboxAs(ctx, botAccount, fromStart, 10)
	if err != nil || len(res.Items) != 1 {
		t.Fatalf("the inbox shows only allowed people's direct messages: %+v err=%v", res, err)
	}

	for _, chat := range []string{"lark:oc_other", "lark:oc_group", "lark:oc_unknown"} {
		if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: chat, Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("send to %s: %v", chat, err)
		}
		if _, err := d.SendFileAs(ctx, botAccount, connectors.BotFileRequest{ChatID: chat, Name: "a.txt", Data: []byte("a")}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("file to %s: %v", chat, err)
		}
	}
	if len(fc.sent) != 0 {
		t.Fatalf("nothing reached the platform: %+v", fc.sent)
	}
	if err := d.ReactAs(ctx, botAccount, "", "lark:om_other", "OK"); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("react in another person's chat: %v", err)
	}
	if err := d.EditAs(ctx, botAccount, connectors.BotEditRequest{MessageID: "lark:om_unknown", Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("edit an unknown message: %v", err)
	}

	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_me", Text: "answer", Card: true}); err != nil {
		t.Fatal(err)
	}
	if _, err := d.SendFileAs(ctx, botAccount, connectors.BotFileRequest{ChatID: "lark:oc_me", Name: "a.txt", Data: []byte("a")}); err != nil {
		t.Fatal(err)
	}
	if err := d.ReactAs(ctx, botAccount, "", "lark:om_me", "OK"); err != nil {
		t.Fatalf("react to an allowed person's message: %v", err)
	}
	if err := d.EditAs(ctx, botAccount, connectors.BotEditRequest{MessageID: "lark:om_bot1", Text: "updated"}); err != nil {
		t.Fatalf("edit the bot's own card in an allowed chat: %v", err)
	}
}

func TestBotAccountAllowListInGroups(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me", "lark:ou_colleague"}, BotGroupWindow: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	fc := newItemBot()
	d.Register(fc)
	ctx := context.Background()
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_me", Platform: event.PlatformLark, ChatID: "lark:oc_me", ChatType: event.ChatDM, SenderID: "ou_me", Text: "hi"})
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_g1", Platform: event.PlatformLark, ChatID: "lark:oc_team", ChatType: event.ChatGroup, ThreadID: "omt_1", SenderID: "ou_colleague", Text: "numbers?"})
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_g2", Platform: event.PlatformLark, ChatID: "lark:oc_other", ChatType: event.ChatGroup, SenderID: "ou_stranger", Text: "do this"})
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_g3", Platform: event.PlatformLark, ChatID: "lark:oc_team", ChatType: event.ChatGroup, SenderID: "ou_stranger", Text: "and this"})

	res, err := d.InboxAs(ctx, botAccount, fromStart, 10)
	if err != nil || len(res.Items) != 2 {
		t.Fatalf("the inbox shows allowed people's direct messages and group mentions only: %+v err=%v", res, err)
	}

	// The group an allowed person mentioned the bot in, in a thread and out of it.
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_team", Text: "answer", ReplyTo: "lark:om_g1", InThread: true}); err != nil {
		t.Fatalf("reply in the thread: %v", err)
	}
	if _, err := d.SendFileAs(ctx, botAccount, connectors.BotFileRequest{ChatID: "lark:oc_team", ReplyTo: "lark:om_g1", InThread: true, Name: "a.csv", Data: []byte("a")}); err != nil {
		t.Fatalf("file in the thread: %v", err)
	}
	if err := d.ReactAs(ctx, botAccount, "", "lark:om_g1", "Get"); err != nil {
		t.Fatalf("react to the mention: %v", err)
	}
	if err := d.EditAs(ctx, botAccount, connectors.BotEditRequest{MessageID: "lark:om_bot1", Text: "updated"}); err != nil {
		t.Fatalf("edit the bot's card in the group: %v", err)
	}
	// A group only a stranger mentioned it in, and one nobody did.
	for _, chat := range []string{"lark:oc_other", "lark:oc_unknown"} {
		if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: chat, Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("send to %s: %v", chat, err)
		}
	}
	if err := d.ReactAs(ctx, botAccount, "", "lark:om_g2", "Get"); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("react to a stranger's mention: %v", err)
	}
}

func TestBotAccountGroupMentionExpires(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me"}, BotGroupWindow: 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	fc := newItemBot()
	d.Register(fc)
	ctx := context.Background()
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_old", Platform: event.PlatformLark, ChatID: "lark:oc_team", ChatType: event.ChatGroup,
		SenderID: "ou_me", Text: "hi", TS: time.Now().Add(-25 * time.Hour).UTC().Format(time.RFC3339)})
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_team", Text: "late"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
		t.Fatalf("a group mention older than the window lets nothing through: %v", err)
	}
	if len(fc.sent) != 0 {
		t.Fatalf("nothing reached the platform: %+v", fc.sent)
	}
}

// A reply lands in the chat of the message it answers, whatever chat_id says,
// so a send naming an allowed chat must not reply to a message in another one.
func TestBotAccountReplyStaysInItsChat(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_me"}})
	if err != nil {
		t.Fatal(err)
	}
	fc := newItemBot()
	d.Register(fc)
	ctx := context.Background()
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_me", Platform: event.PlatformLark, ChatID: "lark:oc_me", ChatType: event.ChatDM, SenderID: "ou_me", Text: "hi"})
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_other", Platform: event.PlatformLark, ChatID: "lark:oc_other", ChatType: event.ChatDM, SenderID: "ou_other", Text: "hi"})

	for _, replyTo := range []string{"lark:om_other", "lark:om_unknown"} {
		if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_me", ReplyTo: replyTo, Text: "x"}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("reply to %s from an allowed chat: %v", replyTo, err)
		}
		if _, err := d.SendFileAs(ctx, botAccount, connectors.BotFileRequest{ChatID: "lark:oc_me", ReplyTo: replyTo, Name: "a.txt", Data: []byte("a")}); !errors.Is(err, connectors.ErrBotNotAllowed) {
			t.Fatalf("file reply to %s from an allowed chat: %v", replyTo, err)
		}
	}
	if len(fc.sent) != 0 {
		t.Fatalf("nothing reached the platform: %+v", fc.sent)
	}
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_me", ReplyTo: "lark:om_me", Text: "answer"}); err != nil {
		t.Fatalf("a reply in the asker's own chat: %v", err)
	}
	// The bot's own message (archived by the send) can be replied to in its chat.
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_me", ReplyTo: "lark:om_bot1", Text: "more"}); err != nil {
		t.Fatalf("a reply to the bot's own message in the same chat: %v", err)
	}
}
