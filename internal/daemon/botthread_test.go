package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

func TestBotThreadReplyFindsTheThreadOfTheParent(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	fc := newItemBot()
	d.Register(fc)
	ctx := context.Background()
	put := func(id, sender, text, threadID, replyTo string) {
		m := event.Message{Platform: event.PlatformLark, AccountID: botAccount, ChatID: "lark:oc_g", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: sender}, TS: time.Now().UTC(), Kind: event.KindText, Text: text,
			ThreadID: threadID, ReplyTo: replyTo, Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	put("om_root", "ou_a", "the drill", "omt_1", "")
	put("om_person", "ou_ryan", "no access to the doc", "omt_1", "lark:om_root")
	if _, err := d.SendAs(ctx, botAccount, connectors.BotSendRequest{ChatID: "lark:oc_g", ReplyTo: "lark:om_person",
		Text: "I will look", InThread: true}); err != nil {
		t.Fatal(err)
	}
	bot, ok, err := d.store.MessageByID(ctx, "lark:om_bot1")
	if err != nil || !ok || bot.ThreadID != "omt_1" {
		t.Fatalf("bot reply thread = %q, ok=%v err=%v", bot.ThreadID, ok, err)
	}
}

func TestBotInboxShowsTheThreadOfAMessageWithoutAMention(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	fc := newItemBot()
	d.Register(fc)
	ctx := context.Background()
	base := time.Date(2026, 12, 1, 5, 0, 0, 0, time.UTC)
	put := func(id, sender, name, text, threadID, replyTo string, at time.Duration) {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_me", ChatID: "lark:oc_g", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: sender, DisplayName: name}, TS: base.Add(at), Kind: event.KindText,
			Text: text, ThreadID: threadID, ReplyTo: replyTo, Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	put("om_before", "ou_a", "Alice Example", "unrelated, earlier", "", "", -time.Minute)
	put("om_root", "cli_app", "", "Report: the dashboard is down", "omt_1", "", 0)
	for i := 1; i <= connectors.BotThreadMax+3; i++ {
		put(fmt.Sprintf("om_r%02d", i), "ou_b", "Bob Example", fmt.Sprintf("reply %d", i), "omt_1", "lark:om_root", time.Duration(i)*time.Second)
	}
	put("om_botsays", "ou_bot", "Assistant", "the bot's own answer", "omt_1", "lark:om_root", time.Duration(connectors.BotThreadMax+4)*time.Second)
	put("om_other", "ou_a", "Alice Example", "another thread", "omt_2", "", 40*time.Second)
	last := connectors.BotThreadMax + 5
	put("om_new", "ou_a", "Alice Example", "can you two go ahead", "omt_1", "lark:om_root", time.Duration(last)*time.Second)
	put("om_after", "ou_b", "Bob Example", "later", "omt_1", "lark:om_root", time.Duration(last+1)*time.Second)

	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_new", Platform: event.PlatformLark, ChatID: "lark:oc_g", ChatType: event.ChatGroup,
		ThreadID: "omt_1", RootID: "lark:om_root", ParentID: "lark:om_root", SenderID: "ou_a", MsgType: "text",
		Text: "can you two go ahead", TS: base.Add(time.Duration(last) * time.Second).Format(time.RFC3339),
		Via: "thread", Reason: connectors.ReasonThreadRoot, ReasonID: "lark:om_root"})
	fileItem(t, d, fc, connectors.BotInboxItem{ID: "lark:om_m", Platform: event.PlatformLark, ChatID: "lark:oc_g", ChatType: event.ChatGroup,
		ThreadID: "omt_1", RootID: "lark:om_root", SenderID: "ou_a", MsgType: "text", Text: "hi", Reason: connectors.ReasonMention})

	res, err := d.InboxAs(ctx, botAccount, fromStart, 10)
	if err != nil || len(res.Items) != 2 {
		t.Fatalf("inbox=%+v err=%v", res, err)
	}
	var item, mentioned connectors.BotInboxItem
	_ = json.Unmarshal(res.Items[0].Item, &item)
	_ = json.Unmarshal(res.Items[1].Item, &mentioned)
	th := item.Thread
	if len(th) != connectors.BotThreadMax+1 {
		t.Fatalf("thread has %d messages, want the root and %d: %+v", len(th), connectors.BotThreadMax, th)
	}
	if th[0].ID != "lark:om_root" || !th[0].FromApp || th[0].Text != "Report: the dashboard is down" {
		t.Fatalf("first: %+v", th[0])
	}
	if th[1].ID != "lark:om_r05" || th[len(th)-1].ID != "lark:om_botsays" || !th[len(th)-1].FromApp {
		t.Fatalf("not the latest replies, oldest first, the bot's own marked: %s … %+v", th[1].ID, th[len(th)-1])
	}
	if th[1].FromApp || th[1].SenderName != "Bob Example" || th[1].TS == "" {
		t.Fatalf("reply: %+v", th[1])
	}
	for _, m := range th {
		if m.ID == "lark:om_new" || m.ID == "lark:om_after" || m.ID == "lark:om_other" || m.ID == "lark:om_before" {
			t.Fatalf("thread holds %s", m.ID)
		}
	}
	if len(mentioned.Thread) == 0 || mentioned.Thread[0].ID != "lark:om_root" {
		t.Fatalf("a mention in a thread gets the thread: %+v", mentioned.Thread)
	}
}

// threadBot reads a thread from the platform, as Lark lists it.
type threadBot struct {
	*itemBotConnector
	thread []event.Message
	reads  int
}

func (c *threadBot) FetchThread(_ context.Context, chatID, threadID string) ([]event.Message, error) {
	c.reads++
	return c.thread, nil
}

// A bare "@bot" under another app's alert card: the inbox item carries the
// thread, with the card's text (stored before cards had any) and a reply the
// live events missed, read from the platform.
func TestBareMentionUnderACardGetsTheCardAndTheMissedReplies(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	fc := &threadBot{itemBotConnector: newItemBot()}
	d.Register(fc)
	ctx := context.Background()
	base := time.Date(2026, 12, 20, 5, 1, 0, 0, time.UTC)
	msg := func(id, sender, text, threadID, replyTo string, at time.Duration, source string) event.Message {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_me", ChatID: "lark:oc_g", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: sender}, TS: base.Add(at), Kind: event.KindText, Text: text,
			ThreadID: threadID, ReplyTo: replyTo, Source: source, Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		return m
	}
	card := msg("om_card", "cli_alerts", "", "", "", 0, event.SourceLive)
	card.Kind = event.KindCard
	card.UI.Card = json.RawMessage(`{"title":"Table Replica Identity Alert","elements":[[],[{"tag":"text","text":"1 table(s) are not REPLICA IDENTITY FULL."}]]}`)
	if _, err := d.pipe.Ingest(ctx, card); err != nil {
		t.Fatal(err)
	}
	ask := msg("om_ask", "ou_yj", "This is strange? cc @agent investigate", "omt_1", "lark:om_card", 19*time.Minute, event.SourceLive)
	if _, err := d.pipe.Ingest(ctx, ask); err != nil {
		t.Fatal(err)
	}
	missed := msg("om_answer", "cli_other_agent", "Nothing changed on EmailLogs. Two options: A or B.", "omt_1", "lark:om_card", 26*time.Minute, event.SourceBackfill)
	fc.thread = []event.Message{card, ask, missed}

	fileItem(t, d, fc.itemBotConnector, connectors.BotInboxItem{ID: "lark:om_bare", Platform: event.PlatformLark, ChatID: "lark:oc_g",
		ChatType: event.ChatGroup, ThreadID: "omt_1", RootID: "lark:om_card", ParentID: "lark:om_card", SenderID: "ou_yc",
		MsgType: "text", Text: "", TS: base.Add(3 * time.Hour).Format(time.RFC3339), Reason: connectors.ReasonMention})

	res, err := d.InboxAs(ctx, botAccount, fromStart, 10)
	if err != nil || len(res.Items) != 1 {
		t.Fatalf("inbox=%+v err=%v", res, err)
	}
	var item connectors.BotInboxItem
	_ = json.Unmarshal(res.Items[0].Item, &item)
	if len(item.Thread) != 3 {
		t.Fatalf("thread = %+v, want the card, the ask and the missed answer", item.Thread)
	}
	if item.Thread[0].Text != "Table Replica Identity Alert\n1 table(s) are not REPLICA IDENTITY FULL." || !item.Thread[0].FromApp {
		t.Fatalf("card: %+v", item.Thread[0])
	}
	if item.Thread[2].ID != "lark:om_answer" || !item.Thread[2].FromApp {
		t.Fatalf("missed reply: %+v", item.Thread[2])
	}
	if item.Parent == nil || item.Parent.Text != item.Thread[0].Text {
		t.Fatalf("parent: %+v", item.Parent)
	}
	if _, err := d.InboxAs(ctx, botAccount, fromStart, 10); err != nil || fc.reads != 1 {
		t.Fatalf("a second read within the gap reads the platform again: reads=%d err=%v", fc.reads, err)
	}
}
