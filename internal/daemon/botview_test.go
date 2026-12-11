package daemon

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// viewBotConnector reads as a user and its bot, and decides from the archive
// what addresses the bot: a direct message, or a group message whose text
// says "@bot" (standing in for the real mention and thread rules).
type viewBotConnector struct {
	fakeBotConnector
}

func (v *viewBotConnector) AccountIDs() []string    { return []string{"lark:ou_me", "lark:ou_bot"} }
func (v *viewBotConnector) BotAccountIDs() []string { return []string{"lark:ou_bot"} }
func (v *viewBotConnector) BotInboxItemFromArchive(_ context.Context, m event.Message) (connectors.BotInboxItem, bool) {
	if m.ChatType != event.ChatDM && m.Text != "@bot hi" {
		return connectors.BotInboxItem{}, false
	}
	return connectors.BotInboxItem{ID: m.ID, Platform: m.Platform, ChatID: m.ChatID, ChatType: m.ChatType,
		SenderID: m.Sender.PlatformUserID, Text: m.Text}, true
}

func ingestLark(t *testing.T, d *Daemon, id, account, chatType, sender, text string, mentions ...string) {
	t.Helper()
	m := event.Message{Platform: event.PlatformLark, AccountID: account, ChatID: "lark:oc_" + chatType, ChatType: chatType,
		Sender: event.Sender{PlatformUserID: sender}, TS: time.Now(), Kind: event.KindText, Text: text,
		Mentions: mentions, Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
	m.SetID(id)
	if _, err := d.pipe.Ingest(context.Background(), m); err != nil {
		t.Fatal(err)
	}
}

func itemIDs(t *testing.T, res []store.BotInboxEntry) []string {
	var out []string
	for _, e := range res {
		var it connectors.BotInboxItem
		if err := json.Unmarshal(e.Item, &it); err != nil {
			t.Fatal(err)
		}
		out = append(out, it.ID+"/"+e.Class)
	}
	return out
}

func TestBotInboxIsAViewOfTheBotAccountsFeed(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", BotAllow: []string{"lark:ou_ann"}, BotGroupWindow: time.Hour,
		BotRequests: BotRequests{Window: time.Hour}})
	if err != nil {
		t.Fatal(err)
	}
	fc := &viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}}
	d.Register(fc)
	ctx := context.Background()

	// A reader that starts now learns the head and replays nothing.
	ingestLark(t, d, "om_old", "lark:ou_bot", event.ChatDM, "ou_ann", "before")
	start, err := d.BotInbox(ctx, event.PlatformLark, -1, 1)
	if err != nil || len(start.Items) != 0 || start.LastSeq < botViewBase {
		t.Fatalf("start = %+v, %v", start, err)
	}

	ingestLark(t, d, "om_dm", "lark:ou_bot", event.ChatDM, "ou_ann", "hello")                 // allowed DM
	ingestLark(t, d, "om_chat", "lark:ou_bot", event.ChatGroup, "ou_ann", "chatter")          // not addressed
	ingestLark(t, d, "om_user", "lark:ou_me", event.ChatDM, "ou_ann", "to the user")          // the user's account
	ingestLark(t, d, "om_grp", "lark:ou_bot", event.ChatGroup, "ou_ann", "@bot hi", "ou_bot") // allowed group mention
	ingestLark(t, d, "om_new", "lark:ou_bot", event.ChatDM, "ou_zed", "who are you")          // someone new: a request
	res, err := d.BotInbox(ctx, event.PlatformLark, start.LastSeq, 10)
	if err != nil {
		t.Fatal(err)
	}
	got := itemIDs(t, res.Items)
	want := []string{"lark:om_dm/", "lark:om_grp/", "lark:om_new/" + store.ClassNeedsApproval}
	if len(got) != len(want) {
		t.Fatalf("items = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("items = %v, want %v", got, want)
		}
	}
	// Reading on from the last item returns nothing new; limit pages.
	if more, _ := d.BotInbox(ctx, event.PlatformLark, res.Items[2].Seq, 10); len(more.Items) != 0 || more.LastSeq != res.LastSeq {
		t.Fatalf("after the last item: %+v", more)
	}
	if page, _ := d.BotInbox(ctx, event.PlatformLark, start.LastSeq, 1); len(page.Items) != 1 || page.Items[0].Seq != res.Items[0].Seq {
		t.Fatalf("page = %+v", page)
	}
}

// A cursor kept from the old bot inbox table moves to the feed: the reader
// gets what it had not read, and nothing it had.
func TestOldBotInboxCursorMovesToTheFeed(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	fc := &viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}}
	d.Register(fc)
	ctx := context.Background()
	file := func(id string) {
		ingestLark(t, d, id, "lark:ou_bot", event.ChatDM, "ou_ann", id)
		fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:" + id, Platform: event.PlatformLark, ChatID: "lark:oc_dm", ChatType: event.ChatDM})
	}
	file("om_1")
	file("om_2")
	// Read everything: an old cursor at the table's last entry is caught up.
	old, _, _ := d.store.BotInbox(ctx, event.PlatformLark, 0, 10, store.BotFrom{})
	last := old[len(old)-1].Seq
	if res, err := d.BotInbox(ctx, event.PlatformLark, last, 10); err != nil || len(res.Items) != 0 {
		t.Fatalf("caught-up old cursor replayed %+v, %v", res, err)
	}
	// Had read only the first: gets the second, and then the new one, in the view's seqs.
	file("om_3")
	res, err := d.BotInbox(ctx, event.PlatformLark, old[0].Seq, 10)
	if err != nil {
		t.Fatal(err)
	}
	got := itemIDs(t, res.Items)
	if len(got) != 2 || got[0] != "lark:om_2/" || got[1] != "lark:om_3/" || res.Items[0].Seq < botViewBase {
		t.Fatalf("items = %v (%+v)", got, res.Items)
	}
}
