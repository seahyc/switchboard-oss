package daemon

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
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
	start, err := d.InboxAs(ctx, botAccount, -1, 1)
	if err != nil || len(start.Items) != 0 || start.LastSeq < botViewBase {
		t.Fatalf("start = %+v, %v", start, err)
	}

	ingestLark(t, d, "om_dm", "lark:ou_bot", event.ChatDM, "ou_ann", "hello")                 // allowed DM
	ingestLark(t, d, "om_chat", "lark:ou_bot", event.ChatGroup, "ou_ann", "chatter")          // not addressed
	ingestLark(t, d, "om_user", "lark:ou_me", event.ChatDM, "ou_ann", "to the user")          // the user's account
	ingestLark(t, d, "om_grp", "lark:ou_bot", event.ChatGroup, "ou_ann", "@bot hi", "ou_bot") // allowed group mention
	ingestLark(t, d, "om_new", "lark:ou_bot", event.ChatDM, "ou_zed", "who are you")          // someone new: a request
	res, err := d.InboxAs(ctx, botAccount, start.LastSeq, 10)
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
	if more, _ := d.InboxAs(ctx, botAccount, res.Items[2].Seq, 10); len(more.Items) != 0 || more.LastSeq != res.LastSeq {
		t.Fatalf("after the last item: %+v", more)
	}
	if page, _ := d.InboxAs(ctx, botAccount, start.LastSeq, 1); len(page.Items) != 1 || page.Items[0].Seq != res.Items[0].Seq {
		t.Fatalf("page = %+v", page)
	}
}

// A cursor kept from the retired bot inbox table moves to the feed: the table
// is archived (bot_inbox_archive) and the reader gets what it had not read,
// and nothing it had.
func TestOldBotInboxCursorMovesToTheFeed(t *testing.T) {
	path := filepath.Join(t.TempDir(), "switchboard.db")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.Exec(`CREATE TABLE bot_inbox (
		seq INTEGER PRIMARY KEY AUTOINCREMENT, platform TEXT NOT NULL, event_id TEXT NOT NULL UNIQUE,
		received_at TEXT NOT NULL, item TEXT NOT NULL);
		CREATE INDEX bot_inbox_platform_seq ON bot_inbox(platform, seq);`); err != nil {
		t.Fatal(err)
	}
	at := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339Nano)
	for _, id := range []string{"om_1", "om_2", "om_3"} {
		if _, err := old.Exec(`INSERT INTO bot_inbox(platform, event_id, received_at, item) VALUES ('lark', ?, ?, '{}')`, "lark:"+id, at); err != nil {
			t.Fatal(err)
		}
	}
	_ = old.Close()

	d, err := New(Config{DBPath: path})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = d.store.Close() })
	fc := &viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}}
	d.Register(fc)
	ctx := context.Background()
	for _, id := range []string{"om_1", "om_2", "om_3"} {
		ingestLark(t, d, id, "lark:ou_bot", event.ChatDM, "ou_ann", id)
	}
	// Read everything: an old cursor at the table's last entry (seq 3) is caught up.
	if res, err := d.InboxAs(ctx, botAccount, 3, 10); err != nil || len(res.Items) != 0 {
		t.Fatalf("caught-up old cursor replayed %+v, %v", res, err)
	}
	// Had read only the first: gets the second and third, in the view's seqs.
	res, err := d.InboxAs(ctx, botAccount, 1, 10)
	if err != nil {
		t.Fatal(err)
	}
	got := itemIDs(t, res.Items)
	if len(got) != 2 || got[0] != "lark:om_2/" || got[1] != "lark:om_3/" || res.Items[0].Seq < botViewBase {
		t.Fatalf("items = %v (%+v)", got, res.Items)
	}
}

// lazyBotConnector learns its bot's id only when asked (as Lark does after a
// restart), and can be told the lookup fails.
type lazyBotConnector struct {
	viewBotConnector
	known, down bool
}

func (l *lazyBotConnector) BotIdentity(context.Context) (connectors.BotIdentity, error) {
	if l.down {
		return connectors.BotIdentity{}, errors.New("bot info unavailable")
	}
	l.known = true
	return connectors.BotIdentity{ID: "ou_bot"}, nil
}

func (l *lazyBotConnector) AccountIDs() []string {
	if !l.known {
		return []string{"lark:ou_me"}
	}
	return l.viewBotConnector.AccountIDs()
}

func (l *lazyBotConnector) BotAccountIDs() []string {
	if !l.known {
		return nil
	}
	return l.viewBotConnector.BotAccountIDs()
}

// After a restart, before any message has made the connector look its bot up,
// the bot account is found by asking the bot its identity: a reader's view
// cursor keeps working, and while the bot cannot be looked up the read fails
// rather than returning anything else.
func TestBotInboxStaysAViewAfterARestart(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	fc := &lazyBotConnector{viewBotConnector: viewBotConnector{fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}}}
	d.Register(fc)
	ctx := context.Background()
	ingestLark(t, d, "om_1", "lark:ou_bot", event.ChatDM, "ou_ann", "hello")

	fc.down = true
	if res, err := d.InboxAs(ctx, botAccount, botViewBase+1, 10); err == nil {
		t.Fatalf("bot unknown: a view cursor got %+v", res)
	}

	fc.down = false
	start, err := d.InboxAs(ctx, botAccount, -1, 10)
	if err != nil || start.LastSeq < botViewBase {
		t.Fatalf("after a restart the inbox left the view: %+v, %v", start, err)
	}
	ingestLark(t, d, "om_2", "lark:ou_bot", event.ChatDM, "ou_ann", "again")
	res, err := d.InboxAs(ctx, botAccount, start.LastSeq, 10)
	if err != nil || len(res.Items) != 1 {
		t.Fatalf("read on = %+v, %v", res, err)
	}
}

func TestCardTapIsNeverARequest(t *testing.T) {
	from := store.BotFrom{Senders: []string{"ou_owner"}, Groups: true, Requests: true}
	tap := connectors.BotInboxItem{ChatType: "dm", SenderID: "ou_owner", MsgType: connectors.MsgTypeCardAction}
	if class, ok := botInboxClass(tap, from); !ok || class != "" {
		t.Fatalf("owner's tap: %q %v", class, ok)
	}
	tap.SenderID = "ou_stranger"
	if class, ok := botInboxClass(tap, from); ok {
		t.Fatalf("a stranger's tap reached the inbox as %q", class)
	}
	tap.MsgType = "text"
	if class, ok := botInboxClass(tap, from); !ok || class != store.ClassNeedsApproval {
		t.Fatalf("a stranger's message: %q %v", class, ok)
	}
}
