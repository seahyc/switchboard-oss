package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/event"
)

// fetchingBotConnector is a bot connector that can read messages by id.
type fetchingBotConnector struct {
	fakeBotConnector
	ff *fakeFetcher
}

func (f *fetchingBotConnector) FetchMessages(ctx context.Context, chatID string, ids []string) ([]event.Message, error) {
	return f.ff.FetchMessages(ctx, chatID, ids)
}

func TestBotInboxShowsTheParentReadOnDemand(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	transcript := "Merged and forwarded messages (2):\n[2026-12-11 14:41 UTC] Alice Example: the table is empty\n[2026-12-11 14:42 UTC] Bob Example: since Monday"
	ff := &fakeFetcher{msgs: map[string]event.Message{
		"lark:om_fwd": {ID: "lark:om_fwd", Platform: event.PlatformLark, ChatID: "lark:oc_dm", AccountID: "lark:ou_user",
			Kind: event.KindText, Text: transcript, TS: time.UnixMilli(1797000300000),
			Sender: event.Sender{PlatformUserID: "ou_owner", DisplayName: "Owner Example"},
			Raw:    json.RawMessage(`{"message_id":"om_fwd","msg_type":"merge_forward"}`)},
		"lark:om_elsewhere": {ID: "lark:om_elsewhere", Platform: event.PlatformLark, ChatID: "lark:oc_other", Text: "secret"},
	}}
	fc := &fetchingBotConnector{fakeBotConnector: fakeBotConnector{fakeConnector: fakeConnector{name: event.PlatformLark}}, ff: ff}
	d.Register(fc)
	d.heal.gap = 0
	ctx := context.Background()
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_reply", Platform: event.PlatformLark, ChatID: "lark:oc_dm", ChatType: event.ChatDM,
		ParentID: "lark:om_fwd", SenderID: "ou_owner", MsgType: "text", Text: "look into why that table went empty"})
	fc.inbox(ctx, connectors.BotInboxItem{ID: "lark:om_reply2", Platform: event.PlatformLark, ChatID: "lark:oc_dm", ChatType: event.ChatDM,
		ParentID: "lark:om_elsewhere", SenderID: "ou_owner", MsgType: "text", Text: "and this"})

	for round := 0; round < 2; round++ {
		res, err := d.BotInbox(ctx, event.PlatformLark, 0, 10)
		if err != nil || len(res.Items) != 2 {
			t.Fatalf("inbox=%+v err=%v", res, err)
		}
		var item connectors.BotInboxItem
		if err := json.Unmarshal(res.Items[0].Item, &item); err != nil {
			t.Fatal(err)
		}
		p := item.Parent
		if p == nil || p.ID != "lark:om_fwd" || p.MsgType != "merge_forward" || p.Text != transcript || p.SenderName != "Owner Example" || p.Truncated {
			t.Fatalf("parent: %+v", p)
		}
		var other connectors.BotInboxItem
		_ = json.Unmarshal(res.Items[1].Item, &other)
		if other.Parent != nil {
			t.Fatalf("a parent from another chat is shown: %+v", other.Parent)
		}
	}
	if _, ok, _ := d.store.MessageByID(ctx, "lark:om_fwd"); !ok {
		t.Fatal("the parent read on demand is not archived")
	}
	// The forwarded parent is read once; the other chat's message once (then remembered as tried).
	if n := ff.count(); n != 2 {
		t.Fatalf("platform reads %d, want 2", n)
	}
}

func TestCutText(t *testing.T) {
	s, cut := cutText(strings.Repeat("é", 10), 5)
	if !cut || s != "éé" {
		t.Fatalf("%q %v", s, cut)
	}
	if s, cut := cutText("short", 10); cut || s != "short" {
		t.Fatal("cut a short text")
	}
}
