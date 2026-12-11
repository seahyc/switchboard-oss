package store

import (
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestBotInboxAppendsOnceAndReadsFromACursor(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	now := time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	if _, last, err := s.BotInbox(ctx, "lark", 0, 10, BotFrom{}); err != nil || last != 0 {
		t.Fatalf("empty inbox: last=%d err=%v", last, err)
	}
	for i, id := range []string{"lark:om_1", "lark:om_2", "lark:om_1", "lark:om_3"} {
		added, err := s.AppendBotInbox(ctx, "lark", id, map[string]string{"id": id}, now.Add(time.Duration(i)*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		if want := i != 2; added != want {
			t.Fatalf("%s: added=%v want %v", id, added, want)
		}
	}
	if _, err := s.AppendBotInbox(ctx, "other", "other:1", map[string]string{"id": "x"}, now); err != nil {
		t.Fatal(err)
	}
	// Seqs only grow; an ignored duplicate may leave a gap.
	items, last, err := s.BotInbox(ctx, "lark", 0, 2, BotFrom{})
	if err != nil || len(items) != 2 || last < 3 {
		t.Fatalf("first page: %d items, last=%d, err=%v", len(items), last, err)
	}
	var first map[string]string
	_ = json.Unmarshal(items[0].Item, &first)
	if first["id"] != "lark:om_1" || items[1].Seq <= items[0].Seq {
		t.Fatalf("first page = %+v", items)
	}
	items, _, _ = s.BotInbox(ctx, "lark", items[1].Seq, 10, BotFrom{})
	if len(items) != 1 || items[0].Seq != last {
		t.Fatalf("after 2: %+v", items)
	}
	items, again, _ := s.BotInbox(ctx, "lark", -1, 10, BotFrom{})
	if len(items) != 0 || again != last {
		t.Fatalf("a new reader learns the last seq without replaying: %d items, last=%d", len(items), last)
	}
}

func TestBotInboxPrunesOldEntries(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	old := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	if _, err := s.AppendBotInbox(ctx, "lark", "lark:old", 1, old); err != nil {
		t.Fatal(err)
	}
	if _, err := s.AppendBotInbox(ctx, "lark", "lark:new", 2, old.Add(15*24*time.Hour)); err != nil {
		t.Fatal(err)
	}
	items, last, _ := s.BotInbox(ctx, "lark", 0, 10, BotFrom{})
	if len(items) != 1 || string(items[0].Item) != "2" || last != items[0].Seq {
		t.Fatalf("items=%+v last=%d", items, last)
	}
}

func TestBotInboxAllowedSenders(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	now := time.Now().UTC()
	type item struct {
		ChatID   string `json:"chat_id"`
		ChatType string `json:"chat_type"`
		SenderID string `json:"sender_id"`
	}
	add := func(id string, it item, at time.Time) {
		t.Helper()
		if _, err := s.AppendBotInbox(ctx, "lark", id, it, at); err != nil {
			t.Fatal(err)
		}
	}
	add("lark:om_1", item{"lark:oc_me", "dm", "ou_me"}, now)
	add("lark:om_2", item{"lark:oc_other", "dm", "ou_other"}, now)
	add("lark:om_3", item{"lark:oc_group", "group", "ou_me"}, now)
	add("lark:om_4", item{"lark:oc_me", "dm", "ou_me"}, now)

	items, _, err := s.BotInbox(ctx, "lark", 0, 10, BotFrom{Senders: []string{"ou_me"}})
	if err != nil || len(items) != 2 {
		t.Fatalf("only my direct messages: %d items err=%v", len(items), err)
	}
	if items, _, _ := s.BotInbox(ctx, "lark", 0, 10, BotFrom{Senders: []string{}}); len(items) != 0 {
		t.Fatalf("an empty list lets no one through: %d", len(items))
	}

	since := now.Add(-time.Hour)
	for _, c := range []struct {
		chat string
		want bool
	}{{"lark:oc_me", true}, {"lark:oc_other", false}, {"lark:oc_group", false}, {"lark:oc_none", false}} {
		if ok, err := s.BotChatAllowed(ctx, "lark", c.chat, []string{"ou_me"}, since, time.Time{}); err != nil || ok != c.want {
			t.Fatalf("%s: ok=%v err=%v", c.chat, ok, err)
		}
	}
	if ok, _ := s.BotChatAllowed(ctx, "lark", "lark:oc_me", []string{"ou_me"}, now.Add(time.Hour), time.Time{}); ok {
		t.Fatal("a chat counts only while the person wrote recently")
	}
	if chat, ok, err := s.BotInboxChat(ctx, "lark:om_2"); err != nil || !ok || chat != "lark:oc_other" {
		t.Fatalf("chat of om_2: %q %v %v", chat, ok, err)
	}
	if _, ok, _ := s.BotInboxChat(ctx, "lark:om_x"); ok {
		t.Fatal("an unknown message has no chat")
	}
}

func TestBotInboxAllowedSendersInGroups(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	now := time.Now().UTC()
	type item struct {
		ChatID   string `json:"chat_id"`
		ChatType string `json:"chat_type"`
		SenderID string `json:"sender_id"`
	}
	add := func(id string, it item, at time.Time) {
		t.Helper()
		if _, err := s.AppendBotInbox(ctx, "lark", id, it, at); err != nil {
			t.Fatal(err)
		}
	}
	add("lark:om_1", item{"lark:oc_me", "dm", "ou_me"}, now)
	add("lark:om_2", item{"lark:oc_group", "group", "ou_me"}, now)
	add("lark:om_3", item{"lark:oc_group", "group", "ou_other"}, now)
	add("lark:om_4", item{"lark:oc_theirs", "group", "ou_other"}, now)
	add("lark:om_5", item{"lark:oc_old", "group", "ou_me"}, now.Add(-48*time.Hour))

	items, _, err := s.BotInbox(ctx, "lark", 0, 10, BotFrom{Senders: []string{"ou_me"}, Groups: true})
	if err != nil || len(items) != 3 {
		t.Fatalf("my direct and group messages, nobody else's: %d items err=%v", len(items), err)
	}
	if items, _, _ := s.BotInbox(ctx, "lark", 0, 10, BotFrom{Senders: []string{"ou_me"}}); len(items) != 1 {
		t.Fatalf("without Groups, direct messages only: %d", len(items))
	}

	dmSince, groupSince := now.Add(-14*24*time.Hour), now.Add(-24*time.Hour)
	for _, c := range []struct {
		chat  string
		group time.Time
		want  bool
	}{
		{"lark:oc_group", groupSince, true},
		{"lark:oc_group", time.Time{}, false}, // groups not served
		{"lark:oc_theirs", groupSince, false}, // only someone else mentioned the bot there
		{"lark:oc_old", groupSince, false},    // mentioned, but too long ago
		{"lark:oc_me", groupSince, true},
	} {
		if ok, err := s.BotChatAllowed(ctx, "lark", c.chat, []string{"ou_me"}, dmSince, c.group); err != nil || ok != c.want {
			t.Fatalf("%s (group since %v): ok=%v err=%v", c.chat, c.group, ok, err)
		}
	}
}

func TestBotInboxThreadRepliesAreNeverRequests(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	now := time.Now().UTC()
	type item struct {
		ChatID   string `json:"chat_id"`
		ChatType string `json:"chat_type"`
		SenderID string `json:"sender_id"`
		Via      string `json:"via,omitempty"`
	}
	for id, it := range map[string]item{
		"lark:om_1": {"lark:oc_g", "group", "ou_me", "thread"},    // the owner continues a thread: served
		"lark:om_2": {"lark:oc_g", "group", "ou_other", "thread"}, // someone else chats in that thread: not a request
		"lark:om_3": {"lark:oc_g", "group", "ou_other", ""},       // someone else @mentions the bot: a request
	} {
		if _, err := s.AppendBotInbox(ctx, "lark", id, it, now); err != nil {
			t.Fatal(err)
		}
	}
	items, _, err := s.BotInbox(ctx, "lark", 0, 10, BotFrom{Senders: []string{"ou_me"}, Groups: true, Requests: true})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, e := range items {
		var it struct {
			SenderID string `json:"sender_id"`
			Via      string `json:"via"`
		}
		_ = json.Unmarshal(e.Item, &it)
		got[it.SenderID+"/"+it.Via] = e.Class
	}
	want := map[string]string{"ou_me/thread": "", "ou_other/": ClassNeedsApproval}
	if len(got) != len(want) || got["ou_me/thread"] != "" || got["ou_other/"] != ClassNeedsApproval {
		t.Fatalf("got %v, want %v", got, want)
	}
}
