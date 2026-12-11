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
	if _, last, err := s.BotInbox(ctx, "lark", 0, 10); err != nil || last != 0 {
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
	items, last, err := s.BotInbox(ctx, "lark", 0, 2)
	if err != nil || len(items) != 2 || last < 3 {
		t.Fatalf("first page: %d items, last=%d, err=%v", len(items), last, err)
	}
	var first map[string]string
	_ = json.Unmarshal(items[0].Item, &first)
	if first["id"] != "lark:om_1" || items[1].Seq <= items[0].Seq {
		t.Fatalf("first page = %+v", items)
	}
	items, _, _ = s.BotInbox(ctx, "lark", items[1].Seq, 10)
	if len(items) != 1 || items[0].Seq != last {
		t.Fatalf("after 2: %+v", items)
	}
	items, again, _ := s.BotInbox(ctx, "lark", -1, 10)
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
	items, last, _ := s.BotInbox(ctx, "lark", 0, 10)
	if len(items) != 1 || string(items[0].Item) != "2" || last != items[0].Seq {
		t.Fatalf("items=%+v last=%d", items, last)
	}
}
