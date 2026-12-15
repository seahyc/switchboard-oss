package store

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestWakesInOrderAckedAndScrubbed(t *testing.T) {
	s := mustOpen(t)
	ctx := context.Background()
	now := time.Now()
	sealed := json.RawMessage(`{"id":"a","origin":{"channel":"telegram","chatId":"1","seal":"v2.9.abc"},"text":"x"}`)
	seq1, err := s.AppendWake(ctx, "chris", "a", "taskctl", sealed, now)
	if err != nil {
		t.Fatal(err)
	}
	seq2, _ := s.AppendWake(ctx, "mamba", "b", "e2e", json.RawMessage(`{"id":"b"}`), now)
	seq3, _ := s.AppendWake(ctx, "chris", "c", "e2e", json.RawMessage(`{"id":"c"}`), now)
	if !(seq1 < seq2 && seq2 < seq3) {
		t.Fatalf("seqs %d %d %d", seq1, seq2, seq3)
	}
	page, err := s.Wakes(ctx, "chris", 0, 10)
	if err != nil || len(page.Wakes) != 2 || page.Wakes[0].ID != "a" || page.Wakes[1].ID != "c" || page.Next != seq3 || page.Head != seq3 {
		t.Fatalf("page = %+v, %v", page, err)
	}
	if page.Wakes[0].Producer != "taskctl" || !strings.Contains(string(page.Wakes[0].Event), `"seal"`) {
		t.Fatalf("wake = %+v", page.Wakes[0])
	}
	if _, ok, _ := s.WakeCursor(ctx, "chris"); ok {
		t.Fatal("a fresh target has no cursor")
	}
	if got, err := s.AckWakes(ctx, "chris", seq1, false); err != nil || got != seq1 {
		t.Fatalf("ack = %d, %v", got, err)
	}
	page, _ = s.Wakes(ctx, "chris", seq1, 10)
	if len(page.Wakes) != 1 || page.Wakes[0].ID != "c" {
		t.Fatalf("after ack = %+v", page)
	}
	// The acknowledged wake lost its seal and nothing else.
	all, _ := s.Wakes(ctx, "chris", 0, 10)
	var ev map[string]any
	_ = json.Unmarshal(all.Wakes[0].Event, &ev)
	origin := ev["origin"].(map[string]any)
	if _, has := origin["seal"]; has || origin["channel"] != "telegram" || ev["text"] != "x" {
		t.Fatalf("scrubbed = %s", all.Wakes[0].Event)
	}
	// Forward only, unless replay.
	if got, _ := s.AckWakes(ctx, "chris", 0, false); got != seq1 {
		t.Fatalf("stale ack moved the cursor to %d", got)
	}
	if got, _ := s.AckWakes(ctx, "chris", 0, true); got != 0 {
		t.Fatalf("replay = %d", got)
	}
	// A wake cursor is not a feed cursor.
	cs, err := s.FeedCursors(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cs {
		if strings.HasPrefix(c.Subscriber, "wake:") {
			t.Fatalf("wake cursor listed with the feed's: %+v", c)
		}
	}
	// Results: written once, read back by the producer of that id.
	if err := s.SetWakeResult(ctx, "chris", seq3, json.RawMessage(`{"ok":true}`), now); err != nil {
		t.Fatal(err)
	}
	if err := s.SetWakeResult(ctx, "chris", seq3, json.RawMessage(`{"ok":false}`), now); err == nil {
		t.Fatal("result written twice")
	}
	if err := s.SetWakeResult(ctx, "chris", seq2, json.RawMessage(`{"ok":true}`), now); err != ErrNoWake {
		t.Fatalf("another target's wake: %v", err)
	}
	r, err := s.WakeResultOf(ctx, "chris", "c", "e2e")
	if err != nil || r.State != "done" || string(r.Result) != `{"ok":true}` {
		t.Fatalf("result = %+v, %v", r, err)
	}
	if _, err := s.WakeResultOf(ctx, "chris", "c", "taskctl"); err != ErrNoWake {
		t.Fatalf("another producer's wake: %v", err)
	}
	sts, err := s.WakeStatuses(ctx)
	if err != nil || len(sts) != 2 {
		t.Fatalf("status = %+v, %v", sts, err)
	}
	if sts[0].Target != "chris" || sts[0].Waiting != 2 || !sts[0].Acked || sts[1].Acked {
		t.Fatalf("status = %+v", sts)
	}
}
