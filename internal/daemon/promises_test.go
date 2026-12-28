package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// A promise still open after its owner's own scheduler had its chance wakes
// the owner, then the owner and the runtime, and never once it is kept.
func TestPromiseWakesItsOwner(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", PromiseFallback: "chris", PromiseFallbackFields: map[string]any{"userId": 7, "chatId": 7}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	start := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	due := start.Add(time.Hour)
	p, err := d.store.AddPromise(ctx, store.Promise{Account: "lark:ou_bot", ChatID: "lark:oc_1", MessageID: "lark:om_1",
		Target: "t3", Session: "t3:abc", What: "post the before and after numbers"}, due, start)
	if err != nil {
		t.Fatal(err)
	}
	again, _ := d.store.AddPromise(ctx, store.Promise{Account: "lark:ou_bot", ChatID: "lark:oc_1", MessageID: "lark:om_1",
		Target: "t3", Session: "t3:abc", What: "post the before and after numbers"}, due, start)
	if again.ID != p.ID {
		t.Fatalf("the same promise was recorded twice: %d, %d", p.ID, again.ID)
	}
	wakes := func() []api.PromiseWake {
		page, err := d.store.Wakes(ctx, "t3", 0, 100)
		if err != nil {
			t.Fatal(err)
		}
		var out []api.PromiseWake
		for _, w := range page.Wakes {
			var pw api.PromiseWake
			if err := json.Unmarshal(w.Event, &pw); err != nil {
				t.Fatal(err)
			}
			out = append(out, pw)
		}
		return out
	}
	for _, at := range []time.Time{start, due, due.Add(store.PromiseGrace - time.Second)} {
		if err := d.wakePromises(ctx, at); err != nil {
			t.Fatal(err)
		}
	}
	if n := len(wakes()); n != 0 {
		t.Fatalf("%d wakes before the grace ran out", n)
	}
	grace := due.Add(store.PromiseGrace)
	for _, at := range []time.Time{grace, grace.Add(time.Minute), grace.Add(store.PromiseAgain), due.Add(2 * time.Hour)} {
		if err := d.wakePromises(ctx, at); err != nil {
			t.Fatal(err)
		}
	}
	got := wakes()
	if len(got) != 2 || got[0].ID != "promise-1-1" || got[0].Again || got[1].ID != "promise-1-2" || !got[1].Again ||
		got[0].Kind != api.PromiseWakeKind || got[0].Promise.What != "post the before and after numbers" {
		t.Fatalf("wakes: %+v", got)
	}
	page, _ := d.store.Wakes(ctx, "chris", 0, 100)
	if len(page.Wakes) != 1 || page.Wakes[0].ID != "promise-1-2" {
		t.Fatalf("the runtime got %+v, want only the second wake", page.Wakes)
	}
	var event map[string]any
	if err := json.Unmarshal(page.Wakes[0].Event, &event); err != nil {
		t.Fatal(err)
	}
	if event["userId"] != float64(7) || event["source"] != "promises" || event["id"] != "promise-1-2" ||
		!strings.Contains(event["text"].(string), "post the before and after numbers") {
		t.Fatalf("the runtime's event: %v", event)
	}
	// Moved: it wakes again at the new time, as if new.
	later := due.Add(24 * time.Hour)
	if err := d.store.MovePromise(ctx, p.ID, later, "they asked for tomorrow", due.Add(3*time.Hour), due.Add(3*time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := d.wakePromises(ctx, later.Add(store.PromiseGrace)); err != nil {
		t.Fatal(err)
	}
	if got := wakes(); len(got) != 3 || got[2].Again {
		t.Fatalf("after the move: %+v", got)
	}
	// Kept: no more wakes, and it cannot end twice.
	if err := d.store.EndPromise(ctx, p.ID, store.PromiseDone, "posted in the thread", later); err != nil {
		t.Fatal(err)
	}
	if err := d.wakePromises(ctx, later.Add(store.PromiseGrace+store.PromiseAgain)); err != nil {
		t.Fatal(err)
	}
	if got := wakes(); len(got) != 3 {
		t.Fatalf("a kept promise woke its owner: %+v", got)
	}
	if err := d.store.EndPromise(ctx, p.ID, store.PromiseDropped, "x", later); err == nil {
		t.Fatal("an ended promise ended again")
	}
	open, _ := d.store.Promises(ctx, "", false)
	all, _ := d.store.Promises(ctx, "", true)
	if len(open) != 0 || len(all) != 1 || all[0].State != store.PromiseDone || all[0].Reason != "posted in the thread" {
		t.Fatalf("open %+v, all %+v", open, all)
	}
}

// A due time before the message that set it is never right: recorded or moved
// to one, the promise gets the default instead, marked assumed. And a promise
// found after its due time is woken once, then again PromiseAgain after that
// wake, not twice at once.
func TestPromiseDueNeverBeforeItsMessage(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", PromiseFind: PromiseFind{Zone: time.FixedZone("SGT", 8*3600)}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sent := time.Date(2026, 12, 28, 13, 29, 0, 0, time.UTC) // Monday 21:29 in SGT
	archive := func(id, text string, at time.Time) event.Message {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_bot", ChatID: "lark:oc_1", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: "ou_bot"}, TS: at, Kind: event.KindText, Text: text,
			Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
		return m
	}
	m := archive("lark:om_late", "We'll send the notes on Wednesday.", sent)
	found := sent.Add(5 * time.Minute)
	p, err := d.store.AddPromise(ctx, store.Promise{Account: "lark:ou_bot", ChatID: "lark:oc_1", MessageID: m.ID,
		Target: "t3", Session: "t3:abc", What: "send the notes"}, sent.Add(-17*time.Hour), found)
	if err != nil {
		t.Fatal(err)
	}
	if p.Due != "2026-12-29T10:00:00Z" || !p.DueAssumed { // Tuesday 18:00 SGT
		t.Fatalf("a due time before the message: %s assumed %v", p.Due, p.DueAssumed)
	}
	if err := d.store.MovePromise(ctx, p.ID, sent.Add(-time.Hour), "moved", sent.Add(time.Hour), found); err != nil {
		t.Fatal(err)
	}
	if p, _, _ = d.store.PromiseByID(ctx, p.ID); p.Due != "2026-12-29T10:00:00Z" || !p.DueAssumed {
		t.Fatalf("moved to before its message: %s assumed %v", p.Due, p.DueAssumed)
	}
	// The owner's own move (no message) is kept as given: a past time wakes at once.
	if err := d.store.MovePromise(ctx, p.ID, sent.Add(-time.Hour), "now", time.Time{}, found); err != nil {
		t.Fatal(err)
	}
	if p, _, _ = d.store.PromiseByID(ctx, p.ID); p.Due != "2026-12-28T12:29:00Z" || p.DueAssumed {
		t.Fatalf("the owner's move: %s assumed %v", p.Due, p.DueAssumed)
	}
	if due, _ := d.store.DuePromises(ctx, found); len(due) != 1 || due[0].ID != p.ID {
		t.Fatalf("a move to the past does not wake at once: %+v", due)
	}
	// Found late: due an hour before it was recorded, so the first wake is
	// at once and the second PromiseAgain after it.
	other := archive("lark:om_other", "I'll check the logs in 20 minutes.", found.Add(-2*time.Hour))
	late, err := d.store.AddPromise(ctx, store.Promise{Account: "lark:ou_bot", ChatID: "lark:oc_1", MessageID: other.ID,
		Target: "t3", Session: "t3:abc", What: "check the logs"}, found.Add(-time.Hour), found)
	if err != nil || late.DueAssumed {
		t.Fatalf("%+v %v", late, err)
	}
	woken := func() int {
		page, _ := d.store.Wakes(ctx, "t3", 0, 100)
		n := 0
		for _, w := range page.Wakes {
			if strings.HasPrefix(w.ID, fmt.Sprintf("promise-%d-", late.ID)) {
				n++
			}
		}
		return n
	}
	for i, c := range []struct {
		at   time.Time
		want int
	}{{found, 1}, {found.Add(time.Minute), 1}, {found.Add(store.PromiseAgain - time.Second), 1}, {found.Add(store.PromiseAgain), 2}} {
		if err := d.wakePromises(ctx, c.at); err != nil {
			t.Fatal(err)
		}
		if got := woken(); got != c.want {
			t.Fatalf("step %d: %d wakes, want %d", i, got, c.want)
		}
	}
}
