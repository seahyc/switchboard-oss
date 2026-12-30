package daemon

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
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
	if err := d.store.MovePromise(ctx, p.ID, later, store.PromiseGrace, "they asked for tomorrow", due.Add(3*time.Hour)); err != nil {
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

// The owner's own move to now wakes it at once; a move read from a message
// waits PromiseGrace. A promise found after its due time is woken once, then
// again PromiseAgain after that wake, not twice at once.
func TestPromiseMovedNowAndFoundLate(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:"})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	found := time.Date(2026, 12, 28, 13, 34, 0, 0, time.UTC)
	p, err := d.store.AddPromise(ctx, store.Promise{Account: "lark:ou_bot", ChatID: "lark:oc_1", MessageID: "lark:om_notes",
		Target: "t3", Session: "t3:abc", What: "send the notes"}, found.Add(24*time.Hour), found)
	if err != nil {
		t.Fatal(err)
	}
	isDue := func(at time.Time) bool {
		due, _ := d.store.DuePromises(ctx, at)
		return len(due) == 1 && due[0].ID == p.ID
	}
	if err := d.store.MovePromise(ctx, p.ID, found, store.PromiseGrace, "a later message moved it", found); err != nil {
		t.Fatal(err)
	}
	if isDue(found) || !isDue(found.Add(store.PromiseGrace)) {
		t.Fatal("a move read from a message does not wait its grace")
	}
	if err := d.store.MovePromise(ctx, p.ID, found, 0, "now", found); err != nil {
		t.Fatal(err)
	}
	if !isDue(found) {
		t.Fatal("the owner's move to now does not wake at once")
	}
	if err := d.store.EndPromise(ctx, p.ID, store.PromiseDone, "sent", found); err != nil {
		t.Fatal(err)
	}
	// Found late: due an hour before it was recorded, so the first wake is
	// at once and the second PromiseAgain after it.
	late, err := d.store.AddPromise(ctx, store.Promise{Account: "lark:ou_bot", ChatID: "lark:oc_1", MessageID: "lark:om_other",
		Target: "t3", Session: "t3:abc", What: "check the logs"}, found.Add(-time.Hour), found)
	if err != nil {
		t.Fatal(err)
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

// A promise with no message wakes its owner too, naming who owes it, to whom
// and where it was made.
func TestPromiseWithoutAMessageWakes(t *testing.T) {
	d, err := New(Config{DBPath: ":memory:", PromiseFallback: "chris", PromiseFallbackFields: map[string]any{"userId": 7, "chatId": 7}})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	due := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	if _, err := d.store.AddPromise(ctx, store.Promise{Account: "lark:ou_bot", Target: "t3", Session: "t3:abc",
		What: "send the draft", By: "a colleague", To: "the team", Source: "a call"}, due, due); err != nil {
		t.Fatal(err)
	}
	if err := d.wakePromises(ctx, due.Add(store.PromiseGrace)); err != nil {
		t.Fatal(err)
	}
	page, err := d.store.Wakes(ctx, "t3", 0, 100)
	if err != nil || len(page.Wakes) != 1 {
		t.Fatalf("wakes: %+v %v", page.Wakes, err)
	}
	var w api.PromiseWake
	if err := json.Unmarshal(page.Wakes[0].Event, &w); err != nil {
		t.Fatal(err)
	}
	want := "Promise 1, owed by a colleague to the team, recorded by t3:abc (source: a call), " +
		"is still open 10 minutes after it was due at 2026-12-28T10:00:00Z: send the draft"
	if w.Text != want {
		t.Fatalf("text %q, want %q", w.Text, want)
	}
	// The second wake, too, goes to the owner only: the fallback never hears of a promise with no message.
	if err := d.wakePromises(ctx, due.Add(store.PromiseGrace+store.PromiseAgain)); err != nil {
		t.Fatal(err)
	}
	if page, _ := d.store.Wakes(ctx, "t3", 0, 100); len(page.Wakes) != 2 {
		t.Fatalf("owner wakes: %+v", page.Wakes)
	}
	if page, _ := d.store.Wakes(ctx, "chris", 0, 100); len(page.Wakes) != 0 {
		t.Fatalf("fallback woken for a promise with no message: %+v", page.Wakes)
	}
	// The same thing owed by someone else is another promise.
	other, err := d.store.AddPromise(ctx, store.Promise{Account: "lark:ou_bot", Target: "t3", Session: "t3:abc",
		What: "send the draft", By: "someone else", To: "the team", Source: "a call"}, due, due)
	if err != nil || other.ID == 1 {
		t.Fatalf("merged with promise 1: %+v %v", other, err)
	}
}
