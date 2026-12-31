package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// A session's holds, promises and posts move to another session on another
// target, with what waits; nobody else's do.
func TestMoveASessionsWork(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	now := time.Now()
	say(t, d, "om_root", convBot, "ou_bot", "the report is out", "", "")
	mine := hold(t, d, "om_root", "old")
	say(t, d, "om_q", convBot, "ou_colleague", "one question", "om_root", "")
	if n := len(wakesOf(t, d)); n != 1 {
		t.Fatalf("%d wakes before the move", n)
	}
	// Another session's hold, and the same session's on another target.
	other := hold(t, d, "om_other", "bystander")
	elsewhere, err := d.store.OpenHold(ctx, store.ConversationHold{Account: convBot, ChatID: "lark:oc_far", Target: "far",
		Session: "old", Topic: "far away", Approval: json.RawMessage(`{}`), AnswerSeconds: 900}, "", now, now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	due := now.Add(time.Hour)
	var promises []store.Promise
	for _, p := range []struct{ session, target, what string }{
		{"old", "desk", "send the numbers"}, {"bystander", "desk", "not mine"}, {"old", "far", "not here"}} {
		got, err := d.store.AddPromise(ctx, store.Promise{Account: convBot, Target: p.target, Session: p.session, What: p.what, Source: "a call"}, due, now)
		if err != nil {
			t.Fatal(err)
		}
		promises = append(promises, got)
	}
	for _, p := range []store.ConversationPost{{MessageID: "lark:om_p1", Target: "desk", Session: "old"},
		{MessageID: "lark:om_p2", Target: "far", Session: "old"}} {
		p.Account, p.ChatID = convBot, "lark:oc_group"
		if err := d.store.RecordPost(ctx, p, now); err != nil {
			t.Fatal(err)
		}
	}
	state := func() (holds []store.ConversationHold, ps []store.Promise, posts []store.ConversationPost, wakes int) {
		holds, _ = d.store.Holds(ctx, "", false, now)
		ps, _ = d.store.Promises(ctx, "", false)
		posts, _ = d.store.Posts(ctx, "", "", now.Add(-time.Hour), 10)
		for _, target := range []string{"desk", "laptop"} {
			page, _ := d.store.Wakes(ctx, target, 0, 100)
			wakes += len(page.Wakes)
		}
		return
	}
	move := store.ConversationMove{Account: convBot, From: "old", FromTarget: "desk", To: "new", ToTarget: "laptop", By: "desk-runtime"}

	d.promiseFallback = "runtime"
	if _, err := d.ConversationMove(ctx, store.ConversationMove{Account: convBot, From: "old", FromTarget: "desk", To: "new",
		ToTarget: "runtime"}, "", true); !errors.Is(err, api.ErrMoveToRuntime) {
		t.Fatalf("moved to the account's runtime: %v", err)
	}
	holds, ps, posts, wakes := state()
	dry, err := d.ConversationMove(ctx, move, "renamed", true)
	if err != nil {
		t.Fatal(err)
	}
	if dry.ID != 0 || len(dry.Holds) != 1 || dry.Holds[0].ID != mine.ID || len(dry.Promises) != 1 || dry.Promises[0].ID != promises[0].ID ||
		dry.Posts != 1 || dry.Waiting != 1 {
		t.Fatalf("dry run: %+v", dry)
	}
	holds2, ps2, posts2, wakes2 := state()
	if !reflect.DeepEqual(holds, holds2) || !reflect.DeepEqual(ps, ps2) || !reflect.DeepEqual(posts, posts2) || wakes != wakes2 {
		t.Fatal("a dry run changed something")
	}

	got, err := d.ConversationMove(ctx, move, "renamed", false)
	if err != nil {
		t.Fatal(err)
	}
	if got.ID != 1 || !reflect.DeepEqual(got.Holds, dry.Holds) || !reflect.DeepEqual(got.Promises, dry.Promises) || got.Posts != 1 || got.Waiting != 1 {
		t.Fatalf("move: %+v", got)
	}
	h, _, _ := d.store.HoldByID(ctx, mine.ID)
	if h.Session != "new" || h.Target != "laptop" || h.Title != "renamed" || h.Topic != mine.Topic || h.Until != mine.Until ||
		string(h.Approval) != string(mine.Approval) || h.AnswerSeconds != mine.AnswerSeconds {
		t.Fatalf("moved hold: %+v", h)
	}
	for _, id := range []int64{other.ID, elsewhere.ID} {
		h, _, _ := d.store.HoldByID(ctx, id)
		if h.Session == "new" || h.Target == "laptop" || h.Title == "renamed" {
			t.Fatalf("another's hold moved: %+v", h)
		}
	}
	for i, want := range [][2]string{{"new", "laptop"}, {"bystander", "desk"}, {"old", "far"}} {
		p, _, _ := d.store.PromiseByID(ctx, promises[i].ID)
		if p.Session != want[0] || p.Target != want[1] {
			t.Fatalf("promise %d: %s on %s, want %v", p.ID, p.Session, p.Target, want)
		}
	}
	for id, want := range map[string][2]string{"lark:om_p1": {"new", "laptop"}, "lark:om_p2": {"old", "far"}} {
		p, _, _ := d.store.PostOf(ctx, id)
		if p.Session != want[0] || p.Target != want[1] {
			t.Fatalf("post %s: %s on %s, want %v", id, p.Session, p.Target, want)
		}
	}
	page, err := d.store.Wakes(ctx, "laptop", 0, 100)
	if err != nil || len(page.Wakes) != 2 {
		t.Fatalf("the new target's wakes: %+v %v", page.Wakes, err)
	}
	var again api.ConversationWake
	var notice api.ConversationMovedWake
	if err := json.Unmarshal(page.Wakes[0].Event, &again); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(page.Wakes[1].Event, &notice); err != nil {
		t.Fatal(err)
	}
	if again.Kind != api.ConversationWakeKind || again.Message.ID != "lark:om_q" || again.Hold.Session != "new" ||
		page.Wakes[0].ID != "conversation-1-lark:om_q-moved-1" {
		t.Fatalf("the waiting message: %+v", again)
	}
	if page.Wakes[1].ID != "move-1" || notice.Kind != api.ConversationMovedKind || notice.Owner != "new" || notice.From != "old" ||
		notice.By != "desk-runtime" || notice.Posts != 1 || notice.Waiting != 1 || len(notice.Holds) != 1 || len(notice.Promises) != 1 ||
		!strings.Contains(notice.Text, "the report") || !strings.Contains(notice.Text, "send the numbers") || !strings.Contains(notice.Text, "unchanged") {
		t.Fatalf("the notice: %+v", notice)
	}

	// The record, written with the move.
	res, err := d.store.QuerySQL(ctx, `SELECT from_session, from_target, to_session, to_target, by, posts FROM conversation_moves`, 10)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := json.Marshal(res); !strings.Contains(string(b), `["old","desk","new","laptop","desk-runtime",1]`) {
		t.Fatalf("record: %s", b)
	}

	// Due after the move: the new target is woken, not the old.
	if err := d.wakePromises(ctx, due.Add(store.PromiseGrace+time.Second)); err != nil {
		t.Fatal(err)
	}
	woken := func(target string) bool {
		page, _ := d.store.Wakes(ctx, target, 0, 100)
		for _, w := range page.Wakes {
			var p api.PromiseWake
			if json.Unmarshal(w.Event, &p) == nil && p.Promise.ID == promises[0].ID {
				return true
			}
		}
		return false
	}
	if !woken("laptop") || woken("desk") {
		t.Fatal("the moved promise did not wake only its new target")
	}

	// Nothing left to move: no record, no notice.
	if none, err := d.ConversationMove(ctx, move, "", false); err != nil || none.ID != 0 || len(none.Holds)+len(none.Promises)+none.Posts != 0 {
		t.Fatalf("a second move: %+v %v", none, err)
	}
}
