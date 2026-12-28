package daemon

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

func TestPromiseDue(t *testing.T) {
	zone := time.FixedZone("SGT", 8*3600)
	sent := time.Date(2026, 12, 28, 17, 29, 0, 0, zone) // a Monday
	for text, want := range map[string]string{
		"We're planning it for tomorrow (29 Dec) at 6:30pm.":           "2026-12-29 18:30",
		"Sure, I'll remind you here at 5 PM.":                          "2026-12-29 17:00", // said after 5pm
		"I'll post here once it's live.":                               "2026-12-29 18:00",
		"We'll watch it for 30 minutes and post here again.":           "2026-12-28 17:59",
		"I'll update you by Friday.":                                   "2027-01-01 18:00",
		"we'll send the numbers tonight":                               "2026-12-28 21:00",
		"I'll share it on 31 Dec at 09:00":                             "2026-12-31 09:00",
		"Still aiming for live on web later today, I'll post here.":    "2026-12-28 18:00",
		"We'll confirm here with the before/after counts once it's in": "2026-12-29 18:00",
	} {
		if got := PromiseDue(text, sent, zone).Format("2006-01-02 15:04"); got != want {
			t.Errorf("%q: %s, want %s", text, got, want)
		}
	}
	friday := time.Date(2027, 1, 1, 12, 0, 0, 0, zone)
	if got := PromiseDue("I'll check.", friday, zone).Format("Mon 15:04"); got != "Mon 18:00" {
		t.Errorf("after a Friday: %s", got)
	}
}

// The account's sends are asked once each; a yes becomes a promise of the
// session that posted it (or the runtime's), and a later message the judge
// says delivers it ends it.
func TestPromisesFoundAndSettled(t *testing.T) {
	d, _ := accountBotDaemon(t)
	d.promiseFallback = "chris"
	ctx := context.Background()
	asked := map[string]int{}
	d.promiseJudge = func(_ context.Context, sub string, m watch.ModelRef, view map[string]any) (float64, float64, error) {
		text, _ := view["text"].(string)
		asked[m.Name+": "+text]++
		switch {
		case m.Name == "promise" && strings.Contains(text, "We'll confirm"):
			return 0.97, 0, nil
		case m.Name == "promise-settled" && strings.Contains(text, "Before:"):
			return 0.9, 0, nil
		}
		return 0.1, 0, nil
	}
	start := time.Now().Add(-5 * time.Minute)
	send := func(id, sender, text string, at time.Time) {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_yc", ChatID: "lark:oc_k", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: sender}, TS: at, Kind: event.KindText, Text: text, Source: event.SourceLive,
			Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.ConversationPost(ctx, store.ConversationPost{Account: "lark:ou_bot", ChatID: "lark:oc_k", MessageID: "lark:om_p",
		Target: "t3", Session: "t3:lead"}); err != nil {
		t.Fatal(err)
	}
	send("om_ack", "ou_bot", "📥 Got your request — it's in the queue for review. I'll keep you posted.", start)
	send("om_p", "ou_bot", "Thanks, applying it now. We'll confirm here with the before/after counts tomorrow at 6:30pm.", start.Add(time.Second))
	send("om_q", "ou_bot", "Yes, the copies are in.", start.Add(2*time.Second))
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}
	cursor, err := d.findPromises(ctx, cfg, 0, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := d.findPromises(ctx, cfg, 0, time.Now()); err != nil { // read again after a restart
		t.Fatal(err)
	}
	open, _ := d.store.Promises(ctx, "", false)
	if len(open) != 1 || open[0].MessageID != "lark:om_p" || open[0].Session != "t3:lead" || open[0].Target != "t3" ||
		!strings.HasPrefix(open[0].What, "We'll confirm here") || cursor == 0 {
		t.Fatalf("open = %+v, cursor %v", open, cursor)
	}
	for k, n := range asked {
		if strings.Contains(k, "Got your request") || (strings.HasPrefix(k, "promise: ") && n > 1) {
			t.Errorf("asked %d times: %s", n, k)
		}
	}
	// The other person's posts are never asked; the bot's post with the counts settles it.
	send("om_r", "ou_ann", "ok thanks", start.Add(time.Minute))
	send("om_r2", "ou_ann", "Before: 3 jobs. After: 2, on my side.", start.Add(time.Minute+time.Second))
	if err := d.settlePromises(ctx, cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	if open, _ := d.store.Promises(ctx, "", false); len(open) != 1 {
		t.Fatalf("settled too early: %+v", open)
	}
	send("om_s", "ou_bot", "Before: 25 rows. After: 24.", start.Add(2*time.Minute))
	if err := d.settlePromises(ctx, cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	all, _ := d.store.Promises(ctx, "", true)
	if all[0].State != store.PromiseDone || !strings.Contains(all[0].Reason, "lark:om_s") {
		t.Fatalf("not settled: %+v", all[0])
	}
	for k, n := range asked {
		if strings.Contains(k, "ok thanks") || strings.Contains(k, "on my side") || (strings.HasPrefix(k, "promise-settled: ") && n > 1) {
			t.Errorf("asked %d times: %s", n, k)
		}
	}
}
