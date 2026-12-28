package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

func choices(kv ...string) map[string]watch.Answer {
	a := map[string]watch.Answer{}
	for i := 0; i+1 < len(kv); i += 2 {
		a[kv[i]] = watch.Answer{Choice: kv[i+1], Confidence: 0.9}
	}
	return a
}

// The judge picks a day and a time; code does the calendar.
func TestDueFrom(t *testing.T) {
	zone := time.FixedZone("SGT", 8*3600)
	now := time.Date(2026, 12, 28, 17, 29, 0, 0, zone) // a Monday
	for name, c := range map[string]struct {
		a    map[string]watch.Answer
		want string
	}{
		"tomorrow at 6:30pm":   {choices("day", "tomorrow", "time", "clock", "hour", "18", "minute", "30"), "2026-12-29 18:30"},
		"at 5pm, said after 5": {choices("day", "none", "time", "clock", "hour", "17", "minute", "0"), "2026-12-29 17:00"},
		"in 30 minutes":        {choices("day", "minutes", "within", "30"), "2026-12-28 17:59"},
		"by Friday":            {choices("day", "friday", "time", "none"), "2027-01-01 18:00"},
		"tonight":              {choices("day", "today", "time", "night"), "2026-12-28 21:00"},
		"31 Dec at 09:00":      {choices("day", "date", "dom", "31", "month", "12", "time", "clock", "hour", "9", "minute", "0"), "2026-12-31 09:00"},
		"2 January":            {choices("day", "date", "dom", "2", "month", "1", "time", "none"), "2027-01-02 18:00"},
		"next week":            {choices("day", "next_week", "time", "none"), "2027-01-04 18:00"},
		"monday, said monday":  {choices("day", "monday", "time", "morning"), "2027-01-04 09:00"},
		"today, said late":     {choices("day", "today", "time", "afternoon"), "2026-12-28 18:29"},
	} {
		got, ok := dueFrom(c.a, now)
		if !ok || got.Format("2006-01-02 15:04") != c.want {
			t.Errorf("%s: %v %s, want %s", name, ok, got.Format("2006-01-02 15:04"), c.want)
		}
	}
	unsureTime := choices("day", "tomorrow", "time", "afternoon")
	unsureTime["time"] = watch.Answer{Choice: "afternoon", Confidence: 0.3}
	if got, ok := dueFrom(unsureTime, now); !ok || got.Format("01-02 15:04") != "12-29 18:00" {
		t.Errorf("a sure day with an unsure time: %v %s", ok, got)
	}
	unsureDay := choices("day", "friday", "time", "none")
	unsureDay["day"] = watch.Answer{Choice: "friday", Confidence: 0.3}
	for name, a := range map[string]map[string]watch.Answer{
		"nothing stated": choices("day", "none", "time", "none"),
		"unsure day":     unsureDay,
		"no such date":   choices("day", "date", "dom", "31", "month", "2", "time", "none"),
	} {
		if _, ok := dueFrom(a, now); ok {
			t.Errorf("%s: read as stated", name)
		}
	}
	friday := time.Date(2027, 1, 1, 12, 0, 0, 0, zone)
	if got := endOfNextWorkingDay(friday).Format("Mon 15:04"); got != "Mon 18:00" {
		t.Errorf("after a Friday: %s", got)
	}
}

func TestSplitSentences(t *testing.T) {
	for text, want := range map[string]int{
		"The data is in. I'll send the summary tomorrow morning, see !42 for details.": 2,
		"数据已经齐了。我今晚整理好发你！明天再确认？":                                                       3,
		"Datanya sudah lengkap.\nBesok pagi saya kirim ringkasannya.":                  2,
		"v1.2 is out":    1,
		"https://x.test": 1,
	} {
		if got := splitSentences(text); len(got) != want {
			t.Errorf("%q: %q", text, got)
		}
	}
	if got := clipText("数据已经齐了", 4); got != "数" {
		t.Errorf("clip cut a character: %q", got)
	}
}

// fakePromiseJudge answers the finder's questions from the text: a message
// with "later" in it promises, each sentence with "later" or "nanti" is a
// promise, "if you want" waits for the addressee, "tomorrow" or "besok" is due
// tomorrow at 9, and a later "Done:" delivers the summary ("ringkasan"), while
// "moving the dashboard to Friday" moves the dashboard and "not needed" drops it.
type fakePromiseJudge struct {
	asked map[string]int
	down  bool
}

func (f *fakePromiseJudge) ask(_ context.Context, _, _ string, _ watch.Recipe, view map[string]any, qs map[string]watch.Question) (map[string]watch.Answer, float64, error) {
	if f.down {
		return nil, 0, errors.New("judge down")
	}
	text, _ := view["text"].(string)
	subject, _ := view["subject"].(string)
	out := map[string]watch.Answer{}
	has := func(s string, words ...string) bool {
		for _, w := range words {
			if strings.Contains(strings.ToLower(s), w) {
				return true
			}
		}
		return false
	}
	for id, q := range qs {
		f.asked[id+": "+text]++
		_, sentence, _ := strings.Cut(q.Instructions, "The sentence: ")
		switch {
		case id == "promise":
			out[id] = watch.Answer{P: map[bool]float64{true: 0.95, false: 0.05}[has(text, "later", "nanti")]}
		case strings.HasPrefix(id, "p"):
			out[id] = watch.Answer{P: map[bool]float64{true: 0.97, false: 0.02}[has(sentence, "later", "nanti")]}
		case strings.HasPrefix(id, "w"):
			out[id] = watch.Answer{P: map[bool]float64{true: 0.9, false: 0.05}[has(sentence, "if you want")]}
		case id == "day":
			day := "none"
			if has(subject, "tomorrow", "besok") {
				day = "tomorrow"
			} else if has(text, "friday") {
				day = "friday"
			}
			out[id] = watch.Answer{Choice: day, Confidence: 0.9}
		case id == "time":
			out[id] = watch.Answer{Choice: map[bool]string{true: "clock", false: "none"}[has(subject, "tomorrow", "besok")], Confidence: 0.9}
		case id == "hour":
			out[id] = watch.Answer{Choice: "9", Confidence: 0.9}
		case id == "settled":
			what := "none"
			switch {
			case has(text, "done:") && has(subject, "ringkasan"):
				what = "delivered"
			case has(text, "moving the dashboard to friday") && has(subject, "dashboard"):
				what = "moved"
			case has(text, "not needed") && has(subject, "dashboard"):
				what = "dropped"
			}
			out[id] = watch.Answer{Choice: what, Confidence: 0.95, Probs: map[string]float64{what: 0.95}}
		default:
			out[id] = watch.Answer{Choice: "0", Confidence: 0.9}
		}
	}
	return out, 0, nil
}

// The account's sends are read once each; cards, the request queue's own posts
// and messages already read are never asked. A message may hold two promises;
// a promise with no time stated is due at the default, marked assumed. A judge
// that is down leaves the message to be read again. Later messages from the
// promising side deliver, move or drop a promise.
func TestPromisesFoundAndSettled(t *testing.T) {
	d, _ := accountBotDaemon(t)
	d.promiseFallback = "chris"
	ctx := context.Background()
	f := &fakePromiseJudge{asked: map[string]int{}}
	d.promiseJudge = f.ask
	start := time.Now().Add(-5 * time.Minute)
	send := func(id, sender, kind, text string, at time.Time) {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_yc", ChatID: "lark:oc_k", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: sender}, TS: at, Kind: kind, Text: text, Source: event.SourceLive,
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
	if err := d.store.RecordBotRequestAck(ctx, "lark", "lark:om_req", "lark:oc_k", "lark:om_ack", time.Now()); err != nil {
		t.Fatal(err)
	}
	send("om_ack", "ou_bot", event.KindText, "Noted, it's in the queue. I'll keep you posted later.", start)
	send("om_card", "ou_bot", event.KindCard, "Status card: we'll follow up later.", start.Add(time.Second))
	send("om_p", "ou_bot", event.KindText, "The data is in. Nanti saya kirim ringkasannya besok. We'll tidy the dashboard later. If you want I can share it later too.",
		start.Add(2*time.Second))
	send("om_q", "ou_bot", event.KindText, "Yes, the copies are in.", start.Add(3*time.Second))
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}

	f.down = true
	cursor, err := d.findPromises(ctx, cfg, 0, time.Now())
	if err != nil || cursor == 0 {
		t.Fatalf("cursor %d, %v: the skipped messages are passed", cursor, err)
	}
	if open, _ := d.store.Promises(ctx, "", false); len(open) != 0 {
		t.Fatalf("found with the judge down: %+v", open)
	}
	f.down = false
	next, err := d.findPromises(ctx, cfg, cursor, time.Now()) // read again from where it stopped
	if err != nil || next <= cursor {
		t.Fatalf("cursor %d after %d, %v", next, cursor, err)
	}
	// A restart reads on from the kept cursor, so nothing is asked twice.
	if err := d.store.SetMeta(ctx, promiseCursorKey+cfg.Account, strconv.FormatInt(next, 10)); err != nil {
		t.Fatal(err)
	}
	if kept, err := d.promiseCursor(ctx, cfg.Account); err != nil || kept != next {
		t.Fatalf("kept cursor %d, %v", kept, err)
	}
	if again, err := d.findPromises(ctx, cfg, next, time.Now()); err != nil || again != next {
		t.Fatalf("read on to %d, %v", again, err)
	}
	open, _ := d.store.Promises(ctx, "", false)
	if len(open) != 2 {
		t.Fatalf("open = %+v", open)
	}
	byWhat := map[string]store.Promise{}
	for _, p := range open {
		byWhat[p.What] = p
		if p.MessageID != "lark:om_p" || p.Session != "t3:lead" || p.Target != "t3" {
			t.Errorf("owner: %+v", p)
		}
	}
	tomorrow, later := byWhat["Nanti saya kirim ringkasannya besok."], byWhat["We'll tidy the dashboard later."]
	if tomorrow.DueAssumed || !strings.HasSuffix(tomorrow.Due, "T09:00:00Z") || !later.DueAssumed || !strings.HasSuffix(later.Due, "T18:00:00Z") {
		t.Fatalf("dues: %+v / %+v", tomorrow, later)
	}
	for k, n := range f.asked {
		if strings.Contains(k, "queue") || strings.Contains(k, "Status card") || strings.Contains(k, "copies are in") && !strings.HasPrefix(k, "promise: ") ||
			(strings.HasPrefix(k, "promise: ") && n > 1) {
			t.Errorf("asked %d times: %s", n, k)
		}
	}

	// The other person's posts are never asked; the bot's own posts deliver, move and drop.
	send("om_r", "ou_ann", event.KindText, "Done: my own summary, not needed from you.", start.Add(time.Minute))
	send("om_s", "ou_bot", event.KindText, "Done: here is the summary, 3 items.", start.Add(2*time.Minute))
	send("om_t", "ou_bot", event.KindText, "Moving the dashboard to Friday instead.", start.Add(3*time.Minute))
	for range 2 { // a move is acted on once
		if err := d.settlePromises(ctx, cfg, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	got := func(id int64) store.Promise { p, _, _ := d.store.PromiseByID(ctx, id); return p }
	if p := got(tomorrow.ID); p.State != store.PromiseDone || !strings.Contains(p.Reason, "delivered by lark:om_s") {
		t.Fatalf("not delivered: %+v", p)
	}
	moved := got(later.ID)
	if moved.State != store.PromiseOpen || moved.DueAssumed || moved.Due == later.Due || !strings.Contains(moved.Reason, "moved by lark:om_t") ||
		f.asked["settled: PROMISED: We'll tidy the dashboard later.\n\nLATER MESSAGE:\nMoving the dashboard to Friday instead."] != 1 {
		t.Fatalf("not moved once: %+v", moved)
	}
	send("om_u", "ou_bot", event.KindText, "The dashboard is not needed any more.", start.Add(4*time.Minute))
	if err := d.settlePromises(ctx, cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	if p := got(later.ID); p.State != store.PromiseDropped {
		t.Fatalf("not dropped: %+v", p)
	}
	for k := range f.asked {
		if strings.Contains(k, "my own summary") {
			t.Errorf("asked about another person's post: %s", k)
		}
	}
}
