package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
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
		"shortly":              {choices("day", "hours", "within", "120"), "2026-12-28 19:29"},
		"soon, no length":      {choices("day", "hours"), "2026-12-28 20:29"},
		"a few minutes":        {choices("day", "minutes"), "2026-12-28 17:59"},
		"in two weeks":         {choices("day", "weeks", "weeks", "2", "time", "none"), "2027-01-11 18:00"},
		"end of month":         {choices("day", "end_month", "time", "none"), "2026-12-31 18:00"},
		"monday, said monday":  {choices("day", "monday", "time", "morning"), "2027-01-04 09:00"},
		"today, said late":     {choices("day", "today", "time", "afternoon"), "2026-12-28 18:29"},
	} {
		got, ok := dueFrom(c.a, now)
		if got.Before(now) {
			t.Errorf("%s: due before the message", name) // so none is ever due before it
		}
		if !ok || got.Format("2006-01-02 15:04") != c.want {
			t.Errorf("%s: %v %s, want %s", name, ok, got.Format("2006-01-02 15:04"), c.want)
		}
	}
	// "By the end of this week" said at the weekend: the next working day.
	for at, want := range map[time.Time]string{now.AddDate(0, 0, 3): "2027-01-01 18:00", now.AddDate(0, 0, 5): "2027-01-04 18:00",
		now.AddDate(0, 0, 6): "2027-01-04 18:00"} {
		if got, _ := dueFrom(choices("day", "this_week", "time", "none"), at); got.Format("2006-01-02 15:04") != want {
			t.Errorf("this week, said %s: %s, want %s", at.Weekday(), got.Format("2006-01-02 15:04"), want)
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
		"next release":   choices("day", "event", "time", "night"), // "in the next release": no hour of its own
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
// with "later" or "nanti" may promise, and so does each such sentence; "if you
// want", "send me" and "if nobody objects" wait for the addressee; "tomorrow" or "besok" is due
// tomorrow at 9. A later "Done:" delivers the summary ("ringkasan"), "moving
// the dashboard to Friday" moves the dashboard and "not needed" drops it.
// "malformed" is refused as a bad request until fixed; down fails every call,
// and failOnce fails the first call to a question id with that prefix.
type fakePromiseJudge struct {
	asked    map[string]int
	down     bool
	fixed    bool
	failOnce string
}

func (f *fakePromiseJudge) ask(_ context.Context, _, _ string, _ watch.Recipe, view map[string]any, qs map[string]watch.Question) (map[string]watch.Answer, float64, error) {
	text, _ := view["text"].(string)
	subject, _ := view["subject"].(string)
	has := func(s string, words ...string) bool {
		for _, w := range words {
			if strings.Contains(strings.ToLower(s), w) {
				return true
			}
		}
		return false
	}
	for id := range qs {
		f.asked[id+": "+text]++
		if f.failOnce != "" && strings.HasPrefix(id, f.failOnce) {
			f.failOnce = ""
			return nil, 0, errors.New("judge down for a moment")
		}
	}
	if f.down {
		return nil, 0, errors.New("judge down")
	}
	if has(text, "malformed") && !f.fixed {
		return nil, 0, errors.New("jev: HTTP 400 malformed")
	}
	out := map[string]watch.Answer{}
	for id, q := range qs {
		_, sentence, _ := strings.Cut(q.Instructions, "The sentence: ")
		switch {
		case id == "promise":
			out[id] = watch.Answer{P: map[bool]float64{true: 0.95, false: 0.05}[has(text, "later", "nanti")]}
		case strings.HasPrefix(id, "p"):
			out[id] = watch.Answer{P: map[bool]float64{true: 0.97, false: 0.02}[has(sentence, "later", "nanti")]}
		case strings.HasPrefix(id, "w"):
			out[id] = watch.Answer{P: map[bool]float64{true: 0.9, false: 0.05}[has(sentence, "if you want", "send me", "nobody objects")]}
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
		case id == "same": // a general all-clear for other changes is another thing
			_, later, _ := strings.Cut(text, "LATER MESSAGE:")
			out[id] = watch.Answer{P: map[bool]float64{true: 0.1, false: 0.95}[has(later, "all clear for")]}
		case id == "settled":
			what := "none"
			switch {
			case has(text, "done:") && has(subject, "ringkasan"), has(text, "all clear") && has(subject, "batch"),
				has(text, "alert change") && has(subject, "alert"):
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
// and messages already read are never asked. A message is one promise at most,
// in the sentences that promise without waiting for the addressee; an offer
// alone is not one. A promise with no time stated is due at the default,
// marked assumed. A message the judge does not answer stays unread, and is
// read again from the start. Later messages from the promising side deliver,
// move or drop a promise.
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
	for _, id := range []string{"lark:om_p", "lark:om_v"} {
		if err := d.ConversationPost(ctx, store.ConversationPost{Account: "lark:ou_bot", ChatID: "lark:oc_k", MessageID: id,
			Target: "t3", Session: "t3:lead"}); err != nil {
			t.Fatal(err)
		}
	}
	if err := d.store.RecordBotRequestAck(ctx, "lark", "lark:om_req", "lark:oc_k", "lark:om_ack", time.Now()); err != nil {
		t.Fatal(err)
	}
	send("om_ack", "ou_bot", event.KindText, "Noted, it's in the queue. I'll keep you posted later.", start)
	send("om_card", "ou_bot", event.KindCard, "Status card: we'll follow up later.", start.Add(time.Second))
	send("om_p", "ou_bot", event.KindText, "The data is in. Nanti saya kirim ringkasannya besok. If you want I can share the chart later too.",
		start.Add(2*time.Second))
	send("om_o", "ou_bot", event.KindText, "Send me the link and I'll review it later today.", start.Add(3*time.Second))
	send("om_v", "ou_bot", event.KindText, "We'll tidy the dashboard later.", start.Add(5*time.Second))
	send("om_c", "ou_bot", event.KindText, "If nobody objects, the review slot stays later this week.", start.Add(6*time.Second))
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}

	f.down = true
	cursor, unread, err := d.findPromises(ctx, cfg, 0, time.Now())
	if err == nil || cursor == 0 || unread == nil || unread.ID != "lark:om_p" {
		t.Fatalf("cursor %d, unread %v, %v: the skipped messages are passed, the first to ask stays unread", cursor, unread, err)
	}
	if open, _ := d.store.Promises(ctx, "", false); len(open) != 0 {
		t.Fatalf("found with the judge down: %+v", open)
	}
	f.down, f.failOnce = false, "p0" // the sentence call fails once: the message is read again
	next, _, err := d.findPromises(ctx, cfg, cursor, time.Now())
	if err == nil || next != cursor {
		t.Fatalf("cursor %d after %d, %v", next, cursor, err)
	}
	next, unread, err = d.findPromises(ctx, cfg, cursor, time.Now())
	if err != nil || unread != nil || next <= cursor {
		t.Fatalf("cursor %d after %d, %v", next, cursor, err)
	}
	// The first start keeps its place, so a restart reads on from it.
	fresh, _ := accountBotDaemon(t)
	first, err := fresh.promiseCursor(ctx, cfg.Account)
	if again, err2 := fresh.promiseCursor(ctx, cfg.Account); err != nil || err2 != nil || again != first {
		t.Fatalf("first cursor not kept: %d then %d (%v %v)", first, again, err, err2)
	}
	if again, _, err := d.findPromises(ctx, cfg, next, time.Now()); err != nil || again != next {
		t.Fatalf("read on to %d, %v", again, err)
	}
	open, _ := d.store.Promises(ctx, "", false)
	if len(open) != 2 {
		t.Fatalf("open = %+v", open)
	}
	byWhat := map[string]store.Promise{}
	for _, p := range open {
		byWhat[p.What] = p
		if p.Session != "t3:lead" || p.Target != "t3" {
			t.Errorf("owner: %+v", p)
		}
	}
	tomorrow, later := byWhat["Nanti saya kirim ringkasannya besok."], byWhat["We'll tidy the dashboard later."]
	if tomorrow.MessageID != "lark:om_p" || tomorrow.DueAssumed || !strings.HasSuffix(tomorrow.Due, "T09:00:00Z") ||
		later.MessageID != "lark:om_v" || !later.DueAssumed || !strings.HasSuffix(later.Due, "T18:00:00Z") {
		t.Fatalf("promises: %+v / %+v", tomorrow, later)
	}
	// The data message: asked while the judge was down, then again in the
	// round its sentence call failed, and once more.
	for k, n := range f.asked {
		if strings.Contains(k, "queue") || strings.Contains(k, "Status card") ||
			(strings.HasPrefix(k, "promise: ") && n > 3) || (strings.HasPrefix(k, "promise: The data") && n != 3) {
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
	// Not "Due differs": on a Thursday the default (next working day) is the Friday it moves to.
	if moved.State != store.PromiseOpen || moved.DueAssumed || !strings.Contains(moved.Reason, "moved by lark:om_t") ||
		f.asked["settled: PROMISE MESSAGE:\nWe'll tidy the dashboard later.\n\nPROMISED: We'll tidy the dashboard later.\n\nLATER MESSAGE:\nMoving the dashboard to Friday instead."] != 1 {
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

// Only a message posted after the promise settles it: not one the archive took
// in later (an old message backfilled), even when the promise's own message is
// missing from the archive. A move to a time already past is not made.
func TestPromiseSettledOnlyByLaterMessages(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	f := &fakePromiseJudge{asked: map[string]int{}}
	d.promiseJudge = f.ask
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}
	now := time.Now().UTC()
	send := func(id, text string, at time.Time) {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_yc", ChatID: "lark:oc_k", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: "ou_bot"}, TS: at, Kind: event.KindText, Text: text, Source: event.SourceLive,
			Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	send("om_older", "Moving the dashboard to Friday instead.", now.AddDate(0, -6, 0))
	send("om_here", "We'll tidy the dashboard later.", now.Add(-time.Minute))
	add := func(message string) store.Promise {
		p, err := d.store.AddPromise(ctx, store.Promise{Account: cfg.Account, ChatID: "lark:oc_k", MessageID: message,
			Target: "t3", Session: "t3:lead", What: "We'll tidy the dashboard later."}, now.Add(time.Hour), now)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	kept, missing := add("lark:om_here"), add("lark:om_never_archived")
	// One with no chat is left alone and holds up nothing.
	noChat, err := d.store.AddPromise(ctx, store.Promise{Account: cfg.Account, Target: "t3", Session: "t3:lead",
		What: "We'll tidy the dashboard later.", Source: "a call"}, now.Add(time.Hour), now)
	if err != nil {
		t.Fatal(err)
	}
	send("om_backfilled", "Moving the dashboard to Friday instead.", now.AddDate(0, -6, 0))
	if err := d.settlePromises(ctx, cfg, now); err != nil {
		t.Fatal(err)
	}
	for _, p := range []store.Promise{kept, missing} {
		if got, _, _ := d.store.PromiseByID(ctx, p.ID); got.State != store.PromiseOpen || got.Due != p.Due {
			t.Fatalf("settled by an older message: %+v", got)
		}
	}
	if len(f.asked) != 0 {
		t.Fatalf("asked about older messages: %v", f.asked)
	}
	send("om_late", "Moving the dashboard to Friday instead.", now.Add(time.Minute))
	if err := d.settlePromises(ctx, cfg, now.AddDate(0, 1, 0)); err != nil { // Friday is past by then
		t.Fatal(err)
	}
	if got, _, _ := d.store.PromiseByID(ctx, missing.ID); got.Due != missing.Due {
		t.Fatalf("moved to a time already past: %+v", got)
	}
	send("om_later", "Moving the dashboard to Friday instead!", now.Add(2*time.Minute))
	if err := d.settlePromises(ctx, cfg, now); err != nil {
		t.Fatal(err)
	}
	if got, _, _ := d.store.PromiseByID(ctx, missing.ID); got.Due == missing.Due || !strings.Contains(got.Reason, "moved by lark:om_later") {
		t.Fatalf("a later move was not made: %+v", got)
	}
	got, _, err := d.store.PromiseByID(ctx, noChat.ID)
	if seq, _ := d.store.PromiseCheckedSeq(ctx, noChat.ID); err != nil || got != noChat || seq != 0 {
		t.Fatalf("the promise with no chat was touched: %+v, checked %d, %v", got, seq, err)
	}
}

// A message the judge refuses stays unread, and so does every message after
// it; a refused settle pair is asked again and its promise stays open. When
// the oldest unread message is over an hour old, the alert target is woken,
// again every 6 hours while that lasts, and once more when it is read. The
// alert's state is in the store, so this holds across a restart.
func TestPromiseUnreadAlert(t *testing.T) {
	d, _ := accountBotDaemon(t)
	d.promiseFallback = "chris"
	ctx := context.Background()
	f := &fakePromiseJudge{asked: map[string]int{}}
	d.promiseJudge = f.ask
	now := time.Now()
	send := func(id, text string, at time.Time) {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_yc", ChatID: "lark:oc_k", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: "ou_bot"}, TS: at, Kind: event.KindText, Text: text, Source: event.SourceLive,
			Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	var texts []string
	alerts := func() []string {
		page, _ := d.store.Wakes(ctx, "ops", 0, 50)
		var out []string
		texts = nil
		for _, w := range page.Wakes {
			var e map[string]any
			json.Unmarshal(w.Event, &e)
			if e["kind"] != AlertWakeKind || e["owner"] != "owner-thread" {
				t.Errorf("alert: %v", e)
			}
			out, texts = append(out, w.ID), append(texts, e["text"].(string))
		}
		return out
	}
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC, AlertTarget: "ops", AlertOwner: "owner-thread"}
	send("om_m", "A malformed one, later.", now.Add(-30*time.Minute))
	send("om_v", "We'll tidy the dashboard later.", now.Add(-29*time.Minute))
	started := now.Add(-2 * time.Hour)
	round := func(at time.Time) (int64, error) {
		cursor, unread, err := d.findPromises(ctx, cfg, 0, at)
		d.promiseAlert(ctx, cfg, unread, err, started, at)
		return cursor, err
	}
	if cursor, err := round(now); err == nil || cursor != 0 || len(alerts()) != 0 {
		t.Fatalf("a refused message: cursor %d, %v, alerts %v", cursor, err, alerts())
	}
	if open, _ := d.store.Promises(ctx, "", false); len(open) != 0 {
		t.Fatalf("read past a refused message: %+v", open)
	}
	started = now // a restart: its backlog is not an hour old yet
	round(now.Add(31 * time.Minute))
	if a := alerts(); len(a) != 0 {
		t.Fatalf("alerted at once after a restart: %v", a)
	}
	started = now.Add(-2 * time.Hour)
	round(now.Add(31 * time.Minute)) // over an hour old
	if a := alerts(); len(a) != 1 || !strings.Contains(texts[0], "lark:om_m") || !strings.Contains(texts[0], "Nothing is dropped") {
		t.Fatalf("alert: %v %q", a, texts)
	}
	page, _ := d.store.Wakes(ctx, "ops", 0, 1)
	var wake map[string]any
	json.Unmarshal(page.Wakes[0].Event, &wake)
	if wake["message"] != "lark:om_m" || wake["chat"] != "lark:oc_k" || wake["account"] != "lark:ou_bot" || wake["recovered"] != false ||
		wake["since"] != now.Add(-30*time.Minute).UTC().Format(time.RFC3339) || !strings.Contains(texts[0], "conv-watcher promise skip lark:om_m") {
		t.Fatalf("alert fields: %v", wake)
	}
	round(now.Add(5 * time.Hour))
	if a := alerts(); len(a) != 1 {
		t.Fatalf("alerted again within 6 hours: %v", a)
	}
	round(now.Add(7 * time.Hour))
	if a := alerts(); len(a) != 2 {
		t.Fatalf("no repeat after 6 hours: %v", a)
	}
	f.fixed = true
	if cursor, err := round(now.Add(7*time.Hour + time.Minute)); err != nil || cursor == 0 {
		t.Fatalf("not read once answered: %d, %v", cursor, err)
	}
	if a := alerts(); len(a) != 3 || !strings.HasSuffix(a[2], "-ok") {
		t.Fatalf("recovery: %v", a)
	}
	round(now.Add(8 * time.Hour))
	if a := alerts(); len(a) != 3 {
		t.Fatalf("recovered twice: %v", a)
	}
	// Settling: a refused pair is asked again next time, and its promise stays
	// open; it holds no other promise.
	open, _ := d.store.Promises(ctx, "", false)
	if len(open) != 2 {
		t.Fatalf("open: %+v", open)
	}
	f.fixed = false
	send("om_u", "The dashboard is not needed any more.", now.Add(-time.Minute))
	for range 2 {
		if err := d.settlePromises(ctx, cfg, time.Now()); err == nil {
			t.Fatal("a refused pair: no error")
		}
	}
	again, _ := d.store.Promises(ctx, "", false)
	if len(again) != 1 || again[0].MessageID != "lark:om_m" {
		t.Fatalf("a refused pair closed its promise, or held the other: %+v", again)
	}
	f.fixed = true
	if err := d.settlePromises(ctx, cfg, time.Now()); err != nil {
		t.Fatal(err)
	}
	// A message nobody would own is not asked at all.
	d.promiseFallback = ""
	send("om_n", "We'll send the notes later.", now.Add(-2*time.Minute))
	if _, _, err := d.findPromises(ctx, cfg, 0, time.Now()); err != nil {
		t.Fatal(err)
	}
	for k := range f.asked {
		if strings.Contains(k, "send the notes") {
			t.Fatalf("asked about a message with no owner: %s", k)
		}
	}
}

// A stuck message is skipped by hand: only the oldest unread one, and the
// finder then reads on from the message after it.
func TestPromiseSkipByHand(t *testing.T) {
	d, _ := accountBotDaemon(t)
	d.promiseFallback = "chris"
	d.promiseFind = PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}
	ctx := context.Background()
	f := &fakePromiseJudge{asked: map[string]int{}}
	d.promiseJudge = f.ask
	at := time.Now().Add(-10 * time.Minute)
	for i, text := range []string{"A malformed one, later.", "We'll tidy the dashboard later.", "We'll send the notes later."} {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_yc", ChatID: "lark:oc_k", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: "ou_bot"}, TS: at.Add(time.Duration(i) * time.Second), Kind: event.KindText, Text: text,
			Source: event.SourceLive, Raw: json.RawMessage(`{}`)}
		m.SetID(fmt.Sprintf("om_%d", i))
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	cfg := d.promiseFind
	d.store.SetMeta(ctx, promiseCursorKey+cfg.Account, "0") // read from the start
	cursor, _ := d.promiseCursor(ctx, cfg.Account)
	if _, unread, err := d.findPromises(ctx, cfg, cursor, time.Now()); err == nil || unread.ID != "lark:om_0" {
		t.Fatalf("not stuck: %v %v", unread, err)
	}
	if _, _, err := d.SkipUnreadPromise(ctx, "lark:om_1"); !errors.Is(err, api.ErrNotOldestUnread) {
		t.Fatalf("skipped a message that is not the oldest: %v", err)
	}
	if again, _ := d.promiseCursor(ctx, cfg.Account); again != cursor {
		t.Fatalf("a refused skip moved the cursor: %d → %d", cursor, again)
	}
	skipped, next, err := d.SkipUnreadPromise(ctx, "oldest")
	if err != nil || skipped != "lark:om_0" || next != "lark:om_1" {
		t.Fatalf("skip: %q %q %v", skipped, next, err)
	}
	cursor, _ = d.promiseCursor(ctx, cfg.Account)
	if _, unread, err := d.findPromises(ctx, cfg, cursor, time.Now()); err != nil || unread != nil {
		t.Fatalf("finder after the skip: %v %v", unread, err)
	}
	open, _ := d.store.Promises(ctx, "", false)
	if len(open) != 2 || f.asked["promise: A malformed one, later."] != 1 {
		t.Fatalf("after the skip: %+v, %v", open, f.asked)
	}
}
