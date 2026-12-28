package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
// "malformed" is refused as a bad request, and "garbled" only in the sentence
// call; down fails every call, and failOnce
// fails the first call to a question id with that prefix.
type fakePromiseJudge struct {
	asked    map[string]int
	down     bool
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
	if _, sentences := qs["p0"]; has(text, "malformed") || has(text, "garbled") && sentences {
		return nil, 0, fmt.Errorf("%w: HTTP 400", watch.ErrRejected)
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
// and messages already read are never asked. A message is one promise at most,
// in the sentences that promise without waiting for the addressee; an offer
// alone is not one. A promise with no time stated is due at the default,
// marked assumed. A judge that is down leaves the message to be read again
// from the start; a refused message is passed. Later messages from
// the promising side deliver, move or drop a promise.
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
	send("om_m", "ou_bot", event.KindText, "A malformed one, later.", start.Add(4*time.Second))
	send("om_v", "ou_bot", event.KindText, "We'll tidy the dashboard later.", start.Add(5*time.Second))
	send("om_c", "ou_bot", event.KindText, "If nobody objects, the review slot stays later this week.", start.Add(6*time.Second))
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}

	f.down = true
	cursor, err := d.findPromises(ctx, cfg, 0, time.Now())
	d.promiseHealth.roundDone(ctx, d, cfg, time.Now())
	if err != nil || cursor == 0 || !d.promiseHealth.waiting(time.Now()) {
		t.Fatalf("cursor %d, %v, waiting %v: the skipped messages are passed, and the finder pauses", cursor, err, d.promiseHealth.waiting(time.Now()))
	}
	if open, _ := d.store.Promises(ctx, "", false); len(open) != 0 {
		t.Fatalf("found with the judge down: %+v", open)
	}
	f.down, f.failOnce = false, "p0" // the sentence call fails once: the message is read again
	next, err := d.findPromises(ctx, cfg, cursor, time.Now())
	if err != nil || next != cursor {
		t.Fatalf("cursor %d after %d, %v", next, cursor, err)
	}
	next, err = d.findPromises(ctx, cfg, cursor, time.Now())
	if err != nil || next <= cursor {
		t.Fatalf("cursor %d after %d, %v", next, cursor, err)
	}
	// The first start keeps its place, so a restart reads on from it.
	fresh, _ := accountBotDaemon(t)
	first, err := fresh.promiseCursor(ctx, cfg.Account)
	if again, err2 := fresh.promiseCursor(ctx, cfg.Account); err != nil || err2 != nil || again != first {
		t.Fatalf("first cursor not kept: %d then %d (%v %v)", first, again, err, err2)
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
	send("om_x", "ou_bot", event.KindText, "A malformed note.", start.Add(time.Minute+time.Second))
	send("om_s", "ou_bot", event.KindText, "Done: here is the summary, 3 items.", start.Add(2*time.Minute))
	send("om_t", "ou_bot", event.KindText, "Moving the dashboard to Friday instead.", start.Add(3*time.Minute))
	for range 2 { // a move is acted on once; a refused pair is passed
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

// A refusal is the request's own fault only if some call was answered in the
// last five minutes: otherwise the message, or the settle pair, is kept. A
// message that may promise is never passed: if its sentences are refused it
// is recorded whole, due at the default.
func TestPromiseRefusals(t *testing.T) {
	d, _ := accountBotDaemon(t)
	d.promiseFallback = "chris"
	ctx := context.Background()
	f := &fakePromiseJudge{asked: map[string]int{}}
	d.promiseJudge = f.ask
	start := time.Now().Add(-5 * time.Minute)
	send := func(id, text string, at time.Time) {
		m := event.Message{Platform: event.PlatformLark, AccountID: "lark:ou_yc", ChatID: "lark:oc_k", ChatType: event.ChatGroup,
			Sender: event.Sender{PlatformUserID: "ou_bot"}, TS: at, Kind: event.KindText, Text: text, Source: event.SourceLive,
			Raw: json.RawMessage(`{}`)}
		m.SetID(id)
		if _, err := d.pipe.Ingest(ctx, m); err != nil {
			t.Fatal(err)
		}
	}
	cfg := PromiseFind{Account: "lark:ou_bot", Subscriber: "chris", Zone: time.UTC}
	send("om_m", "A malformed one, later.", start)
	send("om_g", "The table came out garbled. We'll fix it later.", start.Add(time.Second))
	cursor, err := d.findPromises(ctx, cfg, 0, time.Now())
	if err != nil || cursor != 0 {
		t.Fatalf("a refusal with nothing answered was passed: cursor %d, %v", cursor, err)
	}
	d.promiseHealth.judged(nil, time.Now()) // another call is answered
	if cursor, err = d.findPromises(ctx, cfg, 0, time.Now()); err != nil || cursor == 0 {
		t.Fatalf("cursor %d, %v", cursor, err)
	}
	open, _ := d.store.Promises(ctx, "", false)
	if len(open) != 1 || open[0].MessageID != "lark:om_g" || !open[0].DueAssumed ||
		open[0].What != "The table came out garbled. We'll fix it later." {
		t.Fatalf("a promise whose sentences were refused: %+v", open)
	}
	// Settling: a refused pair is kept with nothing answered, passed after.
	send("om_x", "A malformed reply.", start.Add(time.Minute))
	d.promiseHealth = promiseHealth{}
	if err := d.settlePromises(ctx, cfg, time.Now()); !errors.Is(err, watch.ErrRejected) {
		t.Fatalf("a refused pair with nothing answered: %v", err)
	}
	d.promiseHealth.judged(nil, time.Now())
	if err := d.settlePromises(ctx, cfg, time.Now()); err != nil {
		t.Fatalf("a refused pair after an answer: %v", err)
	}
	if n := f.asked["settled: PROMISED: "+open[0].What+"\n\nLATER MESSAGE:\nA malformed reply."]; n != 2 {
		t.Fatalf("the refused pair was asked %d times", n)
	}
}

// Health is taken per round. A round with a failed call pauses the finder
// two minutes; after 15 minutes of such rounds, or at once for a daily cap or
// refusals with nothing answered lately, the alert target is woken, not again
// within 6 hours, and once more after a round with no failure (even one with
// no calls). A round stopped only by the per-minute cap changes nothing. An
// open alert survives a restart. A message read again for 6 hours of rounds
// that answer other calls is skipped and named.
func TestPromiseJudgeAlerts(t *testing.T) {
	d, _ := accountBotDaemon(t)
	ctx := context.Background()
	cfg := PromiseFind{Account: "lark:ou_bot", AlertTarget: "ops", AlertOwner: "owner-thread"}
	h := &d.promiseHealth
	t0 := time.Date(2026, 12, 29, 1, 0, 0, 0, time.UTC)
	var texts []string
	wakes := func() []string {
		page, err := d.store.Wakes(ctx, "ops", 0, 50)
		if err != nil {
			t.Fatal(err)
		}
		var out []string
		texts = nil
		for _, w := range page.Wakes {
			var e map[string]any
			json.Unmarshal(w.Event, &e)
			if e["kind"] != AlertWakeKind || e["owner"] != "owner-thread" || !strings.Contains(e["text"].(string), "since") && !strings.Contains(e["text"].(string), "from") {
				t.Errorf("alert: %v", e)
			}
			out = append(out, w.ID)
			texts = append(texts, e["text"].(string))
		}
		return out
	}
	round := func(at time.Duration, errs ...error) {
		for _, err := range errs {
			h.judged(err, t0.Add(at))
		}
		h.roundDone(ctx, d, cfg, t0.Add(at))
	}
	want := func(n int, why string) {
		t.Helper()
		if got := wakes(); len(got) != n {
			t.Fatalf("%s: %d alerts %v, want %d", why, len(got), got, n)
		}
	}
	down := errors.New("jev: HTTP 503")
	rejected := fmt.Errorf("%w: HTTP 422", watch.ErrRejected)
	minuteCap := fmt.Errorf("%w: %w: 30 calls", watch.ErrBudget, watch.ErrMinuteCap)
	// Refused with nothing answered yet (a wrong model, right after a
	// restart): kept, and alerted at once.
	if h.mayPass(t0) {
		t.Fatal("a refusal passes with nothing answered")
	}
	round(0, rejected)
	if want(1, "refusals with nothing answered"); !strings.Contains(texts[0], "every request is refused") || !h.waiting(t0.Add(time.Minute)) {
		t.Fatalf("refusals: %q", texts[0])
	}
	round(3*time.Minute, nil, rejected) // answered: that refusal is the request's own fault
	if want(2, "an answer"); !h.mayPass(t0.Add(4*time.Minute)) || h.mayPass(t0.Add(9*time.Minute)) {
		t.Fatal("a refusal passes only within 5 minutes of an answer")
	}
	round(time.Hour, down)
	if !h.waiting(t0.Add(time.Hour+time.Minute)) || h.waiting(t0.Add(time.Hour+2*time.Minute)) {
		t.Fatal("the pause is two minutes")
	}
	want(2, "before 15 minutes")
	round(time.Hour+16*time.Minute, down)
	round(5*time.Hour, down)
	want(3, "within 6 hours")
	round(6 * time.Hour) // a round with no calls clears it
	if w := wakes(); !strings.HasSuffix(w[3], "-ok") || h.waiting(t0.Add(6*time.Hour)) {
		t.Fatalf("recovery: %v", w)
	}
	// The minute's cap only delays: no pause, no alert clock.
	for at := 6*time.Hour + time.Minute; at <= 6*time.Hour+20*time.Minute; at += time.Minute {
		round(at, nil, minuteCap)
		if h.waiting(t0.Add(at)) || !h.since.IsZero() {
			t.Fatalf("the minute's cap paused the finder at %s", at)
		}
	}
	want(4, "a backlog under the minute's cap")
	round(11*time.Hour, down) // hours after the last failure: not 15 minutes of failing
	want(4, "a failure long after a passed round")
	// A round that fails while other calls are answered still fails.
	for at := 11*time.Hour + 2*time.Minute; at <= 11*time.Hour+20*time.Minute; at += 2 * time.Minute {
		round(at, nil, down)
	}
	want(5, "failing rounds with answered calls")
	round(12 * time.Hour)
	round(13*time.Hour, fmt.Errorf("%w: 500 calls today", watch.ErrBudget))
	want(7, "a daily cap alerts at once")
	round(13*time.Hour + time.Minute)
	want(8, "recovered")
	// A message read again for 6 hours of rounds that answer other calls is
	// skipped and named; a round with nothing answered starts its clock again.
	s := 20 * time.Hour
	h.notRead("lark:om_a", t0.Add(s))
	round(s, nil, down)
	round(s+3*time.Hour, down) // an outage: nothing answered
	if h.notRead("lark:om_a", t0.Add(s+7*time.Hour)) {
		t.Fatal("skipped though a round in its 6 hours answered nothing")
	}
	round(s+7*time.Hour, nil, down)
	if h.notRead("lark:om_a", t0.Add(s+8*time.Hour)) || !h.notRead("lark:om_a", t0.Add(s+9*time.Hour+time.Minute)) {
		t.Fatal("not skipped after 6 hours of answering rounds")
	}
	round(s+9*time.Hour+time.Minute, down)
	round(s + 10*time.Hour)
	if w := wakes(); !strings.Contains(texts[len(w)-1], "lark:om_a") {
		t.Fatalf("the skipped message is not named: %q", texts[len(w)-1])
	}
	// An alert not cleared before a restart is cleared after it.
	round(40*time.Hour, fmt.Errorf("%w: 500 calls today", watch.ErrBudget))
	n := len(wakes())
	d.promiseHealth = promiseHealth{}
	round(41 * time.Hour)
	if w := wakes(); len(w) != n+1 || !strings.HasSuffix(w[n], "-ok") {
		t.Fatalf("no recovery after a restart: %v", w)
	}
}
