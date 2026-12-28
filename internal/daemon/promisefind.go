package daemon

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

// Promises found by themselves (docs/CONVERSATIONS.md, "Promises"). Every
// text the bot account sends is read once. What is exact is code: who sent it,
// whether it is a card or one of the request queue's own posts, whether it was
// recorded already, the owner, the calendar and the thresholds. What needs
// reading, in any language, is the decision model's (the watch broker's Jev,
// under the configured subscriber's budget): whether the message promises
// something and in which sentences, when it is due, and later whether a
// message delivered, moved or dropped it. The model only chooses among typed
// answers; it never writes the record. One message is one promise at most.
// A message the model could not be asked about stays where it is and is read
// again from its first question after a pause (promisehealth.go). One the
// model refuses on its own is passed, or, if it may promise, recorded whole.

// PromiseFind configures it. Account empty: off.
type PromiseFind struct {
	// Account is the bot account whose sends are read (lark:<bot open_id>).
	Account string
	// Subscriber is whose decision-model budget the judge spends.
	Subscriber string
	// Zone is where "tomorrow" and "6:30pm" are meant.
	Zone *time.Location
	// AlertTarget is woken (kind switchboard.alert) when the judge keeps
	// failing or a budget stops it, for AlertOwner; empty: no alerts.
	AlertTarget, AlertOwner string
}

const (
	promiseFindEvery = 30 * time.Second
	// promiseSettle is how long a sent message waits before it is read, so the
	// session's own record of it (its post) is there first.
	promiseSettle = time.Minute
	// Thresholds, chosen on a labelled set of the bot's past messages (see the
	// pull request that set them). Below promiseMaybe a message is not a
	// promise. Otherwise its sentences decide: it is one if a sentence promises
	// without waiting for the addressee (P × (1 − Waits) at sentenceYes). A due
	// time whose day is less sure than dueSure is assumed. A later message ends or moves a promise at settledYes:
	// a wrong settle hides a promise, so settling is strict, and the timer still
	// fires for anything left open.
	promiseMaybe = 0.4
	sentenceYes  = 0.5
	dueSure      = 0.5
	settledYes   = 0.8
	// maxSentences is how many sentences are asked about, the message's last
	// (where promises are made), in one call of two questions each.
	maxSentences = 20
)

var promiseCriteria = &watch.Criteria{
	True: "It commits the sender to a later action or update, in any language or register: we'll post the numbers tomorrow, " +
		"I'll check and tell you, let me take a look, gimme a few mins, will share by 6:30pm, we'll confirm here once the change is in, " +
		"I'm checking with <person> and will reply, I'll remind you at 5pm, nanti saya kabari besok, 我明天发给你.",
	False: "No commitment to come back later: a status report, an answer, a question, a request to someone else, an alert, a summary, " +
		"an offer that waits for the other person to ask or approve (tell me if you want..., reply go and I'll run it), " +
		"a draft written for someone else to send, a policy or a plan without a promise to report back, or an automatic acknowledgement.",
}

const (
	promiseQuestion  = "Does this message, sent by the bot account, promise or commit the sender (or their team, 'we') to do or deliver something specific later?"
	sentenceQuestion = "This sentence is from the message in `event.text`, sent by the bot account. Read in that context, does the sentence itself " +
		"promise or commit the sender (or their team, 'we') to do or deliver something specific later? The sentence: "
)

// The due-time questions: the model picks a day and a time of day, and code
// does the calendar. The promise is `event.subject`, the message `event.text`.
var dueQuestions = map[string]watch.Question{
	"day": {Instructions: "By when does the sender promise the thing in `event.subject`, as stated in `event.text`? Pick the day.",
		Options: map[string]string{
			"none":     "No day, date or deadline is stated for it",
			"minutes":  "Within minutes: in 20 minutes, a few mins, for the next half hour, right after this",
			"hours":    "Within a few hours, no time given: shortly, soon, in a bit, in a couple of hours, later on",
			"today":    "Later today: this afternoon, this evening, tonight, by end of day",
			"tomorrow": "Tomorrow", "day_after": "The day after tomorrow",
			"monday": "On or by Monday", "tuesday": "On or by Tuesday", "wednesday": "On or by Wednesday", "thursday": "On or by Thursday",
			"friday": "On or by Friday", "saturday": "On or by Saturday", "sunday": "On or by Sunday",
			"this_week": "By the end of this week, no day given",
			"next_week": "Next week, no day given",
			"weeks":     "In two or more weeks, no day given: in two weeks, in a couple of weeks, within a month",
			"end_month": "By the end of this month",
			"date":      "A calendar date, such as 31 Dec or 2 January",
			"event":     "Only when some other event happens, with no day, date or time of day: in the next release, once it is live, when they reply",
		}},
	"time": {Instructions: "At what time of day does the sender promise the thing in `event.subject`, as stated in `event.text`?",
		Options: map[string]string{
			"none":      "No time of day is stated",
			"morning":   "In the morning, no exact time",
			"noon":      "Around noon or lunchtime",
			"afternoon": "In the afternoon, no exact time",
			"evening":   "In the evening or by end of day, no exact time",
			"night":     "Tonight or late at night, no exact time",
			"clock":     "An exact clock time, such as 5pm, 18:30 or 9am",
		}},
	"hour":   {Instructions: "If an exact clock time is stated for the thing in `event.subject`, which hour is it, on a 24-hour clock?", Options: numbered(0, 23, "%02d:00")},
	"minute": {Instructions: "If an exact clock time is stated for the thing in `event.subject`, which minute past the hour is it?", Options: numbered(0, 55, ":%02d", 5)},
	"weeks": {Instructions: "If the thing in `event.subject` is promised in some weeks from now, in how many?",
		Options: map[string]string{"2": "about two weeks", "3": "about three weeks", "4": "about a month"}},
	"within": {Instructions: "If the thing in `event.subject` is promised within minutes or hours from now, within how long?",
		Options: map[string]string{"5": "about 5 minutes", "10": "about 10 minutes", "15": "about 15 minutes", "20": "about 20 minutes",
			"30": "about half an hour", "45": "about 45 minutes", "60": "about an hour", "120": "about 2 hours", "180": "about 3 hours",
			"240": "about 4 hours", "360": "about 6 hours"}},
	"dom": {Instructions: "If a calendar date is stated for the thing in `event.subject`, which day of the month is it?", Options: numbered(1, 31, "day %d")},
	"month": {Instructions: "If a calendar date is stated for the thing in `event.subject`, which month is it?", Options: map[string]string{
		"1": "January", "2": "February", "3": "March", "4": "April", "5": "May", "6": "June", "7": "July", "8": "August",
		"9": "September", "10": "October", "11": "November", "12": "December"}},
}

// numbered is a Choice's options from..to (every step), keyed by number.
func numbered(from, to int, format string, step ...int) map[string]string {
	by := 1
	if len(step) > 0 {
		by = step[0]
	}
	out := map[string]string{}
	for n := from; n <= to; n += by {
		out[strconv.Itoa(n)] = fmt.Sprintf(format, n)
	}
	return out
}

var settledQuestion = watch.Question{
	Instructions: "The text has two parts: PROMISED (what the sender owed) and LATER MESSAGE, from the same side. What does the later message do to the promise?",
	Options: map[string]string{
		"delivered": "It is about the same subject and contains the promised thing itself: the promised numbers, answer, link or confirmation.",
		"moved":     "It says the promised thing will now come at a different time: postponed, rescheduled, moved to another day.",
		"dropped":   "It says the promised thing is no longer needed, is cancelled, or will not be done.",
		"none":      "None of these: a different subject, system or person, only related, partial, a plan or status, or it repeats the promise as it was.",
	},
}

// waitsQuestion and waitsCriteria tell an offer from a promise: a sentence
// that commits only once the person addressed acts first is not one.
const waitsQuestion = "This sentence is from the message in `event.text`, sent by the bot account. Does what it offers happen only after " +
	"the person it is addressed to approves, chooses, replies or acts first? The sentence: "

var waitsCriteria = &watch.Criteria{
	True: "It waits for the addressee: reply go and I'll run it, send me the link and I'll look, if you want I'll draft it, " +
		"I'll do that once your merge request is in, a default that stands unless the addressee replies (if nobody objects, " +
		"the call stays on Thursday), or it is text written for the addressee to send themselves.",
	False: "It goes ahead without the addressee: the sender will do it anyway, after their own work, at a time, or when something else happens.",
}

// promiseAsker asks the judge; tests replace it.
type promiseAsker func(ctx context.Context, sub, model string, r watch.Recipe, view map[string]any, qs map[string]watch.Question) (map[string]watch.Answer, float64, error)

func (d *Daemon) asker() promiseAsker {
	if d.promiseJudge != nil {
		return d.promiseJudge
	}
	return d.watch.Broker().Ask
}

func (d *Daemon) ask(ctx context.Context, cfg PromiseFind, view map[string]any, qs map[string]watch.Question) (map[string]watch.Answer, error) {
	a, _, err := d.asker()(ctx, cfg.Subscriber, "", watch.Recipe{}, view, qs)
	d.promiseHealth.judged(err, time.Now())
	return a, err
}

const promiseCursorKey = "promise_find_cursor:"

func (d *Daemon) runPromiseFind(ctx context.Context) {
	cfg := d.promiseFind
	if cfg.Account == "" || (d.promiseJudge == nil && (d.watch == nil || !d.watch.Broker().Ready())) {
		return
	}
	if cfg.Zone == nil {
		cfg.Zone = time.UTC
	}
	// The cursor is kept, so what came in while the daemon was down is read
	// after a restart; the first start reads from now, and keeps that.
	cursor, err := d.promiseCursor(ctx, cfg.Account)
	if err != nil {
		d.log.Warn("promises: off", "err", err)
		return
	}
	t := time.NewTicker(promiseFindEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if d.promiseHealth.waiting(time.Now()) {
			continue // the judge failed: wait before asking again
		}
		next, err := d.findPromises(ctx, cfg, cursor, time.Now())
		if err != nil && ctx.Err() == nil {
			d.log.Warn("promises: finding failed", "err", err)
		}
		if next != cursor {
			if err := d.store.SetMeta(ctx, promiseCursorKey+cfg.Account, strconv.FormatInt(next, 10)); err != nil {
				d.log.Warn("promises: cursor not kept", "err", err)
			}
			cursor = next
		}
		if err := d.settlePromises(ctx, cfg, time.Now()); err != nil && ctx.Err() == nil {
			d.log.Warn("promises: settling failed", "err", err)
		}
		if ctx.Err() == nil {
			d.promiseHealth.roundDone(ctx, d, cfg, time.Now())
		}
	}
}

func (d *Daemon) promiseCursor(ctx context.Context, account string) (int64, error) {
	v, err := d.store.GetMeta(ctx, promiseCursorKey+account)
	if err != nil {
		return 0, err
	}
	if v != "" {
		return strconv.ParseInt(v, 10, 64)
	}
	seq, err := d.store.MessageSeq(ctx)
	if err != nil {
		return 0, err
	}
	return seq, d.store.SetMeta(ctx, promiseCursorKey+account, strconv.FormatInt(seq, 10))
}

// findPromises reads each text the account sent that reached the archive
// after cursor, once it is promiseSettle old; it answers how far it got. It
// stops at the first message it could not read (the judge was down or over
// its budget), so that message is read again next round.
func (d *Daemon) findPromises(ctx context.Context, cfg PromiseFind, cursor int64, now time.Time) (int64, error) {
	senders, err := d.botSenderIDs(ctx, cfg.Account)
	if err != nil {
		return cursor, err
	}
	sent, seqs, err := d.store.SentBy(ctx, senders, cursor, 50)
	if err != nil {
		return cursor, err
	}
	for i, m := range sent {
		if m.TS.After(now.Add(-promiseSettle)) {
			break // its session's post may not be recorded yet
		}
		done, err := d.findPromise(ctx, cfg, m)
		if err != nil || !done {
			return cursor, err
		}
		cursor = seqs[i]
	}
	return cursor, nil
}

// skipPromise is what is known without reading: nothing to read, a card (the
// bot's status and approval cards), one of the request queue's own posts, or a
// message read already.
func (d *Daemon) skipPromise(ctx context.Context, m event.Message) (bool, error) {
	if strings.TrimSpace(m.Text) == "" || m.Kind == event.KindCard {
		return true, nil
	}
	if queue, err := d.store.IsBotRequestPost(ctx, m.ID); err != nil || queue {
		return queue, err
	}
	return d.store.HasPromise(ctx, m.ID)
}

// findPromise answers whether m was dealt with (a judge that could not answer
// leaves it for the next round).
func (d *Daemon) findPromise(ctx context.Context, cfg PromiseFind, m event.Message) (bool, error) {
	if skip, err := d.skipPromise(ctx, m); err != nil || skip {
		return err == nil, err
	}
	found, err := d.readPromise(ctx, cfg, m)
	if err != nil {
		d.log.Info("promises: not read, will try again", "message", m.ID, "err", err)
		return false, nil
	}
	if found == nil {
		return true, nil
	}
	owner := store.Promise{Account: cfg.Account, ChatID: m.ChatID, RootID: firstOf(m.ReplyTo, m.ID), MessageID: m.ID}
	if post, ok, err := d.store.PostOf(ctx, m.ID); err != nil {
		return false, err
	} else if ok {
		owner.Target, owner.Session = post.Target, post.Session
	} else if d.promiseFallback != "" {
		owner.Target, owner.Session = d.promiseFallback, "runtime:"+cfg.Account
	} else {
		return true, nil
	}
	owner.What, owner.DueAssumed = found.What, found.Assumed
	got, err := d.store.AddPromise(ctx, owner, found.Due, time.Now())
	if err != nil {
		return false, err
	}
	d.log.Info("promise: found", "promise", got.ID, "message", m.ID, "session", got.Session, "due", got.Due, "assumed", found.Assumed)
	return true, nil
}

// foundPromise is the promise read from a message.
type foundPromise struct {
	What    string
	Due     time.Time
	Assumed bool
}

// sentenceScore is the judge on one sentence: does it promise (P), and does
// that wait for the addressee (Waits).
type sentenceScore struct{ P, Waits float64 }

func (s sentenceScore) score() float64 { return s.P * (1 - s.Waits) }

// readPromise asks the judge what m promises: whether it may promise anything,
// then which of its sentences do, and when that is due.
// nil: no promise, or a message the judge refuses on its own (passed, with a
// notice). An error means read it again later.
func (d *Daemon) readPromise(ctx context.Context, cfg PromiseFind, m event.Message) (*foundPromise, error) {
	text := clipText(strings.TrimSpace(m.Text), 4000)
	view := map[string]any{"source": m.Platform, "kind": "message", "text": text, "chat_type": m.ChatType}
	a, err := d.ask(ctx, cfg, view, map[string]watch.Question{"promise": {Instructions: promiseQuestion, Criteria: promiseCriteria}})
	if errors.Is(err, watch.ErrRejected) && d.refusedAlone(ctx, cfg) {
		d.promiseNotice(ctx, cfg, m.ID, m.ID, "passed a message", "the judge refuses it ("+err.Error()+")")
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if a["promise"].P < promiseMaybe {
		return nil, nil
	}
	sentences := splitSentences(text)
	sentences = sentences[max(0, len(sentences)-maxSentences):]
	scores, err := d.sentenceScores(ctx, cfg, view, sentences)
	if err != nil {
		// It may promise, and the judge will not read it further (it refuses
		// the sentences, or fails on them sentenceTries times): a promise not
		// fully read is still one, recorded whole at the default.
		why := ""
		switch {
		case errors.Is(err, watch.ErrRejected) && d.refusedAlone(ctx, cfg):
			why = "the judge refuses its sentences (" + err.Error() + ")"
		case !errors.Is(err, watch.ErrRejected) && !errors.Is(err, watch.ErrBudget) && d.promiseHealth.tried(m.ID) >= sentenceTries:
			why = fmt.Sprintf("the judge failed on its sentences %d times (%v)", sentenceTries, err)
		default:
			return nil, err
		}
		d.promiseNotice(ctx, cfg, m.ID, m.ID, "recorded a message whole, due at the default", why)
		return &foundPromise{What: clipText(strings.Join(sentences[max(0, len(sentences)-3):], " "), 300),
			Due: endOfNextWorkingDay(m.TS.In(cfg.Zone)), Assumed: true}, nil
	}
	what := promiseWhat(sentences, scores)
	if what == "" {
		return nil, nil
	}
	due, assumed, err := d.readDue(ctx, cfg, text, what, m.TS)
	if err != nil {
		return nil, err
	}
	return &foundPromise{What: what, Due: due, Assumed: assumed}, nil
}

// promiseWhat is what a message promises, in its own sentences: those that
// promise without waiting for the addressee. "": none.
func promiseWhat(sentences []string, scores []sentenceScore) string {
	var picked []string
	for i, s := range scores {
		if s.score() >= sentenceYes {
			picked = append(picked, sentences[i])
		}
	}
	return clipText(strings.Join(picked, " "), 300)
}

// sentenceScores asks, in one call, whether each sentence promises something
// and whether that waits for the addressee.
func (d *Daemon) sentenceScores(ctx context.Context, cfg PromiseFind, view map[string]any, sentences []string) ([]sentenceScore, error) {
	qs := map[string]watch.Question{}
	for i, s := range sentences {
		quoted := strconv.Quote(s)
		qs["p"+strconv.Itoa(i)] = watch.Question{Instructions: sentenceQuestion + quoted, Criteria: promiseCriteria}
		qs["w"+strconv.Itoa(i)] = watch.Question{Instructions: waitsQuestion + quoted, Criteria: waitsCriteria}
	}
	a, err := d.ask(ctx, cfg, view, qs)
	if err != nil {
		return nil, err
	}
	scores := make([]sentenceScore, len(sentences))
	for i := range sentences {
		scores[i] = sentenceScore{P: a["p"+strconv.Itoa(i)].P, Waits: a["w"+strconv.Itoa(i)].P}
	}
	return scores, nil
}

// splitSentences cuts text at sentence ends (in any script) and line breaks;
// pieces without a letter are dropped.
func splitSentences(text string) []string {
	var out []string
	var cur strings.Builder
	flush := func() {
		s := strings.Join(strings.Fields(cur.String()), " ")
		cur.Reset()
		if strings.IndexFunc(s, unicode.IsLetter) >= 0 {
			out = append(out, s)
		}
	}
	rs := []rune(text)
	for i, r := range rs {
		cur.WriteRune(r)
		end := r == '\n' || strings.ContainsRune("。！？", r)
		if strings.ContainsRune(".!?", r) && (i+1 == len(rs) || unicode.IsSpace(rs[i+1])) {
			end = true
		}
		if end {
			flush()
		}
	}
	flush()
	if len(out) == 0 {
		out = []string{strings.Join(strings.Fields(text), " ")}
	}
	return out
}

// readDue asks when the promise in sentence is due, and works out the time in
// cfg.Zone. With nothing stated, or answers that are not sure, it is the end of
// the next working day, assumed.
func (d *Daemon) readDue(ctx context.Context, cfg PromiseFind, text, sentence string, sent time.Time) (time.Time, bool, error) {
	a, err := d.ask(ctx, cfg, map[string]any{"source": "message", "kind": "message", "text": text, "subject": sentence}, dueQuestions)
	if errors.Is(err, watch.ErrRejected) && d.refusedAlone(ctx, cfg) {
		a, err = nil, nil // refused alone: as if nothing were stated
	}
	if err != nil {
		return time.Time{}, false, err
	}
	due, ok := dueFrom(a, sent.In(cfg.Zone))
	if !ok {
		return endOfNextWorkingDay(sent.In(cfg.Zone)), true, nil
	}
	return due, false, nil
}

// endOfDay is when a day ends for a promise: 6pm. soon is "shortly" or "in a
// bit" with no time given, and minutes "a few minutes" with no number.
const (
	endOfDay = 18
	soon     = 3 * time.Hour
	minutes  = 30 * time.Minute
)

var dayTimes = map[string]int{"morning": 9, "noon": 12, "afternoon": 15, "evening": endOfDay, "night": 21}

// dueFrom is the calendar arithmetic on the judge's choices, from now; ok is
// false when nothing usable was stated.
func dueFrom(a map[string]watch.Answer, now time.Time) (time.Time, bool) {
	sure := func(id string) (string, bool) { return a[id].Choice, a[id].Confidence >= dueSure }
	day, ok := sure("day")
	if !ok {
		return time.Time{}, false
	}
	switch day {
	case "minutes", "hours":
		n, ok := sure("within")
		mins, err := strconv.Atoi(n)
		switch {
		case ok && err == nil:
			return now.Add(time.Duration(mins) * time.Minute), true
		case day == "hours":
			return now.Add(soon), true // "shortly": a few hours
		}
		return now.Add(minutes), true // "in a few minutes"
	}
	// A sure day with an unsure time of day ends at endOfDay, as a day with
	// no time does.
	hour, minute := endOfDay, 0
	tod, ok := sure("time")
	if !ok {
		tod = "none"
	}
	if tod == "clock" {
		h, okh := sure("hour")
		mi, okm := sure("minute")
		hh, err1 := strconv.Atoi(h)
		mm, err2 := strconv.Atoi(mi)
		switch {
		case !okh || err1 != nil:
			tod = "none"
		case !okm || err2 != nil:
			hour = hh
		default:
			hour, minute = hh, mm
		}
	} else if dayTimes[tod] > 0 {
		hour = dayTimes[tod]
	}
	at := func(t time.Time) time.Time {
		return time.Date(t.Year(), t.Month(), t.Day(), hour, minute, 0, 0, now.Location())
	}
	var due time.Time
	switch day {
	case "event":
		return time.Time{}, false // "in the next release": no time of its own
	case "none":
		if tod == "none" {
			return time.Time{}, false
		}
		if due = at(now); !due.After(now) {
			due = due.AddDate(0, 0, 1) // "at 5pm" said after 5pm
		}
		return due, true
	case "today":
		due = at(now)
	case "tomorrow":
		due = at(now.AddDate(0, 0, 1))
	case "day_after":
		due = at(now.AddDate(0, 0, 2))
	case "this_week":
		ahead := (int(time.Friday) - int(now.Weekday()) + 7) % 7
		due = at(now.AddDate(0, 0, ahead))
	case "next_week":
		ahead := (int(time.Monday) - int(now.Weekday()) + 7) % 7
		if ahead == 0 {
			ahead = 7
		}
		due = at(now.AddDate(0, 0, ahead))
	case "weeks":
		n, ok := sure("weeks")
		weeks, err := strconv.Atoi(n)
		if !ok || err != nil {
			return time.Time{}, false
		}
		due = at(now.AddDate(0, 0, 7*weeks))
	case "end_month":
		due = at(time.Date(now.Year(), now.Month()+1, 0, 0, 0, 0, 0, now.Location()))
	case "date":
		dn, okd := sure("dom")
		mn, okm := sure("month")
		dom, err1 := strconv.Atoi(dn)
		month, err2 := strconv.Atoi(mn)
		if !okd || !okm || err1 != nil || err2 != nil {
			return time.Time{}, false
		}
		due = at(time.Date(now.Year(), time.Month(month), dom, 0, 0, 0, 0, now.Location()))
		if due.Day() != dom {
			return time.Time{}, false // no such date
		}
		if due.Before(now.AddDate(0, 0, -1)) {
			due = due.AddDate(1, 0, 0)
		}
	default:
		want, ok := weekdays[day]
		if !ok {
			return time.Time{}, false
		}
		ahead := (int(want) - int(now.Weekday()) + 7) % 7
		if ahead == 0 {
			ahead = 7
		}
		due = at(now.AddDate(0, 0, ahead))
	}
	if !due.After(now) {
		due = now.Add(time.Hour) // later today, said after its time
	}
	return due, true
}

var weekdays = map[string]time.Weekday{"sunday": 0, "monday": 1, "tuesday": 2, "wednesday": 3, "thursday": 4, "friday": 5, "saturday": 6}

// endOfNextWorkingDay is the default due time: endOfDay on the next weekday.
func endOfNextWorkingDay(now time.Time) time.Time {
	day := now.AddDate(0, 0, 1)
	for day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
		day = day.AddDate(0, 0, 1)
	}
	return time.Date(day.Year(), day.Month(), day.Day(), endOfDay, 0, 0, 0, now.Location())
}

// settlePromises reads each open promise's chat since it was last read, and
// ends or moves the promise when the judge is sure a message delivered, moved
// or dropped it.
func (d *Daemon) settlePromises(ctx context.Context, cfg PromiseFind, now time.Time) error {
	open, err := d.store.Promises(ctx, cfg.Account, false)
	if err != nil || len(open) == 0 {
		return err
	}
	// Only the promising side delivers: the bot, or the account's owner.
	// Another person's post on the same subject is their own news.
	bots, err := d.botSenderIDs(ctx, cfg.Account)
	if err != nil {
		return err
	}
	ours := func(m event.Message) bool { return m.Sender.IsSelf || slices.Contains(bots, m.Sender.PlatformUserID) }
	for _, p := range open {
		from, err := d.store.PromiseCheckedSeq(ctx, p.ID)
		if err != nil {
			return err
		}
		if from == 0 {
			if from, err = d.store.MessageSeqOf(ctx, p.MessageID); err != nil {
				return err
			}
		}
		made, _, err := d.store.MessageByID(ctx, p.MessageID)
		if err != nil {
			return err
		}
		later, seqs, err := d.store.ChatSince(ctx, p.ChatID, from, 20)
		if err != nil {
			return err
		}
		checked, closed := from, false
		for i, m := range later {
			if m.ID == p.MessageID || (made.ThreadID != "" && m.ThreadID != made.ThreadID) || strings.TrimSpace(m.Text) == "" || !ours(m) {
				checked = seqs[i]
				continue
			}
			closed, err = d.settlePromise(ctx, cfg, p, m, now)
			if errors.Is(err, watch.ErrRejected) && d.refusedAlone(ctx, cfg) {
				d.promiseNotice(ctx, cfg, fmt.Sprintf("%d-%s", p.ID, m.ID), m.ID,
					fmt.Sprintf("passed a later message for promise %d", p.ID), "the judge refuses the pair ("+err.Error()+")")
				closed, err = false, nil
			}
			if err != nil {
				if checked != from {
					_ = d.store.PromiseChecked(ctx, p.ID, checked)
				}
				return err // the judge failed: the round stops, and this message is read again
			}
			checked = seqs[i]
			if closed {
				break
			}
		}
		if !closed && checked != from {
			if err := d.store.PromiseChecked(ctx, p.ID, checked); err != nil {
				return err
			}
		}
	}
	return nil
}

// settlePromise asks what m does to p and acts on a sure answer; closed is
// true when p ended (done or dropped). A moved promise stays open, due anew.
func (d *Daemon) settlePromise(ctx context.Context, cfg PromiseFind, p store.Promise, m event.Message, now time.Time) (bool, error) {
	text := clipText("PROMISED: "+p.What+"\n\nLATER MESSAGE:\n"+m.Text, 4000)
	a, err := d.ask(ctx, cfg, map[string]any{"source": m.Platform, "kind": "message", "subject": p.What, "text": text,
		"actor": map[string]any{"name": m.Sender.DisplayName, "id": m.Sender.PlatformUserID}}, map[string]watch.Question{"settled": settledQuestion})
	if err != nil {
		return false, err
	}
	what, sure := a["settled"].Choice, a["settled"].Probs[a["settled"].Choice]
	if sure < settledYes || what == "none" {
		return false, nil
	}
	reason := fmt.Sprintf("%s by %s (judge %.2f)", what, m.ID, sure)
	switch what {
	case "delivered":
		err = d.store.EndPromise(ctx, p.ID, store.PromiseDone, reason, now)
	case "dropped":
		err = d.store.EndPromise(ctx, p.ID, store.PromiseDropped, reason, now)
	case "moved":
		due, assumed, derr := d.readDue(ctx, cfg, m.Text, p.What, m.TS)
		if derr != nil {
			return false, derr
		}
		if assumed {
			return false, nil // moved, but to no time it said: leave it as it was
		}
		err = d.store.MovePromise(ctx, p.ID, due, store.PromiseGrace, reason, now)
	}
	if err != nil {
		return false, err
	}
	d.log.Info("promise: "+what, "promise", p.ID, "by", m.ID, "p", sure)
	return what != "moved", nil
}

func firstOf(v ...string) string {
	for _, s := range v {
		if s != "" {
			return s
		}
	}
	return ""
}

// clipText keeps at most n bytes of s, without cutting a character.
func clipText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
