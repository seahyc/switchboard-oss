package daemon

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/connectors"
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
// A message stays unread until every question it needs has an answer: any
// failure leaves it where it is, to be read again after promiseRetry, and the
// alert target is woken when the oldest unread message is over promiseStale
// old.

// PromiseFind configures it. Account empty: off.
type PromiseFind struct {
	// Account is the bot account whose sends are read (lark:<bot open_id>).
	Account string
	// Subscriber is whose decision-model budget the judge spends.
	Subscriber string
	// Zone is where "tomorrow" and "6:30pm" are meant.
	Zone *time.Location
	// AlertTarget is woken (kind switchboard.alert), for AlertOwner, when the
	// oldest unread message is over promiseStale old; empty: no alerts.
	AlertTarget, AlertOwner string
}

const (
	promiseFindEvery = 30 * time.Second
	// promiseSettle is how long a sent message waits before it is read, so the
	// session's own record of it (its post) is there first.
	promiseSettle = time.Minute
	// promiseThreadEvery is how often an open promise's thread is read from
	// the platform: live events miss the bot's own replies in a thread.
	promiseThreadEvery = 5 * time.Minute
	// promiseThreadFor is how long after its due time a promise's thread is
	// still read.
	promiseThreadFor = 3 * 24 * time.Hour
	// promiseFindMaxAge: an older message reaching the archive (a thread read
	// from the platform, a backfill) is not read for promises; one found that
	// late would only wake its owner about the past.
	promiseFindMaxAge = 24 * time.Hour
	// promiseRetry is how long the finder waits after any failure.
	promiseRetry = 2 * time.Minute
	// promiseStale is how old the oldest unread message may get before the
	// alert target is woken, again every promiseAlertEvery while it lasts.
	promiseStale      = time.Hour
	promiseAlertEvery = 6 * time.Hour
	// AlertWakeKind marks the wake that says the promise finder is stuck.
	AlertWakeKind   = "switchboard.alert"
	promiseAlertKey = "promise_alert:"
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

// sameQuestion and sameCriteria: whether the later message is about the very
// item the promise is about, not another one in the same thread.
const sameQuestion = "The text has PROMISE MESSAGE (the whole message the promise was made in), PROMISED (the promise itself) and " +
	"LATER MESSAGE. Is the later message about the same specific thing the promise is about: the same merge request, release, job, " +
	"batch, alert, check or question?"

var sameCriteria = &watch.Criteria{
	True: "The same thing: it names or links the same merge request, service, job, batch or question, or plainly continues that one item.",
	False: "Another thing, even in the same thread or topic: a different merge request, release or service, another batch or job, " +
		"a general all-clear for other changes, or it is unclear which item it is about.",
}

// mergeRequestRef finds merge request numbers: a link (…/merge_requests/306)
// or a short reference (!306).
var mergeRequestRef = regexp.MustCompile(`merge_requests/(\d+)|(?:^|[\s(,])!(\d+)\b`)

// mergeRequests are the merge request numbers text names.
func mergeRequests(text string) []string {
	var out []string
	for _, m := range mergeRequestRef.FindAllStringSubmatch(text, -1) {
		out = append(out, m[1]+m[2])
	}
	return out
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

func (d *Daemon) ask(ctx context.Context, cfg PromiseFind, view map[string]any, qs map[string]watch.Question) (map[string]watch.Answer, error) {
	judge := d.promiseJudge
	if judge == nil {
		judge = d.watch.Broker().Ask
	}
	a, _, err := judge(ctx, cfg.Subscriber, "", watch.Recipe{}, view, qs)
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
	var retryAt time.Time
	started := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			if now.Before(retryAt) {
				continue
			}
			if cursor, err = d.promiseCursor(ctx, cfg.Account); err != nil { // a skip by hand moves it
				d.log.Warn("promises: cursor not read", "err", err)
				continue
			}
			next, unread, findErr := d.findPromises(ctx, cfg, cursor, now)
			if next != cursor {
				if err := d.store.SetMeta(ctx, promiseCursorKey+cfg.Account, strconv.FormatInt(next, 10)); err != nil {
					d.log.Warn("promises: cursor not kept", "err", err)
				}
			}
			// A message that holds finding does not hold settling.
			err := d.settlePromises(ctx, cfg, now)
			if findErr != nil {
				err = findErr
			}
			if err != nil && ctx.Err() == nil {
				d.log.Warn("promises: will try again", "in", promiseRetry, "err", err)
				retryAt = now.Add(promiseRetry)
			}
			d.promiseAlert(ctx, cfg, unread, findErr, started, now)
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
// stops at the first message it could not read, for any reason, and answers
// that message too: it stays unread, to be read again.
func (d *Daemon) findPromises(ctx context.Context, cfg PromiseFind, cursor int64, now time.Time) (int64, *event.Message, error) {
	senders, err := d.botSenderIDs(ctx, cfg.Account)
	if err != nil {
		return cursor, nil, err
	}
	sent, seqs, err := d.store.SentBy(ctx, senders, cursor, 50)
	if err != nil {
		return cursor, nil, err
	}
	for i, m := range sent {
		if m.TS.After(now.Add(-promiseSettle)) {
			break // its session's post may not be recorded yet
		}
		if err := d.findPromise(ctx, cfg, m); err != nil {
			return cursor, &m, fmt.Errorf("message %s: %w", m.ID, err)
		}
		cursor = seqs[i]
	}
	return cursor, nil, nil
}

// findPromise reads m and records what it promises; an error leaves it
// unread. Not asked: nothing to read, a card (the bot's status and approval
// cards), one of the request queue's own posts, a message read already, or one
// with no owner (no session's post and no fallback).
func (d *Daemon) findPromise(ctx context.Context, cfg PromiseFind, m event.Message) error {
	if strings.TrimSpace(m.Text) == "" || m.Kind == event.KindCard || time.Since(m.TS) > promiseFindMaxAge {
		return nil
	}
	if skip, err := d.store.IsBotRequestPost(ctx, m.ID); err != nil || skip {
		return err
	}
	if skip, err := d.store.HasPromise(ctx, m.ID); err != nil || skip {
		return err
	}
	owner := store.Promise{Account: cfg.Account, ChatID: m.ChatID, RootID: cmp.Or(m.ReplyTo, m.ID), MessageID: m.ID}
	if post, ok, err := d.store.PostOf(ctx, m.ID); err != nil {
		return err
	} else if ok {
		owner.Target, owner.Session = post.Target, post.Session
	} else if d.promiseFallback != "" {
		owner.Target, owner.Session = d.promiseFallback, "runtime:"+cfg.Account
	} else {
		return nil
	}
	// Whether it may promise anything, then which of its sentences do, and
	// when that is due.
	text := clipText(strings.TrimSpace(m.Text), 4000)
	view := map[string]any{"source": m.Platform, "kind": "message", "text": text, "chat_type": m.ChatType}
	a, err := d.ask(ctx, cfg, view, map[string]watch.Question{"promise": {Instructions: promiseQuestion, Criteria: promiseCriteria}})
	if err != nil || a["promise"].P < promiseMaybe {
		return err
	}
	sentences := splitSentences(text)
	what, _, _, err := d.promiseWhat(ctx, cfg, view, sentences[max(0, len(sentences)-maxSentences):])
	if err != nil || what == "" {
		return err
	}
	due, assumed, err := d.readDue(ctx, cfg, text, what, m.TS)
	if err != nil {
		return err
	}
	owner.What, owner.DueAssumed = what, assumed
	got, err := d.store.AddPromise(ctx, owner, due, time.Now())
	if err != nil {
		return err
	}
	d.log.Info("promise: found", "promise", got.ID, "message", m.ID, "session", got.Session, "due", got.Due, "assumed", assumed)
	return nil
}

// promiseWhat asks, in one call, whether each sentence promises something (p)
// and whether that waits for the addressee (waits). What the message promises
// is the sentences that promise without waiting: p × (1 − waits) at
// sentenceYes. "": none.
func (d *Daemon) promiseWhat(ctx context.Context, cfg PromiseFind, view map[string]any, sentences []string) (string, []float64, []float64, error) {
	qs := map[string]watch.Question{}
	for i, s := range sentences {
		quoted := strconv.Quote(s)
		qs["p"+strconv.Itoa(i)] = watch.Question{Instructions: sentenceQuestion + quoted, Criteria: promiseCriteria}
		qs["w"+strconv.Itoa(i)] = watch.Question{Instructions: waitsQuestion + quoted, Criteria: waitsCriteria}
	}
	a, err := d.ask(ctx, cfg, view, qs)
	if err != nil {
		return "", nil, nil, err
	}
	var picked []string
	p, waits := make([]float64, len(sentences)), make([]float64, len(sentences))
	for i, s := range sentences {
		p[i], waits[i] = a["p"+strconv.Itoa(i)].P, a["w"+strconv.Itoa(i)].P
		if p[i]*(1-waits[i]) >= sentenceYes {
			picked = append(picked, s)
		}
	}
	return clipText(strings.Join(picked, " "), 300), p, waits, nil
}

// sentenceEnd is a sentence with its end: a line break, 。！？, or .!? before
// a space or the end of the text ("v1.2" and "!42" do not end one).
var sentenceEnd = regexp.MustCompile(`(?s).*?(?:[\n。！？]|[.!?](?:[\s\v\x{85}\pZ]|$)|$)`)

// splitSentences cuts text into sentences, in any script; pieces without a
// letter are dropped.
func splitSentences(text string) []string {
	var out []string
	for _, s := range sentenceEnd.FindAllString(text, -1) {
		if s = strings.Join(strings.Fields(s), " "); strings.IndexFunc(s, unicode.IsLetter) >= 0 {
			out = append(out, s)
		}
	}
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

// dueFrom is the calendar arithmetic on the judge's choices, from now (the
// message's time, in the promise zone); ok is false when nothing usable was
// stated. It never answers a time before now.
func dueFrom(a map[string]watch.Answer, now time.Time) (time.Time, bool) {
	pick := func(id string) string { // "" when unsure
		if a[id].Confidence < dueSure {
			return ""
		}
		return a[id].Choice
	}
	num := func(id string) (int, bool) { n, err := strconv.Atoi(pick(id)); return n, err == nil }
	day := pick("day")
	// "Post here by 12:45" read as within minutes or hours: the stated time
	// counts when it is later today, within a few hours.
	if h, ok := num("hour"); ok && pick("time") == "clock" && (day == "minutes" || day == "hours") {
		m, _ := num("minute")
		y, mo, dd := now.Date()
		if at := time.Date(y, mo, dd, h, m, 0, 0, now.Location()); at.After(now) && at.Sub(now) <= 6*time.Hour {
			return at, true
		}
	}
	if mins, ok := num("within"); ok && (day == "minutes" || day == "hours") {
		return now.Add(time.Duration(mins) * time.Minute), true
	}
	switch day {
	case "minutes":
		return now.Add(minutes), true // "in a few minutes"
	case "hours":
		return now.Add(soon), true // "shortly"
	}
	// A sure day with no (or an unsure) time of day ends at endOfDay.
	hour, minute, stated := endOfDay, 0, true
	if h, ok := num("hour"); pick("time") == "clock" && ok {
		hour = h
		if m, ok := num("minute"); ok {
			minute = m
		}
	} else if t, ok := dayTimes[pick("time")]; ok {
		hour = t
	} else {
		stated = false
	}
	y, mo, d := now.Date()
	at := func(m time.Month, d int) time.Time { return time.Date(y, m, d, hour, minute, 0, 0, now.Location()) }
	ahead := func(w time.Weekday, same int) int {
		if n := (int(w) - int(now.Weekday()) + 7) % 7; n > 0 {
			return n
		}
		return same
	}
	var due time.Time
	switch day {
	case "none":
		if !stated {
			return time.Time{}, false
		}
		if due = at(mo, d); !due.After(now) {
			due = due.AddDate(0, 0, 1) // "at 5pm" said after 5pm
		}
		return due, true
	case "today":
		due = at(mo, d)
	case "tomorrow":
		due = at(mo, d+1)
	case "day_after":
		due = at(mo, d+2)
	case "this_week": // Friday; said at the weekend, the next working day
		n := ahead(time.Friday, 0)
		if n > 4 {
			n = ahead(time.Monday, 7)
		}
		due = at(mo, d+n)
	case "next_week":
		due = at(mo, d+ahead(time.Monday, 7))
	case "end_month":
		due = at(mo+1, 0)
	case "weeks":
		n, ok := num("weeks")
		if !ok {
			return time.Time{}, false
		}
		due = at(mo, d+7*n)
	case "date":
		dom, okd := num("dom")
		month, okm := num("month")
		if due = at(time.Month(month), dom); !okd || !okm || due.Day() != dom {
			return time.Time{}, false // not sure, or no such date
		}
		if due.Before(now.AddDate(0, 0, -1)) {
			due = due.AddDate(1, 0, 0)
		}
	default: // a weekday; "event" and "" have no time of their own
		w, ok := weekdays[day]
		if !ok {
			return time.Time{}, false
		}
		due = at(mo, d+ahead(w, 7))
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
	var stuck error // a pair with no answer holds only its own promise
	for _, p := range open {
		if p.ChatID == "" {
			continue // made outside Lark: no chat to read
		}
		from, err := d.store.PromiseCheckedSeq(ctx, p.ID)
		if err != nil {
			return err
		}
		// Only what was posted after the promise, in its thread, can settle it.
		// Its own message may be missing from the archive: then the promise's
		// creation time and its root's thread stand in.
		made, found, err := d.store.MessageByID(ctx, p.MessageID)
		if err != nil {
			return err
		}
		if !found {
			if made.TS, err = time.Parse(time.RFC3339Nano, p.CreatedAt); err != nil {
				return fmt.Errorf("promise %d: created at %q: %w", p.ID, p.CreatedAt, err)
			}
			if p.RootID != "" {
				root, _, err := d.store.MessageByID(ctx, p.RootID)
				if err != nil {
					return err
				}
				made.ThreadID = root.ThreadID
			}
		}
		// The reply that keeps it may be missing from the archive (live events
		// miss the bot's own replies in a thread), and its message may have been
		// recalled: the platform's thread tells both, read for a few days.
		if due, err := time.Parse(time.RFC3339Nano, p.Due); err == nil && now.Before(due.Add(promiseThreadFor)) {
			platform, _, _ := strings.Cut(p.ChatID, ":")
			if made.ThreadID != "" {
				d.readThread(ctx, connectors.BotInboxItem{Platform: platform, ChatID: p.ChatID, ChatType: made.ChatType,
					ThreadID: made.ThreadID}, promiseThreadEvery)
			} else if found {
				d.fillThreadOf(ctx, made) // a thread started under it later
			}
			if again, ok, err := d.store.MessageByID(ctx, p.MessageID); err != nil {
				return err
			} else if ok {
				made, found = again, true
			}
		}
		if found && made.Deleted {
			if err := d.store.EndPromise(ctx, p.ID, store.PromiseDropped, "its message was recalled", now); err != nil {
				return err
			}
			d.log.Info("promise: dropped", "promise", p.ID, "why", "message recalled")
			continue
		}
		if from == 0 {
			if found {
				from, err = d.store.MessageSeqOf(ctx, p.MessageID)
			} else {
				from, err = d.store.ChatSeqBefore(ctx, p.ChatID, made.TS)
			}
			if err != nil {
				return err
			}
		}
		later, seqs, err := d.store.ChatSince(ctx, p.ChatID, from, 20)
		if err != nil {
			return err
		}
		checked, closed := from, false
		for i, m := range later {
			if m.ID == p.MessageID || !m.TS.After(made.TS) || (made.ThreadID != "" && m.ThreadID != made.ThreadID) ||
				strings.TrimSpace(m.Text) == "" || !ours(m) {
				checked = seqs[i]
				continue
			}
			if closed, err = d.settlePromise(ctx, cfg, p, made, m, now); err != nil {
				stuck = cmp.Or(stuck, fmt.Errorf("promise %d, message %s: %w", p.ID, m.ID, err))
				break // asked again next time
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
	return stuck
}

// settlePromise asks what m does to p, made in message made, and acts on a
// sure answer; closed is true when p ended (done or dropped). A moved promise
// stays open, due anew. A thread can carry many releases, so m must be about
// the same thing: not when the two name merge requests and none is shared, and
// only when the judge is sure it is the same item.
func (d *Daemon) settlePromise(ctx context.Context, cfg PromiseFind, p store.Promise, made, m event.Message, now time.Time) (bool, error) {
	if ours, later := mergeRequests(made.Text+" "+p.What), mergeRequests(m.Text); len(ours) > 0 && len(later) > 0 &&
		!slices.ContainsFunc(later, func(n string) bool { return slices.Contains(ours, n) }) {
		return false, nil
	}
	text := "PROMISED: " + p.What + "\n\nLATER MESSAGE:\n" + m.Text
	if strings.TrimSpace(made.Text) != "" {
		text = "PROMISE MESSAGE:\n" + clipText(made.Text, 2000) + "\n\n" + text
	}
	a, err := d.ask(ctx, cfg, map[string]any{"source": m.Platform, "kind": "message", "subject": p.What, "text": clipText(text, 4000),
		"actor": map[string]any{"name": m.Sender.DisplayName, "id": m.Sender.PlatformUserID}},
		map[string]watch.Question{"settled": settledQuestion, "same": {Instructions: sameQuestion, Criteria: sameCriteria}})
	if err != nil {
		return false, err
	}
	what, sure := a["settled"].Choice, a["settled"].Probs[a["settled"].Choice]
	if sure < settledYes || what == "none" || a["same"].P < settledYes {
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
		if assumed || !due.After(now) {
			return false, nil // moved, but to no time it said, or to one already past: leave it as it was
		}
		err = d.store.MovePromise(ctx, p.ID, due, store.PromiseGrace, reason, now)
	}
	if err != nil {
		return false, err
	}
	d.log.Info("promise: "+what, "promise", p.ID, "by", m.ID, "p", sure)
	return what != "moved", nil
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

// promiseAlert wakes the alert target when the oldest unread message (unread,
// stopped by err) is over promiseStale old, counted from no earlier than the
// finder's start: once, again every promiseAlertEvery while that lasts, and
// once more when it is read. When the last alert went is kept in the store,
// so a restart still sends the recovery.
func (d *Daemon) promiseAlert(ctx context.Context, cfg PromiseFind, unread *event.Message, err error, started, now time.Time) {
	if cfg.AlertTarget == "" || ctx.Err() != nil {
		return
	}
	key := promiseAlertKey + cfg.Account
	v, _ := d.store.GetMeta(ctx, key)
	last, _ := strconv.ParseInt(v, 10, 64)
	var id, text, state string
	fields := map[string]any{"account": cfg.Account}
	switch {
	case unread != nil && now.Sub(later(unread.TS, started)) >= promiseStale && (last == 0 || now.Sub(time.Unix(last, 0)) >= promiseAlertEvery):
		id, state = fmt.Sprintf("promise-alert-%d", now.Unix()), strconv.FormatInt(now.Unix(), 10)
		text = fmt.Sprintf("Switchboard's promise finder for %s cannot read message %s in %s, sent %s: %v. Nothing is dropped: "+
			"it and the messages after it wait, and are read when the judge answers. Run `conv-watcher promise skip %s` to skip it "+
			"(it is then never read for promises).", cfg.Account, unread.ID, unread.ChatID, unread.TS.UTC().Format(time.RFC3339), err, unread.ID)
		fields = map[string]any{"account": cfg.Account, "message": unread.ID, "chat": unread.ChatID,
			"since": unread.TS.UTC().Format(time.RFC3339), "error": err.Error()}
	case unread == nil && err == nil && last != 0:
		id = fmt.Sprintf("promise-alert-%d-ok", last)
		text = fmt.Sprintf("Switchboard's promise finder for %s is reading again; the messages that waited are read.", cfg.Account)
	default:
		return
	}
	fields["id"], fields["kind"], fields["source"], fields["owner"] = id, AlertWakeKind, "promises", cfg.AlertOwner
	fields["text"], fields["recovered"] = text, state == ""
	body, _ := json.Marshal(fields)
	if _, err := d.store.AppendWake(ctx, cfg.AlertTarget, id, "switchboard", body, now); err != nil {
		d.log.Warn("promises: alert not sent", "err", err)
	} else if err := d.store.SetMeta(ctx, key, state); err != nil {
		d.log.Warn("promises: alert state not kept", "err", err)
	}
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b

}

// PromiseFindAccount is the account whose sends the promise finder reads ("":
// off).
func (d *Daemon) PromiseFindAccount() string { return d.promiseFind.Account }

// SkipUnreadPromise moves the promise finder past the oldest unread message,
// if that is message (or message is "oldest"): it is then never read for
// promises. It answers that message and the next unread one ("" if none).
func (d *Daemon) SkipUnreadPromise(ctx context.Context, message string) (skipped, next string, err error) {
	account := d.promiseFind.Account
	cursor, err := d.promiseCursor(ctx, account)
	if err != nil {
		return "", "", err
	}
	senders, err := d.botSenderIDs(ctx, account)
	if err != nil {
		return "", "", err
	}
	sent, seqs, err := d.store.SentBy(ctx, senders, cursor, 2)
	if err != nil {
		return "", "", err
	}
	if len(sent) == 0 || (message != "oldest" && sent[0].ID != message) {
		return "", "", api.ErrNotOldestUnread
	}
	if err := d.store.SetMeta(ctx, promiseCursorKey+account, strconv.FormatInt(seqs[0], 10)); err != nil {
		return "", "", err
	}
	d.log.Warn("promises: skipped by hand, never read for promises", "message", sent[0].ID)
	if len(sent) > 1 {
		next = sent[1].ID
	}
	return sent[0].ID, next, nil
}
