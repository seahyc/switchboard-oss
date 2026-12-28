package daemon

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/event"
	"github.com/seahyc/switchboard-oss/internal/store"
	"github.com/seahyc/switchboard-oss/internal/watch"
)

// Promises found by themselves (docs/CONVERSATIONS.md, "Promises"): every text
// the bot account sends is asked, once, whether it promises something later.
// A judge (the watch broker's decision model, under the configured
// subscriber's budget) only says yes or no; the record, the due time and the
// owner are code. A promise is then settled by a later message in its chat, the
// bot's or the other person's, again by the judge's yes.

// PromiseFind configures it. Account empty: off.
type PromiseFind struct {
	// Account is the bot account whose sends are read (lark:<bot open_id>).
	Account string
	// Subscriber is whose decision-model budget the judge spends.
	Subscriber string
	// Zone is where "tomorrow" and "6:30pm" are meant.
	Zone *time.Location
}

const (
	promiseFindEvery = 30 * time.Second
	// promiseSettle is how long a sent message waits before it is read, so the
	// session's own record of it (its post) is there first.
	promiseSettle = time.Minute
	// Judge thresholds: a promise is found at promiseYes, settled at settledYes.
	// A wrong settle hides a promise until someone notices, so settling is strict;
	// the timer still fires for anything left open.
	promiseYes = 0.5
	settledYes = 0.8
)

var promiseModel = watch.Model{
	Instructions: "Does this message, sent by the bot account, promise or commit the sender (or their team, 'we') to do or deliver something specific later?",
	Criteria: &watch.Criteria{
		True: "It commits to a later action or update: we'll post the numbers tomorrow, I'll check and tell you, will share by 6:30pm, " +
			"we'll confirm here once the change is in, I'm checking with <person> and will reply, I'll remind you at 5pm, we'll send you a merge request.",
		False: "No commitment to come back later: a status report, an answer, a question, a request to someone else, an alert, a summary, " +
			"an offer that waits for the other person to ask (tell me if you want..., point me at X and I'll look), a policy or a plan " +
			"without a promise to report back, or an automatic acknowledgement.",
	},
}

var settledModel = watch.Model{
	Instructions: "The text has two parts: PROMISED (what the sender owed) and LATER MESSAGE, from the same side. Does the later message " +
		"itself deliver exactly the promised thing, about the same subject?",
	Criteria: &watch.Criteria{
		True: "The later message is about the same subject as the promise and contains the promised thing itself: the promised " +
			"numbers, answer, link or confirmation.",
		False: "It is about a different subject, system or person, or only related, partial, a plan, or it repeats or moves the promise.",
	},
}

// automaticAck is an acknowledgement a request queue tracks itself.
var automaticAck = regexp.MustCompile(`(?i)^\W*got your request\b`)

// promiseCue is a cheap filter before the judge: text with no word about the
// future is never asked.
var promiseCue = regexp.MustCompile(`(?i)\b(i'll|i will|we'll|we will|will|going to|checking|let me|tomorrow|tonight|later|today|soon|` +
	`next|by|once|after|when|update|follow|remind|get back)\b`)

// promiseJudge asks the judge; tests replace it.
type promiseJudge func(ctx context.Context, sub string, m watch.ModelRef, view map[string]any) (float64, float64, error)

func (d *Daemon) judge() promiseJudge {
	if d.promiseJudge != nil {
		return d.promiseJudge
	}
	return d.watch.Broker().Judge
}

func (d *Daemon) runPromiseFind(ctx context.Context) {
	cfg := d.promiseFind
	if cfg.Account == "" || (d.promiseJudge == nil && (d.watch == nil || !d.watch.Broker().Ready())) {
		return
	}
	if cfg.Zone == nil {
		cfg.Zone = time.UTC
	}
	// From a little before now at start: a restart reads what came in while it was down only if the cursor is kept,
	// and the sends of the minute before are read again (each is asked at most once: HasPromise, or no cue).
	cursor, err := d.store.MessageSeq(ctx)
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
		next, err := d.findPromises(ctx, cfg, cursor, time.Now())
		if err != nil && ctx.Err() == nil {
			d.log.Warn("promises: finding failed", "err", err)
		}
		cursor = next
		if err := d.settlePromises(ctx, cfg, time.Now()); err != nil && ctx.Err() == nil {
			d.log.Warn("promises: settling failed", "err", err)
		}
	}
}

// findPromises asks about each text the account sent that reached the archive
// after cursor, once it is promiseSettle old; it answers how far it got.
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

// findPromise answers whether m was dealt with (an error from the judge leaves it for the next round).
func (d *Daemon) findPromise(ctx context.Context, cfg PromiseFind, m event.Message) (bool, error) {
	text := strings.TrimSpace(m.Text)
	if text == "" || automaticAck.MatchString(text) || !promiseCue.MatchString(text) {
		return true, nil
	}
	if had, err := d.store.HasPromise(ctx, m.ID); err != nil || had {
		return err == nil, err
	}
	p, _, err := d.judge()(ctx, cfg.Subscriber, watch.ModelRef{Name: "promise", Spec: promiseModel},
		map[string]any{"source": m.Platform, "kind": "message", "text": clipText(text, 4000), "chat_type": m.ChatType})
	if err != nil {
		d.log.Info("promises: not judged, will try again", "message", m.ID, "err", err)
		return false, nil
	}
	if p < promiseYes {
		return true, nil
	}
	owner := store.Promise{Account: cfg.Account, ChatID: m.ChatID, RootID: firstOf(m.ReplyTo, m.ID), MessageID: m.ID,
		What: promiseSentence(text)}
	if post, ok, err := d.store.PostOf(ctx, m.ID); err != nil {
		return false, err
	} else if ok {
		owner.Target, owner.Session = post.Target, post.Session
	} else if d.promiseFallback != "" {
		owner.Target, owner.Session = d.promiseFallback, "runtime:"+cfg.Account
	} else {
		return true, nil
	}
	due := PromiseDue(text, m.TS, cfg.Zone)
	got, err := d.store.AddPromise(ctx, owner, due, time.Now())
	if err != nil {
		return false, err
	}
	d.log.Info("promise: found", "promise", got.ID, "message", m.ID, "session", got.Session, "due", got.Due, "p", p)
	return true, nil
}

// settlePromises reads each open promise's chat since it was last read, and
// ends the promise when the judge says a message settled it.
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
		checked, settled := from, false
		for i, m := range later {
			if m.ID == p.MessageID || (made.ThreadID != "" && m.ThreadID != made.ThreadID) || strings.TrimSpace(m.Text) == "" || !ours(m) {
				checked = seqs[i]
				continue
			}
			yes, _, err := d.judge()(ctx, cfg.Subscriber, watch.ModelRef{Name: "promise-settled", Spec: settledModel},
				map[string]any{"source": m.Platform, "kind": "message", "subject": p.What, "text": clipText("PROMISED: "+p.What+"\n\nLATER MESSAGE:\n"+m.Text, 4000),
					"actor": map[string]any{"name": m.Sender.DisplayName, "id": m.Sender.PlatformUserID}})
			if err != nil {
				break // read it again next round
			}
			checked = seqs[i]
			if yes >= settledYes {
				reason := fmt.Sprintf("settled by %s (judge %.2f)", m.ID, yes)
				if err := d.store.EndPromise(ctx, p.ID, store.PromiseDone, reason, now); err != nil {
					return err
				}
				d.log.Info("promise: settled", "promise", p.ID, "by", m.ID, "p", yes)
				settled = true
				break
			}
		}
		if !settled && checked != from {
			if err := d.store.PromiseChecked(ctx, p.ID, checked); err != nil {
				return err
			}
		}
	}
	return nil
}

func firstOf(v ...string) string {
	for _, s := range v {
		if s != "" {
			return s
		}
	}
	return ""
}

func clipText(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}

var sentenceSplit = regexp.MustCompile(`[^.!?\n]*`)

var promiseWords = regexp.MustCompile(`(?i)\b(i'll|i will|we'll|we will|will|i'm checking|we're checking|checking with|let me|remind)\b`)

// promiseSentence is the sentence that promises, or the start of the text.
func promiseSentence(text string) string {
	for _, s := range sentenceSplit.FindAllString(text, -1) {
		if promiseWords.MatchString(s) {
			return clipText(strings.Join(strings.Fields(s), " "), 300)
		}
	}
	return clipText(strings.Join(strings.Fields(text), " "), 300)
}

var (
	reInMinutes = regexp.MustCompile(`(?i)\b(?:in|for|within) (\d{1,3}) ?(min|minute|minutes|hour|hours|hr|hrs)\b`)
	reClock     = regexp.MustCompile(`(?i)\b(\d{1,2})(?:[:.](\d{2}))? ?(am|pm)\b|\b(\d{1,2}):(\d{2})\b`)
	reDate      = regexp.MustCompile(`(?i)\b(\d{1,2}) (jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\b`)
	reWeekday   = regexp.MustCompile(`(?i)\b(monday|tuesday|wednesday|thursday|friday|saturday|sunday)\b`)
	months      = map[string]time.Month{"jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6, "jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12}
	weekdays    = map[string]time.Weekday{"sunday": 0, "monday": 1, "tuesday": 2, "wednesday": 3, "thursday": 4, "friday": 5, "saturday": 6}
)

// endOfDay is when "today" ends for a promise: 6pm.
const endOfDay = 18

// PromiseDue is when a promise in text, sent at sent, is due in zone: a stated
// day and time when there is one, else the end of the next working day.
func PromiseDue(text string, sent time.Time, zone *time.Location) time.Time {
	now := sent.In(zone)
	lower := strings.ToLower(text)
	if m := reInMinutes.FindStringSubmatch(lower); m != nil {
		n, _ := strconv.Atoi(m[1])
		unit := time.Minute
		if strings.HasPrefix(m[2], "h") {
			unit = time.Hour
		}
		return now.Add(time.Duration(n) * unit)
	}
	day, dated := now, false
	switch {
	case reDate.MatchString(lower):
		m := reDate.FindStringSubmatch(lower)
		n, _ := strconv.Atoi(m[1])
		day = time.Date(now.Year(), months[m[2][:3]], n, 0, 0, 0, 0, zone)
		if day.Before(now.AddDate(0, 0, -1)) {
			day = day.AddDate(1, 0, 0)
		}
		dated = true
	case strings.Contains(lower, "tomorrow"):
		day, dated = now.AddDate(0, 0, 1), true
	case strings.Contains(lower, "today") || strings.Contains(lower, "tonight") || strings.Contains(lower, "this afternoon") ||
		strings.Contains(lower, "later") || strings.Contains(lower, "end of day") || strings.Contains(lower, "eod"):
		dated = true
	case reWeekday.MatchString(lower):
		want := weekdays[reWeekday.FindStringSubmatch(lower)[1]]
		ahead := (int(want) - int(now.Weekday()) + 7) % 7
		if ahead == 0 {
			ahead = 7
		}
		day, dated = now.AddDate(0, 0, ahead), true
	}
	hour, minute, timed := endOfDay, 0, false
	if strings.Contains(lower, "tonight") {
		hour = 21
	}
	if m := reClock.FindStringSubmatch(lower); m != nil {
		if m[1] != "" {
			hour, _ = strconv.Atoi(m[1])
			minute, _ = strconv.Atoi(m[2])
			if strings.EqualFold(m[3], "pm") && hour < 12 {
				hour += 12
			}
			if strings.EqualFold(m[3], "am") && hour == 12 {
				hour = 0
			}
		} else {
			hour, _ = strconv.Atoi(m[4])
			minute, _ = strconv.Atoi(m[5])
		}
		timed = hour < 24 && minute < 60
		if !timed {
			hour, minute = endOfDay, 0
		}
	}
	if !dated && !timed {
		return endOfNextWorkingDay(now)
	}
	due := time.Date(day.Year(), day.Month(), day.Day(), hour, minute, 0, 0, zone)
	if !dated && due.Before(now) {
		due = due.AddDate(0, 0, 1) // "at 5pm" said after 5pm
	}
	return due
}

func endOfNextWorkingDay(now time.Time) time.Time {
	day := now.AddDate(0, 0, 1)
	for day.Weekday() == time.Saturday || day.Weekday() == time.Sunday {
		day = day.AddDate(0, 0, 1)
	}
	return time.Date(day.Year(), day.Month(), day.Day(), endOfDay, 0, 0, 0, now.Location())
}
