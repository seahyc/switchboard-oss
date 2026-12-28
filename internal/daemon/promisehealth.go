package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/watch"
)

// The promise finder's view of its judge (docs/CONVERSATIONS.md, "Found by
// themselves"), taken per round. A round in which a call failed pauses the
// finder for judgePause; a round with no failure (even one with no calls)
// clears it, and one stopped only by the per-minute cap changes nothing. A
// refused request (HTTP 400, 413 or 422) is that request's own fault if a
// fixed test question is answered (see refusedAlone); if that is refused too,
// every request is: a failure. When rounds have failed for 15 minutes, or at
// once for a daily budget cap or every request refused, the alert target is
// woken, again every 6 hours while it lasts, and once more when a round
// passes. An open alert is kept in the store, so a restart still sends that.

const (
	judgePause      = 2 * time.Minute
	judgeAlertAfter = 15 * time.Minute
	judgeAlertEvery = 6 * time.Hour
	// probeEvery is how long an answered test question counts.
	probeEvery = 5 * time.Minute
	// sentenceTries is how many times the sentence call of a message that may
	// promise fails before the message is recorded whole.
	sentenceTries = 3
	// AlertWakeKind marks the wake that says the promise finder is stopped,
	// or passed a message.
	AlertWakeKind   = "switchboard.alert"
	promiseAlertKey = "promise_alert:"
)

// errAllRefused: the test question is refused too.
var errAllRefused = errors.New("every request is refused, even a fixed test question: check -jev-model or the request")

type promiseHealth struct {
	mu sync.Mutex
	// This round: its first failure, and whether the per-minute cap stopped a
	// call.
	failed error
	capped bool
	// Across rounds.
	until   time.Time
	since   time.Time // when rounds began failing (zero: they pass)
	reason  string
	alerted time.Time
	n       int
	loaded  bool
	probed  time.Time // when the test question was last answered
	tryMsg  string    // the message whose sentence call failed tries times
	tries   int
}

// waiting reports whether the finder pauses after a failed round.
func (h *promiseHealth) waiting(now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return now.Before(h.until)
}

// judged records how one call went. A refusal is neither: refusedAlone
// decides what it means.
func (h *promiseHealth) judged(err error, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case err == nil, errors.Is(err, watch.ErrRejected) && !errors.Is(err, errAllRefused):
	case errors.Is(err, watch.ErrMinuteCap):
		h.capped = true
	case h.failed == nil:
		h.failed = err
	}
}

// tried counts a failed sentence call for msg and answers how many in a row.
func (h *promiseHealth) tried(msg string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.tryMsg != msg {
		h.tryMsg, h.tries = msg, 0
	}
	h.tries++
	return h.tries
}

// openAlert is an alert not yet cleared, as kept in the store.
type openAlert struct {
	Since time.Time `json:"since"`
	N     int       `json:"n"`
}

// roundDone takes the round's health: it pauses and alerts, or clears.
func (h *promiseHealth) roundDone(ctx context.Context, d *Daemon, cfg PromiseFind, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	key := promiseAlertKey + cfg.Account
	if !h.loaded {
		h.loaded = true
		var open openAlert
		if v, _ := d.store.GetMeta(ctx, key); v != "" && json.Unmarshal([]byte(v), &open) == nil {
			h.since, h.n, h.alerted, h.reason = open.Since, open.N, now, "stopped before a restart"
		}
	}
	failed, capped := h.failed, h.capped
	h.failed, h.capped = nil, false
	switch {
	case failed == nil && capped:
		return // the minute's cap only delays
	case failed == nil:
		if !h.alerted.IsZero() {
			h.alert(ctx, d, cfg, now, true)
			if err := d.store.SetMeta(ctx, key, ""); err != nil {
				d.log.Warn("promises: alert state not kept", "err", err)
			}
		}
		h.until, h.since, h.reason, h.alerted = time.Time{}, time.Time{}, "", time.Time{}
		return
	}
	h.until, h.reason = now.Add(judgePause), failed.Error()
	if h.since.IsZero() {
		h.since = now
	}
	d.log.Info("promises: the judge failed, waiting", "for", judgePause, "err", h.reason)
	// Refusals and a daily cap alert at once; other failures once they have
	// lasted judgeAlertAfter.
	atOnce := errors.Is(failed, errAllRefused) || errors.Is(failed, watch.ErrBudget)
	if (atOnce || now.Sub(h.since) >= judgeAlertAfter) && (h.alerted.IsZero() || now.Sub(h.alerted) >= judgeAlertEvery) {
		h.alert(ctx, d, cfg, now, false)
		h.alerted = now
		open, _ := json.Marshal(openAlert{Since: h.since, N: h.n})
		if err := d.store.SetMeta(ctx, key, string(open)); err != nil {
			d.log.Warn("promises: alert state not kept", "err", err)
		}
	}
}

// alert wakes the alert target (h.mu held).
func (h *promiseHealth) alert(ctx context.Context, d *Daemon, cfg PromiseFind, now time.Time, recovered bool) {
	if cfg.AlertTarget == "" {
		return
	}
	h.n++
	since := h.since.UTC().Format(time.RFC3339)
	id := fmt.Sprintf("promise-alert-%d-%d", h.since.Unix(), h.n)
	text := fmt.Sprintf("Switchboard's promise finder for %s has been stopped since %s: %s. Nothing is dropped: "+
		"the messages wait and are read when the judge answers again.", cfg.Account, since, h.reason)
	if recovered {
		id = fmt.Sprintf("promise-alert-%d-ok", h.since.Unix())
		text = fmt.Sprintf("Switchboard's promise finder for %s is reading again; it was stopped from %s until %s. "+
			"The messages that waited are being read now.", cfg.Account, since, now.UTC().Format(time.RFC3339))
	}
	body, _ := json.Marshal(map[string]any{"id": id, "kind": AlertWakeKind, "source": "promises", "owner": cfg.AlertOwner,
		"text": text, "since": since, "reason": h.reason, "recovered": recovered})
	if _, err := d.store.AppendWake(ctx, cfg.AlertTarget, id, "switchboard", body, now); err != nil {
		d.log.Warn("promises: alert not sent", "err", err)
	}
}

// probeQuestion is the fixed test question: any working judge answers it.
var probeQuestion = map[string]watch.Question{"probe": {Instructions: "Is this text a greeting?",
	Criteria: &watch.Criteria{True: "A greeting such as hello", False: "Anything else"}}}

// refusedAlone answers whether a refused request was refused for its own
// sake: the test question is answered (or was, within probeEvery). If it is
// refused too, every request is, and that is recorded as the round's failure.
func (d *Daemon) refusedAlone(ctx context.Context, cfg PromiseFind) bool {
	h := &d.promiseHealth
	h.mu.Lock()
	fresh := time.Since(h.probed) < probeEvery
	h.mu.Unlock()
	if fresh {
		return true
	}
	_, _, err := d.asker()(ctx, cfg.Subscriber, "", watch.Recipe{}, map[string]any{"text": "hello"}, probeQuestion)
	if errors.Is(err, watch.ErrRejected) {
		err = fmt.Errorf("%w (%w)", errAllRefused, err)
	}
	h.judged(err, time.Now())
	if err != nil {
		return false
	}
	h.mu.Lock()
	h.probed = time.Now()
	h.mu.Unlock()
	return true
}

// promiseNotice tells the alert target that the finder passed a message or
// settle pair, or recorded a message whole, and why: once per key.
func (d *Daemon) promiseNotice(ctx context.Context, cfg PromiseFind, key, msg, did, why string) {
	d.log.Error("promises: "+did, "message", msg, "why", why)
	if cfg.AlertTarget == "" {
		return
	}
	id := "promise-notice-" + wakeSafe(key)
	text := fmt.Sprintf("Switchboard's promise finder for %s %s: message %s, because %s.", cfg.Account, did, msg, why)
	body, _ := json.Marshal(map[string]any{"id": id, "kind": AlertWakeKind, "source": "promises", "owner": cfg.AlertOwner,
		"text": text, "message": msg})
	if _, err := d.store.AppendWake(ctx, cfg.AlertTarget, id, "switchboard", body, time.Now()); err != nil {
		d.log.Warn("promises: notice not sent", "err", err)
	}
}
