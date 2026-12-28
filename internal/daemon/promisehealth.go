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
// themselves"). A failed call is not lost: the message is read again after a
// pause, one minute at first and doubling to 30 minutes while the judge keeps
// failing, and the answers a message already got are kept. When the judge has
// failed for 15 minutes, or a daily budget cap stopped it, the alert target is woken,
// again every 6 hours while it lasts, and once more when the judge answers.

const (
	judgePauseFirst = time.Minute
	judgePauseMax   = 30 * time.Minute
	judgeAlertAfter = 15 * time.Minute
	judgeAlertEvery = 6 * time.Hour
	// AlertWakeKind marks the wake that says the promise finder is stopped.
	AlertWakeKind = "switchboard.alert"
)

type promiseHealth struct {
	mu      sync.Mutex
	pause   time.Duration
	until   time.Time
	since   time.Time // when the judge began failing (zero: it answers)
	reason  string
	alerted time.Time
	n       int
	answers map[string]map[string]map[string]watch.Answer // message id → call → answers
}

// waiting reports whether the finder pauses after a failure.
func (h *promiseHealth) waiting(now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return now.Before(h.until)
}

func (h *promiseHealth) kept(msg, call string) (map[string]watch.Answer, bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	a, ok := h.answers[msg][call]
	return a, ok && msg != ""
}

func (h *promiseHealth) keep(msg, call string, a map[string]watch.Answer) {
	if msg == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.answers == nil {
		h.answers = map[string]map[string]map[string]watch.Answer{}
	}
	if h.answers[msg] == nil {
		h.answers[msg] = map[string]map[string]watch.Answer{}
	}
	h.answers[msg][call] = a
}

// forget drops what a message kept, once it is dealt with.
func (h *promiseHealth) forget(msg string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.answers, msg)
}

// judged records how a call went. A refusal of the request itself is an
// answer from a working judge; anything else pauses the finder.
func (h *promiseHealth) judged(ctx context.Context, d *Daemon, cfg PromiseFind, err error, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err == nil || errors.Is(err, watch.ErrRejected) {
		if !h.alerted.IsZero() {
			h.alert(ctx, d, cfg, now, true)
		}
		h.pause, h.until, h.since, h.reason, h.alerted = 0, time.Time{}, time.Time{}, "", time.Time{}
		return
	}
	h.pause = min(max(2*h.pause, judgePauseFirst), judgePauseMax)
	h.until = now.Add(h.pause)
	h.reason = err.Error()
	if h.since.IsZero() {
		h.since = now
	}
	d.log.Info("promises: the judge failed, waiting", "for", h.pause, "err", err)
	dayCap := errors.Is(err, watch.ErrBudget) && !errors.Is(err, watch.ErrMinuteCap)
	if (dayCap || now.Sub(h.since) >= judgeAlertAfter) &&
		(h.alerted.IsZero() || now.Sub(h.alerted) >= judgeAlertEvery) {
		h.alert(ctx, d, cfg, now, false)
		h.alerted = now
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
