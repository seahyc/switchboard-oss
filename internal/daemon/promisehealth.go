package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/seahyc/switchboard-oss/internal/watch"
)

// The promise finder's view of its judge (docs/CONVERSATIONS.md, "Found by
// themselves"), taken per round. A round in which a call failed pauses the
// finder for judgePause; a round with no failure (even one with no calls)
// clears it, and one stopped only by the per-minute cap changes nothing. A
// refused request (HTTP 400, 413 or 422) is the request's fault only if some
// call was answered within judgeAnsweredWithin; otherwise it is a failure, as
// when every request is refused. When rounds have failed for 15 minutes, or
// at once for a daily budget cap or refusals with nothing answered, the alert
// target is woken, again every 6 hours while it lasts, and once more when a
// round passes. An open alert is kept in the store, so a restart still sends
// that.

const (
	judgePause          = 2 * time.Minute
	judgeAnsweredWithin = 5 * time.Minute
	judgeAlertAfter     = 15 * time.Minute
	judgeAlertEvery     = 6 * time.Hour
	// stuckAfter is how long one message is read again, in rounds that each
	// answered other calls, before it is skipped.
	stuckAfter = 6 * time.Hour
	// AlertWakeKind marks the wake that says the promise finder is stopped.
	AlertWakeKind   = "switchboard.alert"
	promiseAlertKey = "promise_alert:"
)

type promiseHealth struct {
	mu sync.Mutex
	// This round: its first failure, whether a call was answered, and
	// whether the per-minute cap stopped one.
	failed        error
	roundAnswered bool
	capped        bool
	// Across rounds.
	answered   time.Time
	until      time.Time
	since      time.Time // when rounds began failing (zero: they pass)
	reason     string
	alerted    time.Time
	n          int
	stuck      string // the message read again and again, since stuckSince
	stuckSince time.Time
	skipped    []string
	loaded     bool
}

// waiting reports whether the finder pauses after a failed round.
func (h *promiseHealth) waiting(now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return now.Before(h.until)
}

// mayPass: a call was answered lately, so a refused request is the request's
// own fault and its message (or settle pair) may be passed.
func (h *promiseHealth) mayPass(now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.passable(now)
}

func (h *promiseHealth) passable(now time.Time) bool {
	return !h.answered.IsZero() && now.Sub(h.answered) < judgeAnsweredWithin
}

// judged records how one call went.
func (h *promiseHealth) judged(err error, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case err == nil:
		h.answered, h.roundAnswered = now, true
	case errors.Is(err, watch.ErrMinuteCap):
		h.capped = true
	case errors.Is(err, watch.ErrRejected) && h.passable(now):
	case h.failed == nil:
		h.failed = err
	}
}

// notRead records that msg could not be read this round, and answers whether
// to skip it: it has been read again for stuckAfter.
func (h *promiseHealth) notRead(msg string, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stuck != msg {
		h.stuck, h.stuckSince = msg, now
		return false
	}
	if now.Sub(h.stuckSince) < stuckAfter {
		return false
	}
	h.skipped, h.stuck = append(h.skipped, msg), ""
	return true
}

// read records that msg was dealt with.
func (h *promiseHealth) read(msg string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stuck == msg {
		h.stuck = ""
	}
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
	failed, answered, capped := h.failed, h.roundAnswered, h.capped
	h.failed, h.roundAnswered, h.capped = nil, false, false
	if !answered {
		h.stuckSince = now // the stuck clock runs only while other calls are answered
	}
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
		h.until, h.since, h.reason, h.alerted, h.skipped = time.Time{}, time.Time{}, "", time.Time{}, nil
		return
	}
	h.until, h.reason = now.Add(judgePause), failed.Error()
	if errors.Is(failed, watch.ErrRejected) {
		h.reason = "every request is refused, with nothing answered for " + judgeAnsweredWithin.String() +
			": check -jev-model or the request (" + failed.Error() + ")"
	}
	if h.since.IsZero() {
		h.since = now
	}
	d.log.Info("promises: the judge failed, waiting", "for", judgePause, "err", h.reason)
	// Refusals and a daily cap alert at once; other failures once they have
	// lasted judgeAlertAfter.
	atOnce := errors.Is(failed, watch.ErrRejected) || errors.Is(failed, watch.ErrBudget)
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
	if h.stuck != "" {
		text += fmt.Sprintf(" The message %s has been read again since %s; it is skipped after %s of rounds that answer other calls.",
			h.stuck, h.stuckSince.UTC().Format(time.RFC3339), stuckAfter)
	}
	if recovered {
		id = fmt.Sprintf("promise-alert-%d-ok", h.since.Unix())
		text = fmt.Sprintf("Switchboard's promise finder for %s is reading again; it was stopped from %s until %s. "+
			"The messages that waited are being read now.", cfg.Account, since, now.UTC().Format(time.RFC3339))
	}
	if len(h.skipped) > 0 {
		text += " Skipped after " + stuckAfter.String() + " of failures: " + strings.Join(h.skipped, ", ") + "."
	}
	body, _ := json.Marshal(map[string]any{"id": id, "kind": AlertWakeKind, "source": "promises", "owner": cfg.AlertOwner,
		"text": text, "since": since, "reason": h.reason, "recovered": recovered, "skipped": h.skipped})
	if _, err := d.store.AppendWake(ctx, cfg.AlertTarget, id, "switchboard", body, now); err != nil {
		d.log.Warn("promises: alert not sent", "err", err)
	}
}
