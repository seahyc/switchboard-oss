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
// finder, one minute at first and doubling to 30 minutes while rounds keep
// failing; a round with no failure (even one with no calls) clears it. When
// rounds have failed for 15 minutes, a daily budget cap stopped the judge, or
// the judge refused judgeRejectedAll requests in a row, the alert target is
// woken, again every 6 hours while it lasts, and once more when a round
// passes. An open alert is kept in the store, so a restart still sends that.

const (
	judgePauseFirst  = time.Minute
	judgePauseMax    = 30 * time.Minute
	judgeAlertAfter  = 15 * time.Minute
	judgeAlertEvery  = 6 * time.Hour
	judgeRejectedAll = 5
	// stuckAfter is how long one message is read again, while other calls
	// are answered, before it is skipped.
	stuckAfter = 6 * time.Hour
	// AlertWakeKind marks the wake that says the promise finder is stopped.
	AlertWakeKind   = "switchboard.alert"
	promiseAlertKey = "promise_alert:"
)

type promiseHealth struct {
	mu sync.Mutex
	// This round: its first failure.
	failed error
	// Across rounds.
	rejected   int // refusals in a row
	answered   time.Time
	pause      time.Duration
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

// judged records how one call went.
func (h *promiseHealth) judged(err error, now time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case err == nil:
		h.rejected, h.answered = 0, now
	case errors.Is(err, watch.ErrRejected):
		h.rejected++
	case h.failed == nil:
		h.failed = err
	}
}

// rejectingAll: the judge refuses every request, so a refusal says nothing
// about the message, which is kept.
func (h *promiseHealth) rejectingAll() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.rejected >= judgeRejectedAll
}

// notRead records that msg could not be read this round, and answers whether
// to skip it: it has been read again for stuckAfter while other calls were
// answered.
func (h *promiseHealth) notRead(msg string, now time.Time) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.stuck != msg {
		h.stuck, h.stuckSince = msg, now
		return false
	}
	if now.Sub(h.stuckSince) < stuckAfter || !h.answered.After(h.stuckSince) {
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
	failed := h.failed
	h.failed = nil
	reason := ""
	switch {
	case failed != nil:
		reason = failed.Error()
	case h.rejected >= judgeRejectedAll:
		reason = "every message is rejected: check -jev-model or the request"
	}
	if reason == "" {
		if !h.alerted.IsZero() {
			h.alert(ctx, d, cfg, now, true)
			if err := d.store.SetMeta(ctx, key, ""); err != nil {
				d.log.Warn("promises: alert state not kept", "err", err)
			}
		}
		h.pause, h.until, h.since, h.reason, h.alerted, h.skipped = 0, time.Time{}, time.Time{}, "", time.Time{}, nil
		return
	}
	h.pause = min(max(2*h.pause, judgePauseFirst), judgePauseMax)
	h.until, h.reason = now.Add(h.pause), reason
	if h.since.IsZero() {
		h.since = now
	}
	d.log.Info("promises: the judge failed, waiting", "for", h.pause, "err", reason)
	// Refusals of every request and a daily cap alert at once; other failures
	// once they have lasted judgeAlertAfter.
	atOnce := failed == nil || errors.Is(failed, watch.ErrBudget) && !errors.Is(failed, watch.ErrMinuteCap)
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
		text += fmt.Sprintf(" The message %s has been read again since %s; it is skipped after %s if other calls are answered.",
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
