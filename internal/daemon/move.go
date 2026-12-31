package daemon

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/api"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// ConversationMove implements api.ConversationMoveBackend. The router waits
// meanwhile, so no message is handed to the old session after it moved.
func (d *Daemon) ConversationMove(ctx context.Context, m store.ConversationMove, title string, dryRun bool) (store.ConversationMove, error) {
	// The account's runtime already answers what nobody holds: work never moves to it.
	if m.ToTarget != m.FromTarget && m.ToTarget == d.promiseFallback {
		return m, api.ErrMoveToRuntime
	}
	// Before anything changes: the wakes below need them.
	bots, err := d.botSenderIDs(ctx, m.Account)
	if err != nil {
		return m, err
	}
	d.convMu.Lock()
	defer d.convMu.Unlock()
	now := time.Now()
	moved, err := d.store.MoveConversations(ctx, m, title, dryRun, now)
	if err != nil || moved.ID == 0 {
		return moved, err
	}
	d.log.Info("conversation: work moved", "move", moved.ID, "to_target", moved.ToTarget, "holds", len(moved.Holds),
		"promises", len(moved.Promises), "posts", moved.Posts, "waiting", moved.Waiting)
	// It has moved: the caller going away must not stop the wakes.
	if err := d.wakeMoved(context.WithoutCancel(ctx), moved, bots, now); err != nil {
		return moved, fmt.Errorf("moved (move %d), but not every wake was sent: %w", moved.ID, err)
	}
	return moved, nil
}

// wakeMoved hands the new session the messages still waiting, then tells it
// what is now its own.
func (d *Daemon) wakeMoved(ctx context.Context, m store.ConversationMove, bots []string, now time.Time) error {
	var errs []error
	for _, t := range m.Turns {
		h, held, err := d.store.HoldByID(ctx, t.HoldID)
		if err != nil || !held {
			errs = append(errs, err)
			continue
		}
		msg, found, err := d.store.MessageByID(ctx, t.MessageID)
		if err != nil || !found {
			if err == nil {
				d.log.Warn("move: a waiting message is no longer in the archive", "move", m.ID, "message", t.MessageID)
			}
			errs = append(errs, err)
			continue
		}
		errs = append(errs, d.handOver(ctx, h, msg, bots, fmt.Sprintf("-moved-%d", m.ID), now))
	}
	id := fmt.Sprintf("move-%d", m.ID)
	body, err := json.Marshal(api.ConversationMovedWake{ID: id, Kind: api.ConversationMovedKind, Owner: m.To, From: m.From, By: m.By,
		Holds: m.Holds, Promises: m.Promises, Posts: m.Posts, Waiting: m.Waiting, Text: movedText(m)})
	if err == nil {
		_, err = d.store.AppendWake(ctx, m.ToTarget, id, "switchboard", body, now)
	}
	return errors.Join(append(errs, err)...)
}

// movedText is the sentence of a move's notice.
func movedText(m store.ConversationMove) string {
	var holds, promises []string
	for _, h := range m.Holds {
		holds = append(holds, fmt.Sprintf("%d (%s, until %s)", h.ID, h.Topic, h.Until))
	}
	for _, p := range m.Promises {
		promises = append(promises, fmt.Sprintf("%d (%s, due %s)", p.ID, p.What, p.Due))
	}
	list := func(s []string) string {
		if len(s) == 0 {
			return "none"
		}
		return strings.Join(s, "; ")
	}
	return fmt.Sprintf("The work of %s is now yours (%s). Holds: %s. Promises: %s. The holds keep the approval given to the previous session, unchanged.",
		m.From, m.To, list(holds), list(promises))
}
