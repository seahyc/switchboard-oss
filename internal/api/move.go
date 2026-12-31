package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// Moving a session's work to another session (docs/CONVERSATIONS.md, "Moving a
// session's work"):
//
//	POST /conversations/move  {account, from, to, to_target?, title?, dry_run?}

// ConversationMovedKind marks the notice wake the new session gets.
const ConversationMovedKind = "conversation.moved"

// ConversationMovedWake is that wake.
type ConversationMovedWake struct {
	ID    string `json:"id"`
	Kind  string `json:"kind"`
	Owner string `json:"owner"`
	From  string `json:"from"`
	// By is the credential that moved the work.
	By       string               `json:"by"`
	Holds    []store.MovedHold    `json:"holds"`
	Promises []store.MovedPromise `json:"promises"`
	Posts    int                  `json:"posts"`
	Waiting  int                  `json:"waiting"`
	Text     string               `json:"text"`
}

// ConversationMoved answers a move, or its dry run.
type ConversationMoved struct {
	DryRun bool `json:"dry_run"`
	store.ConversationMove
}

// ConversationMoveBackend moves a session's work and tells the new session.
type ConversationMoveBackend interface {
	ConversationMove(ctx context.Context, m store.ConversationMove, title string, dryRun bool) (store.ConversationMove, error)
}

// subscribersKey carries the subscribers to the move: it must know which
// accounts the new target's runtime acts as.
type subscribersKey struct{}

// runtimeActsAs reports whether target's runtime credential acts as account.
// ErrMoveToRuntime: the target is the account's own runtime (the fallback),
// which answers what nobody holds; work is never moved to it.
var ErrMoveToRuntime = errors.New("work does not move to the account's runtime")

func runtimeActsAs(ctx context.Context, target, account string) bool {
	subs, _ := ctx.Value(subscribersKey{}).([]Subscriber)
	return slices.ContainsFunc(subs, func(s Subscriber) bool {
		return s.WakeTarget == target && slices.Contains(s.SendAs, account)
	})
}

var moveLimits = map[string]int{"account": 200, "from": 200, "to": 200, "to_target": 64, "title": 300}

func (s *Server) handleConversationMove(w http.ResponseWriter, r *http.Request, _ ConversationBackend) {
	be, ok := s.be.(ConversationMoveBackend)
	if !ok {
		writeErr(w, http.StatusNotImplemented, errors.New("moving conversations is not supported by this daemon"))
		return
	}
	var b struct {
		Account  string `json:"account"`
		From     string `json:"from"`
		To       string `json:"to"`
		ToTarget string `json:"to_target"`
		Title    string `json:"title"`
		DryRun   bool   `json:"dry_run"`
	}
	if err := decodeJSON(r, &b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !fieldsOK(w, moveLimits, map[string]string{"account": b.Account, "from": b.From, "to": b.To, "to_target": b.ToTarget, "title": b.Title},
		"account", "from", "to") || !mayActAs(w, r, b.Account) {
		return
	}
	p := principalOf(r)
	if p.WakeTarget == "" {
		writeErr(w, http.StatusForbidden, errors.New("moving needs a wake_target: only that target's work moves"))
		return
	}
	if b.From == b.To {
		writeErr(w, http.StatusBadRequest, errors.New("from and to are the same session"))
		return
	}
	if b.ToTarget == "" {
		b.ToTarget = p.WakeTarget
	}
	if b.ToTarget != p.WakeTarget && !runtimeActsAs(r.Context(), b.ToTarget, b.Account) {
		writeErr(w, http.StatusForbidden, fmt.Errorf("the runtime of %s does not act as %s", b.ToTarget, b.Account))
		return
	}
	moved, err := be.ConversationMove(r.Context(), store.ConversationMove{Account: b.Account, From: b.From, FromTarget: p.WakeTarget,
		To: b.To, ToTarget: b.ToTarget, By: p.Name}, b.Title, b.DryRun)
	if errors.Is(err, ErrMoveToRuntime) {
		writeErr(w, http.StatusForbidden, err)
		return
	}
	if err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, ConversationMoved{DryRun: b.DryRun, ConversationMove: moved})
}
