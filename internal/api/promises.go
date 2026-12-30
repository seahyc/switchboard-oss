package api

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/store"
)

// Promises a session keeps under a bot account (docs/CONVERSATIONS.md, "Promises"):
//
//	POST /conversations/promises         record one: the message or source, what, and when it is due
//	GET  /conversations/promises         open ones (all=1: every state)
//	POST /conversations/promises/update  {id, state: done|dropped, reason} or {id, due, reason}
//	POST /conversations/promises/skip    {message: <id>|"oldest"}: the finder passes the message it waits on
//
// Like a hold, a promise needs send_as for the account and a wake_target: the
// owner is woken there when it is due.

// PromiseWakeKind marks the wake an owner gets when a promise is due.
const PromiseWakeKind = "conversation.promise"

// PromiseWake is that wake. Again is set on the second one, after the due time.
type PromiseWake struct {
	ID      string        `json:"id"`
	Kind    string        `json:"kind"`
	Promise store.Promise `json:"promise"`
	Again   bool          `json:"again,omitempty"`
	// Text says it in a sentence, for a runtime that reads its wakes as events.
	Text string `json:"text"`
}

// PromiseText is the sentence of a promise's wake.
func PromiseText(p store.Promise, again bool) string {
	late := "10 minutes"
	if again {
		late = "40 minutes"
	}
	due := p.Due
	if p.DueAssumed {
		due += " (assumed: no time was stated)"
	}
	if p.MessageID == "" {
		return fmt.Sprintf("Promise %d, owed by %s to %s, recorded by %s (source: %s), is still open %s after it was due at %s: %s",
			p.ID, cmp.Or(p.By, p.Session), cmp.Or(p.To, "us"), p.Session, p.Source, late, due, p.What)
	}
	text := fmt.Sprintf("Promise %d, made by %s as %s in %s (message %s), is still open %s after it was due at %s: %s",
		p.ID, p.Session, p.Account, p.ChatID, p.MessageID, late, due, p.What)
	if p.To != "" {
		text += fmt.Sprintf(" Owed to %s.", p.To)
	}
	return text
}

// PromiseBody is the body of POST /conversations/promises.
type PromiseBody struct {
	Account   string `json:"account"`
	ChatID    string `json:"chat_id"`
	RootID    string `json:"root_id"`
	MessageID string `json:"message_id"`
	Session   string `json:"session"`
	What      string `json:"what"`
	// Due is when it is owed (RFC 3339).
	Due string `json:"due"`
	// By owes it (empty: Session), To is who it is owed to, and Source says
	// where it was made. A promise has a message, a source, or both.
	By     string `json:"by"`
	To     string `json:"to"`
	Source string `json:"source"`
}

// maxPromiseDays bounds how far ahead a promise may be due.
const maxPromiseDays = 365

var promiseLimits = map[string]int{"account": 200, "chat_id": 300, "root_id": 300, "message_id": 300, "session": 200,
	"what": 2000, "by": 200, "to": 200, "source": 500, "due": 64, "reason": 2000, "state": 16}

func promiseDue(w http.ResponseWriter, value string) (time.Time, bool) {
	due, err := time.Parse(time.RFC3339, value)
	if err != nil || due.After(time.Now().AddDate(0, 0, maxPromiseDays)) {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("due is an RFC 3339 time within %d days", maxPromiseDays))
		return time.Time{}, false
	}
	return due, true
}

func (s *Server) promiseRoutes() {
	s.mux.HandleFunc("GET /conversations/promises", s.handlePromises)
	s.mux.HandleFunc("POST /conversations/promises", s.handlePromiseAdd)
	s.mux.HandleFunc("POST /conversations/promises/update", s.handlePromiseUpdate)
	s.mux.HandleFunc("POST /conversations/promises/skip", s.handlePromiseSkip)
}

// PromiseSkipBackend moves the promise finder past the message it waits on.
type PromiseSkipBackend interface {
	PromiseFindAccount() string
	SkipUnreadPromise(ctx context.Context, message string) (skipped, next string, err error)
}

// ErrNotOldestUnread is the backend's answer when the message is not the one
// the finder waits on: 409, nothing changed.
var ErrNotOldestUnread = errors.New("not the oldest unread message")

func (s *Server) handlePromiseSkip(w http.ResponseWriter, r *http.Request) {
	be, ok := s.be.(PromiseSkipBackend)
	if !ok || be.PromiseFindAccount() == "" {
		writeErr(w, http.StatusNotImplemented, errors.New("the promise finder is off"))
		return
	}
	var b struct {
		Message string `json:"message"`
	}
	if err := decodeJSON(r, &b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !fieldsOK(w, promiseLimits, map[string]string{"message_id": b.Message}, "message_id") || !mayActAs(w, r, be.PromiseFindAccount()) {
		return
	}
	skipped, next, err := be.SkipUnreadPromise(r.Context(), b.Message)
	switch {
	case errors.Is(err, ErrNotOldestUnread):
		writeErr(w, http.StatusConflict, err)
	case err != nil:
		writeErr(w, http.StatusInternalServerError, err)
	default:
		writeJSON(w, map[string]string{"skipped": skipped, "next": next})
	}
}

func (s *Server) handlePromiseAdd(w http.ResponseWriter, r *http.Request) {
	var b PromiseBody
	if err := decodeJSON(r, &b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !fieldsOK(w, promiseLimits, map[string]string{"account": b.Account, "chat_id": b.ChatID, "root_id": b.RootID,
		"message_id": b.MessageID, "session": b.Session, "what": b.What, "due": b.Due, "by": b.By, "to": b.To, "source": b.Source},
		"account", "session", "what", "due") || !mayActAs(w, r, b.Account) {
		return
	}
	b.ChatID, b.MessageID, b.Source = strings.TrimSpace(b.ChatID), strings.TrimSpace(b.MessageID), strings.TrimSpace(b.Source)
	if (b.ChatID == "") != (b.MessageID == "") {
		writeErr(w, http.StatusBadRequest, errors.New("chat_id and message_id go together: give both or neither"))
		return
	}
	if b.MessageID == "" && b.Source == "" {
		writeErr(w, http.StatusBadRequest, errors.New("a promise needs message_id (with chat_id) or source, where it was made"))
		return
	}
	target := principalOf(r).WakeTarget
	if target == "" {
		writeErr(w, http.StatusForbidden, errors.New("a promise needs a wake_target, where its owner is woken"))
		return
	}
	due, ok := promiseDue(w, b.Due)
	if !ok {
		return
	}
	p, err := s.be.Store().AddPromise(r.Context(), store.Promise{Account: b.Account, ChatID: b.ChatID, RootID: b.RootID,
		MessageID: b.MessageID, Target: target, Session: b.Session, What: b.What, By: b.By, To: b.To, Source: b.Source}, due, time.Now())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, map[string]store.Promise{"promise": p})
}

// handlePromises lists promises: a credential sees those of the accounts it
// acts as; readers and the administrator see all.
func (s *Server) handlePromises(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	all, err := s.be.Store().Promises(r.Context(), q.Get("account"), q.Get("all") == "1")
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if v, acts := r.Context().Value(sendAsKey{}).([]string); acts && len(v) > 0 {
		all = slices.DeleteFunc(all, func(p store.Promise) bool { return !slices.Contains(v, p.Account) })
	}
	writeJSON(w, map[string][]store.Promise{"promises": all})
}

func (s *Server) handlePromiseUpdate(w http.ResponseWriter, r *http.Request) {
	var b struct {
		ID     int64  `json:"id"`
		State  string `json:"state"`
		Due    string `json:"due"`
		Reason string `json:"reason"`
	}
	if err := decodeJSON(r, &b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !fieldsOK(w, promiseLimits, map[string]string{"state": b.State, "due": b.Due, "reason": b.Reason}, "reason") {
		return
	}
	st, ctx := s.be.Store(), r.Context()
	p, ok, err := st.PromiseByID(ctx, b.ID)
	switch {
	case err != nil:
		writeErr(w, http.StatusInternalServerError, err)
		return
	case !ok || !maySendAs(r, p.Account):
		writeErr(w, http.StatusNotFound, store.ErrNoPromise)
		return
	}
	now := time.Now()
	switch {
	case b.Due != "" && b.State == "":
		due, ok := promiseDue(w, b.Due)
		if !ok {
			return
		}
		err = st.MovePromise(ctx, b.ID, due, 0, b.Reason, now)
	case b.Due == "" && (b.State == store.PromiseDone || b.State == store.PromiseDropped):
		err = st.EndPromise(ctx, b.ID, b.State, b.Reason, now)
	default:
		writeErr(w, http.StatusBadRequest, errors.New(`give either due (move it) or state "done" or "dropped", with a reason`))
		return
	}
	if errors.Is(err, store.ErrNoPromise) {
		writeErr(w, http.StatusConflict, err)
		return
	}
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	p, _, _ = st.PromiseByID(ctx, b.ID)
	writeJSON(w, map[string]store.Promise{"promise": p})
}
