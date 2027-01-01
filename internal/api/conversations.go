package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seahyc/switchboard-oss/internal/connectors"
	"github.com/seahyc/switchboard-oss/internal/store"
)

// Conversations of a bot account shared by its runtime and other sessions
// (docs/CONVERSATIONS.md):
//
//	POST /conversations/posts               a session sent this message as the account
//	POST /conversations/holds               a session takes a conversation, with its approval
//	POST /conversations/release  {id, note} gives it back to the runtime
//	POST /conversations/turn                what became of one message: answered or passed
//	GET  /conversations                     active holds and recent posts
//	GET  /conversations/route               who answers a message now
//	POST /conversations/move                a session's work goes to another (move.go)
//
// A credential needs send_as for the account; holding also needs wake_target,
// where the conversation's messages go.

// ConversationWakeKind marks a wake that carries a held conversation's message.
const ConversationWakeKind = "conversation.message"

// ConversationReactionKind marks a wake that carries a reaction to a post in
// the held conversation. Nobody waits for an answer to it: it has no turn.
const ConversationReactionKind = "conversation.reaction"

const (
	defaultHoldDays      = 14
	maxHoldDays          = 60
	defaultAnswerSeconds = 15 * 60
	maxAnswerSeconds     = 24 * 3600
	conversationPostDays = 14
)

// ConversationMessage is one message of a conversation.
type ConversationMessage struct {
	ID         string `json:"id"`
	SenderID   string `json:"sender_id"`
	SenderName string `json:"sender_name,omitempty"`
	// FromBot: sent as the account, by whichever of its agents.
	FromBot     bool                       `json:"from_bot,omitempty"`
	Text        string                     `json:"text"`
	Attachments []connectors.BotAttachment `json:"attachments,omitempty"`
	ReplyTo     string                     `json:"reply_to,omitempty"`
	ThreadID    string                     `json:"thread_id,omitempty"`
	TS          string                     `json:"ts"`
	// Emoji is a reaction's (ReplyTo is the message it is on).
	Emoji string `json:"emoji,omitempty"`
}

// ConversationWake is the wake a holder's target gets for each message. A
// reaction's also names the post it is on; without a hold (its id 0) it goes to
// the session that posted.
type ConversationWake struct {
	ID           string                 `json:"id"`
	Kind         string                 `json:"kind"`
	Hold         store.ConversationHold `json:"hold"`
	Message      ConversationMessage    `json:"message"`
	Conversation []ConversationMessage  `json:"conversation"`
	Post         *ReactedPost           `json:"post,omitempty"`
}

// ReactedPost is the post a reaction is on, with its text when it is archived.
type ReactedPost struct {
	store.ConversationPost
	Text string `json:"text,omitempty"`
}

// ConversationHeld answers a hold: the hold, and the conversation so far.
type ConversationHeld struct {
	Hold         store.ConversationHold `json:"hold"`
	Conversation []ConversationMessage  `json:"conversation"`
}

// ConversationRoute says who answers a message: its holder, or (no Held) the
// account's runtime.
type ConversationRoute struct {
	Held  *connectors.BotHeld `json:"held,omitempty"`
	State string              `json:"state,omitempty"`
	// Later is what the account's bot, or its owner, has said in the message's
	// thread since: whoever is about to answer may find it settled.
	Later []ConversationLater `json:"later,omitempty"`
	// Link opens the message in the platform's own app (asked for with link=1).
	Link string `json:"link,omitempty"`
}

// ConversationLater is one such message, By "bot" or "owner".
type ConversationLater struct {
	ID string `json:"id"`
	By string `json:"by"`
	TS string `json:"ts"`
}

// ConversationBackend is the daemon's side of these endpoints.
type ConversationBackend interface {
	ConversationPost(ctx context.Context, p store.ConversationPost) error
	ConversationHold(ctx context.Context, h store.ConversationHold, take string, until time.Time) (ConversationHeld, error)
	ConversationRelease(ctx context.Context, id int64, note string) error
	ConversationTurn(ctx context.Context, account, messageID, state string) (bool, error)
	ConversationRoute(ctx context.Context, account, messageID string) (ConversationRoute, error)
	MessageLinkAs(ctx context.Context, account, messageID string) (string, error)
}

// HoldBody is the body of POST /conversations/holds.
type HoldBody struct {
	Account string `json:"account"`
	ChatID  string `json:"chat_id"`
	RootID  string `json:"root_id"`
	// Take is a message already there that the session answers itself.
	Take     string `json:"take"`
	Session  string `json:"session"`
	Title    string `json:"title"`
	Topic    string `json:"topic"`
	Approval struct {
		// Text is the approver's own words; Ref is where they can be read.
		Text string `json:"text"`
		Ref  string `json:"ref"`
		At   string `json:"at"`
	} `json:"approval"`
	Days          int   `json:"days"`
	AnswerSeconds int64 `json:"answer_seconds"`
}

func conversationPath(r *http.Request) bool {
	p := r.URL.Path
	switch r.Method {
	case http.MethodGet:
		return p == "/conversations" || p == "/conversations/route" || p == "/conversations/promises"
	case http.MethodPost:
		return p == "/conversations/posts" || p == "/conversations/holds" || p == "/conversations/release" || p == "/conversations/turn" ||
			p == "/conversations/promises" || p == "/conversations/promises/update" || p == "/conversations/promises/skip" ||
			p == "/conversations/move"
	}
	return false
}

func (s *Server) conversationRoutes() {
	s.mux.HandleFunc("GET /conversations", s.conversations(s.handleConversations))
	s.mux.HandleFunc("GET /conversations/route", s.conversations(s.handleConversationRoute))
	s.mux.HandleFunc("POST /conversations/posts", s.conversations(s.handleConversationPost))
	s.mux.HandleFunc("POST /conversations/holds", s.conversations(s.handleConversationHold))
	s.mux.HandleFunc("POST /conversations/release", s.conversations(s.handleConversationRelease))
	s.mux.HandleFunc("POST /conversations/turn", s.conversations(s.handleConversationTurn))
	s.mux.HandleFunc("POST /conversations/move", s.conversations(s.handleConversationMove))
}

func (s *Server) conversations(h func(http.ResponseWriter, *http.Request, ConversationBackend)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		be, ok := s.be.(ConversationBackend)
		if !ok {
			writeErr(w, http.StatusNotImplemented, errors.New("conversations are not supported by this daemon"))
			return
		}
		h(w, r, be)
	}
}

func fieldsOK(w http.ResponseWriter, limits map[string]int, values map[string]string, required ...string) bool {
	for name, v := range values {
		if limit := limits[name]; len(v) > limit {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("%s longer than %d bytes", name, limit))
			return false
		}
	}
	for _, name := range required {
		if strings.TrimSpace(values[name]) == "" {
			writeErr(w, http.StatusBadRequest, fmt.Errorf("%s required", name))
			return false
		}
	}
	return true
}

var conversationLimits = map[string]int{"account": 200, "chat_id": 300, "message_id": 300, "take": 300, "root_id": 300, "session": 200,
	"title": 300, "topic": 1000, "about": 2000, "approval": 2000, "ref": 300, "at": 64, "note": 2000}

func mayActAs(w http.ResponseWriter, r *http.Request, account string) bool {
	if maySendAs(r, account) {
		return true
	}
	writeErr(w, http.StatusForbidden, fmt.Errorf("this credential may not act as %s (send_as)", account))
	return false
}

func (s *Server) handleConversationPost(w http.ResponseWriter, r *http.Request, be ConversationBackend) {
	var p store.ConversationPost
	if err := decodeJSON(r, &p); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !fieldsOK(w, conversationLimits, map[string]string{"account": p.Account, "chat_id": p.ChatID, "message_id": p.MessageID,
		"root_id": p.RootID, "session": p.Session, "title": p.Title, "about": p.About}, "account", "chat_id", "message_id", "session") ||
		!mayActAs(w, r, p.Account) {
		return
	}
	p.Target = principalOf(r).WakeTarget
	if err := be.ConversationPost(r.Context(), p); err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, OKResult{OK: true})
}

func (s *Server) handleConversationHold(w http.ResponseWriter, r *http.Request, be ConversationBackend) {
	var b HoldBody
	if err := decodeJSON(r, &b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !fieldsOK(w, conversationLimits, map[string]string{"account": b.Account, "chat_id": b.ChatID, "root_id": b.RootID, "take": b.Take,
		"session": b.Session, "title": b.Title, "topic": b.Topic, "approval": b.Approval.Text, "ref": b.Approval.Ref, "at": b.Approval.At},
		"account", "chat_id", "session", "topic", "approval") || !mayActAs(w, r, b.Account) {
		return
	}
	target := principalOf(r).WakeTarget
	if target == "" {
		writeErr(w, http.StatusForbidden, errors.New("holding a conversation needs a wake_target, where its messages go"))
		return
	}
	if b.Days == 0 {
		b.Days = defaultHoldDays
	}
	if b.AnswerSeconds == 0 {
		b.AnswerSeconds = defaultAnswerSeconds
	}
	if b.Days < 1 || b.Days > maxHoldDays || b.AnswerSeconds < 10 || b.AnswerSeconds > maxAnswerSeconds {
		writeErr(w, http.StatusBadRequest, fmt.Errorf("days is 1-%d, answer_seconds 10-%d", maxHoldDays, maxAnswerSeconds))
		return
	}
	approval, _ := json.Marshal(b.Approval)
	held, err := be.ConversationHold(r.Context(), store.ConversationHold{Account: b.Account, ChatID: b.ChatID, RootID: b.RootID,
		Target: target, Session: b.Session, Title: b.Title, Topic: b.Topic, Approval: approval, AnswerSeconds: b.AnswerSeconds}, b.Take,
		time.Now().AddDate(0, 0, b.Days))
	if err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	writeJSON(w, held)
}

func (s *Server) handleConversationRelease(w http.ResponseWriter, r *http.Request, be ConversationBackend) {
	var b struct {
		ID   int64  `json:"id"`
		Note string `json:"note"`
	}
	if err := decodeJSON(r, &b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if !fieldsOK(w, conversationLimits, map[string]string{"note": b.Note}) {
		return
	}
	h, ok, err := s.be.Store().HoldByID(r.Context(), b.ID)
	switch {
	case err != nil:
		writeErr(w, http.StatusInternalServerError, err)
		return
	case !ok || !maySendAs(r, h.Account):
		writeErr(w, http.StatusNotFound, store.ErrNoHold)
		return
	}
	if err := be.ConversationRelease(r.Context(), b.ID, b.Note); err != nil {
		status := http.StatusInternalServerError
		if errors.Is(err, store.ErrNoHold) {
			status = http.StatusNotFound
		}
		writeErr(w, status, err)
		return
	}
	writeJSON(w, OKResult{OK: true})
}

func (s *Server) handleConversationTurn(w http.ResponseWriter, r *http.Request, be ConversationBackend) {
	var b struct {
		Account   string `json:"account"`
		MessageID string `json:"message_id"`
		State     string `json:"state"`
	}
	if err := decodeJSON(r, &b); err != nil {
		writeErr(w, http.StatusBadRequest, err)
		return
	}
	if b.State != store.TurnAnswered && b.State != store.TurnPassed {
		writeErr(w, http.StatusBadRequest, errors.New(`state is "answered" or "passed"`))
		return
	}
	if !fieldsOK(w, conversationLimits, map[string]string{"account": b.Account, "message_id": b.MessageID}, "account", "message_id") ||
		!mayActAs(w, r, b.Account) {
		return
	}
	changed, err := be.ConversationTurn(r.Context(), b.Account, b.MessageID, b.State)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	writeJSON(w, map[string]bool{"ok": true, "changed": changed})
}

func (s *Server) handleConversationRoute(w http.ResponseWriter, r *http.Request, be ConversationBackend) {
	account, id := r.URL.Query().Get("account"), r.URL.Query().Get("message_id")
	if account == "" || id == "" {
		writeErr(w, http.StatusBadRequest, errors.New("account and message_id required"))
		return
	}
	if !mayActAs(w, r, account) {
		return
	}
	route, err := be.ConversationRoute(r.Context(), account, id)
	if err != nil {
		writeErr(w, botStatus(err), err)
		return
	}
	if r.URL.Query().Get("link") == "1" {
		if route.Link, err = be.MessageLinkAs(r.Context(), account, id); err != nil {
			slog.Info("message link unavailable", "id", id, "err", err)
		}
	}
	writeJSON(w, route)
}

// handleConversations lists holds and posts: a credential sees those of the
// accounts it acts as; readers and the administrator see all.
func (s *Server) handleConversations(w http.ResponseWriter, r *http.Request, _ ConversationBackend) {
	q := r.URL.Query()
	st, ctx := s.be.Store(), r.Context()
	days, err := strconv.Atoi(q.Get("days"))
	if err != nil || days < 1 || days > 90 {
		days = conversationPostDays
	}
	holds, err := st.Holds(ctx, q.Get("account"), q.Get("all") == "1", time.Now())
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	posts, err := st.Posts(ctx, q.Get("account"), q.Get("chat_id"), time.Now().AddDate(0, 0, -days), 200)
	if err != nil {
		writeErr(w, http.StatusInternalServerError, err)
		return
	}
	if v, acts := ctx.Value(sendAsKey{}).([]string); acts && len(v) > 0 {
		holds = slices.DeleteFunc(holds, func(h store.ConversationHold) bool { return !slices.Contains(v, h.Account) })
		posts = slices.DeleteFunc(posts, func(p store.ConversationPost) bool { return !slices.Contains(v, p.Account) })
	}
	writeJSON(w, map[string]any{"holds": holds, "posts": posts})
}
